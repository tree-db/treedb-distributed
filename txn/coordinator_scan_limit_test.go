package txn

import (
	"context"
	"path/filepath"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

func TestCoordinatorTx_ScanLimit_UnsortedRoutes(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "db")
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, dir))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mvccStore := mvcc.New(db)
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	router := NewLocalShardRouter(nil)
	makeStore := func(sid string) *IntentStore {
		t.Helper()
		st, err := NewIntentStore(IntentStoreConfig{
			DB:    db,
			MVCC:  mvccStore,
			Clock: clk,
			OwnsAnchorFunc: func(anchorKey []byte) bool {
				tsid, rerr := router.RouteKey(anchorKey)
				return rerr == nil && tsid == sid
			},
		})
		if err != nil {
			t.Fatalf("NewIntentStore(%s): %v", sid, err)
		}
		return st
	}
	// Deliberately register the upper range BEFORE the lower range!
	if err := router.SetRanges([]LocalRangeSpec{
		{ID: "shard-upper", Start: []byte("m"), End: nil, Store: makeStore("shard-upper")},
		{ID: "shard-lower", Start: nil, End: []byte("m"), Store: makeStore("shard-lower")},
	}); err != nil {
		t.Fatalf("SetRanges: %v", err)
	}
	coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: router, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	t.Cleanup(coord.Close)

	wtx := coord.Begin(IsolationSerializable)
	for _, k := range []string{"a1", "b1", "n1", "z1"} {
		if err := wtx.Put([]byte(k), []byte("val-"+k)); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
	}
	if err := wtx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rtx := coord.BeginReadOnly(IsolationSerializable)
	defer func() { _ = rtx.Abort(ctx) }()
	entries, hasMore, err := rtx.ScanLimit(ctx, []byte("a"), []byte("{"), 2)
	if err != nil {
		t.Fatalf("ScanLimit: %v", err)
	}
	if !hasMore || len(entries) != 2 || string(entries[0].Key) != "a1" || string(entries[1].Key) != "b1" {
		t.Fatalf("ScanLimit returned entries=%v hasMore=%v, want [a1, b1] hasMore=true", entries, hasMore)
	}
}
