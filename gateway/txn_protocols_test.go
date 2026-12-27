package gateway_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/engine/mvcc"
	mongogateway "treedb.dev/protocol/mongo_gateway"
	"treedb.dev/protocol/nativewire"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

func buildGatewayMultiShardCoordinator(t *testing.T, boundaries [][]byte) (*txn.TxnCoordinator, *hlc.Clock) {
	t.Helper()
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
	router := txn.NewLocalShardRouter(nil)
	var specs []txn.LocalRangeSpec
	for i := 0; i <= len(boundaries); i++ {
		var start, end []byte
		if i > 0 {
			start = boundaries[i-1]
		}
		if i < len(boundaries) {
			end = boundaries[i]
		}
		sid := fmt.Sprintf("shard-%d", i)
		st, err := txn.NewIntentStore(txn.IntentStoreConfig{
			DB:    db,
			MVCC:  mvccStore,
			Clock: clk,
			PushTxnFunc: func(ctx context.Context, pusher *txn.TxnRecord, targetAnchor []byte, targetID txn.TxnID, now hlc.Timestamp, ttl time.Duration) (txn.TxnRecord, error) {
				tsid, rerr := router.RouteKey(targetAnchor)
				if rerr != nil {
					return txn.TxnRecord{}, rerr
				}
				return router.PushTxnRecord(ctx, tsid, pusher, targetAnchor, targetID, now, ttl)
			},
			OwnsAnchorFunc: func(anchorKey []byte) bool {
				tsid, rerr := router.RouteKey(anchorKey)
				return rerr == nil && tsid == sid
			},
		})
		if err != nil {
			t.Fatalf("NewIntentStore: %v", err)
		}
		specs = append(specs, txn.LocalRangeSpec{ID: sid, Start: start, End: end, Store: st})
	}
	if err := router.SetRanges(specs); err != nil {
		t.Fatalf("SetRanges: %v", err)
	}
	coord, err := txn.NewTxnCoordinator(txn.CoordinatorConfig{RPC: router, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	t.Cleanup(coord.Close)
	return coord, clk
}

// TestPGWire_MultiShardSerializableAndSI verifies real PostgreSQL v3 wire
// multi-shard transactions over gateway.NewDistributedPGServer:
//   - BEGIN ISOLATION LEVEL SERIALIZABLE prevents 2-doctor write skew with SQLSTATE 40001
//   - BEGIN ISOLATION LEVEL REPEATABLE READ (SI) permits write skew while preventing qty=1 lost update (40001)
//   - SELECT ... FOR UPDATE, AS OF SYSTEM TIME historical read, and ROLLBACK atomicity
func TestPGWire_MultiShardSerializableAndSI(t *testing.T) {
	coord, clk := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("sql/doctors/doc_b"),
		[]byte("sql/inventory/"),
	})

	pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
	if err != nil {
		t.Fatalf("NewDistributedPGServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() {
		_ = pgSrv.Close()
		_ = ln.Close()
		_ = sqlDB.Close()
	}()
	go func() { _ = pgSrv.Serve(ln) }()

	c1 := dialPGTest(t, ln.Addr().String())
	defer func() { _ = c1.Close() }()
	c2 := dialPGTest(t, ln.Addr().String())
	defer func() { _ = c2.Close() }()

	// Seed tables across multiple ranges.
	for _, q := range []string{
		`CREATE TABLE doctors (id TEXT PRIMARY KEY, status TEXT)`,
		`CREATE TABLE inventory (id TEXT PRIMARY KEY, qty INT)`,
		`INSERT INTO doctors (id, status) VALUES ('doc_a', 'on_call')`,
		`INSERT INTO doctors (id, status) VALUES ('doc_b', 'on_call')`,
		`INSERT INTO inventory (id, qty) VALUES ('sku1', 1)`,
	} {
		if res := c1.SimpleQuery(q); res.err != nil {
			t.Fatalf("seed %q: %v", q, res.err)
		}
	}

	// Capture timestamp for AS OF SYSTEM TIME before mutations.
	asOfTS := clk.Now().WallTime

	// 1. SERIALIZABLE (SSI): 2-doctor write skew MUST abort second committer with SQLSTATE 40001!
	if res := c1.SimpleQuery(`BEGIN ISOLATION LEVEL SERIALIZABLE`); res.err != nil {
		t.Fatalf("c1 BEGIN SSI: %v", res.err)
	}
	if res := c2.SimpleQuery(`BEGIN ISOLATION LEVEL SERIALIZABLE`); res.err != nil {
		t.Fatalf("c2 BEGIN SSI: %v", res.err)
	}
	if res := c1.SimpleQuery(`SELECT id, status FROM doctors`); res.err != nil || len(res.rows) != 2 {
		t.Fatalf("c1 SELECT doctors: %+v", res)
	}
	if res := c2.SimpleQuery(`SELECT id, status FROM doctors`); res.err != nil || len(res.rows) != 2 {
		t.Fatalf("c2 SELECT doctors: %+v", res)
	}
	if res := c1.SimpleQuery(`UPDATE doctors SET status = 'off_call' WHERE id = 'doc_a'`); res.err != nil {
		t.Fatalf("c1 UPDATE doc_a: %v", res.err)
	}
	if res := c2.SimpleQuery(`UPDATE doctors SET status = 'off_call' WHERE id = 'doc_b'`); res.err != nil {
		t.Fatalf("c2 UPDATE doc_b: %v", res.err)
	}
	if res := c1.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("c1 COMMIT SSI: %v", res.err)
	}
	c2Commit := c2.SimpleQuery(`COMMIT`)
	if c2Commit.err == nil || !strings.Contains(c2Commit.err.Error(), "40001") {
		t.Fatalf("SSI 2-doctor write skew: expected SQLSTATE 40001 on c2 COMMIT, got: %+v", c2Commit)
	}
	_ = c2.SimpleQuery(`ROLLBACK`)

	// Verify doc_b is still on_call and AS OF SYSTEM TIME still sees doc_a='on_call'!
	asOfRes := c1.SimpleQuery(fmt.Sprintf(`SELECT id, status FROM doctors WHERE id = 'doc_a' AS OF SYSTEM TIME '%d'`, asOfTS))
	if asOfRes.err != nil || len(asOfRes.rows) != 1 || asOfRes.rows[0][1] != "on_call" {
		t.Fatalf("AS OF SYSTEM TIME query expected doc_a=on_call, got: %+v", asOfRes)
	}

	// Reset doc_a = 'on_call' for SI test.
	if res := c1.SimpleQuery(`UPDATE doctors SET status = 'on_call' WHERE id = 'doc_a'`); res.err != nil {
		t.Fatalf("reset doc_a: %v", res.err)
	}

	// 2. REPEATABLE READ (SI): permits write skew on disjoint keys, prevents qty=1 lost update with 40001!
	if res := c1.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
		t.Fatalf("c1 BEGIN SI: %v", res.err)
	}
	if res := c2.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
		t.Fatalf("c2 BEGIN SI: %v", res.err)
	}
	if res := c1.SimpleQuery(`SELECT id, status FROM doctors`); res.err != nil || len(res.rows) != 2 {
		t.Fatalf("c1 SI SELECT doctors: %+v", res)
	}
	if res := c2.SimpleQuery(`SELECT id, status FROM doctors`); res.err != nil || len(res.rows) != 2 {
		t.Fatalf("c2 SI SELECT doctors: %+v", res)
	}
	if res := c1.SimpleQuery(`UPDATE doctors SET status = 'off_call' WHERE id = 'doc_a'`); res.err != nil {
		t.Fatalf("c1 SI UPDATE: %v", res.err)
	}
	if res := c2.SimpleQuery(`UPDATE doctors SET status = 'off_call' WHERE id = 'doc_b'`); res.err != nil {
		t.Fatalf("c2 SI UPDATE: %v", res.err)
	}
	if res := c1.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("c1 SI COMMIT: %v", res.err)
	}
	if res := c2.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("c2 SI COMMIT should succeed under SI write skew, got: %v", res.err)
	}

	// qty=1 lost-update under REPEATABLE READ (SI) + SELECT ... FOR UPDATE:
	if res := c1.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
		t.Fatalf("c1 BEGIN qty1: %v", res.err)
	}
	if res := c2.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
		t.Fatalf("c2 BEGIN qty1: %v", res.err)
	}
	if res := c1.SimpleQuery(`SELECT id, qty FROM inventory WHERE id = 'sku1' FOR UPDATE`); res.err != nil || len(res.rows) != 1 {
		t.Fatalf("c1 FOR UPDATE: %+v", res)
	}
	if res := c2.SimpleQuery(`SELECT id, qty FROM inventory WHERE id = 'sku1'`); res.err != nil || len(res.rows) != 1 {
		t.Fatalf("c2 SELECT sku1: %+v", res)
	}
	if res := c1.SimpleQuery(`UPDATE inventory SET qty = 0 WHERE id = 'sku1'`); res.err != nil {
		t.Fatalf("c1 UPDATE sku1: %v", res.err)
	}
	if res := c2.SimpleQuery(`UPDATE inventory SET qty = 0 WHERE id = 'sku1'`); res.err != nil {
		t.Fatalf("c2 UPDATE sku1: %v", res.err)
	}
	if res := c1.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("c1 COMMIT sku1: %v", res.err)
	}
	c2QtyCommit := c2.SimpleQuery(`COMMIT`)
	if c2QtyCommit.err == nil || !strings.Contains(c2QtyCommit.err.Error(), "40001") {
		t.Fatalf("SI qty=1 lost-update MUST abort with SQLSTATE 40001, got: %+v", c2QtyCommit)
	}
	_ = c2.SimpleQuery(`ROLLBACK`)

	// 3. Explicit ROLLBACK leaves 0 phantom rows!
	if res := c1.SimpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN rollback test: %v", res.err)
	}
	if res := c1.SimpleQuery(`INSERT INTO doctors (id, status) VALUES ('doc_phantom', 'on_call')`); res.err != nil {
		t.Fatalf("INSERT phantom: %v", res.err)
	}
	if res := c1.SimpleQuery(`ROLLBACK`); res.err != nil {
		t.Fatalf("ROLLBACK: %v", res.err)
	}
	qAfter := c1.SimpleQuery(`SELECT id, status FROM doctors WHERE id = 'doc_phantom'`)
	if qAfter.err != nil || len(qAfter.rows) != 0 {
		t.Fatalf("ROLLBACK left phantom rows: %+v", qAfter)
	}
}

// TestMongoGateway_MultiShardSessionTxn verifies MongoMultiShardTxnAdapter
// mounted on a real mongogateway.Server implementing both
// ClusterMultiShardTxnProvider and ClusterMultiShardQueryProvider:
//   - Multi-shard lsid/txnNumber startTransaction -> insert/find -> commitTransaction
//   - abortTransaction leaves 0 committed documents
//   - Concurrent write conflict emits WriteConflict with TransientTransactionError label
func TestMongoGateway_MultiShardSessionTxn(t *testing.T) {
	coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("mongo/shard-1/"),
		[]byte("mongo/shard-2/"),
	})

	adapter, err := gateway.NewMongoMultiShardTxnAdapter(coord, map[string]string{
		"orders":  "shard-0",
		"wallets": "shard-1",
		"audit":   "shard-2",
	})
	if err != nil {
		t.Fatalf("NewMongoMultiShardTxnAdapter: %v", err)
	}

	// Compile-time interface assertions for mongo_gateway public contracts.
	var (
		_ mongogateway.ClusterMultiShardTxnProvider   = adapter
		_ mongogateway.ClusterMultiShardQueryProvider = adapter
		_ nativewire.ClusterSubmitter                 = adapter
	)

	srv := mongogateway.NewServer()
	srv.ClusterSubmitter = adapter
	srv.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		_ = srv.Close()
		_ = ln.Close()
	}()
	go func() { _ = srv.Serve(ctx, ln) }()

	cli := dialMongoTest(t, ln.Addr().String())
	defer func() { _ = cli.Close() }()

	sessionA := bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}}}
	sessionB := bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: []byte("fedcba9876543210")}}}

	// 1. Multi-shard commitTransaction across orders (shard-0) + wallets (shard-1) + audit (shard-2).
	resp, err := cli.RunCommand(bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ord-1"}, {Key: "total", Value: int32(50)}}}},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "shop"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo txn insert orders: resp=%v err=%v", resp, err)
	}
	resp, err = cli.RunCommand(bson.D{
		{Key: "insert", Value: "wallets"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "w-1"}, {Key: "bal", Value: int32(50)}}}},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "shop"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo txn insert wallets: resp=%v err=%v", resp, err)
	}
	resp, err = cli.RunCommand(bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo commitTransaction: resp=%v err=%v", resp, err)
	}

	// Verify both shards have committed documents via find (ClusterMultiShardQueryProvider).
	ordersDocs := mongoFindDocs(t, cli, "shop", "orders")
	walletsDocs := mongoFindDocs(t, cli, "shop", "wallets")
	if len(ordersDocs) != 1 || len(walletsDocs) != 1 {
		t.Fatalf("expected 1 order & 1 wallet after multi-shard commit, got orders=%d wallets=%d", len(ordersDocs), len(walletsDocs))
	}

	// 2. abortTransaction leaves 0 committed documents.
	resp, err = cli.RunCommand(bson.D{
		{Key: "insert", Value: "audit"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "aud-aborted"}}}},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "shop"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo txn2 insert audit: resp=%v err=%v", resp, err)
	}
	resp, err = cli.RunCommand(bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo abortTransaction: resp=%v err=%v", resp, err)
	}
	if docs := mongoFindDocs(t, cli, "shop", "audit"); len(docs) != 0 {
		t.Fatalf("expected 0 audit docs after abortTransaction, got %d", len(docs))
	}

	// 3. Concurrent write conflict on w-1 MUST emit TransientTransactionError label!
	// Both sessionA (txn 3) and sessionB (txn 1) read & update w-1 concurrently.
	for _, sc := range []struct {
		sess   bson.D
		txnNum int64
		newBal int32
	}{
		{sessionA, 3, 25},
		{sessionB, 1, 10},
	} {
		r, err := cli.RunCommand(bson.D{
			{Key: "update", Value: "wallets"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "w-1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "bal", Value: sc.newBal}}}}},
			}}},
			{Key: "lsid", Value: sc.sess},
			{Key: "txnNumber", Value: sc.txnNum},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
			{Key: "$db", Value: "shop"},
		})
		if err != nil || !mongoRespOK(r) {
			t.Fatalf("concurrent update setup: resp=%v err=%v", r, err)
		}
	}
	// Commit sessionA first -> succeeds.
	resp, err = cli.RunCommand(bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: sessionA},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	if err != nil || !mongoRespOK(resp) {
		t.Fatalf("sessionA commitTransaction: resp=%v err=%v", resp, err)
	}
	// Commit sessionB second -> MUST fail with TransientTransactionError label!
	conflictResp, err := cli.RunCommand(bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: sessionB},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	})
	if err != nil {
		t.Fatalf("sessionB commitTransaction wire err: %v", err)
	}
	if mongoRespOK(conflictResp) {
		t.Fatalf("expected sessionB commitTransaction conflict, got ok=1: %v", conflictResp)
	}
	if !strings.Contains(conflictResp.String(), "TransientTransactionError") {
		t.Fatalf("expected TransientTransactionError label on conflict, got: %s", conflictResp.String())
	}
}

// TestNativeWire_MultiRangeTxn verifies NativeTxnHandler mounted on a real
// nativewire.Server implementing nativewire.ClusterMultiShardTxnProvider and
// exposing single-range 1-phase fast path + multi-range 1-RTT parallel commit.
func TestNativeWire_MultiRangeTxn(t *testing.T) {
	coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("native/shard-1/"),
		[]byte("native/shard-2/"),
	})

	handler, err := gateway.NewNativeTxnHandler(coord, map[string]string{
		"accounts": "shard-0",
		"ledger":   "shard-1",
		"audit":    "shard-2",
	})
	if err != nil {
		t.Fatalf("NewNativeTxnHandler: %v", err)
	}
	var (
		_ nativewire.ClusterMultiShardTxnProvider = handler
		_ nativewire.ClusterSubmitter             = handler
	)

	srv := nativewire.NewServer(nativewire.ServerOptions{
		ClusterSubmitter: handler,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		_ = srv.Close()
		_ = ln.Close()
	}()
	go func() { _ = srv.Serve(ctx, ln) }()

	cli := dialNativeTest(t, ctx, ln.Addr().String())
	defer func() { _ = cli.Close() }()

	// 1. Multi-range nativewire transaction across accounts (shard-0) + ledger (shard-1).
	txID, err := cli.BeginTxn(ctx, collections.TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txID, "accounts", []byte("a1"), []byte(`{"_id":"a1","bal":100}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txID, "ledger", []byte("l1"), []byte(`{"_id":"l1","delta":100}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}
	if err := cli.CommitTxn(ctx, txID); err != nil {
		t.Fatalf("CommitTxn: %v", err)
	}

	// Verify both documents via read-only txn Get.
	roID, err := cli.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTxn RO: %v", err)
	}
	docA, okA, err := cli.TxnGet(ctx, roID, "accounts", []byte("a1"))
	if err != nil || !okA || !strings.Contains(string(docA), `"bal":100`) {
		t.Fatalf("TxnGet accounts/a1 = (%q,%v,%v)", docA, okA, err)
	}
	docL, okL, err := cli.TxnGet(ctx, roID, "ledger", []byte("l1"))
	if err != nil || !okL || !strings.Contains(string(docL), `"delta":100`) {
		t.Fatalf("TxnGet ledger/l1 = (%q,%v,%v)", docL, okL, err)
	}
	if err := cli.CommitTxn(ctx, roID); err != nil {
		t.Fatalf("CommitTxn RO: %v", err)
	}

	// 2. Single-range batch fast path via ExecuteBatch uses 0 TxnRecord / 1-phase commit!
	beforeFast := coord.Stats().SingleRangeFastPath
	if _, err := handler.ExecuteBatch(ctx, txn.IsolationSerializable, []gateway.NativeTxnOp{
		{Collection: "accounts", Key: []byte("a2"), Value: []byte(`{"_id":"a2","bal":50}`)},
		{Collection: "accounts", Key: []byte("a3"), Value: []byte(`{"_id":"a3","bal":75}`)},
	}); err != nil {
		t.Fatalf("ExecuteBatch single-range: %v", err)
	}
	if afterFast := coord.Stats().SingleRangeFastPath; afterFast != beforeFast+1 {
		t.Fatalf("single-range ExecuteBatch did not hit 1-phase fast path: before=%d after=%d", beforeFast, afterFast)
	}

	// 3. Multi-range batch via ExecuteBatch hits 1-RTT Parallel Commit!
	beforePar := coord.Stats().ParallelCommits
	if _, err := handler.ExecuteBatch(ctx, txn.IsolationSerializable, []gateway.NativeTxnOp{
		{Collection: "accounts", Key: []byte("a4"), Value: []byte(`{"_id":"a4","bal":10}`)},
		{Collection: "audit", Key: []byte("aud4"), Value: []byte(`{"_id":"aud4","ok":true}`)},
	}); err != nil {
		t.Fatalf("ExecuteBatch multi-range: %v", err)
	}
	if afterPar := coord.Stats().ParallelCommits; afterPar != beforePar+1 {
		t.Fatalf("multi-range ExecuteBatch did not hit parallel commit: before=%d after=%d", beforePar, afterPar)
	}

	// 4. TrackReadSet SSI conflict detection over nativewire wire protocol + AbortTxn!
	conflictTx, err := cli.BeginTxn(ctx, collections.TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTxn conflictTx: %v", err)
	}
	if _, ok, err := cli.TxnGet(ctx, conflictTx, "accounts", []byte("a1")); err != nil || !ok {
		t.Fatalf("conflictTx TxnGet accounts/a1: ok=%v err=%v", ok, err)
	}
	// Concurrent writer mutates accounts/a1 before conflictTx commits!
	if _, err := handler.ExecuteBatch(ctx, txn.IsolationSerializable, []gateway.NativeTxnOp{
		{Collection: "accounts", Key: []byte("a1"), Value: []byte(`{"_id":"a1","bal":250}`)},
	}); err != nil {
		t.Fatalf("concurrent ExecuteBatch on a1: %v", err)
	}
	if err := cli.TxnInsert(ctx, conflictTx, "ledger", []byte("l-conflict"), []byte(`{"_id":"l-conflict"}`)); err != nil {
		t.Fatalf("conflictTx TxnInsert ledger: %v", err)
	}
	if err := cli.CommitTxn(ctx, conflictTx); err == nil {
		t.Fatalf("expected TrackReadSet CommitTxn to fail on concurrent read-set modification, got nil")
	}

	abortTx, err := cli.BeginTxn(ctx, collections.TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTxn abortTx: %v", err)
	}
	if err := cli.TxnInsert(ctx, abortTx, "audit", []byte("aud-abort"), []byte(`{"_id":"aud-abort"}`)); err != nil {
		t.Fatalf("abortTx TxnInsert: %v", err)
	}
	if err := cli.AbortTxn(ctx, abortTx); err != nil {
		t.Fatalf("AbortTxn: %v", err)
	}
}

// TestRegression_GatewayAdapters_ActiveOrderEvictionAndFailClosed verifies:
//  1. Completing > 4,096 transactions in MongoMultiShardTxnAdapter and
//     NativeTxnHandler never evicts an open in-flight prepared transaction.
//  2. Calling RecordCoordinatorDecision(DecisionCommit) or CommitShardTransaction
//     on an unknown/unprepared txnID fails closed with collections.ErrTxnConflict.
//  3. SELECT ... FOR UPDATE inside BEGIN READ ONLY returns SQLSTATE 25006.
func TestRegression_GatewayAdapters_ActiveOrderEvictionAndFailClosed(t *testing.T) {
	ctx := context.Background()

	t.Run("MongoAdapter_4100CompletionsAndFailClosed", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{[]byte("mongo/shard-1/")})
		adapter, err := gateway.NewMongoMultiShardTxnAdapter(coord, map[string]string{
			"orders":  "shard-0",
			"wallets": "shard-1",
		})
		if err != nil {
			t.Fatalf("NewMongoMultiShardTxnAdapter: %v", err)
		}

		// Hold one long-lived transaction prepared across >4,096 completed transactions!
		longID := "txn-long-lived"
		if _, err := adapter.PrepareShardTransaction(ctx, longID, "shard-0", 1, []mongogateway.ClusterTxnWrite{
			{Collection: "orders", DocumentID: []byte("long-o"), Document: []byte(`{"v":1}`), Op: mongogateway.ClusterTxnWritePut},
		}); err != nil {
			t.Fatalf("prepare long-lived shard-0: %v", err)
		}

		for i := 0; i < 4105; i++ {
			tid := fmt.Sprintf("txn-short-%d", i)
			if _, err := adapter.PrepareShardTransaction(ctx, tid, "shard-1", 1, []mongogateway.ClusterTxnWrite{
				{Collection: "wallets", DocumentID: []byte("w-loop"), Document: []byte(`{"v":1}`), Op: mongogateway.ClusterTxnWritePut},
			}); err != nil {
				t.Fatalf("short prepare %d: %v", i, err)
			}
			if err := adapter.RecordCoordinatorDecision(ctx, tid, mongogateway.DecisionCommit, []mongogateway.ShardParticipant{{GroupID: "shard-1"}}); err != nil {
				t.Fatalf("short decision %d: %v", i, err)
			}
			if err := adapter.CommitShardTransaction(ctx, tid, "shard-1", 1); err != nil {
				t.Fatalf("short commit %d: %v", i, err)
			}
		}

		// The long-lived transaction MUST NOT have been evicted and must commit cleanly!
		if err := adapter.RecordCoordinatorDecision(ctx, longID, mongogateway.DecisionCommit, []mongogateway.ShardParticipant{{GroupID: "shard-0"}}); err != nil {
			t.Fatalf("long-lived RecordCoordinatorDecision failed (evicted!): %v", err)
		}
		if err := adapter.CommitShardTransaction(ctx, longID, "shard-0", 1); err != nil {
			t.Fatalf("long-lived CommitShardTransaction failed: %v", err)
		}
		doc, ok, err := adapter.GetShardDocument(ctx, "shard-0", "orders", []byte("long-o"))
		if err != nil || !ok || string(doc) != `{"v":1}` {
			t.Fatalf("long-lived committed doc = (%q,%v,%v), want {\"v\":1}", doc, ok, err)
		}

		// Fail-closed check on unknown/unprepared txnID.
		if err := adapter.RecordCoordinatorDecision(ctx, "txn-never-prepared", mongogateway.DecisionCommit, []mongogateway.ShardParticipant{{GroupID: "shard-0"}}); err != collections.ErrTxnConflict {
			t.Fatalf("expected ErrTxnConflict on unprepared RecordCoordinatorDecision, got %v", err)
		}
		if err := adapter.CommitShardTransaction(ctx, "txn-never-prepared", "shard-0", 1); err != collections.ErrTxnConflict {
			t.Fatalf("expected ErrTxnConflict on unprepared CommitShardTransaction, got %v", err)
		}
	})

	t.Run("NativeHandler_4100CompletionsAndFailClosed", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{[]byte("native/shard-1/")})
		handler, err := gateway.NewNativeTxnHandler(coord, map[string]string{
			"accounts": "shard-0",
			"ledger":   "shard-1",
		})
		if err != nil {
			t.Fatalf("NewNativeTxnHandler: %v", err)
		}

		longID := "native-long-lived"
		if _, err := handler.PrepareShardTransaction(ctx, longID, "shard-0", 1, []nativewire.ClusterTxnWrite{
			{Collection: "accounts", DocumentID: []byte("long-a"), Document: []byte(`{"v":2}`), Op: nativewire.ClusterTxnWritePut},
		}); err != nil {
			t.Fatalf("prepare long-lived: %v", err)
		}

		for i := 0; i < 4105; i++ {
			tid := fmt.Sprintf("native-short-%d", i)
			if _, err := handler.PrepareShardTransaction(ctx, tid, "shard-1", 1, []nativewire.ClusterTxnWrite{
				{Collection: "ledger", DocumentID: []byte("l-loop"), Document: []byte(`{"v":2}`), Op: nativewire.ClusterTxnWritePut},
			}); err != nil {
				t.Fatalf("short prepare %d: %v", i, err)
			}
			if err := handler.RecordCoordinatorDecision(ctx, tid, nativewire.DecisionCommit, []nativewire.ShardParticipant{{GroupID: "shard-1"}}); err != nil {
				t.Fatalf("short decision %d: %v", i, err)
			}
			if err := handler.CommitShardTransaction(ctx, tid, "shard-1", 1); err != nil {
				t.Fatalf("short commit %d: %v", i, err)
			}
		}

		if err := handler.RecordCoordinatorDecision(ctx, longID, nativewire.DecisionCommit, []nativewire.ShardParticipant{{GroupID: "shard-0"}}); err != nil {
			t.Fatalf("long-lived RecordCoordinatorDecision failed (evicted!): %v", err)
		}
		if err := handler.CommitShardTransaction(ctx, longID, "shard-0", 1); err != nil {
			t.Fatalf("long-lived CommitShardTransaction failed: %v", err)
		}
		doc, ok, err := handler.GetShardDocument(ctx, "shard-0", "accounts", []byte("long-a"))
		if err != nil || !ok || string(doc) != `{"v":2}` {
			t.Fatalf("long-lived committed doc = (%q,%v,%v), want {\"v\":2}", doc, ok, err)
		}

		if err := handler.RecordCoordinatorDecision(ctx, "native-never-prepared", nativewire.DecisionCommit, []nativewire.ShardParticipant{{GroupID: "shard-0"}}); err != collections.ErrTxnConflict {
			t.Fatalf("expected ErrTxnConflict on unprepared RecordCoordinatorDecision, got %v", err)
		}
		if err := handler.CommitShardTransaction(ctx, "native-never-prepared", "shard-0", 1); err != collections.ErrTxnConflict {
			t.Fatalf("expected ErrTxnConflict on unprepared CommitShardTransaction, got %v", err)
		}
	})

	t.Run("SQL_ReadOnly_ForUpdate_Emits_25006", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, nil)
		pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
		if err != nil {
			t.Fatalf("NewDistributedPGServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() {
			_ = pgSrv.Close()
			_ = ln.Close()
			_ = sqlDB.Close()
		}()
		go func() { _ = pgSrv.Serve(ln) }()

		c := dialPGTest(t, ln.Addr().String())
		defer func() { _ = c.Close() }()
		if res := c.SimpleQuery(`CREATE TABLE items (id TEXT PRIMARY KEY, v INT)`); res.err != nil {
			t.Fatalf("CREATE TABLE: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO items (id, v) VALUES ('i1', 1)`); res.err != nil {
			t.Fatalf("INSERT: %v", res.err)
		}
		if res := c.SimpleQuery(`BEGIN READ ONLY`); res.err != nil {
			t.Fatalf("BEGIN READ ONLY: %v", res.err)
		}
		fuRes := c.SimpleQuery(`SELECT id, v FROM items WHERE id = 'i1' FOR UPDATE`)
		if fuRes.err == nil || !strings.Contains(fuRes.err.Error(), "25006") {
			t.Fatalf("expected SQLSTATE 25006 for SELECT FOR UPDATE in BEGIN READ ONLY, got: %+v", fuRes)
		}
		_ = c.SimpleQuery(`ROLLBACK`)
	})
}

// TestSQL_DMLGuardsParamsAndReadOnlyIsolation covers CodeRabbit findings #7-#12
// plus per-key physical shard routing (#3) and TrackReadSet refresh (#6).
func TestSQL_DMLGuardsParamsAndReadOnlyIsolation(t *testing.T) {
	ctx := context.Background()

	t.Run("SQL_DupPK_UpdatePK_DeleteRows_MalformedUpdate_Params_ReadOnlySSI", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{[]byte("sql/users/u2")})
		pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
		if err != nil {
			t.Fatalf("NewDistributedPGServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() {
			_ = pgSrv.Close()
			_ = ln.Close()
			_ = sqlDB.Close()
		}()
		go func() { _ = pgSrv.Serve(ln) }()

		c := dialPGTest(t, ln.Addr().String())
		defer func() { _ = c.Close() }()

		if res := c.SimpleQuery(`CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE: %v", res.err)
		}

		// 1. Parameter binding as data: values with quotes, commas, and "$1" inside $2!
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO users (id, name) VALUES ($1, $2)`, "u1", "O'Reilly, Jr ($1)"); err != nil {
			t.Fatalf("parameterized INSERT: %v", err)
		}
		var gotName string
		if err := sqlDB.QueryRowContext(ctx, `SELECT name FROM users WHERE id = $1`, "u1").Scan(&gotName); err != nil {
			t.Fatalf("parameterized SELECT: %v", err)
		}
		if gotName != "O'Reilly, Jr ($1)" {
			t.Fatalf("parameterized value corrupted: got %q, want %q", gotName, "O'Reilly, Jr ($1)")
		}

		// 2. Duplicate PK on INSERT must fail with SQLSTATE 23505 (not silently overwrite!).
		dupRes := c.SimpleQuery(`INSERT INTO users (id, name) VALUES ('u1', 'overwrite')`)
		if dupRes.err == nil || !strings.Contains(dupRes.err.Error(), "23505") {
			t.Fatalf("expected SQLSTATE 23505 on duplicate PK INSERT, got: %+v", dupRes)
		}

		// 3. UPDATE changing PK moves row atomically across shards and deletes old key.
		if _, err := sqlDB.ExecContext(ctx, `UPDATE users SET id = $1, name = $2 WHERE id = $3`, "u2", "Moved, User", "u1"); err != nil {
			t.Fatalf("UPDATE PK move: %v", err)
		}
		if res := c.SimpleQuery(`SELECT id, name FROM users WHERE id = 'u1'`); res.err != nil || len(res.rows) != 0 {
			t.Fatalf("old PK u1 should be deleted after PK UPDATE, got: %+v", res)
		}
		if res := c.SimpleQuery(`SELECT id, name FROM users WHERE id = 'u2'`); res.err != nil || len(res.rows) != 1 || res.rows[0][1] != "Moved, User" {
			t.Fatalf("new PK u2 missing after PK UPDATE, got: %+v", res)
		}

		// 4. DELETE missing row returns 0 rows affected; DELETE existing row returns 1.
		delMiss, err := sqlDB.ExecContext(ctx, `DELETE FROM users WHERE id = $1`, "does-not-exist")
		if err != nil {
			t.Fatalf("DELETE missing: %v", err)
		}
		if n, _ := delMiss.RowsAffected(); n != 0 {
			t.Fatalf("DELETE missing RowsAffected = %d, want 0", n)
		}
		delHit, err := sqlDB.ExecContext(ctx, `DELETE FROM users WHERE id = $1`, "u2")
		if err != nil {
			t.Fatalf("DELETE existing: %v", err)
		}
		if n, _ := delHit.RowsAffected(); n != 1 {
			t.Fatalf("DELETE existing RowsAffected = %d, want 1", n)
		}

		// 5. Malformed `UPDATE SET x = 1` must return SQLSTATE 42601 (never panic!).
		badUpd := c.SimpleQuery(`UPDATE SET name = 'x'`)
		if badUpd.err == nil || !strings.Contains(badUpd.err.Error(), "42601") {
			t.Fatalf("expected SQLSTATE 42601 for malformed UPDATE SET, got: %+v", badUpd)
		}

		// 6. BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY preserves SERIALIZABLE (not downgraded to SI).
		roTx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelSerializable, ReadOnly: true})
		if err != nil {
			t.Fatalf("BeginTx SERIALIZABLE READ ONLY: %v", err)
		}
		_, roErr := roTx.ExecContext(ctx, `INSERT INTO users (id, name) VALUES ('ro', 'fail')`)
		var stateErr *tdbsql.SQLStateError
		if !errors.As(roErr, &stateErr) || stateErr.Code != "25006" {
			t.Fatalf("expected SQLStateError(25006) on INSERT in SERIALIZABLE READ ONLY tx, got: %v", roErr)
		}
		_ = roTx.Rollback()

		// Also verify over real pgwire TCP that BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY emits 25006.
		if res := c.SimpleQuery(`BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY`); res.err != nil {
			t.Fatalf("pgwire BEGIN SERIALIZABLE READ ONLY: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO users (id, name) VALUES ('ro2', 'fail')`); res.err == nil || !strings.Contains(res.err.Error(), "25006") {
			t.Fatalf("pgwire expected 25006 in SERIALIZABLE READ ONLY tx, got: %+v", res)
		}
		_ = c.SimpleQuery(`ROLLBACK`)
	})

	t.Run("PerKeyPhysicalShardRouting_and_VerifyReadSSIRefresh", func(t *testing.T) {
		// Physical range split right in the middle of logical group "shard-0"'s collection!
		coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
			[]byte("mongo/shard-0/orders/m"),
			[]byte("native/shard-0/accounts/m"),
		})

		mongoAdapter, err := gateway.NewMongoMultiShardTxnAdapter(coord, map[string]string{"orders": "shard-0"})
		if err != nil {
			t.Fatalf("NewMongoMultiShardTxnAdapter: %v", err)
		}
		if _, err := mongoAdapter.PrepareShardTransaction(ctx, "m-split", "shard-0", 1, []mongogateway.ClusterTxnWrite{
			{Collection: "orders", DocumentID: []byte("a-1"), Document: []byte(`{"v":1}`), Op: mongogateway.ClusterTxnWritePut},
			{Collection: "orders", DocumentID: []byte("z-9"), Document: []byte(`{"v":9}`), Op: mongogateway.ClusterTxnWritePut},
		}); err != nil {
			t.Fatalf("mongo multi-physical-shard prepare: %v", err)
		}
		if err := mongoAdapter.RecordCoordinatorDecision(ctx, "m-split", mongogateway.DecisionCommit, []mongogateway.ShardParticipant{{GroupID: "shard-0"}}); err != nil {
			t.Fatalf("mongo decision: %v", err)
		}
		if err := mongoAdapter.CommitShardTransaction(ctx, "m-split", "shard-0", 1); err != nil {
			t.Fatalf("mongo commit: %v", err)
		}
		for id, want := range map[string]string{"a-1": `{"v":1}`, "z-9": `{"v":9}`} {
			doc, ok, gerr := mongoAdapter.GetShardDocument(ctx, "shard-0", "orders", []byte(id))
			if gerr != nil || !ok || string(doc) != want {
				t.Fatalf("mongo GetShardDocument(%s) = (%q,%v,%v), want %q", id, doc, ok, gerr, want)
			}
		}

		// Native handler: VerifyRead on a-1, concurrent write to a-1 BEFORE DecisionCommit -> DecisionCommit aborts with ErrTxnConflict!
		nativeHandler, err := gateway.NewNativeTxnHandler(coord, map[string]string{"accounts": "shard-0"})
		if err != nil {
			t.Fatalf("NewNativeTxnHandler: %v", err)
		}
		if _, err := nativeHandler.ExecuteBatch(ctx, txn.IsolationSerializable, []gateway.NativeTxnOp{
			{Collection: "accounts", Key: []byte("a-1"), Value: []byte(`{"bal":100}`)},
		}); err != nil {
			t.Fatalf("seed a-1: %v", err)
		}
		if _, err := nativeHandler.PrepareShardTransaction(ctx, "n-verify-skew", "shard-0", 1, []nativewire.ClusterTxnWrite{
			{Collection: "accounts", DocumentID: []byte("a-1"), Op: nativewire.ClusterTxnWriteVerifyRead, HasExpectedPrev: true, ExpectedPrevFound: true, ExpectedPrevDocument: []byte(`{"bal":100}`)},
			{Collection: "accounts", DocumentID: []byte("z-9"), Document: []byte(`{"bal":50}`), Op: nativewire.ClusterTxnWritePut},
		}); err != nil {
			t.Fatalf("native prepare with VerifyRead: %v", err)
		}
		// Concurrent commit mutates verified key a-1 AFTER PrepareShardTransaction and BEFORE RecordCoordinatorDecision!
		if _, err := nativeHandler.ExecuteBatch(ctx, txn.IsolationSerializable, []gateway.NativeTxnOp{
			{Collection: "accounts", Key: []byte("a-1"), Value: []byte(`{"bal":0}`)},
		}); err != nil {
			t.Fatalf("concurrent write to a-1: %v", err)
		}
		if err := nativeHandler.RecordCoordinatorDecision(ctx, "n-verify-skew", nativewire.DecisionCommit, []nativewire.ShardParticipant{{GroupID: "shard-0"}}); err == nil {
			t.Fatalf("expected RecordCoordinatorDecision(DecisionCommit) to fail closed when VerifyRead key changed concurrently")
		}
		// Follow-up DecisionAbort MUST succeed cleanly (rejected DecisionCommit must NOT poison st.decided!).
		if err := nativeHandler.RecordCoordinatorDecision(ctx, "n-verify-skew", nativewire.DecisionAbort, []nativewire.ShardParticipant{{GroupID: "shard-0"}}); err != nil {
			t.Fatalf("follow-up RecordCoordinatorDecision(DecisionAbort) after rejected DecisionCommit failed: %v", err)
		}
		if err := nativeHandler.AbortShardTransaction(ctx, "n-verify-skew", "shard-0"); err != nil {
			t.Fatalf("AbortShardTransaction after DecisionAbort: %v", err)
		}
	})

	t.Run("SQL_OrderByUnknownColumn_and_UnicodeQuotedIdentifiers", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, nil)
		pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
		if err != nil {
			t.Fatalf("NewDistributedPGServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() {
			_ = pgSrv.Close()
			_ = ln.Close()
			_ = sqlDB.Close()
		}()
		go func() { _ = pgSrv.Serve(ln) }()

		c := dialPGTest(t, ln.Addr().String())
		defer func() { _ = c.Close() }()

		if res := c.SimpleQuery(`CREATE TABLE ob_items (id TEXT PRIMARY KEY, name TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE ob_items: %v", res.err)
		}
		// Empty table must reject unknown ORDER BY column with SQLSTATE 42703.
		emptyRes := c.SimpleQuery(`SELECT id FROM ob_items ORDER BY misspelled_col`)
		if emptyRes.err == nil || !strings.Contains(emptyRes.err.Error(), "42703") {
			t.Fatalf("expected 42703 on empty table ORDER BY unknown col, got: %+v", emptyRes)
		}
		// Single-row table must also reject unknown ORDER BY column with SQLSTATE 42703.
		if res := c.SimpleQuery(`INSERT INTO ob_items (id, name) VALUES ('1', 'alpha')`); res.err != nil {
			t.Fatalf("INSERT ob_items: %v", res.err)
		}
		oneRes := c.SimpleQuery(`SELECT id FROM ob_items ORDER BY misspelled_col`)
		if oneRes.err == nil || !strings.Contains(oneRes.err.Error(), "42703") {
			t.Fatalf("expected 42703 on single-row table ORDER BY unknown col, got: %+v", oneRes)
		}

		// Quoted identifiers containing length-changing Unicode chars ("tı", "straße").
		for _, tbl := range []string{"tı", "straße"} {
			createSQL := fmt.Sprintf(`CREATE TABLE "%s" (id TEXT PRIMARY KEY, v INT)`, tbl)
			if res := c.SimpleQuery(createSQL); res.err != nil {
				t.Fatalf("CREATE TABLE %q: %v", tbl, res.err)
			}
			for _, row := range []string{`('2', 20)`, `('1', 10)`} {
				insSQL := fmt.Sprintf(`INSERT INTO "%s" (id, v) VALUES %s`, tbl, row)
				if res := c.SimpleQuery(insSQL); res.err != nil {
					t.Fatalf("INSERT %q %s: %v", tbl, row, res.err)
				}
			}
			selRes := c.SimpleQuery(fmt.Sprintf(`SELECT id FROM "%s" ORDER BY id`, tbl))
			if selRes.err != nil || len(selRes.rows) != 2 || selRes.rows[0][0] != "1" || selRes.rows[1][0] != "2" {
				t.Fatalf("SELECT ORDER BY on %q = (%+v), want rows [1, 2]", tbl, selRes)
			}
			fuRes := c.SimpleQuery(fmt.Sprintf(`SELECT id FROM "%s" WHERE id = '1' FOR UPDATE`, tbl))
			if fuRes.err != nil || len(fuRes.rows) != 1 || fuRes.rows[0][0] != "1" {
				t.Fatalf("SELECT FOR UPDATE on %q = (%+v), want row [1]", tbl, fuRes)
			}
		}
	})

	t.Run("PartialStaticRoutes_PreserveLegacyGroupQualifiedKeys", func(t *testing.T) {
		// Seed legacy group-qualified documents directly under the fallback shard ID "shard-0".
		coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
			[]byte("mongo/shard-1/"),
			[]byte("native/shard-1/"),
		})
		if err := coord.RunInTxn(ctx, txn.IsolationSerializable, func(tctx context.Context, tx *txn.CoordinatorTx) error {
			if err := tx.Put([]byte("mongo/shard-0/unlisted/m1"), []byte(`{"legacy":"mongo"}`)); err != nil {
				return err
			}
			return tx.Put([]byte("native/shard-0/unlisted/n1"), []byte(`{"legacy":"native"}`))
		}); err != nil {
			t.Fatalf("seed legacy docs: %v", err)
		}

		// Configure partial static route maps referencing ONLY "shard-1" (not "shard-0").
		mongoAdapter, err := gateway.NewMongoMultiShardTxnAdapter(coord, map[string]string{
			"other": "shard-1",
		})
		if err != nil {
			t.Fatalf("NewMongoMultiShardTxnAdapter: %v", err)
		}
		mDoc, mOk, err := mongoAdapter.GetShardDocument(ctx, "shard-0", "unlisted", []byte("m1"))
		if err != nil || !mOk || string(mDoc) != `{"legacy":"mongo"}` {
			t.Fatalf("mongo partial static route GetShardDocument = (%q, %v, %v), want legacy doc", mDoc, mOk, err)
		}
		mScan, _, err := mongoAdapter.ScanShardDocuments(ctx, "shard-0", "unlisted", 10)
		if err != nil || len(mScan) != 1 || string(mScan[0]) != `{"legacy":"mongo"}` {
			t.Fatalf("mongo partial static route ScanShardDocuments = (%q, %v), want 1 legacy doc", mScan, err)
		}

		nativeHandler, err := gateway.NewNativeTxnHandler(coord, map[string]string{
			"other": "shard-1",
		})
		if err != nil {
			t.Fatalf("NewNativeTxnHandler: %v", err)
		}
		nDoc, nOk, err := nativeHandler.GetShardDocument(ctx, "shard-0", "unlisted", []byte("n1"))
		if err != nil || !nOk || string(nDoc) != `{"legacy":"native"}` {
			t.Fatalf("native partial static route GetShardDocument = (%q, %v, %v), want legacy doc", nDoc, nOk, err)
		}
	})

	t.Run("UnsupportedWherePredicates_FailClosed_0A000", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, nil)
		pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
		if err != nil {
			t.Fatalf("NewDistributedPGServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() {
			_ = pgSrv.Close()
			_ = ln.Close()
			_ = sqlDB.Close()
		}()
		go func() { _ = pgSrv.Serve(ln) }()

		c := dialPGTest(t, ln.Addr().String())
		defer func() { _ = c.Close() }()

		if res := c.SimpleQuery(`CREATE TABLE pred_items (id INT PRIMARY KEY, name TEXT, "my col" TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE pred_items: %v", res.err)
		}
		for _, ins := range []string{
			`INSERT INTO pred_items (id, name, "my col") VALUES (1, 'x > y', 'v1')`,
			`INSERT INTO pred_items (id, name, "my col") VALUES (2, 'x AND y', 'v2')`,
			`INSERT INTO pred_items (id, name, "my col") VALUES (3, 'a=b', 'v3')`,
		} {
			if res := c.SimpleQuery(ins); res.err != nil {
				t.Fatalf("%s: %v", ins, res.err)
			}
		}

		badPredicates := []string{
			`id > 10`,
			`id >= 10`,
			`id <= 10`,
			`id != 10`,
			`id <> 10`,
			`id == 10`,
			`id IS NULL`,
			`id IS NOT NULL`,
			`id = 1 AND name = 'a'`,
			`id = 1 OR id = 2`,
			`id + 1 = 2`,
			`id IS NOT NULL = true`,
		}
		for _, pred := range badPredicates {
			for _, q := range []string{
				fmt.Sprintf(`SELECT id FROM pred_items WHERE %s`, pred),
				fmt.Sprintf(`UPDATE pred_items SET name = 'bad' WHERE %s`, pred),
				fmt.Sprintf(`DELETE FROM pred_items WHERE %s`, pred),
			} {
				res := c.SimpleQuery(q)
				if res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
					t.Fatalf("expected SQLSTATE 0A000 for %q, got: %+v", q, res)
				}
			}
		}

		// Verify direct database/sql QueryContext also fails closed with 0A000
		// rather than returning all rows unfiltered.
		_, qerr := sqlDB.QueryContext(ctx, `SELECT id FROM pred_items WHERE id > 10`)
		var stateErr *tdbsql.SQLStateError
		if !errors.As(qerr, &stateErr) || stateErr.Code != "0A000" {
			t.Fatalf("sqlDB.QueryContext(WHERE id > 10) err = %v, want SQLStateError(0A000)", qerr)
		}

		// Quoted operator/keyword literals, SET col = NULL, and quoted column names must still pass.
		for _, tc := range []struct {
			q      string
			wantID string
		}{
			{`SELECT id FROM pred_items WHERE name = 'x > y'`, "1"},
			{`SELECT id FROM pred_items WHERE name = 'x AND y'`, "2"},
			{`SELECT id FROM pred_items WHERE name = 'a=b'`, "3"},
		} {
			res := c.SimpleQuery(tc.q)
			if res.err != nil || len(res.rows) != 1 || res.rows[0][0] != tc.wantID {
				t.Fatalf("%q = (%+v), want single row id=%s", tc.q, res, tc.wantID)
			}
		}
		if res := c.SimpleQuery(`UPDATE pred_items SET name = NULL, "my col" = 'foo = bar' WHERE id = 1`); res.err != nil {
			t.Fatalf("UPDATE SET NULL / quoted '=': %v", res.err)
		}
		if res := c.SimpleQuery(`SELECT id FROM pred_items WHERE "my col" = 'foo = bar'`); res.err != nil || len(res.rows) != 1 || res.rows[0][0] != "1" {
			t.Fatalf("SELECT quoted column name: %+v", res)
		}
		rows, err := sqlDB.QueryContext(ctx, `SELECT id FROM pred_items WHERE "my col" = $1`, "foo = bar")
		if err != nil {
			t.Fatalf("sqlDB.QueryContext quoted col param: %v", err)
		}
		defer func() { _ = rows.Close() }()
		if !rows.Next() {
			t.Fatalf("expected 1 row for parameterized quoted column equality")
		}
		var gotID string
		if err := rows.Scan(&gotID); err != nil || gotID != "1" {
			t.Fatalf("Scan = (%q, %v), want (1, nil)", gotID, err)
		}
		if rows.Next() {
			t.Fatalf("expected exactly 1 row")
		}
	})

	t.Run("NotNullConstraints_Enforced_23502", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, nil)
		pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
		if err != nil {
			t.Fatalf("NewDistributedPGServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() {
			_ = pgSrv.Close()
			_ = ln.Close()
			_ = sqlDB.Close()
		}()
		go func() { _ = pgSrv.Serve(ln) }()

		c := dialPGTest(t, ln.Addr().String())
		defer func() { _ = c.Close() }()

		if res := c.SimpleQuery(`CREATE TABLE nn_items (id TEXT PRIMARY KEY, val TEXT NOT NULL, note TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE nn_items: %v", res.err)
		}
		// INSERT with explicit NULL into NOT NULL column -> 23502.
		if res := c.SimpleQuery(`INSERT INTO nn_items (id, val, note) VALUES ('a', NULL, 'ok')`); res.err == nil || !strings.Contains(res.err.Error(), "23502") {
			t.Fatalf("expected 23502 for INSERT explicit NULL, got: %+v", res)
		}
		// INSERT omitting NOT NULL column -> 23502.
		if res := c.SimpleQuery(`INSERT INTO nn_items (id, note) VALUES ('b', 'ok')`); res.err == nil || !strings.Contains(res.err.Error(), "23502") {
			t.Fatalf("expected 23502 for INSERT omitted NOT NULL col, got: %+v", res)
		}
		// Valid non-null NOT NULL column with NULL nullable column succeeds.
		if res := c.SimpleQuery(`INSERT INTO nn_items (id, val, note) VALUES ('c', 'hello', NULL)`); res.err != nil {
			t.Fatalf("valid INSERT with nullable note=NULL failed: %v", res.err)
		}
		// Empty string is NOT NULL in SQL and must succeed.
		if res := c.SimpleQuery(`INSERT INTO nn_items (id, val, note) VALUES ('d', '', NULL)`); res.err != nil {
			t.Fatalf("valid INSERT with empty string val='' failed: %v", res.err)
		}
		// UPDATE setting NOT NULL column to NULL -> 23502.
		if res := c.SimpleQuery(`UPDATE nn_items SET val = NULL WHERE id = 'c'`); res.err == nil || !strings.Contains(res.err.Error(), "23502") {
			t.Fatalf("expected 23502 for UPDATE SET val=NULL, got: %+v", res)
		}
		// UPDATE setting nullable column to NULL and NOT NULL column to non-null succeeds.
		if res := c.SimpleQuery(`UPDATE nn_items SET val = 'world', note = NULL WHERE id = 'c'`); res.err != nil {
			t.Fatalf("valid UPDATE failed: %v", res.err)
		}
		// Confirm row c was preserved with val='world'.
		sel := c.SimpleQuery(`SELECT id, val FROM nn_items WHERE id = 'c'`)
		if sel.err != nil || len(sel.rows) != 1 || sel.rows[0][1] != "world" {
			t.Fatalf("SELECT id='c' = %+v, want val='world'", sel)
		}
	})

	t.Run("CreateTableUniqueConstraints_and_TypedPKNormalization", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, nil)
		pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
		if err != nil {
			t.Fatalf("NewDistributedPGServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() {
			_ = pgSrv.Close()
			_ = ln.Close()
			_ = sqlDB.Close()
		}()
		go func() { _ = pgSrv.Serve(ln) }()

		c := dialPGTest(t, ln.Addr().String())
		defer func() { _ = c.Close() }()

		// 1. Inline column UNIQUE + table-level composite UNIQUE + duplicate NULLs allowed.
		if res := c.SimpleQuery(`CREATE TABLE uq_users (id TEXT PRIMARY KEY, email TEXT UNIQUE, a TEXT, b TEXT, CONSTRAINT uq_ab UNIQUE (a, b))`); res.err != nil {
			t.Fatalf("CREATE TABLE uq_users: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO uq_users (id, email, a, b) VALUES ('1', 'x@example.com', 'k1', 'v1')`); res.err != nil {
			t.Fatalf("INSERT row 1: %v", res.err)
		}
		// Duplicate inline UNIQUE email -> 23505.
		if res := c.SimpleQuery(`INSERT INTO uq_users (id, email, a, b) VALUES ('2', 'x@example.com', 'k2', 'v2')`); res.err == nil || !strings.Contains(res.err.Error(), "23505") {
			t.Fatalf("expected 23505 on duplicate inline UNIQUE email, got: %+v", res)
		}
		// Duplicate table-level UNIQUE (a, b) -> 23505.
		if res := c.SimpleQuery(`INSERT INTO uq_users (id, email, a, b) VALUES ('3', 'y@example.com', 'k1', 'v1')`); res.err == nil || !strings.Contains(res.err.Error(), "23505") {
			t.Fatalf("expected 23505 on duplicate table-level UNIQUE (a, b), got: %+v", res)
		}
		// Multiple NULLs are allowed in UNIQUE columns per SQL standard.
		if res := c.SimpleQuery(`INSERT INTO uq_users (id, email, a, b) VALUES ('4', NULL, 'k4', NULL)`); res.err != nil {
			t.Fatalf("INSERT NULL unique row 4: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO uq_users (id, email, a, b) VALUES ('5', NULL, 'k4', NULL)`); res.err != nil {
			t.Fatalf("INSERT duplicate NULL unique row 5: %v", res.err)
		}
		// UPDATE colliding on inline UNIQUE email -> 23505.
		if res := c.SimpleQuery(`UPDATE uq_users SET email = 'x@example.com' WHERE id = '4'`); res.err == nil || !strings.Contains(res.err.Error(), "23505") {
			t.Fatalf("expected 23505 on UPDATE duplicate UNIQUE email, got: %+v", res)
		}

		// 2. Typed INT primary key normalization (1 == 01, invalid 'abc' -> 22P02).
		if res := c.SimpleQuery(`CREATE TABLE int_pk (id INT PRIMARY KEY, name TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE int_pk: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO int_pk (id, name) VALUES (1, 'one')`); res.err != nil {
			t.Fatalf("INSERT id=1: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO int_pk (id, name) VALUES (01, 'dup-one')`); res.err == nil || !strings.Contains(res.err.Error(), "23505") {
			t.Fatalf("expected 23505 for INSERT id=01 after id=1, got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO int_pk (id, name) VALUES ('abc', 'bad')`); res.err == nil || !strings.Contains(res.err.Error(), "22P02") {
			t.Fatalf("expected 22P02 for INSERT id='abc', got: %+v", res)
		}
		sel := c.SimpleQuery(`SELECT id, name FROM int_pk WHERE id = 01`)
		if sel.err != nil || len(sel.rows) != 1 || sel.rows[0][0] != "1" || sel.rows[0][1] != "one" {
			t.Fatalf("SELECT WHERE id = 01 = %+v, want [(1, one)]", sel)
		}
		if res := c.SimpleQuery(`UPDATE int_pk SET name = 'updated' WHERE id = 01`); res.err != nil {
			t.Fatalf("UPDATE WHERE id = 01: %v", res.err)
		}
		selUpd := c.SimpleQuery(`SELECT name FROM int_pk WHERE id = 1`)
		if selUpd.err != nil || len(selUpd.rows) != 1 || selUpd.rows[0][0] != "updated" {
			t.Fatalf("SELECT after UPDATE WHERE id = 01 = %+v, want [('updated')]", selUpd)
		}
		if res := c.SimpleQuery(`DELETE FROM int_pk WHERE id = 01`); res.err != nil {
			t.Fatalf("DELETE WHERE id = 01: %v", res.err)
		}
		selDel := c.SimpleQuery(`SELECT id FROM int_pk WHERE id = 1`)
		if selDel.err != nil || len(selDel.rows) != 0 {
			t.Fatalf("SELECT after DELETE WHERE id = 01 = %+v, want 0 rows", selDel)
		}
	})

	t.Run("CheckConstraints_NumericPKPreserved_WhereRHS_NumericInfinities", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, nil)
		pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
		if err != nil {
			t.Fatalf("NewDistributedPGServer: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() {
			_ = pgSrv.Close()
			_ = ln.Close()
			_ = sqlDB.Close()
		}()
		go func() { _ = pgSrv.Serve(ln) }()

		c := dialPGTest(t, ln.Addr().String())
		defer func() { _ = c.Close() }()

		// 1. CHECK constraints: enforce simple comparisons (23514), allow NULL, reject complex (0A000).
		if res := c.SimpleQuery(`CREATE TABLE chk_items (id TEXT PRIMARY KEY, qty INT CHECK (qty > 0))`); res.err != nil {
			t.Fatalf("CREATE TABLE chk_items: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO chk_items (id, qty) VALUES ('a', -1)`); res.err == nil || !strings.Contains(res.err.Error(), "23514") {
			t.Fatalf("expected 23514 for qty=-1, got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO chk_items (id, qty) VALUES ('a', 0)`); res.err == nil || !strings.Contains(res.err.Error(), "23514") {
			t.Fatalf("expected 23514 for qty=0, got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO chk_items (id, qty) VALUES ('a', 5)`); res.err != nil {
			t.Fatalf("INSERT qty=5: %v", res.err)
		}
		if res := c.SimpleQuery(`UPDATE chk_items SET qty = -2 WHERE id = 'a'`); res.err == nil || !strings.Contains(res.err.Error(), "23514") {
			t.Fatalf("expected 23514 for UPDATE qty=-2, got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO chk_items (id, qty) VALUES ('b', NULL)`); res.err != nil {
			t.Fatalf("INSERT qty=NULL (nullable CHECK passes): %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE TABLE chk_complex (id TEXT PRIMARY KEY CHECK (length(id) > 1))`); res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
			t.Fatalf("expected 0A000 for complex CHECK(length(id) > 1), got: %+v", res)
		}

		// 2. NUMERIC PK preserves decimal text ("0.5", not "1/2") while keying canonically (0.5 == 0.50).
		if res := c.SimpleQuery(`CREATE TABLE num_pk (id NUMERIC PRIMARY KEY, label TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE num_pk: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO num_pk (id, label) VALUES (0.5, 'half')`); res.err != nil {
			t.Fatalf("INSERT 0.5: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO num_pk (id, label) VALUES (0.50, 'dup-half')`); res.err == nil || !strings.Contains(res.err.Error(), "23505") {
			t.Fatalf("expected 23505 for INSERT 0.50 after 0.5, got: %+v", res)
		}
		selNum := c.SimpleQuery(`SELECT id FROM num_pk WHERE id = 0.50`)
		if selNum.err != nil || len(selNum.rows) != 1 || selNum.rows[0][0] != "0.5" {
			t.Fatalf("SELECT id WHERE id = 0.50 = %+v, want [('0.5')]", selNum)
		}

		// 3. Unsupported WHERE RHS expressions fail closed with 0A000.
		for _, badQ := range []string{
			`SELECT id FROM chk_items WHERE id = lower('ABC')`,
			`SELECT id FROM chk_items WHERE qty = 1 + 1`,
			`SELECT id FROM chk_items WHERE id = other_col`,
		} {
			if res := c.SimpleQuery(badQ); res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
				t.Fatalf("expected 0A000 for %q, got: %+v", badQ, res)
			}
		}
		for _, okQ := range []string{
			`SELECT id FROM chk_items WHERE id = 'a'`,
			`SELECT id FROM chk_items WHERE qty = 5`,
			`SELECT id FROM chk_items WHERE qty = -1.5`,
			`SELECT id FROM chk_items WHERE id = NULL`,
		} {
			if res := c.SimpleQuery(okQ); res.err != nil {
				t.Fatalf("expected literal WHERE query %q to succeed, got: %+v", okQ, res)
			}
		}
		if res := c.SimpleQuery(`SELECT id FROM chk_items WHERE id = 'a'`); res.err != nil || len(res.rows) != 1 {
			t.Fatalf("expected 1 row for id='a': %+v", res)
		}
		if _, err := sqlDB.QueryContext(ctx, `SELECT id FROM chk_items WHERE id = $1`, "a"); err != nil {
			t.Fatalf("expected param $1 WHERE query to succeed, got: %v", err)
		}

		// 4. NUMERIC infinities sort: -Infinity < finite < +Infinity < NaN.
		if res := c.SimpleQuery(`CREATE TABLE num_sort (id TEXT PRIMARY KEY, v NUMERIC)`); res.err != nil {
			t.Fatalf("CREATE TABLE num_sort: %v", res.err)
		}
		for _, ins := range []string{
			`INSERT INTO num_sort (id, v) VALUES ('nan', 'NaN')`,
			`INSERT INTO num_sort (id, v) VALUES ('pinf', '+Infinity')`,
			`INSERT INTO num_sort (id, v) VALUES ('fin', '1.5')`,
			`INSERT INTO num_sort (id, v) VALUES ('ninf', '-Infinity')`,
		} {
			if res := c.SimpleQuery(ins); res.err != nil {
				t.Fatalf("%s: %v", ins, res.err)
			}
		}
		asc := c.SimpleQuery(`SELECT id FROM num_sort ORDER BY v ASC`)
		wantAsc := []string{"ninf", "fin", "pinf", "nan"}
		if asc.err != nil || len(asc.rows) != len(wantAsc) {
			t.Fatalf("ORDER BY v ASC = %+v, want %v", asc, wantAsc)
		}
		for i, w := range wantAsc {
			if asc.rows[i][0] != w {
				t.Fatalf("ORDER BY v ASC row[%d] = %q, want %q (all=%+v)", i, asc.rows[i][0], w, asc.rows)
			}
		}
		desc := c.SimpleQuery(`SELECT id FROM num_sort ORDER BY v DESC`)
		wantDesc := []string{"nan", "pinf", "fin", "ninf"}
		if desc.err != nil || len(desc.rows) != len(wantDesc) {
			t.Fatalf("ORDER BY v DESC = %+v, want %v", desc, wantDesc)
		}
		for i, w := range wantDesc {
			if desc.rows[i][0] != w {
				t.Fatalf("ORDER BY v DESC row[%d] = %q, want %q (all=%+v)", i, desc.rows[i][0], w, desc.rows)
			}
		}

		// 5. TEXT PK preserves leading/trailing whitespace (' a ' != 'a').
		if res := c.SimpleQuery(`CREATE TABLE ws_pk (id TEXT PRIMARY KEY, label TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE ws_pk: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO ws_pk (id, label) VALUES (' a ', 'spaced')`); res.err != nil {
			t.Fatalf("INSERT ' a ': %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO ws_pk (id, label) VALUES ('a', 'plain')`); res.err != nil {
			t.Fatalf("INSERT 'a': %v", res.err)
		}
		selSpaced := c.SimpleQuery(`SELECT id, label FROM ws_pk WHERE id = ' a '`)
		if selSpaced.err != nil || len(selSpaced.rows) != 1 || selSpaced.rows[0][0] != " a " || selSpaced.rows[0][1] != "spaced" {
			t.Fatalf("SELECT ' a ' = %+v, want [(' a ', 'spaced')]", selSpaced)
		}
		if res := c.SimpleQuery(`UPDATE ws_pk SET label = 'spaced-upd' WHERE id = ' a '`); res.err != nil {
			t.Fatalf("UPDATE ' a ': %v", res.err)
		}
		selPlain := c.SimpleQuery(`SELECT label FROM ws_pk WHERE id = 'a'`)
		if selPlain.err != nil || len(selPlain.rows) != 1 || selPlain.rows[0][0] != "plain" {
			t.Fatalf("SELECT 'a' after UPDATE ' a ' = %+v, want [('plain')]", selPlain)
		}
		if res := c.SimpleQuery(`DELETE FROM ws_pk WHERE id = ' a '`); res.err != nil {
			t.Fatalf("DELETE ' a ': %v", res.err)
		}
		selSpacedAfter := c.SimpleQuery(`SELECT id FROM ws_pk WHERE id = ' a '`)
		if selSpacedAfter.err != nil || len(selSpacedAfter.rows) != 0 {
			t.Fatalf("SELECT ' a ' after DELETE = %+v, want 0 rows", selSpacedAfter)
		}
		selPlainAfter := c.SimpleQuery(`SELECT id FROM ws_pk WHERE id = 'a'`)
		if selPlainAfter.err != nil || len(selPlainAfter.rows) != 1 || selPlainAfter.rows[0][0] != "a" {
			t.Fatalf("SELECT 'a' after DELETE ' a ' = %+v, want [('a')]", selPlainAfter)
		}

		// 6. Multiple inline CHECK constraints on a single column are all enforced.
		if res := c.SimpleQuery(`CREATE TABLE multi_chk (id TEXT PRIMARY KEY, qty INT CHECK (qty > 0) CHECK (qty < 10))`); res.err != nil {
			t.Fatalf("CREATE TABLE multi_chk: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO multi_chk (id, qty) VALUES ('lo', -1)`); res.err == nil || !strings.Contains(res.err.Error(), "23514") {
			t.Fatalf("expected 23514 for qty=-1, got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO multi_chk (id, qty) VALUES ('hi', 20)`); res.err == nil || !strings.Contains(res.err.Error(), "23514") {
			t.Fatalf("expected 23514 for qty=20, got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO multi_chk (id, qty) VALUES ('ok', 5)`); res.err != nil {
			t.Fatalf("expected qty=5 to succeed: %v", res.err)
		}

		// 7. Non-PK column type validation returns 22P02 before CHECK/UNIQUE/write.
		if res := c.SimpleQuery(`INSERT INTO multi_chk (id, qty) VALUES ('bad-type', 'oops')`); res.err == nil || !strings.Contains(res.err.Error(), "22P02") {
			t.Fatalf("expected 22P02 for INSERT non-PK INT='oops', got: %+v", res)
		}
		if res := c.SimpleQuery(`UPDATE multi_chk SET qty = 'oops' WHERE id = 'ok'`); res.err == nil || !strings.Contains(res.err.Error(), "22P02") {
			t.Fatalf("expected 22P02 for UPDATE non-PK INT='oops', got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO multi_chk (id, qty) VALUES ('null-qty', NULL)`); res.err != nil {
			t.Fatalf("expected nullable INT NULL to succeed: %v", res.err)
		}

		// 8. FOREIGN KEY enforcement (23503 on missing parent, child update, parent delete; NULL passes).
		if res := c.SimpleQuery(`CREATE TABLE fk_parents (id INT PRIMARY KEY)`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_parents: %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE TABLE fk_children (id INT PRIMARY KEY, pid INT REFERENCES fk_parents(id))`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_children: %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE TABLE fk_cascade (id INT PRIMARY KEY, pid INT REFERENCES fk_parents(id) ON DELETE CASCADE)`); res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
			t.Fatalf("expected 0A000 for unsupported ON DELETE CASCADE, got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO fk_children (id, pid) VALUES (1, 999)`); res.err == nil || !strings.Contains(res.err.Error(), "23503") {
			t.Fatalf("expected 23503 for INSERT child with missing parent, got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO fk_children (id, pid) VALUES (1, NULL)`); res.err != nil {
			t.Fatalf("expected INSERT child with NULL pid to succeed: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO fk_parents (id) VALUES (10)`); res.err != nil {
			t.Fatalf("INSERT fk_parents(10): %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO fk_parents (id) VALUES (20)`); res.err != nil {
			t.Fatalf("INSERT fk_parents(20): %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO fk_children (id, pid) VALUES (2, 10)`); res.err != nil {
			t.Fatalf("expected INSERT child with existing parent 10 to succeed: %v", res.err)
		}
		if res := c.SimpleQuery(`UPDATE fk_children SET pid = 999 WHERE id = 2`); res.err == nil || !strings.Contains(res.err.Error(), "23503") {
			t.Fatalf("expected 23503 for UPDATE child pid to missing parent, got: %+v", res)
		}
		if res := c.SimpleQuery(`DELETE FROM fk_parents WHERE id = 10`); res.err == nil || !strings.Contains(res.err.Error(), "23503") {
			t.Fatalf("expected 23503 for DELETE referenced parent 10, got: %+v", res)
		}
		if res := c.SimpleQuery(`DELETE FROM fk_parents WHERE id = 20`); res.err != nil {
			t.Fatalf("expected DELETE unreferenced parent 20 to succeed: %v", res.err)
		}

		// 9. Unsupported SELECT projections return 0A000.
		for _, q := range []string{
			`SELECT COUNT(*) FROM multi_chk`,
			`SELECT id AS alias FROM multi_chk`,
			`SELECT qty + 1 FROM multi_chk`,
			`SELECT *, id FROM multi_chk`,
		} {
			if res := c.SimpleQuery(q); res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
				t.Fatalf("expected 0A000 for %q, got: %+v", q, res)
			}
		}

		// 10. Non-PK WHERE predicates use typed equality and validate literal syntax.
		if res := c.SimpleQuery(`CREATE TABLE typed_where (id TEXT PRIMARY KEY, qty INT, flag BOOL, amt NUMERIC)`); res.err != nil {
			t.Fatalf("CREATE TABLE typed_where: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO typed_where (id, qty, flag, amt) VALUES ('a', 01, TRUE, 1.0)`); res.err != nil {
			t.Fatalf("INSERT typed_where: %v", res.err)
		}
		for _, q := range []string{
			`SELECT id FROM typed_where WHERE qty = 01`,
			`SELECT id FROM typed_where WHERE qty = +1`,
			`SELECT id FROM typed_where WHERE flag = TRUE`,
			`SELECT id FROM typed_where WHERE amt = 1.00`,
		} {
			if res := c.SimpleQuery(q); res.err != nil || len(res.rows) != 1 || res.rows[0][0] != "a" {
				t.Fatalf("expected row ['a'] for %q, got: %+v", q, res)
			}
		}
		if res := c.SimpleQuery(`SELECT id FROM typed_where WHERE qty = 'bad'`); res.err == nil || !strings.Contains(res.err.Error(), "22P02") {
			t.Fatalf("expected 22P02 for invalid typed WHERE literal, got: %+v", res)
		}

		// 11. Reverse FK check normalizes schema-qualified parent names (public.t vs t).
		if res := c.SimpleQuery(`CREATE TABLE public.fk_pub_parents (id INT PRIMARY KEY)`); res.err != nil {
			t.Fatalf("CREATE TABLE public.fk_pub_parents: %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE TABLE fk_pub_children (id INT PRIMARY KEY, pid INT REFERENCES fk_pub_parents(id))`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_pub_children: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO public.fk_pub_parents (id) VALUES (1)`); res.err != nil {
			t.Fatalf("INSERT fk_pub_parents: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO fk_pub_children (id, pid) VALUES (1, 1)`); res.err != nil {
			t.Fatalf("INSERT fk_pub_children: %v", res.err)
		}
		if res := c.SimpleQuery(`DELETE FROM public.fk_pub_parents WHERE id = 1`); res.err == nil || !strings.Contains(res.err.Error(), "23503") {
			t.Fatalf("expected 23503 for DELETE public.fk_pub_parents referenced via unqualified FK, got: %+v", res)
		}

		// 12. Floating-point CHECK evaluates NaN via typed comparator (does not skip).
		if res := c.SimpleQuery(`CREATE TABLE nan_chk (id TEXT PRIMARY KEY, v DOUBLE PRECISION CHECK (v = 0))`); res.err != nil {
			t.Fatalf("CREATE TABLE nan_chk: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO nan_chk (id, v) VALUES ('n', 'NaN')`); res.err == nil || !strings.Contains(res.err.Error(), "23514") {
			t.Fatalf("expected 23514 for NaN failing CHECK (v = 0), got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO nan_chk (id, v) VALUES ('z', 0)`); res.err != nil {
			t.Fatalf("expected 0 to satisfy CHECK (v = 0): %v", res.err)
		}

		// 13. CREATE TABLE CHECK literal containing '(' preserves literal text.
		if res := c.SimpleQuery(`CREATE TABLE paren_chk (id TEXT PRIMARY KEY, v TEXT CHECK (v = '('))`); res.err != nil {
			t.Fatalf("CREATE TABLE paren_chk: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO paren_chk (id, v) VALUES ('bad', '')`); res.err == nil || !strings.Contains(res.err.Error(), "23514") {
			t.Fatalf("expected 23514 for '' failing CHECK (v = '('), got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO paren_chk (id, v) VALUES ('ok', '(')`); res.err != nil {
			t.Fatalf("expected '(' to satisfy CHECK (v = '('): %v", res.err)
		}

		// 14. Scaled NUMERIC(10, 2) primary keys are rejected with 0A000.
		if res := c.SimpleQuery(`CREATE TABLE scaled_pk (id NUMERIC(10, 2) PRIMARY KEY, v TEXT)`); res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
			t.Fatalf("expected 0A000 for NUMERIC(10, 2) PRIMARY KEY, got: %+v", res)
		}

		// 15. Under SI (REPEATABLE READ), concurrent child insert and parent delete cannot both commit.
		if res := c.SimpleQuery(`INSERT INTO fk_parents (id) VALUES (30)`); res.err != nil {
			t.Fatalf("INSERT fk_parents(30): %v", res.err)
		}
		si1 := dialPGTest(t, ln.Addr().String())
		defer func() { _ = si1.Close() }()
		si2 := dialPGTest(t, ln.Addr().String())
		defer func() { _ = si2.Close() }()
		if res := si1.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
			t.Fatalf("si1 BEGIN: %v", res.err)
		}
		if res := si2.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
			t.Fatalf("si2 BEGIN: %v", res.err)
		}
		if res := si1.SimpleQuery(`INSERT INTO fk_children (id, pid) VALUES (30, 30)`); res.err != nil {
			t.Fatalf("si1 INSERT child: %v", res.err)
		}
		if res := si2.SimpleQuery(`DELETE FROM fk_parents WHERE id = 30`); res.err != nil {
			t.Fatalf("si2 DELETE parent: %v", res.err)
		}
		c1Err := si1.SimpleQuery(`COMMIT`).err
		c2Err := si2.SimpleQuery(`COMMIT`).err
		if c1Err == nil && c2Err == nil {
			t.Fatalf("expected fenced SI FK checks to prevent concurrent child insert + parent delete from both committing")
		}

		// 16. Column literal DEFAULT applied on omitted INSERT columns; non-literal defaults return 0A000.
		if res := c.SimpleQuery(`CREATE TABLE dflt_items (id TEXT PRIMARY KEY, status TEXT DEFAULT 'new' NOT NULL, qty INT DEFAULT 5)`); res.err != nil {
			t.Fatalf("CREATE TABLE dflt_items: %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE TABLE dflt_bad (id TEXT PRIMARY KEY, ts TEXT DEFAULT now())`); res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
			t.Fatalf("expected 0A000 for non-literal DEFAULT now(), got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO dflt_items (id) VALUES ('a')`); res.err != nil {
			t.Fatalf("INSERT dflt_items omitted cols: %v", res.err)
		}
		if res := c.SimpleQuery(`SELECT status, qty FROM dflt_items WHERE id = 'a'`); res.err != nil || len(res.rows) != 1 || res.rows[0][0] != "new" || res.rows[0][1] != "5" {
			t.Fatalf("SELECT dflt_items = %+v, want [('new', '5')]", res)
		}
		if res := c.SimpleQuery(`INSERT INTO dflt_items (id, status, qty) VALUES ('b', 'open', NULL)`); res.err != nil {
			t.Fatalf("INSERT dflt_items explicit values/NULL: %v", res.err)
		}
		var (
			gotStatus string
			gotQty    *string
		)
		if err := sqlDB.QueryRowContext(ctx, `SELECT status, qty FROM dflt_items WHERE id = 'b'`).Scan(&gotStatus, &gotQty); err != nil || gotStatus != "open" || gotQty != nil {
			t.Fatalf("SELECT dflt_items b = (%q, %v, %v), want ('open', nil, nil)", gotStatus, gotQty, err)
		}

		// 17. Self-referencing FK allows a prospective row to reference itself.
		if res := c.SimpleQuery(`CREATE TABLE self_fk (id INT PRIMARY KEY, parent_id INT REFERENCES self_fk(id))`); res.err != nil {
			t.Fatalf("CREATE TABLE self_fk: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO self_fk (id, parent_id) VALUES (1, 1)`); res.err != nil {
			t.Fatalf("expected self-referencing INSERT (1, 1) to succeed: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO self_fk (id, parent_id) VALUES (2, 1)`); res.err != nil {
			t.Fatalf("expected INSERT (2, 1) referencing existing row 1 to succeed: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO self_fk (id, parent_id) VALUES (3, 99)`); res.err == nil || !strings.Contains(res.err.Error(), "23503") {
			t.Fatalf("expected 23503 for self-referencing INSERT (3, 99), got: %+v", res)
		}

		// 18. Unsupported INSERT/UPDATE expressions return 0A000.
		if res := c.SimpleQuery(`INSERT INTO dflt_items (id, status) VALUES ('bad-expr', upper('hello'))`); res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
			t.Fatalf("expected 0A000 for INSERT upper('hello'), got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO dflt_items (id, qty) VALUES ('bad-math', 1 + 1)`); res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
			t.Fatalf("expected 0A000 for INSERT 1 + 1, got: %+v", res)
		}
		if res := c.SimpleQuery(`UPDATE dflt_items SET status = upper('hello') WHERE id = 'a'`); res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
			t.Fatalf("expected 0A000 for UPDATE upper('hello'), got: %+v", res)
		}

		// 19. Deleting a self-referencing row succeeds when no other row references it, and fails when another row does.
		if res := c.SimpleQuery(`DELETE FROM self_fk WHERE id = 1`); res.err == nil || !strings.Contains(res.err.Error(), "23503") {
			t.Fatalf("expected 23503 deleting self-ref row 1 while row 2 references it, got: %+v", res)
		}
		if res := c.SimpleQuery(`DELETE FROM self_fk WHERE id = 2`); res.err != nil {
			t.Fatalf("DELETE self_fk row 2: %v", res.err)
		}
		if res := c.SimpleQuery(`DELETE FROM self_fk WHERE id = 1`); res.err != nil {
			t.Fatalf("expected DELETE self-referencing row 1 to succeed with no other child, got: %v", res.err)
		}

		// 20. Self-referencing FK UPDATE validates prospective newRow (not old persisted row).
		if res := c.SimpleQuery(`INSERT INTO self_fk (id, parent_id) VALUES (1, NULL)`); res.err != nil {
			t.Fatalf("INSERT self_fk (1, NULL): %v", res.err)
		}
		if res := c.SimpleQuery(`UPDATE self_fk SET id = 2, parent_id = 1 WHERE id = 1`); res.err == nil || !strings.Contains(res.err.Error(), "23503") {
			t.Fatalf("expected 23503 for UPDATE (1, NULL) -> (2, 1), got: %+v", res)
		}
		if res := c.SimpleQuery(`UPDATE self_fk SET parent_id = 1 WHERE id = 1`); res.err != nil {
			t.Fatalf("expected UPDATE (1, NULL) -> (1, 1) to succeed, got: %v", res.err)
		}
		if res := c.SimpleQuery(`UPDATE self_fk SET id = 2, parent_id = 1 WHERE id = 1`); res.err == nil || !strings.Contains(res.err.Error(), "23503") {
			t.Fatalf("expected 23503 for UPDATE (1, 1) -> (2, 1), got: %+v", res)
		}
		if res := c.SimpleQuery(`UPDATE self_fk SET id = 2, parent_id = 2 WHERE id = 1`); res.err != nil {
			t.Fatalf("expected UPDATE (1, 1) -> (2, 2) to succeed, got: %v", res.err)
		}

		// 21. Undeclared columns in INSERT, UPDATE, DELETE, and SELECT WHERE return 42703.
		for _, badQ := range []string{
			`INSERT INTO dflt_items (id, vlaue) VALUES ('x', 'y')`,
			`UPDATE dflt_items SET vlaue = 'x' WHERE id = 'a'`,
			`UPDATE dflt_items SET status = 'x' WHERE vlaue = 'a'`,
			`DELETE FROM dflt_items WHERE vlaue = 'a'`,
			`SELECT id FROM dflt_items WHERE vlaue = 'a'`,
		} {
			if res := c.SimpleQuery(badQ); res.err == nil || !strings.Contains(res.err.Error(), "42703") {
				t.Fatalf("expected 42703 for %q, got: %+v", badQ, res)
			}
		}

		// 22. NUMERIC(p, s) precision and scale enforcement (half-away-from-zero rounding, 22003 overflow).
		if res := c.SimpleQuery(`CREATE TABLE num_spec (id TEXT PRIMARY KEY, amount NUMERIC(4, 2))`); res.err != nil {
			t.Fatalf("CREATE TABLE num_spec: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO num_spec (id, amount) VALUES ('a', 1.239)`); res.err != nil {
			t.Fatalf("INSERT num_spec 1.239: %v", res.err)
		}
		if res := c.SimpleQuery(`SELECT amount FROM num_spec WHERE id = 'a'`); res.err != nil || len(res.rows) != 1 || res.rows[0][0] != "1.24" {
			t.Fatalf("SELECT amount for 'a' = %+v, want [('1.24')]", res)
		}
		if res := c.SimpleQuery(`INSERT INTO num_spec (id, amount) VALUES ('b', 1000)`); res.err == nil || !strings.Contains(res.err.Error(), "22003") {
			t.Fatalf("expected 22003 for INSERT 1000 into NUMERIC(4, 2), got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO num_spec (id, amount) VALUES ('c', 99.994)`); res.err != nil {
			t.Fatalf("INSERT num_spec 99.994: %v", res.err)
		}
		if res := c.SimpleQuery(`SELECT amount FROM num_spec WHERE id = 'c'`); res.err != nil || len(res.rows) != 1 || res.rows[0][0] != "99.99" {
			t.Fatalf("SELECT amount for 'c' = %+v, want [('99.99')]", res)
		}
		if res := c.SimpleQuery(`INSERT INTO num_spec (id, amount) VALUES ('d', 99.995)`); res.err == nil || !strings.Contains(res.err.Error(), "22003") {
			t.Fatalf("expected 22003 for INSERT 99.995 rounding to 100.00, got: %+v", res)
		}
		if res := c.SimpleQuery(`UPDATE num_spec SET amount = 100 WHERE id = 'a'`); res.err == nil || !strings.Contains(res.err.Error(), "22003") {
			t.Fatalf("expected 22003 for UPDATE 100 into NUMERIC(4, 2), got: %+v", res)
		}
		if res := c.SimpleQuery(`CREATE TABLE num_bad_spec (id TEXT PRIMARY KEY, amount NUMERIC(2, 5))`); res.err == nil || !strings.Contains(res.err.Error(), "22023") {
			t.Fatalf("expected 22023 for invalid NUMERIC(2, 5), got: %+v", res)
		}

		// 23. Multiple inline REFERENCES constraints on a single column are all enforced.
		if res := c.SimpleQuery(`CREATE TABLE ref_p1 (id INT PRIMARY KEY)`); res.err != nil {
			t.Fatalf("CREATE TABLE ref_p1: %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE TABLE ref_p2 (id INT PRIMARY KEY)`); res.err != nil {
			t.Fatalf("CREATE TABLE ref_p2: %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE TABLE ref_both (id INT PRIMARY KEY, pid INT REFERENCES ref_p1(id) REFERENCES ref_p2(id))`); res.err != nil {
			t.Fatalf("CREATE TABLE ref_both: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO ref_p1 (id) VALUES (1)`); res.err != nil {
			t.Fatalf("INSERT ref_p1: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO ref_both (id, pid) VALUES (2, 1)`); res.err == nil || !strings.Contains(res.err.Error(), "23503") {
			t.Fatalf("expected 23503 when second inline REFERENCES parent is missing, got: %+v", res)
		}
		if res := c.SimpleQuery(`INSERT INTO ref_p2 (id) VALUES (1)`); res.err != nil {
			t.Fatalf("INSERT ref_p2: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO ref_both (id, pid) VALUES (2, 1)`); res.err != nil {
			t.Fatalf("expected INSERT ref_both to succeed when both parents exist: %v", res.err)
		}

		// 24. INT CHECK against decimal literal promotes via big.Rat.
		if res := c.SimpleQuery(`CREATE TABLE int_dec_chk (id TEXT PRIMARY KEY, qty INT CHECK (qty > 0.5))`); res.err != nil {
			t.Fatalf("CREATE TABLE int_dec_chk: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO int_dec_chk (id, qty) VALUES ('ok', 1)`); res.err != nil {
			t.Fatalf("expected qty=1 to satisfy CHECK (qty > 0.5): %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO int_dec_chk (id, qty) VALUES ('bad', 0)`); res.err == nil || !strings.Contains(res.err.Error(), "23514") {
			t.Fatalf("expected 23514 for qty=0 failing CHECK (qty > 0.5), got: %+v", res)
		}

		// 25. DEFAULT rejects trailing operator/expression tokens with 0A000 while allowing constraints.
		if res := c.SimpleQuery(`CREATE TABLE dflt_expr_bad (id TEXT PRIMARY KEY, v INT DEFAULT 1 + 1)`); res.err == nil || !strings.Contains(res.err.Error(), "0A000") {
			t.Fatalf("expected 0A000 for DEFAULT 1 + 1, got: %+v", res)
		}
		if res := c.SimpleQuery(`CREATE TABLE dflt_expr_ok (id TEXT PRIMARY KEY, v INT DEFAULT 1 NOT NULL)`); res.err != nil {
			t.Fatalf("expected DEFAULT 1 NOT NULL to succeed: %v", res.err)
		}

		// 26. NUMERIC precision > 1000 is rejected with 22023 before big.Int.Exp.
		if res := c.SimpleQuery(`CREATE TABLE num_huge_spec (id TEXT PRIMARY KEY, v NUMERIC(1000000000, 0) DEFAULT 0)`); res.err == nil || !strings.Contains(res.err.Error(), "22023") {
			t.Fatalf("expected 22023 for NUMERIC(1000000000, 0), got: %+v", res)
		}
	})
}

// TestNativeWire_UnifiedDirectAndTxnMVCCStore verifies that NativeMVCCServer +
// NativeTxnHandler route BOTH direct nativewire operations (CreateCollection,
// ListCollections, OpenCollection/CloseCollection, InsertBatch, ReplaceBatch,
// DeleteBatch, UpdateBSONSet, GetMany, OpenScan/CursorNext) and transactional
// nativewire operations (BeginTxn/TxnGet/TxnInsert/TxnPut/TxnDelete/CommitTxn)
// onto the exact same authoritative TxnCoordinator MVCC store, and fail closed
// on unsupported secondary-index DDL/reads.
func TestNativeWire_UnifiedDirectAndTxnMVCCStore(t *testing.T) {
	coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("native/ledger/"),
	})

	handler, err := gateway.NewNativeTxnHandler(coord, nil)
	if err != nil {
		t.Fatalf("NewNativeTxnHandler: %v", err)
	}
	srv, err := gateway.NewNativeMVCCServer(handler)
	if err != nil {
		t.Fatalf("NewNativeMVCCServer: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		_ = srv.Close()
		_ = ln.Close()
	}()
	go func() { _ = srv.Serve(ctx, ln) }()

	cli := dialNativeTest(t, ctx, ln.Addr().String())
	defer func() { _ = cli.Close() }()

	// 1. CreateCollection succeeds for plain collection and fails closed when secondary indexes are requested.
	if _, err := cli.CreateCollection(ctx, collections.CollectionMeta{
		Name:    "accounts",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection(accounts): %v", err)
	}
	if _, err := cli.CreateCollection(ctx, collections.CollectionMeta{
		Name:    "indexed_coll",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		Indexes: []collections.IndexDefinition{{Name: "idx_x", Field: "x", ValueType: collections.IndexValueString}},
	}); err == nil {
		t.Fatalf("expected CreateCollection with secondary index to fail closed on distributed MVCC store")
	}

	// 2. Direct InsertBatch -> transactional TxnGet sees the document AND transactional duplicate TxnInsert fails!
	ids, err := cli.InsertBatch(ctx, "accounts", collections.DocumentFormatJSON,
		[][]byte{[]byte("a1"), []byte("a2")},
		[][]byte{[]byte(`{"_id":"a1","bal":100}`), []byte(`{"_id":"a2","bal":200}`)},
		nativewire.AckVisible,
	)
	if err != nil || len(ids) != 2 {
		t.Fatalf("direct InsertBatch(accounts): ids=%v err=%v", ids, err)
	}

	roTx, err := cli.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTxn RO: %v", err)
	}
	gotA1, okA1, err := cli.TxnGet(ctx, roTx, "accounts", []byte("a1"))
	if err != nil || !okA1 || string(gotA1) != `{"_id":"a1","bal":100}` {
		t.Fatalf("TxnGet after direct InsertBatch = (%q, %v, %v)", gotA1, okA1, err)
	}
	if err := cli.CommitTxn(ctx, roTx); err != nil {
		t.Fatalf("CommitTxn RO: %v", err)
	}

	// Transactional duplicate insert for "a1" MUST fail with duplicate document conflict!
	dupTx, err := cli.BeginTxn(ctx, collections.TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTxn dup: %v", err)
	}
	if err := cli.TxnInsert(ctx, dupTx, "accounts", []byte("a1"), []byte(`{"_id":"a1","bal":999}`)); err != nil {
		// Depending on client/server staging, conflict may surface on TxnInsert or CommitTxn.
		_ = cli.AbortTxn(ctx, dupTx)
	} else {
		if err := cli.CommitTxn(ctx, dupTx); err == nil {
			t.Fatalf("expected transactional duplicate TxnInsert for direct-inserted ID a1 to fail, got nil")
		}
	}

	// Direct duplicate InsertBatch for "a1" MUST also fail!
	if _, err := cli.InsertBatch(ctx, "accounts", collections.DocumentFormatJSON,
		[][]byte{[]byte("a1")},
		[][]byte{[]byte(`{"_id":"a1","bal":999}`)},
		nativewire.AckVisible,
	); err == nil {
		t.Fatalf("expected direct duplicate InsertBatch for a1 to fail")
	}

	// 3. Transactional TxnInsert -> direct GetMany AND direct OpenScan/CursorNext see the exact document!
	wTx, err := cli.BeginTxn(ctx, collections.TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTxn write: %v", err)
	}
	if err := cli.TxnInsert(ctx, wTx, "accounts", []byte("a3"), []byte(`{"_id":"a3","bal":300}`)); err != nil {
		t.Fatalf("TxnInsert a3: %v", err)
	}
	if err := cli.TxnInsert(ctx, wTx, "ledger", []byte("l1"), []byte(`{"_id":"l1","delta":300}`)); err != nil {
		t.Fatalf("TxnInsert l1: %v", err)
	}
	if err := cli.CommitTxn(ctx, wTx); err != nil {
		t.Fatalf("CommitTxn write: %v", err)
	}

	docs, present, err := cli.GetMany(ctx, "accounts", [][]byte{[]byte("a1"), []byte("a3"), []byte("missing")})
	if err != nil {
		t.Fatalf("direct GetMany(accounts): %v", err)
	}
	if len(present) != 3 || !present[0] || !present[1] || present[2] {
		t.Fatalf("direct GetMany present = %v, want [true true false]", present)
	}
	if string(docs[1]) != `{"_id":"a3","bal":300}` {
		t.Fatalf("direct GetMany a3 = %q, want bal=300", docs[1])
	}

	// Paginated OpenScan + CursorNext across all 3 accounts docs (MaxItems=2 -> 2 + 1).
	scan1, err := cli.OpenScan(ctx, "accounts", nativewire.CursorLimits{MaxItems: 2})
	if err != nil {
		t.Fatalf("OpenScan(accounts): %v", err)
	}
	if len(scan1.Docs) != 2 || !scan1.Cursor.HasMore || scan1.Cursor.CursorID == 0 {
		t.Fatalf("OpenScan page 1 unexpected: len=%d cursor=%+v", len(scan1.Docs), scan1.Cursor)
	}
	scan2, err := cli.CursorNext(ctx, scan1.Cursor.CursorID, nativewire.CursorLimits{MaxItems: 2})
	if err != nil {
		t.Fatalf("CursorNext(accounts): %v", err)
	}
	if len(scan2.Docs) != 1 || scan2.Cursor.HasMore {
		t.Fatalf("OpenScan page 2 unexpected: len=%d cursor=%+v", len(scan2.Docs), scan2.Cursor)
	}
	if string(scan2.IDs[0]) != "a3" || string(scan2.Docs[0]) != `{"_id":"a3","bal":300}` {
		t.Fatalf("OpenScan page 2 doc = (%q, %q)", scan2.IDs[0], scan2.Docs[0])
	}

	// ListCollections sees both explicitly created "accounts" and implicitly created "ledger".
	metas, err := cli.ListCollections(ctx)
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	seenColls := make(map[string]bool, len(metas))
	for _, m := range metas {
		seenColls[m.Name] = true
	}
	if !seenColls["accounts"] || !seenColls["ledger"] {
		t.Fatalf("ListCollections missing expected collections: %+v", seenColls)
	}

	// Refresh client's cached catalog version after implicit collection creation of "ledger".
	if _, err := cli.CurrentCatalogVersion(ctx); err != nil {
		t.Fatalf("CurrentCatalogVersion after implicit ledger create: %v", err)
	}

	// 4. Direct ReplaceBatch & DeleteBatch after transactional write -> transactional TxnGet sees updates!
	matched, modified, err := cli.ReplaceBatch(ctx, "accounts", collections.DocumentFormatJSON,
		[][]byte{[]byte("a3")},
		[][]byte{[]byte(`{"_id":"a3","bal":350}`)},
		nativewire.AckVisible,
	)
	if err != nil || matched != 1 || modified != 1 {
		t.Fatalf("ReplaceBatch(a3) = (%d, %d, %v), want (1, 1, nil)", matched, modified, err)
	}
	deleted, err := cli.DeleteBatch(ctx, "ledger", [][]byte{[]byte("l1")}, nativewire.AckVisible)
	if err != nil || deleted != 1 {
		t.Fatalf("DeleteBatch(l1) = (%d, %v), want (1, nil)", deleted, err)
	}

	roTx2, err := cli.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTxn RO2: %v", err)
	}
	gotA3, okA3, err := cli.TxnGet(ctx, roTx2, "accounts", []byte("a3"))
	if err != nil || !okA3 || string(gotA3) != `{"_id":"a3","bal":350}` {
		t.Fatalf("TxnGet a3 after direct ReplaceBatch = (%q, %v, %v)", gotA3, okA3, err)
	}
	_, okL1, err := cli.TxnGet(ctx, roTx2, "ledger", []byte("l1"))
	if err != nil || okL1 {
		t.Fatalf("TxnGet l1 after direct DeleteBatch = (ok=%v, err=%v), want (false, nil)", okL1, err)
	}
	_ = cli.CommitTxn(ctx, roTx2)

	// 5. Transactional TxnPut & TxnDelete after direct write -> direct GetMany sees updates!
	updTx, err := cli.BeginTxn(ctx, collections.TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTxn updTx: %v", err)
	}
	if _, err := cli.TxnReplace(ctx, updTx, "accounts", []byte("a1"), []byte(`{"_id":"a1","bal":111}`)); err != nil {
		t.Fatalf("TxnReplace a1: %v", err)
	}
	if _, err := cli.TxnDelete(ctx, updTx, "accounts", []byte("a2")); err != nil {
		t.Fatalf("TxnDelete a2: %v", err)
	}
	if err := cli.CommitTxn(ctx, updTx); err != nil {
		t.Fatalf("CommitTxn updTx: %v", err)
	}

	docs2, pres2, err := cli.GetMany(ctx, "accounts", [][]byte{[]byte("a1"), []byte("a2")})
	if err != nil {
		t.Fatalf("GetMany after txn update/delete: %v", err)
	}
	if !pres2[0] || string(docs2[0]) != `{"_id":"a1","bal":111}` || pres2[1] {
		t.Fatalf("GetMany after txn update/delete = docs=%q pres=%v", docs2, pres2)
	}

	// 6. Direct BSON InsertBatch + UpdateBSONSet + Handle-based OpenCollection/GetManyHandle/CloseCollection!
	bsonDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "b1"}, {Key: "score", Value: int32(10)}})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	h, err := cli.OpenCollection(ctx, "bson_coll")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := cli.InsertBatchHandle(ctx, h, collections.DocumentFormatBSON, [][]byte{[]byte("b1")}, [][]byte{bsonDoc}, nativewire.AckVisible); err != nil {
		t.Fatalf("InsertBatchHandle: %v", err)
	}
	valType, valBytes, err := bson.MarshalValue(int32(42))
	if err != nil {
		t.Fatalf("bson.MarshalValue: %v", err)
	}
	bm, bmod, err := cli.UpdateBSONSetHandle(ctx, h, []byte("b1"), []collections.BSONSetField{
		{Key: "score", Value: bson.RawValue{Type: valType, Value: valBytes}},
	}, nativewire.AckVisible)
	if err != nil || bm != 1 || bmod != 1 {
		t.Fatalf("UpdateBSONSetHandle = (%d, %d, %v), want (1, 1, nil)", bm, bmod, err)
	}
	bDocs, bPres, err := cli.GetManyHandle(ctx, h, [][]byte{[]byte("b1")})
	if err != nil || len(bPres) != 1 || !bPres[0] {
		t.Fatalf("GetManyHandle: pres=%v err=%v", bPres, err)
	}
	var decoded struct {
		ID    string `bson:"_id"`
		Score int32  `bson:"score"`
	}
	if err := bson.Unmarshal(bDocs[0], &decoded); err != nil || decoded.Score != 42 {
		t.Fatalf("decoded updated BSON = %+v err=%v, want score=42", decoded, err)
	}
	if err := cli.CloseCollection(ctx, h); err != nil {
		t.Fatalf("CloseCollection: %v", err)
	}

	// 7. Unsupported secondary-index read fails closed with ErrUnsupportedFeature.
	if _, _, err := cli.IndexLookup(ctx, "accounts", "idx_x", "foo", nativewire.CursorLimits{MaxItems: 10}); err == nil {
		t.Fatalf("expected IndexLookup to fail closed on distributed MVCC store")
	}
}
