package txn

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"

	"github.com/tree-db/treedb-distributed/hlc"
)

type recordedStageCall struct {
	shardID     string
	stageAnchor bool
	rec         TxnRecord
	intents     []WriteIntent
}

type recordedSingleRangeCall struct {
	shardID string
	rec     TxnRecord
	writes  []WriteIntent
}

type stubCoordinatorRPC struct {
	routeKeyFn      func(key []byte) (string, error)
	stageBatchFn    func(ctx context.Context, shardID string, txn *TxnRecord, intents []WriteIntent, stageAnchor bool) (hlc.Timestamp, error)
	singleRangeFn   func(ctx context.Context, shardID string, txn *TxnRecord, writes []WriteIntent, readKeys [][]byte, readSpans []KeySpan) (hlc.Timestamp, error)
	recordCalls     bool
	mu              sync.Mutex
	stageCalls      []recordedStageCall
	singleRangeCall []recordedSingleRangeCall
}

func (r *stubCoordinatorRPC) RouteKey(key []byte) (string, error) {
	if r.routeKeyFn != nil {
		return r.routeKeyFn(key)
	}
	return "s0", nil
}

func (r *stubCoordinatorRPC) RouteSpan(start, end []byte) ([]ShardRoute, error) {
	return []ShardRoute{{ShardID: "s0", Start: start, End: end}}, nil
}

func (r *stubCoordinatorRPC) ReadKey(context.Context, string, *TxnRecord, []byte) ([]byte, bool, hlc.Timestamp, error) {
	return nil, false, hlc.Timestamp{}, nil
}

func (r *stubCoordinatorRPC) ScanSpan(context.Context, string, *TxnRecord, []byte, []byte) ([]KVEntry, error) {
	return nil, nil
}

func (r *stubCoordinatorRPC) RefreshReadSpans(context.Context, string, TxnID, hlc.Timestamp, hlc.Timestamp, [][]byte, []KeySpan) error {
	return nil
}

func (r *stubCoordinatorRPC) StageIntentBatch(ctx context.Context, shardID string, txn *TxnRecord, intents []WriteIntent, stageAnchor bool) (hlc.Timestamp, error) {
	if r.recordCalls {
		intentsCopy := make([]WriteIntent, len(intents))
		for i, in := range intents {
			intentsCopy[i] = in.Clone()
		}
		r.mu.Lock()
		r.stageCalls = append(r.stageCalls, recordedStageCall{
			shardID:     shardID,
			stageAnchor: stageAnchor,
			rec:         txn.Clone(),
			intents:     intentsCopy,
		})
		r.mu.Unlock()
	}
	if r.stageBatchFn != nil {
		return r.stageBatchFn(ctx, shardID, txn, intents, stageAnchor)
	}
	return txn.CommitTS, nil
}

func (r *stubCoordinatorRPC) CommitSingleRange(ctx context.Context, shardID string, txn *TxnRecord, writes []WriteIntent, readKeys [][]byte, readSpans []KeySpan) (hlc.Timestamp, error) {
	if r.recordCalls {
		writesCopy := make([]WriteIntent, len(writes))
		for i, w := range writes {
			writesCopy[i] = w.Clone()
		}
		r.mu.Lock()
		r.singleRangeCall = append(r.singleRangeCall, recordedSingleRangeCall{
			shardID: shardID,
			rec:     txn.Clone(),
			writes:  writesCopy,
		})
		r.mu.Unlock()
	}
	if r.singleRangeFn != nil {
		return r.singleRangeFn(ctx, shardID, txn, writes, readKeys, readSpans)
	}
	return txn.CommitTS, nil
}

func (r *stubCoordinatorRPC) ResolveIntentBatch(context.Context, string, TxnID, TxnState, hlc.Timestamp, [][]byte) error {
	return nil
}

func (r *stubCoordinatorRPC) ProbeOrPreventIntent(context.Context, string, TxnID, []byte, hlc.Timestamp) (ProbeIntentStatus, error) {
	return ProbeIntentPresent, nil
}

func (r *stubCoordinatorRPC) FinalizeStagingRecord(_ context.Context, _ string, anchorKey []byte, txnID TxnID, state TxnState, commitTS hlc.Timestamp, expectedEpoch uint32) (TxnRecord, error) {
	return TxnRecord{
		ID:        txnID,
		AnchorKey: anchorKey,
		State:     state,
		CommitTS:  commitTS,
		Epoch:     expectedEpoch,
	}, nil
}

func (r *stubCoordinatorRPC) PushTxnRecord(context.Context, string, *TxnRecord, []byte, TxnID, hlc.Timestamp, time.Duration) (TxnRecord, error) {
	return TxnRecord{}, ErrTxnNotFound
}

func TestCoordinatorTx_Commit_NonMonotonicRouteKey(t *testing.T) {
	ctx := context.Background()
	rpc := &stubCoordinatorRPC{
		recordCalls: true,
		routeKeyFn: func(key []byte) (string, error) {
			switch string(key) {
			case "k1", "k3":
				return "s1", nil
			case "k2":
				return "s2", nil
			default:
				return "", errors.New("unexpected key")
			}
		},
	}
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: rpc, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	t.Cleanup(coord.Close)

	tx := coord.Begin(IsolationSnapshot)
	// Insert out of sorted order with mixed Put and Delete.
	if err := tx.Delete([]byte("k3")); err != nil {
		t.Fatalf("Delete(k3): %v", err)
	}
	if err := tx.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Put(k2): %v", err)
	}
	if err := tx.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Put(k1): %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rpc.mu.Lock()
	calls := append([]recordedStageCall(nil), rpc.stageCalls...)
	singleCalls := len(rpc.singleRangeCall)
	rpc.mu.Unlock()

	if singleCalls != 0 {
		t.Fatalf("expected 0 single-range calls, got %d", singleCalls)
	}
	if len(calls) != 2 {
		t.Fatalf("expected 2 StageIntentBatch calls, got %d", len(calls))
	}

	byShard := make(map[string]recordedStageCall, len(calls))
	for _, c := range calls {
		byShard[c.shardID] = c
	}

	s1, ok := byShard["s1"]
	if !ok {
		t.Fatalf("missing StageIntentBatch call for s1")
	}
	if !s1.stageAnchor {
		t.Fatalf("expected s1 to be anchor shard")
	}
	if string(s1.rec.AnchorKey) != "k1" {
		t.Fatalf("s1 AnchorKey = %q, want k1", s1.rec.AnchorKey)
	}
	if len(s1.rec.Participants) != 3 ||
		string(s1.rec.Participants[0]) != "k1" ||
		string(s1.rec.Participants[1]) != "k2" ||
		string(s1.rec.Participants[2]) != "k3" {
		t.Fatalf("s1 Participants = %q, want [k1 k2 k3]", s1.rec.Participants)
	}
	if len(s1.intents) != 2 ||
		string(s1.intents[0].Key) != "k1" || s1.intents[0].Op != IntentPut || string(s1.intents[0].Value) != "v1" ||
		string(s1.intents[1].Key) != "k3" || s1.intents[1].Op != IntentDelete {
		t.Fatalf("unexpected s1 intents: %+v", s1.intents)
	}

	s2, ok := byShard["s2"]
	if !ok {
		t.Fatalf("missing StageIntentBatch call for s2")
	}
	if s2.stageAnchor {
		t.Fatalf("expected s2 not to be anchor shard")
	}
	if len(s2.intents) != 1 ||
		string(s2.intents[0].Key) != "k2" || s2.intents[0].Op != IntentPut || string(s2.intents[0].Value) != "v2" {
		t.Fatalf("unexpected s2 intents: %+v", s2.intents)
	}
}

func TestCoordinatorTx_Commit_SingleRangeFastPath(t *testing.T) {
	ctx := context.Background()
	rpc := &stubCoordinatorRPC{
		recordCalls: true,
		routeKeyFn: func([]byte) (string, error) {
			return "s1", nil
		},
	}
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: rpc, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	t.Cleanup(coord.Close)

	tx := coord.Begin(IsolationSnapshot)
	for _, k := range []string{"k3", "k1", "k2"} {
		if err := tx.Put([]byte(k), []byte("val-"+k)); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rpc.mu.Lock()
	stageCalls := len(rpc.stageCalls)
	singleCalls := append([]recordedSingleRangeCall(nil), rpc.singleRangeCall...)
	rpc.mu.Unlock()

	if stageCalls != 0 {
		t.Fatalf("expected 0 StageIntentBatch calls on single-range fast path, got %d", stageCalls)
	}
	if len(singleCalls) != 1 {
		t.Fatalf("expected 1 CommitSingleRange call, got %d", len(singleCalls))
	}
	if singleCalls[0].shardID != "s1" {
		t.Fatalf("shardID = %q, want s1", singleCalls[0].shardID)
	}
	writes := singleCalls[0].writes
	if len(writes) != 3 ||
		string(writes[0].Key) != "k1" ||
		string(writes[1].Key) != "k2" ||
		string(writes[2].Key) != "k3" {
		t.Fatalf("single-range writes not sorted: %+v", writes)
	}
	if got := coord.Stats().SingleRangeFastPath; got != 1 {
		t.Fatalf("SingleRangeFastPath = %d, want 1", got)
	}
}

func TestCoordinatorTx_Commit_MultiRangeInlineAndParallel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Barrier proves shardGroups[1:] are spawned BEFORE shardGroups[0] runs inline:
	// both s1 and s2 must enter StageIntentBatch concurrently to release each other.
	entered := make(chan string, 3)
	release := make(chan struct{})
	var arrivals atomic.Int32

	rpc := &stubCoordinatorRPC{
		routeKeyFn: func(key []byte) (string, error) {
			switch key[0] {
			case 'a':
				return "s1", nil
			case 'b':
				return "s2", nil
			default:
				return "s3", nil
			}
		},
		stageBatchFn: func(ctx context.Context, shardID string, txn *TxnRecord, intents []WriteIntent, stageAnchor bool) (hlc.Timestamp, error) {
			entered <- shardID
			if arrivals.Add(1) == 3 {
				close(release)
			}
			select {
			case <-release:
				return txn.CommitTS, nil
			case <-ctx.Done():
				return hlc.Timestamp{}, ctx.Err()
			}
		},
	}
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: rpc, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	t.Cleanup(coord.Close)

	tx := coord.Begin(IsolationSnapshot)
	for _, k := range []string{"c1", "a1", "b1", "a2"} {
		if err := tx.Put([]byte(k), []byte("v-"+k)); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := ctx.Err(); err != nil {
		t.Fatalf("barrier timed out: %v", err)
	}
	if len(entered) != 3 {
		t.Fatalf("expected 3 concurrent shard entries, got %d", len(entered))
	}
	if got := coord.Stats().ParallelCommits; got != 1 {
		t.Fatalf("ParallelCommits = %d, want 1", got)
	}
}

func TestCoordinatorTx_Commit_MultiRangeDSTSimulated(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 3}, func(h *dsttest.Harness) {
		h.Host("coord", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			rpc := &stubCoordinatorRPC{
				recordCalls: true,
				routeKeyFn: func(key []byte) (string, error) {
					if bytes.HasPrefix(key, []byte("a")) {
						return "s1", nil
					}
					return "s2", nil
				},
			}
			clk, err := hlc.NewClock(hlc.Config{Source: hlc.NewDSTClockSource(w, hlc.DefaultMaxOffset)})
			if err != nil {
				t.Fatalf("hlc.NewClock: %v", err)
			}
			coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: rpc, Clock: clk, World: w})
			if err != nil {
				t.Fatalf("NewTxnCoordinator: %v", err)
			}
			defer coord.Close()

			tx := coord.Begin(IsolationSnapshot)
			if err := tx.Put([]byte("b1"), []byte("vb")); err != nil {
				t.Fatalf("Put(b1): %v", err)
			}
			if err := tx.Put([]byte("a1"), []byte("va")); err != nil {
				t.Fatalf("Put(a1): %v", err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			if got := coord.Stats().ParallelCommits; got != 1 {
				t.Fatalf("ParallelCommits = %d, want 1", got)
			}
		})
	})
}

func TestCoordinatorTx_Commit_RangeSplitReroute(t *testing.T) {
	ctx := context.Background()
	var splitTriggered atomic.Bool
	rpc := &stubCoordinatorRPC{
		recordCalls: true,
		routeKeyFn: func(key []byte) (string, error) {
			if string(key) == "k1" {
				return "s1", nil
			}
			if splitTriggered.Load() {
				return "s3", nil
			}
			return "s2", nil
		},
		stageBatchFn: func(ctx context.Context, shardID string, txn *TxnRecord, intents []WriteIntent, stageAnchor bool) (hlc.Timestamp, error) {
			if shardID == "s2" && splitTriggered.CompareAndSwap(false, true) {
				return hlc.Timestamp{}, ErrRangeSplit
			}
			return txn.CommitTS, nil
		},
	}
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: rpc, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	t.Cleanup(coord.Close)

	tx := coord.Begin(IsolationSnapshot)
	if err := tx.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Put(k1): %v", err)
	}
	if err := tx.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Put(k2): %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rpc.mu.Lock()
	var sawS3Epoch2 bool
	for _, c := range rpc.stageCalls {
		if c.shardID == "s3" && c.rec.Epoch == 2 {
			sawS3Epoch2 = true
		}
	}
	rpc.mu.Unlock()
	if !sawS3Epoch2 {
		t.Fatalf("expected rerouted StageIntentBatch on s3 at epoch 2")
	}
}

func TestCoordinatorTx_Commit_LargeFanOutMapPromotion(t *testing.T) {
	ctx := context.Background()
	rpc := &stubCoordinatorRPC{
		recordCalls: true,
		routeKeyFn: func(key []byte) (string, error) {
			// 12 shards with non-monotonic key-to-shard mapping (>8 triggers lazy map promotion).
			return string(key[:3]), nil
		},
	}
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	coord, err := NewTxnCoordinator(CoordinatorConfig{RPC: rpc, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	t.Cleanup(coord.Close)

	tx := coord.Begin(IsolationSnapshot)
	shards := []string{"s00", "s01", "s02", "s03", "s04", "s05", "s06", "s07", "s08", "s09", "s10", "s11"}
	// Insert two keys per shard in reverse/interleaved order.
	for _, suffix := range []string{"/b", "/a"} {
		for i := len(shards) - 1; i >= 0; i-- {
			k := shards[i] + suffix
			if err := tx.Put([]byte(k), []byte("val-"+k)); err != nil {
				t.Fatalf("Put(%s): %v", k, err)
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rpc.mu.Lock()
	calls := append([]recordedStageCall(nil), rpc.stageCalls...)
	rpc.mu.Unlock()
	if len(calls) != len(shards) {
		t.Fatalf("expected %d StageIntentBatch calls, got %d", len(shards), len(calls))
	}
	byShard := make(map[string]recordedStageCall, len(calls))
	for _, c := range calls {
		byShard[c.shardID] = c
	}
	for i, sid := range shards {
		c, ok := byShard[sid]
		if !ok {
			t.Fatalf("missing StageIntentBatch call for %s", sid)
		}
		if wantAnchor := i == 0; c.stageAnchor != wantAnchor {
			t.Fatalf("shard %s stageAnchor=%v, want %v", sid, c.stageAnchor, wantAnchor)
		}
		if len(c.intents) != 2 || string(c.intents[0].Key) != sid+"/a" || string(c.intents[1].Key) != sid+"/b" {
			t.Fatalf("shard %s intents = %+v, want [%s/a, %s/b]", sid, c.intents, sid, sid)
		}
	}
}

func BenchmarkCoordinatorTx_CommitMultiRangeParallel(b *testing.B) {
	ctx := context.Background()
	shardNames := []string{"s0", "s1", "s2", "s3"}
	rpc := &stubCoordinatorRPC{
		routeKeyFn: func(key []byte) (string, error) {
			return shardNames[int(key[0]-'0')%len(shardNames)], nil
		},
	}
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		b.Fatalf("hlc.NewClock: %v", err)
	}

	cases := []struct {
		name string
		keys [][]byte
	}{
		{
			name: "1Shard_2Keys",
			keys: [][]byte{[]byte("0/k1"), []byte("0/k2")},
		},
		{
			name: "2Shards_2Keys",
			keys: [][]byte{[]byte("0/k1"), []byte("1/k2")},
		},
		{
			name: "2Shards_4Keys_NonMonotonic",
			keys: [][]byte{[]byte("0/k1"), []byte("1/k2"), []byte("0/k3"), []byte("1/k4")},
		},
		{
			name: "3Shards_3Keys",
			keys: [][]byte{[]byte("0/k1"), []byte("1/k2"), []byte("2/k3")},
		},
		{
			name: "3Shards_6Keys_NonMonotonic",
			keys: [][]byte{[]byte("0/k1"), []byte("1/k2"), []byte("2/k3"), []byte("0/k4"), []byte("1/k5"), []byte("2/k6")},
		},
	}
	val := []byte("benchmark-payload-value")

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			coord, err := NewTxnCoordinator(CoordinatorConfig{
				RPC:                   rpc,
				Clock:                 clk,
				AsyncResolveWorkers:   4,
				AsyncResolveQueueSize: 4096,
			})
			if err != nil {
				b.Fatalf("NewTxnCoordinator: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx := coord.Begin(IsolationSnapshot)
				for _, k := range tc.keys {
					if err := tx.Put(k, val); err != nil {
						b.Fatalf("Put: %v", err)
					}
				}
				if err := tx.Commit(ctx); err != nil {
					b.Fatalf("Commit: %v", err)
				}
			}
			b.StopTimer()
			coord.Close()
		})
	}
}
