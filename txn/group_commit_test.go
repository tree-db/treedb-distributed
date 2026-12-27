package txn

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

func TestIntentStore_DurableGroupCommitCoalescesConcurrentWriters(t *testing.T) {
	db, err := treedb.Open(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("new clock: %v", err)
	}
	store, err := NewIntentStore(IntentStoreConfig{
		DB:      db,
		MVCC:    mvcc.New(db),
		Clock:   clk,
		Durable: true,
	})
	if err != nil {
		t.Fatalf("NewIntentStore: %v", err)
	}

	const workers = 16
	const iters = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for i := 0; i < iters; i++ {
				key := []byte(fmt.Sprintf("k/%02d/%03d", id, i))
				val := []byte(fmt.Sprintf("v-%d-%d", id, i))
				var tid TxnID
				binary.BigEndian.PutUint64(tid[:8], uint64(id+1))
				binary.BigEndian.PutUint64(tid[8:], uint64(i+1))
				ts := clk.Now()
				rec := &TxnRecord{
					ID:        tid,
					AnchorKey: key,
					ReadTS:    ts,
					CommitTS:  ts,
					Isolation: IsolationSerializable,
				}
				if err := store.WriteIntentBatch(ctx, rec, []WriteIntent{{Key: key, Value: val, Op: IntentPut}}); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d WriteIntentBatch: %w", id, i, err)
					return
				}
				if err := store.ResolveIntentBatch(ctx, tid, TxnCommitted, clk.Now(), [][]byte{key}); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d ResolveIntentBatch: %w", id, i, err)
					return
				}
				got, ok, rerr := store.ReadKey(ctx, &TxnRecord{Isolation: IsolationSerializable, ReadTS: clk.Now()}, key)
				if rerr != nil || !ok || string(got) != string(val) {
					errCh <- fmt.Errorf("worker %d iter %d ReadKey=(%q,%v,%v), want %q", id, i, got, ok, rerr, val)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	st := store.GroupCommitStats()
	if st.RawWaiters < workers*iters {
		t.Fatalf("expected >= %d durable raw waiters, got %+v", workers*iters, st)
	}
	if st.RawWaves == 0 {
		t.Fatalf("expected non-zero durable group-commit waves, got %+v", st)
	}
	t.Logf("group commit stats: raw=%d waiters / %d waves (%.2fx), mvcc=%d waiters / %d waves (%.2fx), collisions=%d",
		st.RawWaiters, st.RawWaves, float64(st.RawWaiters)/float64(st.RawWaves),
		st.MVCCWaiters, st.MVCCWaves, float64(st.MVCCWaiters)/float64(st.MVCCWaves),
		st.MVCCSplitCollisions)
}

// TestCommitCoalescer_DeterministicCombinedWaveAndBatonHandoff proves without
// scheduler races that:
//  1. Concurrent followers arriving during wave 1 coalesce into a single wave 2
//     (RawWaiters > RawWaves and MVCCWaiters > MVCCWaves).
//  2. Wave 1's leader hands leadership to the next queued waiter and returns
//     immediately even while wave 2 is paused, preventing leader starvation.
//  3. Dequeued waiter pointers are cleared from pending slice backing arrays.
func TestCommitCoalescer_DeterministicCombinedWaveAndBatonHandoff(t *testing.T) {
	db, err := treedb.Open(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	ms := mvcc.New(db)
	c := newCommitCoalescer(db, ms, nil)

	// --- Raw path ---
	rawWave1Entered := make(chan struct{})
	rawWave1Release := make(chan struct{})
	rawWave2Entered := make(chan struct{})
	rawWave2Release := make(chan struct{})
	var rawWaveNum atomic.Int32
	c.onBeforeRawFlush = func(waveLen int) {
		switch rawWaveNum.Add(1) {
		case 1:
			close(rawWave1Entered)
			<-rawWave1Release
		case 2:
			close(rawWave2Entered)
			<-rawWave2Release
		}
	}

	leaderDone := make(chan error, 1)
	go func() {
		leaderDone <- c.writeRawDurable([]intentKVOp{{key: []byte("r0"), val: []byte("v0")}})
	}()
	<-rawWave1Entered

	// Queue two followers while wave 1 is paused in flush.
	f1Done := make(chan error, 1)
	f2Done := make(chan error, 1)
	go func() { f1Done <- c.writeRawDurable([]intentKVOp{{key: []byte("r1"), val: []byte("v1")}}) }()
	go func() { f2Done <- c.writeRawDurable([]intentKVOp{{key: []byte("r2"), val: []byte("v2")}}) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		c.rawMu.Lock()
		queued := len(c.rawPending)
		c.rawMu.Unlock()
		if queued == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 2 queued raw followers, got %d", queued)
		}
		time.Sleep(time.Millisecond)
	}

	// Release wave 1 while wave 2 stays blocked: leader MUST return immediately via baton handoff!
	close(rawWave1Release)
	select {
	case err := <-leaderDone:
		if err != nil {
			t.Fatalf("raw leader err: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("raw leader did not return while wave 2 was blocked (baton handoff missing)")
	}
	<-rawWave2Entered
	close(rawWave2Release)
	if err := <-f1Done; err != nil {
		t.Fatalf("raw f1 err: %v", err)
	}
	if err := <-f2Done; err != nil {
		t.Fatalf("raw f2 err: %v", err)
	}

	// --- MVCC path ---
	mvccWave1Entered := make(chan struct{})
	mvccWave1Release := make(chan struct{})
	mvccWave2Entered := make(chan struct{})
	mvccWave2Release := make(chan struct{})
	var mvccWaveNum atomic.Int32
	c.onBeforeMVCCFlush = func(waveLen int) {
		switch mvccWaveNum.Add(1) {
		case 1:
			close(mvccWave1Entered)
			<-mvccWave1Release
		case 2:
			close(mvccWave2Entered)
			<-mvccWave2Release
		}
	}

	mLeaderDone := make(chan error, 1)
	go func() {
		mLeaderDone <- c.commitMVCCDurable(100, []mvcc.Mutation{{Key: []byte("m0"), Value: []byte("v0")}})
	}()
	<-mvccWave1Entered

	mf1Done := make(chan error, 1)
	mf2Done := make(chan error, 1)
	go func() { mf1Done <- c.commitMVCCDurable(101, []mvcc.Mutation{{Key: []byte("m1"), Value: []byte("v1")}}) }()
	go func() { mf2Done <- c.commitMVCCDurable(102, []mvcc.Mutation{{Key: []byte("m2"), Value: []byte("v2")}}) }()

	deadline = time.Now().Add(5 * time.Second)
	for {
		c.mvccMu.Lock()
		queued := len(c.mvccPending)
		c.mvccMu.Unlock()
		if queued == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 2 queued mvcc followers, got %d", queued)
		}
		time.Sleep(time.Millisecond)
	}

	close(mvccWave1Release)
	select {
	case err := <-mLeaderDone:
		if err != nil {
			t.Fatalf("mvcc leader err: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("mvcc leader did not return while wave 2 was blocked (baton handoff missing)")
	}
	<-mvccWave2Entered
	close(mvccWave2Release)
	if err := <-mf1Done; err != nil {
		t.Fatalf("mvcc f1 err: %v", err)
	}
	if err := <-mf2Done; err != nil {
		t.Fatalf("mvcc f2 err: %v", err)
	}

	st := c.stats()
	if st.RawWaiters != 3 || st.RawWaves != 2 || !(st.RawWaiters > st.RawWaves) {
		t.Fatalf("expected deterministic raw coalescing (3 waiters / 2 waves), got %+v", st)
	}
	if st.MVCCWaiters != 3 || st.MVCCWaves != 2 || !(st.MVCCWaiters > st.MVCCWaves) {
		t.Fatalf("expected deterministic MVCC coalescing (3 waiters / 2 waves), got %+v", st)
	}

	// Verify cleared backing arrays hold no retained waiter pointers.
	c.rawMu.Lock()
	rawBacking := c.rawPending[:cap(c.rawPending)]
	for i, p := range rawBacking {
		if p != nil {
			c.rawMu.Unlock()
			t.Fatalf("rawPending backing slot %d not cleared", i)
		}
	}
	c.rawMu.Unlock()

	c.mvccMu.Lock()
	mvccBacking := c.mvccPending[:cap(c.mvccPending)]
	for i, p := range mvccBacking {
		if p != nil {
			c.mvccMu.Unlock()
			t.Fatalf("mvccPending backing slot %d not cleared", i)
		}
	}
	c.mvccMu.Unlock()
}

func TestIntentStore_DurableGroupCommitMVCCCollisionSplit(t *testing.T) {
	db, err := treedb.Open(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	ms := mvcc.New(db)
	c := newCommitCoalescer(db, ms, nil)

	// Two waiters attempting the same (key, ts) in one wave must split cleanly
	// into two CommitGroupAt sub-waves rather than triggering a duplicate-key error.
	w1 := &mvccCommitWaiter{
		ts:     1000,
		muts:   []mvcc.Mutation{{Key: []byte("dup-key"), Value: []byte("v1")}},
		notify: dst.MakeChan[commitNotify](c.world, 1),
	}
	w2 := &mvccCommitWaiter{
		ts:     1000,
		muts:   []mvcc.Mutation{{Key: []byte("dup-key"), Value: []byte("v2")}},
		notify: dst.MakeChan[commitNotify](c.world, 1),
	}
	if err1 := c.flushMVCCWave([]*mvccCommitWaiter{w1, w2}, w1); err1 != nil {
		t.Fatalf("w1 err: %v", err1)
	}
	if n2, _ := w2.notify.Recv(); n2.err != nil {
		t.Fatalf("w2 err: %v", n2.err)
	}
	if st := c.stats(); st.MVCCSplitCollisions != 1 || st.MVCCWaves != 2 {
		t.Fatalf("expected 1 split collision across 2 waves, got %+v", st)
	}
}

func TestCommitCoalescer_MVCCPreWriteValidationErrorIsolatedToOffendingWaiter(t *testing.T) {
	db, err := treedb.Open(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	ms := mvcc.New(db)
	c := newCommitCoalescer(db, ms, nil)

	good := &mvccCommitWaiter{
		ts:     1000,
		muts:   []mvcc.Mutation{{Key: []byte("good-key"), Value: []byte("ok")}},
		notify: dst.MakeChan[commitNotify](c.world, 1),
	}
	bad := &mvccCommitWaiter{
		ts:     0, // triggers mvcc.ErrZeroTimestamp pre-write validation error
		muts:   []mvcc.Mutation{{Key: []byte("bad-key"), Value: []byte("bad")}},
		notify: dst.MakeChan[commitNotify](c.world, 1),
	}

	if err := c.flushMVCCWave([]*mvccCommitWaiter{good, bad}, good); err != nil {
		t.Fatalf("healthy waiter failed due to sibling validation error: %v", err)
	}
	if nBad, _ := bad.notify.Recv(); nBad.err == nil {
		t.Fatalf("expected error for zero-timestamp waiter, got nil")
	}
	ev, gerr := ms.GetAt([]byte("good-key"), 1000)
	if gerr != nil || ev.State != mvcc.Present || string(ev.Value) != "ok" {
		t.Fatalf("good-key missing after isolated fallback: state=%v val=%q err=%v", ev.State, ev.Value, gerr)
	}
}

func TestCommitCoalescer_MVCCCollisionSplitPreservesMultiKeyFIFOOrder(t *testing.T) {
	db, err := treedb.Open(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	ms := mvcc.New(db)
	c := newCommitCoalescer(db, ms, nil)

	// W1 touches K1@1000; W2 touches K1@1000 and K2@1000 (collides with W1 -> deferred);
	// W3 touches K2@1000 (must ALSO be deferred behind W2 so W3 wins on K2, not W2).
	w1 := &mvccCommitWaiter{
		ts:     1000,
		muts:   []mvcc.Mutation{{Key: []byte("k1"), Value: []byte("w1")}},
		notify: dst.MakeChan[commitNotify](c.world, 1),
	}
	w2 := &mvccCommitWaiter{
		ts: 1000,
		muts: []mvcc.Mutation{
			{Key: []byte("k1"), Value: []byte("w2")},
			{Key: []byte("k2"), Value: []byte("w2")},
		},
		notify: dst.MakeChan[commitNotify](c.world, 1),
	}
	w3 := &mvccCommitWaiter{
		ts:     1000,
		muts:   []mvcc.Mutation{{Key: []byte("k2"), Value: []byte("w3")}},
		notify: dst.MakeChan[commitNotify](c.world, 1),
	}

	if err := c.flushMVCCWave([]*mvccCommitWaiter{w1, w2, w3}, w1); err != nil {
		t.Fatalf("w1 err: %v", err)
	}
	if n2, _ := w2.notify.Recv(); n2.err != nil {
		t.Fatalf("w2 err: %v", n2.err)
	}
	if n3, _ := w3.notify.Recv(); n3.err != nil {
		t.Fatalf("w3 err: %v", n3.err)
	}
	ev, gerr := ms.GetAt([]byte("k2"), 1000)
	if gerr != nil || ev.State != mvcc.Present || string(ev.Value) != "w3" {
		t.Fatalf("FIFO order violated on k2: got %q (state=%v err=%v), want w3", ev.Value, ev.State, gerr)
	}
}

func TestIntentStore_DurableResolveSingleFsyncSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		_ = db.Close()
		t.Fatalf("new clock: %v", err)
	}
	store, err := NewIntentStore(IntentStoreConfig{
		DB:      db,
		MVCC:    mvcc.New(db),
		Clock:   clk,
		Durable: true,
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("NewIntentStore: %v", err)
	}

	ctx := context.Background()
	tid := makeTestTxnID(901)
	ts := clk.Now()
	key := []byte("durable-resolve-k1")
	val := []byte("durable-resolve-v1")
	rec := &TxnRecord{
		ID:        tid,
		AnchorKey: key,
		ReadTS:    ts,
		CommitTS:  ts,
		Isolation: IsolationSerializable,
	}
	if err := store.WriteIntentBatch(ctx, rec, []WriteIntent{{Key: key, Value: val, Op: IntentPut}}); err != nil {
		_ = db.Close()
		t.Fatalf("WriteIntentBatch: %v", err)
	}
	parseSyncCount := func(d *treedb.DB) uint64 {
		v, perr := strconv.ParseUint(d.Stats()["treedb.command_wal.sync.count_total"], 10, 64)
		if perr != nil {
			t.Fatalf("parse treedb.command_wal.sync.count_total=%q: %v", d.Stats()["treedb.command_wal.sync.count_total"], perr)
		}
		return v
	}
	before := store.GroupCommitStats()
	beforeSyncs := parseSyncCount(db)
	commitTS := clk.Now()
	if err := store.ResolveIntentBatch(ctx, tid, TxnCommitted, commitTS, [][]byte{key}); err != nil {
		_ = db.Close()
		t.Fatalf("ResolveIntentBatch: %v", err)
	}
	after := store.GroupCommitStats()
	afterSyncs := parseSyncCount(db)
	// Single-fsync commit resolution must issue exactly 1 durable wave AND
	// exactly 1 physical Command WAL sync barrier (anchor COMMITTED durable,
	// MVCC + intent delete appended sequentially on ProfileCommandWALRelaxed).
	rawDelta := after.RawWaves - before.RawWaves
	mvccDelta := after.MVCCWaves - before.MVCCWaves
	if rawDelta+mvccDelta != 1 {
		_ = db.Close()
		t.Fatalf("expected exactly 1 durable wave for ResolveIntentBatch, got raw=%d mvcc=%d", rawDelta, mvccDelta)
	}
	if syncDelta := afterSyncs - beforeSyncs; syncDelta != 1 {
		_ = db.Close()
		t.Fatalf("expected physical treedb.command_wal.sync.count_total delta=1, got %d (before=%d after=%d)", syncDelta, beforeSyncs, afterSyncs)
	}

	// Verify intent was deleted before close and remains absent after reopen.
	if _, found, gerr := store.getIntentRaw(key); gerr != nil || found {
		_ = db.Close()
		t.Fatalf("expected intent absent before reopen, got found=%v err=%v", found, gerr)
	}

	// Reopen DB from disk and verify committed MVCC value survived and intent is gone.
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	db2, err := treedb.Open(treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir))
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = db2.Close() }()
	store2, err := NewIntentStore(IntentStoreConfig{
		DB:      db2,
		MVCC:    mvcc.New(db2),
		Clock:   clk,
		Durable: true,
	})
	if err != nil {
		t.Fatalf("NewIntentStore reopen: %v", err)
	}
	if _, found, gerr := store2.getIntentRaw(key); gerr != nil || found {
		t.Fatalf("expected intent absent after reopen, got found=%v err=%v", found, gerr)
	}
	got, ok, rerr := store2.ReadKey(ctx, &TxnRecord{Isolation: IsolationSerializable, ReadTS: clk.Now()}, key)
	if rerr != nil || !ok || string(got) != string(val) {
		t.Fatalf("after reopen ReadKey = (%q, %v, %v), want (%q, true, nil)", got, ok, rerr, val)
	}

	// Verify invalid MVCC batch (duplicate key) is rejected BEFORE persisting
	// preOps so no spurious COMMITTED anchor record is ever written.
	tid2 := makeTestTxnID(902)
	anchorKey2 := []byte("anchor-err")
	recKey2 := EncodeTxnRecordKey(anchorKey2, tid2)
	rec2 := TxnRecord{ID: tid2, AnchorKey: anchorKey2, State: TxnCommitted, CommitTS: clk.Now()}
	rawRec2, merr := rec2.MarshalBinary()
	if merr != nil {
		t.Fatalf("MarshalBinary rec2: %v", merr)
	}
	syncsBeforeErr := parseSyncCount(db2)
	err = store2.commitResolveAtomically(
		[]intentKVOp{{key: recKey2, val: rawRec2}},
		10,
		[]mvcc.Mutation{{Key: []byte("k"), Value: []byte("v")}, {Key: []byte("k"), Value: []byte("v")}},
		[]intentKVOp{{key: EncodeIntentKey([]byte("k")), del: true}},
	)
	if !errors.Is(err, mvcc.ErrDuplicateKey) {
		t.Fatalf("expected mvcc.ErrDuplicateKey, got %v", err)
	}
	if _, found, gerr := store2.getTxnRecordRaw(anchorKey2, tid2); gerr != nil || found {
		t.Fatalf("spurious COMMITTED anchor persisted after MVCC validation failure: found=%v err=%v", found, gerr)
	}
	if parseSyncCount(db2) != syncsBeforeErr {
		t.Fatalf("unexpected WAL sync on rejected MVCC batch: before=%d after=%d", syncsBeforeErr, parseSyncCount(db2))
	}
}

type blockingResolveRPC struct {
	ShardRPC
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
	gate        chan struct{}
}

func (b *blockingResolveRPC) ResolveIntentBatch(ctx context.Context, shardID string, txnID TxnID, state TxnState, commitTS hlc.Timestamp, keys [][]byte) error {
	cur := b.inFlight.Add(1)
	for {
		prev := b.maxInFlight.Load()
		if cur <= prev || b.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer b.inFlight.Add(-1)
	select {
	case <-b.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	return b.ShardRPC.ResolveIntentBatch(ctx, shardID, txnID, state, commitTS, keys)
}

func TestTxnCoordinator_AsyncResolveFanoutBounded(t *testing.T) {
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	_, _, router := buildMultiRangeTestCluster(t, nil, [][]byte{[]byte("c"), []byte("f"), []byte("i"), []byte("l")}, clk)
	rpc := &blockingResolveRPC{ShardRPC: router, gate: make(chan struct{})}

	const workers = 2
	coord, err := NewTxnCoordinator(CoordinatorConfig{
		RPC:                 rpc,
		Clock:               clk,
		AsyncResolveWorkers: workers,
	})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	defer coord.Close()

	// Enqueue 4 multi-shard tasks spanning 5 shards each; concurrent in-flight
	// ResolveIntentBatch RPCs across all workers must stay <= 2*workers (workers
	// inline + resolveRPCSem permits).
	for i := 0; i < 4; i++ {
		coord.enqueueAsyncResolve(asyncResolveTask{
			txnID:    makeTestTxnID(uint64(1000 + i)),
			commitTS: clk.Now(),
			state:    TxnCommitted,
			keys:     [][]byte{[]byte("a1"), []byte("d1"), []byte("g1"), []byte("j1"), []byte("n1")},
		})
	}
	deadline := time.Now().Add(2 * time.Second)
	for rpc.inFlight.Load() < workers && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(rpc.gate)
	coord.Close()
	if got := rpc.maxInFlight.Load(); got > 2*workers {
		t.Fatalf("max concurrent ResolveIntentBatch RPCs = %d, want <= %d", got, 2*workers)
	}
}
