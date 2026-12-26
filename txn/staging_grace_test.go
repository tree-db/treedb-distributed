package txn

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/hlc"
)

type probeCountingRPC struct {
	ShardRPC
	probeCount atomic.Int64
	probeBlock chan struct{}
	probeEnter chan struct{}
}

func (r *probeCountingRPC) ProbeOrPreventIntent(ctx context.Context, shardID string, txnID TxnID, key []byte, commitTS hlc.Timestamp) (ProbeIntentStatus, error) {
	r.probeCount.Add(1)
	if r.probeEnter != nil {
		select {
		case r.probeEnter <- struct{}{}:
		default:
		}
	}
	if r.probeBlock != nil {
		select {
		case <-r.probeBlock:
		case <-ctx.Done():
			return ProbeIntentPrevented, ctx.Err()
		}
	}
	return r.ShardRPC.ProbeOrPreventIntent(ctx, shardID, txnID, key, commitTS)
}

func TestStagingRecoveryGrace_ResolvesViaWaitQueueWithoutProbe(t *testing.T) {
	ctx := context.Background()
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	_, _, router := buildMultiRangeTestCluster(t, nil, [][]byte{[]byte("m")}, clk)
	rpc := &probeCountingRPC{ShardRPC: router}

	storeB := router.ranges[1].store
	// Use a generous grace window so 3 TreeDB commits under -race CI load
	// resolve via IntentWaitQueue deterministically without timer flakiness.
	storeB.stagingRecoveryGrace = 2 * time.Second
	txnID := makeTestTxnID(101)
	now := clk.Now()
	rec := &TxnRecord{
		ID:            txnID,
		AnchorKey:     []byte("a1"),
		State:         TxnStaging,
		ReadTS:        now,
		CommitTS:      now,
		LastHeartbeat: now,
		Epoch:         1,
		Participants:  [][]byte{[]byte("a1"), []byte("z1")},
	}
	if _, err := router.StageIntentBatch(ctx, "r0", rec, []WriteIntent{{Key: []byte("a1"), Value: []byte("va")}}, true); err != nil {
		t.Fatalf("StageIntentBatch r0: %v", err)
	}
	if _, err := router.StageIntentBatch(ctx, "r1", rec, []WriteIntent{{Key: []byte("z1"), Value: []byte("vb")}}, false); err != nil {
		t.Fatalf("StageIntentBatch r1: %v", err)
	}

	// Simulate healthy asyncResolveWorker finishing after 5ms (< 25ms grace).
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(5 * time.Millisecond)
		_, _ = router.FinalizeStagingRecord(ctx, "r0", []byte("a1"), txnID, TxnCommitted, now, 1)
		_ = router.ResolveIntentBatch(ctx, "r0", txnID, TxnCommitted, now, [][]byte{[]byte("a1")})
		_ = router.ResolveIntentBatch(ctx, "r1", txnID, TxnCommitted, now, [][]byte{[]byte("z1")})
	}()

	reader := &TxnRecord{ID: makeTestTxnID(102), Isolation: IsolationSnapshot, ReadTS: now.AddWall(time.Millisecond)}
	val, found, _, err := storeB.readKeyWithRecoveryAndCache(ctx, rpc, router.ranges[1], router.ranges[1].cache, reader, []byte("z1"), hlc.Timestamp{})
	<-done
	if err != nil {
		t.Fatalf("readKeyWithRecoveryAndCache: %v", err)
	}
	if !found || string(val) != "vb" {
		t.Fatalf("got (%q, %v), want (%q, true)", string(val), found, "vb")
	}
	if got := rpc.probeCount.Load(); got != 0 {
		t.Fatalf("ProbeOrPreventIntent count = %d, want 0 (grace wait should resolve via IntentWaitQueue)", got)
	}
	st := storeB.StagingRecoveryStats()
	if st.GraceResolved == 0 || st.RecoveriesRun != 0 {
		t.Fatalf("unexpected StagingRecoveryStats: %+v", st)
	}
}

func TestStagingRecoveryGrace_CrashedCoordinatorCoalescesSingleflight(t *testing.T) {
	ctx := context.Background()
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	_, _, router := buildMultiRangeTestCluster(t, nil, [][]byte{[]byte("m")}, clk)
	rpc := &probeCountingRPC{
		ShardRPC:   router,
		probeBlock: make(chan struct{}),
		probeEnter: make(chan struct{}, 8),
	}

	storeB := router.ranges[1].store
	txnID := makeTestTxnID(201)
	now := clk.Now()
	rec := &TxnRecord{
		ID:            txnID,
		AnchorKey:     []byte("a1"),
		State:         TxnStaging,
		ReadTS:        now,
		CommitTS:      now,
		LastHeartbeat: now,
		Epoch:         1,
		Participants:  [][]byte{[]byte("a1"), []byte("z1")},
	}
	if _, err := router.StageIntentBatch(ctx, "r0", rec, []WriteIntent{{Key: []byte("a1"), Value: []byte("va")}}, true); err != nil {
		t.Fatalf("StageIntentBatch r0: %v", err)
	}
	if _, err := router.StageIntentBatch(ctx, "r1", rec, []WriteIntent{{Key: []byte("z1"), Value: []byte("vb")}}, false); err != nil {
		t.Fatalf("StageIntentBatch r1: %v", err)
	}

	const callers = 4
	errs := make([]error, callers)
	recs := make([]TxnRecord, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			recs[i], errs[i] = storeB.recoverStagingSingleflight(ctx, rpc, *rec)
		}()
	}
	<-rpc.probeEnter
	// Wait until sibling callers join the in-flight singleflight call.
	deadline := time.Now().Add(2 * time.Second)
	for storeB.StagingRecoveryStats().SingleflightHits < callers-1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(rpc.probeBlock)
	wg.Wait()

	for i := 0; i < callers; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d err: %v", i, errs[i])
		}
		if recs[i].State != TxnCommitted {
			t.Fatalf("caller %d state = %s, want COMMITTED", i, recs[i].State)
		}
	}
	st := storeB.StagingRecoveryStats()
	if st.RecoveriesRun != 1 {
		t.Fatalf("RecoveriesRun = %d, want 1", st.RecoveriesRun)
	}
	if st.SingleflightHits < callers-1 {
		t.Fatalf("SingleflightHits = %d, want >= %d", st.SingleflightHits, callers-1)
	}
}

func TestStagingRecoverySingleflight_LeaderCancelDoesNotPoisonFollower(t *testing.T) {
	baseCtx := context.Background()
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	_, _, router := buildMultiRangeTestCluster(t, nil, [][]byte{[]byte("m")}, clk)
	rpc := &probeCountingRPC{
		ShardRPC:   router,
		probeBlock: make(chan struct{}),
		probeEnter: make(chan struct{}, 8),
	}

	storeB := router.ranges[1].store
	txnID := makeTestTxnID(301)
	now := clk.Now()
	rec := &TxnRecord{
		ID:            txnID,
		AnchorKey:     []byte("a1"),
		State:         TxnStaging,
		ReadTS:        now,
		CommitTS:      now,
		LastHeartbeat: now,
		Epoch:         1,
		Participants:  [][]byte{[]byte("a1"), []byte("z1")},
	}
	if _, err := router.StageIntentBatch(baseCtx, "r0", rec, []WriteIntent{{Key: []byte("a1"), Value: []byte("va")}}, true); err != nil {
		t.Fatalf("StageIntentBatch r0: %v", err)
	}
	if _, err := router.StageIntentBatch(baseCtx, "r1", rec, []WriteIntent{{Key: []byte("z1"), Value: []byte("vb")}}, false); err != nil {
		t.Fatalf("StageIntentBatch r1: %v", err)
	}

	leaderCtx, cancelLeader := context.WithCancel(baseCtx)
	var leaderErr, followerErr error
	var followerRec TxnRecord
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, leaderErr = storeB.recoverStagingSingleflight(leaderCtx, rpc, *rec)
	}()
	<-rpc.probeEnter
	go func() {
		defer wg.Done()
		followerRec, followerErr = storeB.recoverStagingSingleflight(baseCtx, rpc, *rec)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for storeB.StagingRecoveryStats().SingleflightHits < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancelLeader()
	close(rpc.probeBlock)
	wg.Wait()

	if !errors.Is(leaderErr, context.Canceled) {
		t.Fatalf("leaderErr = %v, want context.Canceled", leaderErr)
	}
	if followerErr != nil {
		t.Fatalf("followerErr = %v, want nil (must retry after leader cancel)", followerErr)
	}
	if followerRec.State != TxnCommitted {
		t.Fatalf("followerRec.State = %s, want COMMITTED", followerRec.State)
	}
}
