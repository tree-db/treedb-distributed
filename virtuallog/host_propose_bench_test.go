package virtuallog

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/replication"
)

func TestProposeApplyReqPool_NormalRecycleAndScrubbing(t *testing.T) {
	// Safe no-op on nil.
	putProposeApplyReq(nil, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	env := replication.CommandEnvelope{
		Version: replication.EnvelopeVersionV1,
		Watermark: replication.Watermark{
			PartitionID: "p-pool-scrub",
			Epoch:       7,
			Index:       42,
		},
		IdempotencyKey: "idem-42",
		Payload:        []byte("sensitive-payload"),
	}
	fn := func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return []byte("ok"), nil
	}

	req := getProposeApplyReq(nil, ctx, env, fn)
	if req == nil {
		t.Fatalf("getProposeApplyReq returned nil")
	}
	if req.ctx != ctx || req.env.Watermark.Index != 42 || req.fn == nil || req.claimed {
		t.Fatalf("unexpected initial req state: %+v", req)
	}

	// Simulate unread tokens in both buffered channels and claimed=true before put.
	req.claimed = true
	req.poke.TrySend(struct{}{})
	req.done.TrySend(readyApplyOutcome{err: errors.New("stale-outcome")})

	putProposeApplyReq(nil, req)

	// Verify complete scrubbing and channel draining.
	if req.ctx != nil {
		t.Fatalf("expected req.ctx to be nil after putProposeApplyReq")
	}
	if req.env.Version != 0 || req.env.Watermark != (replication.Watermark{}) ||
		req.env.IdempotencyKey != "" || req.env.Payload != nil {
		t.Fatalf("expected req.env to be zeroed after putProposeApplyReq, got %+v", req.env)
	}
	if req.fn != nil {
		t.Fatalf("expected req.fn to be nil after putProposeApplyReq")
	}
	if req.claimed {
		t.Fatalf("expected req.claimed to be false after putProposeApplyReq")
	}
	if _, _, got := req.poke.TryRecv(); got {
		t.Fatalf("expected req.poke to be drained after putProposeApplyReq")
	}
	if _, _, got := req.done.TryRecv(); got {
		t.Fatalf("expected req.done to be drained after putProposeApplyReq")
	}

	// Acquire again and verify fresh initialization.
	req2 := getProposeApplyReq(nil, context.Background(), replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "p-pool-scrub", Epoch: 8, Index: 1},
	}, fn)
	if req2.claimed || req2.env.Watermark.Index != 1 {
		t.Fatalf("unexpected req2 state: %+v", req2)
	}
	if _, _, got := req2.poke.TryRecv(); got {
		t.Fatalf("unexpected stale poke token on req2")
	}
	if _, _, got := req2.done.TryRecv(); got {
		t.Fatalf("unexpected stale done token on req2")
	}
	putProposeApplyReq(nil, req2)
}

func TestProposeApplyReqPool_DSTBypass(t *testing.T) {
	completed := false
	res := dsttest.RunSeed(1, dsttest.Options{
		ExactTime:         true,
		DeterminismChecks: -1,
	}, func(h *dsttest.Harness) {
		h.Host("dst-bypass", func(w *dst.World) {
			if !dst.Simulated(w) {
				h.Failf("expected simulated dst.World")
				return
			}
			ctx := dst.WithWorld(context.Background(), w)
			env := replication.CommandEnvelope{
				Version:        replication.EnvelopeVersionV1,
				Watermark:      replication.Watermark{PartitionID: "p-dst", Epoch: 1, Index: 1},
				IdempotencyKey: "dst-k1",
				Payload:        []byte("dst-payload"),
			}
			fn := func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
				return nil, nil
			}

			req1 := getProposeApplyReq(w, ctx, env, fn)
			if req1 == nil {
				h.Failf("getProposeApplyReq returned nil under DST")
				return
			}
			// Verify channels work under DST Select.
			req1.done.TrySend(readyApplyOutcome{res: AppendResult{Watermark: env.Watermark}})
			gotDone := false
			dst.Select2(w,
				dst.OnRecv(req1.done, func(out readyApplyOutcome, _ bool) {
					gotDone = out.res.Watermark == env.Watermark
				}),
				dst.OnRecv(req1.poke, func(struct{}, bool) {}),
			)
			if !gotDone {
				h.Failf("expected dst.Select2 to receive req1.done")
				return
			}

			// putProposeApplyReq MUST bypass the pool and return immediately under DST.
			putProposeApplyReq(w, req1)
			if req1.ctx == nil || req1.fn == nil || len(req1.env.Payload) == 0 {
				h.Failf("expected putProposeApplyReq to bypass pool/scrubbing when dst.Simulated(w)")
				return
			}

			req2 := getProposeApplyReq(w, ctx, env, fn)
			if req2 == req1 {
				h.Failf("expected distinct fresh allocation under DST, got reused pointer")
				return
			}
			completed = true
		})
	}, nil)
	if res.Err != nil {
		t.Fatalf("dsttest.RunSeed failed (kind=%s): %v", res.Kind, res.Err)
	}
	if !completed {
		t.Fatalf("DST host did not complete")
	}
}

func TestPartitionHost_ApplyCommittedPropose_ConcurrentStress(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "db")
	l := newBatchTestLoglet("p-pool-stress", 1)

	host, err := OpenPartitionHost(ctx, PartitionHostConfig{
		PartitionID:            "p-pool-stress",
		OwnerID:                "owner-stress",
		DBDir:                  dbDir,
		Loglet:                 l,
		AllowNoSnapshotBackend: true,
		DefaultDBProfile:       treedb.ProfileNoWALFast,
		ApplyFuncFactory:       makeBatchTestApplyFunc,
		CanBatchApply:          testCanBatchCmd,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	const workers = 12
	const perWorker = 40
	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWorker)

	for g := 0; g < workers; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				key := fmt.Sprintf("g%d-k%d", g, i)
				val := fmt.Sprintf("v-%d-%d", g, i)
				res, perr := host.Propose(ctx, "idem-"+key, encodeBatchTestCmd(testBatchOpBlind, key, val), nil)
				if perr != nil {
					errCh <- fmt.Errorf("Propose(%s): %w", key, perr)
					return
				}
				if res.Watermark.Index == 0 {
					errCh <- fmt.Errorf("Propose(%s): zero watermark index", key)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for perr := range errCh {
		t.Fatal(perr)
	}

	wm, err := host.Watermark()
	if err != nil {
		t.Fatalf("Watermark: %v", err)
	}
	if wm.Index != uint64(workers*perWorker) {
		t.Fatalf("expected applied watermark index %d, got %d", workers*perWorker, wm.Index)
	}
}

func TestPartitionHost_ApplyCommittedPropose_CancellationNonRecycleSafety(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "db")
	l := newBatchTestLoglet("p-pool-cancel", 1)

	applyFn := func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return []byte(fmt.Sprintf("applied-%d", env.Watermark.Index)), nil
	}
	host, err := OpenPartitionHost(ctx, PartitionHostConfig{
		PartitionID:            "p-pool-cancel",
		OwnerID:                "owner-cancel",
		DBDir:                  dbDir,
		Loglet:                 l,
		AllowNoSnapshotBackend: true,
		DefaultDBProfile:       treedb.ProfileNoWALFast,
		ApplyFunc:              applyFn,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	// Simulate an active drainer and in-flight append for index 1 so index 2
	// parks in readyApplies deterministically without arming the 2ms fallback
	// timer (which can otherwise fire and drain readyApplies[2] under -race
	// before the test observes it).
	host.opMu.Lock()
	host.inFlightAppends = 1
	host.applyDrainerActive = true
	host.opMu.Unlock()
	defer func() {
		host.opMu.Lock()
		host.inFlightAppends = 0
		host.applyDrainerActive = false
		host.opMu.Unlock()
	}()

	cancelCtx, cancel := context.WithCancel(ctx)
	env2 := replication.CommandEnvelope{
		Version: replication.EnvelopeVersionV1,
		Watermark: replication.Watermark{
			PartitionID: "p-pool-cancel",
			Epoch:       1,
			Index:       2,
		},
		Payload: []byte("cmd-2"),
	}

	doneCh := make(chan error, 1)
	go func() {
		host.opMu.Lock()
		_, aerr := host.applyCommittedProposeLocked(cancelCtx, l, env2, applyFn)
		doneCh <- aerr
	}()

	// Wait for index 2 to park in readyApplies and capture its *proposeApplyReq.
	var parkedReq *proposeApplyReq
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		host.opMu.Lock()
		parkedReq = host.readyApplies[2]
		host.opMu.Unlock()
		if parkedReq != nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if parkedReq == nil {
		cancel()
		select {
		case <-doneCh:
		case <-time.After(2 * time.Second):
		}
		t.Fatalf("index 2 never parked in readyApplies")
	}

	// Cancel index 2 while parked (no req.done sent). It must exit with
	// context.Canceled and MUST NOT recycle parkedReq back to proposeApplyReqPool.
	cancel()
	select {
	case aerr := <-doneCh:
		if !errors.Is(aerr, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", aerr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for cancelled waiter to return")
	}

	// Because canRecycle stayed false, parkedReq was NOT scrubbed or returned to
	// the pool (no ABA hazard with unlocked gap-replay minReq comparisons).
	if parkedReq.ctx != cancelCtx {
		t.Fatalf("expected non-recycled parkedReq.ctx to remain intact (not scrubbed by putProposeApplyReq)")
	}
	if parkedReq.fn == nil {
		t.Fatalf("expected non-recycled parkedReq.fn to remain intact")
	}

	// Clear simulated drainer/inFlightAppends state and verify normal applies
	// at index 1 and 2 still succeed cleanly.
	host.opMu.Lock()
	host.inFlightAppends = 0
	host.applyDrainerActive = false
	host.opMu.Unlock()

	for _, idx := range []uint64{1, 2} {
		env := replication.CommandEnvelope{
			Version: replication.EnvelopeVersionV1,
			Watermark: replication.Watermark{
				PartitionID: "p-pool-cancel",
				Epoch:       1,
				Index:       idx,
			},
			Payload: []byte(fmt.Sprintf("cmd-%d", idx)),
		}
		host.opMu.Lock()
		res, aerr := host.applyCommittedProposeLocked(ctx, l, env, applyFn)
		if aerr != nil {
			t.Fatalf("applyCommittedProposeLocked(%d): %v", idx, aerr)
		}
		if res.Watermark.Index != idx {
			t.Fatalf("expected watermark index %d, got %d", idx, res.Watermark.Index)
		}
	}
}

func BenchmarkPartitionHost_ApplyCommittedPropose(b *testing.B) {
	ctx := context.Background()
	dbDir := filepath.Join(b.TempDir(), "db")
	l := newBatchTestLoglet("p-bench-propose", 1)

	applyFn := func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return nil, nil
	}
	host, err := OpenPartitionHost(ctx, PartitionHostConfig{
		PartitionID:            "p-bench-propose",
		OwnerID:                "owner-bench",
		DBDir:                  dbDir,
		Loglet:                 l,
		AllowNoSnapshotBackend: true,
		DefaultDBProfile:       treedb.ProfileNoWALFast,
		ApplyFunc:              applyFn,
	})
	if err != nil {
		b.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	payload := []byte("bench-payload")

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := uint64(i + 1)
		env := replication.CommandEnvelope{
			Version: replication.EnvelopeVersionV1,
			Watermark: replication.Watermark{
				PartitionID: "p-bench-propose",
				Epoch:       1,
				Index:       idx,
			},
			Payload: payload,
		}
		host.opMu.Lock()
		if _, err := host.applyCommittedProposeLocked(ctx, l, env, applyFn); err != nil {
			b.Fatalf("applyCommittedProposeLocked(%d): %v", idx, err)
		}
	}
}
