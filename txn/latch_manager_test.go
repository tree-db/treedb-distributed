package txn

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func assertLatchManagerClean(t *testing.T, lm *LatchManager) {
	t.Helper()
	if snap := lm.spansSnap.Load(); snap != nil {
		t.Fatalf("spansSnap = %v, want nil", *snap)
	}
	lm.spanMu.Lock()
	nSpans := len(lm.spans)
	lm.spanMu.Unlock()
	if nSpans != 0 {
		t.Fatalf("len(spans) = %d, want 0", nSpans)
	}
	for i := range lm.stripes {
		st := &lm.stripes[i]
		if aw := st.activeWriters.Load(); aw != 0 {
			t.Fatalf("stripe[%d].activeWriters = %d, want 0", i, aw)
		}
		if ar := st.activeReaders.Load(); ar != 0 {
			t.Fatalf("stripe[%d].activeReaders = %d, want 0", i, ar)
		}
		st.mu.Lock()
		w, r, ww := st.writer, st.readers, st.waitingWriters
		st.mu.Unlock()
		if w || r != 0 || ww != 0 {
			t.Fatalf("stripe[%d] dirty: writer=%v readers=%d waitingWriters=%d", i, w, r, ww)
		}
	}
}

func TestLatchManager_COWSpanSnapshotLifecycle(t *testing.T) {
	ctx := context.Background()
	lm := NewLatchManager(nil)
	assertLatchManagerClean(t, lm)

	s1, err := lm.AcquireSpan(ctx, []byte("m/00"), []byte("m/99"), false)
	if err != nil {
		t.Fatalf("AcquireSpan s1: %v", err)
	}
	snap1 := lm.spansSnap.Load()
	if snap1 == nil || len(*snap1) != 1 {
		t.Fatalf("spansSnap after s1 = %v, want len 1", snap1)
	}

	// Disjoint point write and multi-point write must succeed lock-free against spanMu.
	pw, err := lm.AcquirePoint(ctx, []byte("a/01"), true)
	if err != nil {
		t.Fatalf("AcquirePoint disjoint: %v", err)
	}
	pw.Release()

	mpw, err := lm.AcquirePoints(ctx, [][]byte{[]byte("a/02"), []byte("z/01"), []byte("z/02")}, true)
	if err != nil {
		t.Fatalf("AcquirePoints disjoint: %v", err)
	}
	mpw.Release()

	// Second overlapping read span coexists and publishes a fresh COW slice.
	s2, err := lm.AcquireSpan(ctx, []byte("m/10"), []byte("m/50"), false)
	if err != nil {
		t.Fatalf("AcquireSpan s2: %v", err)
	}
	snap2 := lm.spansSnap.Load()
	if snap2 == nil || len(*snap2) != 2 {
		t.Fatalf("spansSnap after s2 = %v, want len 2", snap2)
	}
	if snap1 == snap2 {
		t.Fatalf("expected distinct COW snapshot pointer after second span insert")
	}
	if len(*snap1) != 1 {
		t.Fatalf("old COW snapshot mutated: len(*snap1) = %d, want 1", len(*snap1))
	}

	s1.Release()
	snap3 := lm.spansSnap.Load()
	if snap3 == nil || len(*snap3) != 1 {
		t.Fatalf("spansSnap after s1 release = %v, want len 1", snap3)
	}

	s2.Release()
	assertLatchManagerClean(t, lm)
}

func TestLatchManager_IdleStripeSkip(t *testing.T) {
	ctx := context.Background()
	lm := NewLatchManager(nil)

	// Hold a point reader on key "k/1".
	pr, err := lm.AcquirePoint(ctx, []byte("k/1"), false)
	if err != nil {
		t.Fatalf("AcquirePoint reader: %v", err)
	}
	s := hashLatchKey([]byte("k/1"))
	if got := lm.stripes[s].activeReaders.Load(); got != 1 {
		t.Fatalf("activeReaders = %d, want 1", got)
	}
	if got := lm.stripes[s].activeWriters.Load(); got != 0 {
		t.Fatalf("activeWriters = %d, want 0", got)
	}

	// Read span must skip stripes with zero activeWriters (even with activeReaders > 0).
	rs, err := lm.AcquireSpan(ctx, []byte("k/0"), []byte("k/9"), false)
	if err != nil {
		t.Fatalf("AcquireSpan(read) with active point reader: %v", err)
	}
	rs.Release()

	// Write span must NOT skip a stripe with activeReaders > 0; it must wait until pr releases.
	wsDone := make(chan LatchGuard, 1)
	wsErr := make(chan error, 1)
	go func() {
		g, err := lm.AcquireSpan(ctx, []byte("k/0"), []byte("k/9"), true)
		if err != nil {
			wsErr <- err
			return
		}
		wsDone <- g
	}()

	select {
	case g := <-wsDone:
		g.Release()
		t.Fatalf("AcquireSpan(write) succeeded while point reader still held")
	case err := <-wsErr:
		t.Fatalf("AcquireSpan(write) unexpected error: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	pr.Release()
	select {
	case g := <-wsDone:
		g.Release()
	case err := <-wsErr:
		t.Fatalf("AcquireSpan(write) error after reader release: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatalf("AcquireSpan(write) timed out after reader release")
	}

	// Hold a point writer; read span must wait until writer releases.
	pw, err := lm.AcquirePoint(ctx, []byte("k/2"), true)
	if err != nil {
		t.Fatalf("AcquirePoint writer: %v", err)
	}
	rsDone := make(chan LatchGuard, 1)
	rsErr := make(chan error, 1)
	go func() {
		g, err := lm.AcquireSpan(ctx, []byte("k/0"), []byte("k/9"), false)
		if err != nil {
			rsErr <- err
			return
		}
		rsDone <- g
	}()

	select {
	case g := <-rsDone:
		g.Release()
		t.Fatalf("AcquireSpan(read) succeeded while point writer still held")
	case err := <-rsErr:
		t.Fatalf("AcquireSpan(read) unexpected error: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	pw.Release()
	select {
	case g := <-rsDone:
		g.Release()
	case err := <-rsErr:
		t.Fatalf("AcquireSpan(read) error after writer release: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatalf("AcquireSpan(read) timed out after writer release")
	}

	assertLatchManagerClean(t, lm)
}

func TestLatchManager_ContextCancelZeroLeak(t *testing.T) {
	bg := context.Background()
	lm := NewLatchManager(nil)

	// 1. AcquirePoint blocked on conflicting read span -> cancel.
	rs, err := lm.AcquireSpan(bg, []byte("a"), []byte("z"), false)
	if err != nil {
		t.Fatalf("AcquireSpan: %v", err)
	}
	ctx1, cancel1 := context.WithTimeout(bg, 25*time.Millisecond)
	defer cancel1()
	if _, err := lm.AcquirePoint(ctx1, []byte("m"), true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AcquirePoint err = %v, want DeadlineExceeded", err)
	}

	// 2. AcquirePoints blocked on conflicting read span -> cancel.
	ctx2, cancel2 := context.WithTimeout(bg, 25*time.Millisecond)
	defer cancel2()
	if _, err := lm.AcquirePoints(ctx2, [][]byte{[]byte("0"), []byte("m"), []byte("~")}, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AcquirePoints span conflict err = %v, want DeadlineExceeded", err)
	}
	rs.Release()
	assertLatchManagerClean(t, lm)

	// 3. AcquirePoints blocked mid-stripe acquisition -> cancel must roll back earlier stripes.
	// Pick two keys on distinct stripes where stripe(kHi) > stripe(kLo).
	var kLo, kHi []byte
	for i := 0; i < 1000 && kHi == nil; i++ {
		cand := []byte(fmt.Sprintf("rollback/%04d", i))
		s := hashLatchKey(cand)
		if kLo == nil {
			kLo = cand
			continue
		}
		if s > hashLatchKey(kLo) {
			kHi = cand
		} else if s < hashLatchKey(kLo) {
			kHi = kLo
			kLo = cand
		}
	}
	blocker, err := lm.AcquirePoint(bg, kHi, true)
	if err != nil {
		t.Fatalf("AcquirePoint blocker: %v", err)
	}
	ctx3, cancel3 := context.WithTimeout(bg, 25*time.Millisecond)
	defer cancel3()
	if _, err := lm.AcquirePoints(ctx3, [][]byte{kLo, kHi}, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AcquirePoints mid-stripe err = %v, want DeadlineExceeded", err)
	}
	// kLo stripe must have been rolled back immediately.
	if aw := lm.stripes[hashLatchKey(kLo)].activeWriters.Load(); aw != 0 {
		t.Fatalf("kLo activeWriters after rollback = %d, want 0", aw)
	}
	blocker.Release()
	assertLatchManagerClean(t, lm)

	// 4. AcquireSpan blocked mid-drain on a held point writer -> cancel must clean up span and counters.
	pw, err := lm.AcquirePoint(bg, []byte("drain/key"), true)
	if err != nil {
		t.Fatalf("AcquirePoint pw: %v", err)
	}
	ctx4, cancel4 := context.WithTimeout(bg, 25*time.Millisecond)
	defer cancel4()
	if _, err := lm.AcquireSpan(ctx4, []byte("a"), []byte("z"), false); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AcquireSpan drain cancel err = %v, want DeadlineExceeded", err)
	}
	pw.Release()
	assertLatchManagerClean(t, lm)
}

func TestLatchManager_LinearizabilityStress(t *testing.T) {
	const numKeys = 16
	keys := make([][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = []byte(fmt.Sprintf("k/%02d", i))
	}

	lm := NewLatchManager(nil)
	var pointWriters [numKeys]atomic.Int32
	var pointReaders [numKeys]atomic.Int32
	var spanWriters [numKeys]atomic.Int32
	var spanReaders [numKeys]atomic.Int32

	var errOnce sync.Once
	var firstErr error
	recordErr := func(msg string) {
		errOnce.Do(func() {
			firstErr = errors.New(msg)
		})
	}

	const duration = 600 * time.Millisecond
	deadline := time.Now().Add(duration)
	var wg sync.WaitGroup

	// Point writers (single-key).
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			ctx := context.Background()
			for time.Now().Before(deadline) {
				idx := rng.Intn(numKeys)
				guard, err := lm.AcquirePoint(ctx, keys[idx], true)
				if err != nil {
					recordErr(fmt.Sprintf("point writer err: %v", err))
					return
				}
				pw := pointWriters[idx].Add(1)
				if pw != 1 || pointReaders[idx].Load() != 0 || spanReaders[idx].Load() != 0 || spanWriters[idx].Load() != 0 {
					recordErr(fmt.Sprintf("point writer linearizability violation on k/%02d: pw=%d pr=%d sr=%d sw=%d",
						idx, pw, pointReaders[idx].Load(), spanReaders[idx].Load(), spanWriters[idx].Load()))
				}
				runtime.Gosched()
				pointWriters[idx].Add(-1)
				guard.Release()
			}
		}(100 + int64(g))
	}

	// Multi-key point writers.
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			ctx := context.Background()
			for time.Now().Before(deadline) {
				a := rng.Intn(numKeys)
				b := rng.Intn(numKeys)
				c := rng.Intn(numKeys)
				seen := make(map[int]struct{}, 3)
				var idxs []int
				var ks [][]byte
				for _, idx := range []int{a, b, c} {
					if _, ok := seen[idx]; !ok {
						seen[idx] = struct{}{}
						idxs = append(idxs, idx)
						ks = append(ks, keys[idx])
					}
				}
				guard, err := lm.AcquirePoints(ctx, ks, true)
				if err != nil {
					recordErr(fmt.Sprintf("multi-point writer err: %v", err))
					return
				}
				for _, idx := range idxs {
					pw := pointWriters[idx].Add(1)
					if pw != 1 || pointReaders[idx].Load() != 0 || spanReaders[idx].Load() != 0 || spanWriters[idx].Load() != 0 {
						recordErr(fmt.Sprintf("multi-point writer violation on k/%02d: pw=%d pr=%d sr=%d sw=%d",
							idx, pw, pointReaders[idx].Load(), spanReaders[idx].Load(), spanWriters[idx].Load()))
					}
				}
				runtime.Gosched()
				for _, idx := range idxs {
					pointWriters[idx].Add(-1)
				}
				guard.Release()
			}
		}(200 + int64(g))
	}

	// Point readers.
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			ctx := context.Background()
			for time.Now().Before(deadline) {
				idx := rng.Intn(numKeys)
				guard, err := lm.AcquirePoint(ctx, keys[idx], false)
				if err != nil {
					recordErr(fmt.Sprintf("point reader err: %v", err))
					return
				}
				pointReaders[idx].Add(1)
				if pointWriters[idx].Load() != 0 || spanWriters[idx].Load() != 0 {
					recordErr(fmt.Sprintf("point reader violation on k/%02d: pw=%d sw=%d",
						idx, pointWriters[idx].Load(), spanWriters[idx].Load()))
				}
				runtime.Gosched()
				pointReaders[idx].Add(-1)
				guard.Release()
			}
		}(300 + int64(g))
	}

	// Read spans and write spans.
	for g := 0; g < 4; g++ {
		wg.Add(1)
		isWrite := g%2 == 1
		go func(seed int64, write bool) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			ctx := context.Background()
			for time.Now().Before(deadline) {
				lo := rng.Intn(numKeys - 1)
				hi := lo + 2 + rng.Intn(numKeys-lo-1)
				if hi > numKeys {
					hi = numKeys
				}
				start := keys[lo]
				var end []byte
				if hi < numKeys {
					end = keys[hi]
				} else {
					end = []byte("k/99")
				}
				guard, err := lm.AcquireSpan(ctx, start, end, write)
				if err != nil {
					recordErr(fmt.Sprintf("span(write=%v) err: %v", write, err))
					return
				}
				if write {
					for idx := lo; idx < hi; idx++ {
						sw := spanWriters[idx].Add(1)
						if sw != 1 || pointWriters[idx].Load() != 0 || pointReaders[idx].Load() != 0 || spanReaders[idx].Load() != 0 {
							recordErr(fmt.Sprintf("write span violation on k/%02d: sw=%d pw=%d pr=%d sr=%d",
								idx, sw, pointWriters[idx].Load(), pointReaders[idx].Load(), spanReaders[idx].Load()))
						}
					}
					runtime.Gosched()
					for idx := lo; idx < hi; idx++ {
						spanWriters[idx].Add(-1)
					}
				} else {
					for idx := lo; idx < hi; idx++ {
						spanReaders[idx].Add(1)
						if pointWriters[idx].Load() != 0 || spanWriters[idx].Load() != 0 {
							recordErr(fmt.Sprintf("read span violation on k/%02d: pw=%d sw=%d",
								idx, pointWriters[idx].Load(), spanWriters[idx].Load()))
						}
					}
					runtime.Gosched()
					for idx := lo; idx < hi; idx++ {
						spanReaders[idx].Add(-1)
					}
				}
				guard.Release()
			}
		}(400+int64(g), isWrite)
	}

	// Context-cancelling contenders to stress cancellation rollback under live load.
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for time.Now().Before(deadline) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(1+rng.Intn(4))*time.Millisecond)
				switch rng.Intn(3) {
				case 0:
					if guard, err := lm.AcquirePoint(ctx, keys[rng.Intn(numKeys)], rng.Intn(2) == 0); err == nil {
						guard.Release()
					}
				case 1:
					k1 := keys[rng.Intn(numKeys)]
					k2 := keys[rng.Intn(numKeys)]
					if guard, err := lm.AcquirePoints(ctx, [][]byte{k1, k2}, true); err == nil {
						guard.Release()
					}
				case 2:
					if guard, err := lm.AcquireSpan(ctx, keys[0], []byte("k/99"), rng.Intn(2) == 0); err == nil {
						guard.Release()
					}
				}
				cancel()
			}
		}(500 + int64(g))
	}

	wg.Wait()
	if firstErr != nil {
		t.Fatal(firstErr)
	}
	assertLatchManagerClean(t, lm)
}

func BenchmarkLatchManager_PointWritersWithActiveReadSpan(b *testing.B) {
	ctx := context.Background()

	b.Run("DisjointPointWriters_ActiveReadSpan", func(b *testing.B) {
		lm := NewLatchManager(nil)
		spanGuard, err := lm.AcquireSpan(ctx, []byte("scan/0000"), []byte("scan/9999"), false)
		if err != nil {
			b.Fatal(err)
		}
		defer spanGuard.Release()

		var gSeq atomic.Uint64
		p := 64 / runtime.GOMAXPROCS(0)
		if p < 1 {
			p = 1
		}
		b.SetParallelism(p)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			id := gSeq.Add(1)
			key := []byte(fmt.Sprintf("bench/writer/goroutine-%04d", id))
			for pb.Next() {
				g, err := lm.AcquirePoint(ctx, key, true)
				if err != nil {
					b.Fatal(err)
				}
				g.Release()
			}
		})
		b.StopTimer()
	})

	b.Run("DisjointMultiPointWriters_ActiveReadSpan", func(b *testing.B) {
		lm := NewLatchManager(nil)
		spanGuard, err := lm.AcquireSpan(ctx, []byte("scan/0000"), []byte("scan/9999"), false)
		if err != nil {
			b.Fatal(err)
		}
		defer spanGuard.Release()

		var gSeq atomic.Uint64
		p := 64 / runtime.GOMAXPROCS(0)
		if p < 1 {
			p = 1
		}
		b.SetParallelism(p)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			id := gSeq.Add(1)
			keys := [][]byte{
				[]byte(fmt.Sprintf("bench/mwriter/a-%04d", id)),
				[]byte(fmt.Sprintf("bench/mwriter/b-%04d", id)),
				[]byte(fmt.Sprintf("bench/mwriter/c-%04d", id)),
			}
			for pb.Next() {
				g, err := lm.AcquirePoints(ctx, keys, true)
				if err != nil {
					b.Fatal(err)
				}
				g.Release()
			}
		})
		b.StopTimer()
	})

	b.Run("AcquireReadSpan_IdleStripes", func(b *testing.B) {
		lm := NewLatchManager(nil)
		start := []byte("scan/a")
		end := []byte("scan/z")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			g, err := lm.AcquireSpan(ctx, start, end, false)
			if err != nil {
				b.Fatal(err)
			}
			g.Release()
		}
	})

	b.Run("AcquireWriteSpan_IdleStripes", func(b *testing.B) {
		lm := NewLatchManager(nil)
		start := []byte("scan/a")
		end := []byte("scan/z")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			g, err := lm.AcquireSpan(ctx, start, end, true)
			if err != nil {
				b.Fatal(err)
			}
			g.Release()
		}
	})
}

func TestLatchManager_COWSpanSnapshotOverflowTransitions(t *testing.T) {
	lm := NewLatchManager(nil)
	ctx := context.Background()

	if snap := lm.spansSnap.Load(); snap != nil {
		t.Fatalf("initial spansSnap = %p, want nil", snap)
	}

	// Acquire maxFastSpanSnapshot shared read spans over ["a", "m"): fast COW path stays active.
	guards := make([]LatchGuard, 0, maxFastSpanSnapshot+1)
	for i := 0; i < maxFastSpanSnapshot; i++ {
		g, err := lm.AcquireSpan(ctx, []byte("a"), []byte("m"), false)
		if err != nil {
			t.Fatalf("AcquireSpan(%d): %v", i, err)
		}
		guards = append(guards, g)
	}
	snapAtCap := lm.spansSnap.Load()
	if snapAtCap == nil || snapAtCap == &spansSnapOverflow || len(*snapAtCap) != maxFastSpanSnapshot {
		t.Fatalf("spansSnap at cap = %p (len=%d), want fast snapshot of len %d", snapAtCap, func() int {
			if snapAtCap == nil {
				return 0
			}
			return len(*snapAtCap)
		}(), maxFastSpanSnapshot)
	}

	// Crossing maxFastSpanSnapshot publishes the distinct overflow sentinel.
	gOver, err := lm.AcquireSpan(ctx, []byte("a"), []byte("m"), false)
	if err != nil {
		t.Fatalf("AcquireSpan(overflow): %v", err)
	}
	if snap := lm.spansSnap.Load(); snap != &spansSnapOverflow {
		t.Fatalf("spansSnap above cap = %p, want &spansSnapOverflow (%p)", snap, &spansSnapOverflow)
	}

	// While in overflow: disjoint point write and multi-point write succeed immediately.
	pg, err := lm.AcquirePoint(ctx, []byte("z1"), true)
	if err != nil {
		t.Fatalf("disjoint AcquirePoint during overflow: %v", err)
	}
	pg.Release()

	mpg, err := lm.AcquirePoints(ctx, [][]byte{[]byte("z2"), []byte("z3")}, true)
	if err != nil {
		t.Fatalf("disjoint AcquirePoints during overflow: %v", err)
	}
	mpg.Release()

	// While in overflow: overlapping point write and multi-point write block until ctx expires.
	shortCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := lm.AcquirePoint(shortCtx, []byte("b1"), true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("overlapping AcquirePoint during overflow err = %v, want DeadlineExceeded", err)
	}
	shortCtx2, cancel2 := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel2()
	if _, err := lm.AcquirePoints(shortCtx2, [][]byte{[]byte("z4"), []byte("b2")}, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("overlapping AcquirePoints during overflow err = %v, want DeadlineExceeded", err)
	}

	// Releasing back to maxFastSpanSnapshot restores the fast COW snapshot.
	gOver.Release()
	snapBack := lm.spansSnap.Load()
	if snapBack == nil || snapBack == &spansSnapOverflow || len(*snapBack) != maxFastSpanSnapshot {
		t.Fatalf("spansSnap after returning to cap = %p, want fast snapshot of len %d", snapBack, maxFastSpanSnapshot)
	}

	// Releasing all remaining spans restores nil empty state.
	for _, g := range guards {
		g.Release()
	}
	if snap := lm.spansSnap.Load(); snap != nil {
		t.Fatalf("spansSnap after releasing all spans = %p, want nil", snap)
	}
}
