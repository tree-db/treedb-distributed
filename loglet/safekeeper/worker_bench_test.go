package safekeeper

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"testing"
)

func TestSKWorker_CollectDirtyKeys_OrderClearAndRetentionCap(t *testing.T) {
	w := &skWorker{}
	var single [1]string

	// Single-key fast path does not grow w.dirtyKeys.
	dirty1 := map[string]*skGroup{"part-01/epoch-1": {}}
	got1 := w.collectDirtyKeys(dirty1, &single)
	if len(got1) != 1 || got1[0] != "part-01/epoch-1" {
		t.Fatalf("single dirty key = %v, want [part-01/epoch-1]", got1)
	}
	w.releaseDirtyKeys(len(got1))
	if cap(w.dirtyKeys) != 0 {
		t.Fatalf("single-key fast path unexpectedly allocated dirtyKeys cap=%d", cap(w.dirtyKeys))
	}

	// Multi-key path matches slices.Sorted(maps.Keys(dirty)) deterministically
	// and clears retained string references on release.
	dirtyMulti := map[string]*skGroup{
		"part-09/e1": {},
		"part-02/e1": {},
		"part-05/e1": {},
		"part-01/e1": {},
	}
	wantMulti := slices.Sorted(maps.Keys(dirtyMulti))
	gotMulti := w.collectDirtyKeys(dirtyMulti, &single)
	if !slices.Equal(gotMulti, wantMulti) {
		t.Fatalf("multi dirty keys = %v, want %v", gotMulti, wantMulti)
	}
	w.releaseDirtyKeys(len(gotMulti))
	if len(w.dirtyKeys) != 0 {
		t.Fatalf("dirtyKeys len after release = %d, want 0", len(w.dirtyKeys))
	}
	// Verify backing array slots were cleared so strings are not pinned.
	backing := w.dirtyKeys[:cap(w.dirtyKeys)]
	for i, s := range backing {
		if s != "" {
			t.Fatalf("dirtyKeys backing[%d] = %q, want empty after clear", i, s)
		}
	}

	// Oversized burst (> maxWorkerScratchCap) drops backing slice on release.
	dirtyHuge := make(map[string]*skGroup, maxWorkerScratchCap+64)
	for i := 0; i < maxWorkerScratchCap+64; i++ {
		dirtyHuge[fmt.Sprintf("part-%05d", i)] = &skGroup{}
	}
	gotHuge := w.collectDirtyKeys(dirtyHuge, &single)
	if len(gotHuge) != len(dirtyHuge) {
		t.Fatalf("huge dirty keys len = %d, want %d", len(gotHuge), len(dirtyHuge))
	}
	w.releaseDirtyKeys(len(gotHuge))
	if w.dirtyKeys != nil {
		t.Fatalf("oversized dirtyKeys was not dropped (cap=%d)", cap(w.dirtyKeys))
	}
}

func TestSKWorker_CollectPendingReadKeys_OrderAndRetentionCap(t *testing.T) {
	w := &skWorker{}
	var single [1]readCtxKey

	mkKey := func(v uint64) readCtxKey {
		var k readCtxKey
		binary.BigEndian.PutUint64(k[:], v)
		return k
	}

	// Single-key fast path does not allocate w.pendingReadKeys.
	p1 := map[readCtxKey]*pendingRead{mkKey(42): {}}
	got1 := w.collectPendingReadKeys(p1, &single)
	if len(got1) != 1 || got1[0] != mkKey(42) {
		t.Fatalf("single pending read key = %v, want 42", got1)
	}
	w.releasePendingReadKeys(len(got1))
	if cap(w.pendingReadKeys) != 0 {
		t.Fatalf("single-key fast path unexpectedly allocated pendingReadKeys cap=%d", cap(w.pendingReadKeys))
	}

	// Multi-key path matches sortedPendingReadKeys byte-lexicographically.
	pMulti := map[readCtxKey]*pendingRead{
		mkKey(99): {},
		mkKey(3):  {},
		mkKey(17): {},
		mkKey(1):  {},
	}
	wantMulti := sortedPendingReadKeys(pMulti)
	gotMulti := w.collectPendingReadKeys(pMulti, &single)
	if !slices.EqualFunc(gotMulti, wantMulti, func(a, b readCtxKey) bool { return bytes.Equal(a[:], b[:]) }) {
		t.Fatalf("multi pending read keys = %v, want %v", gotMulti, wantMulti)
	}
	w.releasePendingReadKeys(len(gotMulti))
	if len(w.pendingReadKeys) != 0 {
		t.Fatalf("pendingReadKeys len after release = %d, want 0", len(w.pendingReadKeys))
	}

	// Oversized burst (> maxWorkerScratchCap) drops backing slice on release.
	pHuge := make(map[readCtxKey]*pendingRead, maxWorkerScratchCap+32)
	for i := 0; i < maxWorkerScratchCap+32; i++ {
		pHuge[mkKey(uint64(i))] = &pendingRead{}
	}
	gotHuge := w.collectPendingReadKeys(pHuge, &single)
	if len(gotHuge) != len(pHuge) {
		t.Fatalf("huge pending read keys len = %d, want %d", len(gotHuge), len(pHuge))
	}
	w.releasePendingReadKeys(len(gotHuge))
	if w.pendingReadKeys != nil {
		t.Fatalf("oversized pendingReadKeys was not dropped (cap=%d)", cap(w.pendingReadKeys))
	}
}

func BenchmarkSKWorker_CollectDirtyKeys(b *testing.B) {
	for _, n := range []int{1, 8, 64} {
		dirty := make(map[string]*skGroup, n)
		for i := 0; i < n; i++ {
			dirty[fmt.Sprintf("part-%04d/epoch-1", i)] = &skGroup{}
		}
		b.Run(fmt.Sprintf("legacy_sorted_n%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				keys := slices.Sorted(maps.Keys(dirty))
				if len(keys) != n {
					b.Fatal("unexpected len")
				}
			}
		})
		b.Run(fmt.Sprintf("worker_scratch_n%d", n), func(b *testing.B) {
			w := &skWorker{}
			var single [1]string
			b.ReportAllocs()
			for b.Loop() {
				keys := w.collectDirtyKeys(dirty, &single)
				if len(keys) != n {
					b.Fatal("unexpected len")
				}
				w.releaseDirtyKeys(len(keys))
			}
		})
	}
}

func BenchmarkSKWorker_CollectPendingReadKeys(b *testing.B) {
	mkKey := func(v uint64) readCtxKey {
		var k readCtxKey
		binary.BigEndian.PutUint64(k[:], v)
		return k
	}
	for _, n := range []int{1, 8, 64} {
		pending := make(map[readCtxKey]*pendingRead, n)
		for i := 0; i < n; i++ {
			pending[mkKey(uint64(i))] = &pendingRead{}
		}
		b.Run(fmt.Sprintf("legacy_sorted_n%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				keys := sortedPendingReadKeys(pending)
				if len(keys) != n {
					b.Fatal("unexpected len")
				}
			}
		})
		b.Run(fmt.Sprintf("worker_scratch_n%d", n), func(b *testing.B) {
			w := &skWorker{}
			var single [1]readCtxKey
			b.ReportAllocs()
			for b.Loop() {
				keys := w.collectPendingReadKeys(pending, &single)
				if len(keys) != n {
					b.Fatal("unexpected len")
				}
				w.releasePendingReadKeys(len(keys))
			}
		})
	}
}
