package txn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

type w6ReadPathHarness struct {
	db    *treedb.DB
	store *IntentStore
	cache *ReadTSCache
	gate  *localRangeEntry
	clk   *hlc.Clock
}

func w6ReadPathSetup(tb testing.TB) *w6ReadPathHarness {
	tb.Helper()
	db, err := treedb.Open(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })

	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		tb.Fatalf("hlc.NewClock: %v", err)
	}
	store, err := NewIntentStore(IntentStoreConfig{
		DB:    db,
		Clock: clk,
	})
	if err != nil {
		tb.Fatalf("NewIntentStore: %v", err)
	}
	cache := NewReadTSCache()
	gate := &localRangeEntry{
		id:    "r0",
		store: store,
		cache: cache,
	}
	return &w6ReadPathHarness{
		db:    db,
		store: store,
		cache: cache,
		gate:  gate,
		clk:   clk,
	}
}

func w6ReadPathTS(ms int64) hlc.Timestamp {
	return hlc.Timestamp{WallTime: ms * int64(time.Millisecond), Logical: 0}
}

func w6ReadPathMVCC(tb testing.TB, ts hlc.Timestamp) uint64 {
	tb.Helper()
	v, err := ts.ToMVCCUint64()
	if err != nil {
		tb.Fatalf("ToMVCCUint64(%v): %v", ts, err)
	}
	return v
}

func w6ReadPathTxnID(n byte) TxnID {
	var id TxnID
	id[0] = 0x57 // 'W'
	id[1] = 0x06
	id[15] = n
	return id
}

func TestReadKeyWithRecoveryAndCache_DiscardFloorGuard(t *testing.T) {
	h := w6ReadPathSetup(t)
	ctx := context.Background()

	t1 := w6ReadPathTS(1000)
	t2 := w6ReadPathTS(2000)
	t3 := w6ReadPathTS(3000)
	t4 := w6ReadPathTS(4000)

	mvcc1 := w6ReadPathMVCC(t, t1)
	mvcc2 := w6ReadPathMVCC(t, t2)

	if err := h.store.MVCC().CommitAt(mvcc1, []mvcc.Mutation{
		{Key: []byte("k1"), Value: []byte("v1")},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(t1): %v", err)
	}
	if err := h.store.MVCC().AdvanceDiscardFloor(mvcc2, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("AdvanceDiscardFloor(t2): %v", err)
	}

	// Case 1: readMVCC == discardFloor < maxUncMVCC must still return ErrReadBeforeDiscardFloor.
	recEq := &TxnRecord{ID: w6ReadPathTxnID(1), Isolation: IsolationSerializable, ReadTS: t2}
	if _, _, _, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, recEq, []byte("k1"), t4); !errors.Is(err, mvcc.ErrReadBeforeDiscardFloor) {
		t.Fatalf("readMVCC == discardFloor < maxUncMVCC: err = %v, want mvcc.ErrReadBeforeDiscardFloor", err)
	}

	// Case 2: readMVCC < discardFloor < maxUncMVCC must still return ErrReadBeforeDiscardFloor.
	recLt := &TxnRecord{ID: w6ReadPathTxnID(2), Isolation: IsolationSerializable, ReadTS: t1}
	if _, _, _, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, recLt, []byte("k1"), t4); !errors.Is(err, mvcc.ErrReadBeforeDiscardFloor) {
		t.Fatalf("readMVCC < discardFloor < maxUncMVCC: err = %v, want mvcc.ErrReadBeforeDiscardFloor", err)
	}

	// Case 3: Absent key with readMVCC <= discardFloor < maxUncMVCC must also return ErrReadBeforeDiscardFloor.
	if _, _, _, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, recEq, []byte("missing"), t4); !errors.Is(err, mvcc.ErrReadBeforeDiscardFloor) {
		t.Fatalf("absent key with readMVCC <= discardFloor < maxUncMVCC: err = %v, want mvcc.ErrReadBeforeDiscardFloor", err)
	}

	// Case 4: discardFloor < readMVCC < maxUncMVCC succeeds and returns v1.
	recGt := &TxnRecord{ID: w6ReadPathTxnID(3), Isolation: IsolationSerializable, ReadTS: t3}
	val, found, commitTS, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, recGt, []byte("k1"), t4)
	if err != nil {
		t.Fatalf("discardFloor < readMVCC < maxUncMVCC: unexpected err = %v", err)
	}
	if !found || string(val) != "v1" || commitTS != t1 {
		t.Fatalf("got (%q, %v, %v), want (%q, true, %v)", string(val), found, commitTS, "v1", t1)
	}
}

func TestReadKeyWithRecoveryAndCache_SSISemantics(t *testing.T) {
	h := w6ReadPathSetup(t)
	ctx := context.Background()

	t1 := w6ReadPathTS(1000)
	t2 := w6ReadPathTS(2000)
	t3 := w6ReadPathTS(3000)
	t4 := w6ReadPathTS(4000)
	t5 := w6ReadPathTS(5000)

	mvcc1 := w6ReadPathMVCC(t, t1)
	mvcc2 := w6ReadPathMVCC(t, t2)
	mvcc4 := w6ReadPathMVCC(t, t4)
	mvcc5 := w6ReadPathMVCC(t, t5)

	longKey := append([]byte("long-key-"), bytes.Repeat([]byte("x"), 200)...)

	// Commit base versions at t1.
	if err := h.store.MVCC().CommitAt(mvcc1, []mvcc.Mutation{
		{Key: []byte("present"), Value: []byte("v1")},
		{Key: []byte("tombstone"), Value: []byte("old")},
		{Key: []byte("unc-tombstone"), Value: []byte("alive-at-t1")},
		{Key: []byte("after-window"), Value: []byte("v1-after")},
		{Key: longKey, Value: []byte("v-long")},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(t1): %v", err)
	}

	// Commit tombstone at t2 (<= readTS=t3).
	if err := h.store.MVCC().CommitAt(mvcc2, []mvcc.Mutation{
		{Key: []byte("tombstone"), Delete: true},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(t2): %v", err)
	}

	// Commit uncertainty-window versions at t4 (readTS=t3 < t4 <= maxUncTS=t4).
	if err := h.store.MVCC().CommitAt(mvcc4, []mvcc.Mutation{
		{Key: []byte("unc-present"), Value: []byte("v4")},
		{Key: []byte("unc-tombstone"), Delete: true},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(t4): %v", err)
	}

	// Commit version strictly beyond maxUncTS at t5.
	if err := h.store.MVCC().CommitAt(mvcc5, []mvcc.Mutation{
		{Key: []byte("after-window"), Value: []byte("v5-after")},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(t5): %v", err)
	}

	readerID := w6ReadPathTxnID(10)
	otherID := w6ReadPathTxnID(11)
	rec := &TxnRecord{ID: readerID, Isolation: IsolationSerializable, ReadTS: t3}

	t.Run("Present", func(t *testing.T) {
		val, found, cts, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, rec, []byte("present"), t4)
		if err != nil || !found || string(val) != "v1" || cts != t1 {
			t.Fatalf("got (%q, %v, %v, %v), want (\"v1\", true, %v, nil)", string(val), found, cts, err, t1)
		}
		if got := h.cache.MaxReadExcluding([]byte("present"), otherID); got != t3 {
			t.Fatalf("ReadTSCache = %v, want %v", got, t3)
		}
	})

	t.Run("Tombstone", func(t *testing.T) {
		val, found, cts, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, rec, []byte("tombstone"), t4)
		if err != nil || found || val != nil || !cts.IsZero() {
			t.Fatalf("got (%q, %v, %v, %v), want (nil, false, zero, nil)", string(val), found, cts, err)
		}
		if got := h.cache.MaxReadExcluding([]byte("tombstone"), otherID); got != t3 {
			t.Fatalf("ReadTSCache = %v, want %v", got, t3)
		}
	})

	t.Run("Absent", func(t *testing.T) {
		val, found, cts, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, rec, []byte("never-written"), t4)
		if err != nil || found || val != nil || !cts.IsZero() {
			t.Fatalf("got (%q, %v, %v, %v), want (nil, false, zero, nil)", string(val), found, cts, err)
		}
		if got := h.cache.MaxReadExcluding([]byte("never-written"), otherID); got != t3 {
			t.Fatalf("ReadTSCache = %v, want %v", got, t3)
		}
	})

	t.Run("LongKeyExceedingStackBuf", func(t *testing.T) {
		val, found, cts, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, rec, longKey, t4)
		if err != nil || !found || string(val) != "v-long" || cts != t1 {
			t.Fatalf("got (%q, %v, %v, %v), want (\"v-long\", true, %v, nil)", string(val), found, cts, err, t1)
		}
	})

	t.Run("VersionAfterMaxUncWindow", func(t *testing.T) {
		val, found, cts, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, rec, []byte("after-window"), t4)
		if err != nil || !found || string(val) != "v1-after" || cts != t1 {
			t.Fatalf("got (%q, %v, %v, %v), want (\"v1-after\", true, %v, nil)", string(val), found, cts, err, t1)
		}
	})

	t.Run("UncertaintyBump_Present", func(t *testing.T) {
		_, _, _, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, rec, []byte("unc-present"), t4)
		var bump *UncertaintyBumpError
		if !errors.As(err, &bump) {
			t.Fatalf("err = %v, want *UncertaintyBumpError", err)
		}
		if bump.ObservedTS != t4 {
			t.Fatalf("ObservedTS = %v, want %v", bump.ObservedTS, t4)
		}
	})

	t.Run("UncertaintyBump_Tombstone", func(t *testing.T) {
		_, _, _, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, rec, []byte("unc-tombstone"), t4)
		var bump *UncertaintyBumpError
		if !errors.As(err, &bump) {
			t.Fatalf("err = %v, want *UncertaintyBumpError", err)
		}
		if bump.ObservedTS != t4 {
			t.Fatalf("ObservedTS = %v, want %v", bump.ObservedTS, t4)
		}
	})

	t.Run("DirectReadKey_ShortAndLong", func(t *testing.T) {
		val, found, err := h.store.ReadKey(ctx, rec, []byte("present"))
		if err != nil || !found || string(val) != "v1" {
			t.Fatalf("ReadKey(present) = (%q, %v, %v), want (\"v1\", true, nil)", string(val), found, err)
		}
		val, found, err = h.store.ReadKey(ctx, rec, longKey)
		if err != nil || !found || string(val) != "v-long" {
			t.Fatalf("ReadKey(longKey) = (%q, %v, %v), want (\"v-long\", true, nil)", string(val), found, err)
		}
		val, found, err = h.store.ReadKey(ctx, rec, []byte("tombstone"))
		if err != nil || found || val != nil {
			t.Fatalf("ReadKey(tombstone) = (%q, %v, %v), want (nil, false, nil)", string(val), found, err)
		}
		val, found, err = h.store.ReadKey(ctx, rec, []byte("never-written"))
		if err != nil || found || val != nil {
			t.Fatalf("ReadKey(never-written) = (%q, %v, %v), want (nil, false, nil)", string(val), found, err)
		}
	})
}

func BenchmarkIntentStore_ReadKeySSI(b *testing.B) {
	h := w6ReadPathSetup(b)
	ctx := context.Background()

	const numKeys = 1024
	keys := make([][]byte, numKeys)
	muts := make([]mvcc.Mutation, numKeys)
	val := bytes.Repeat([]byte("v"), 64)
	for i := 0; i < numKeys; i++ {
		keys[i] = []byte(fmt.Sprintf("user/key/%06d", i))
		muts[i] = mvcc.Mutation{Key: keys[i], Value: val}
	}

	tCommit := w6ReadPathTS(1000)
	if err := h.store.MVCC().CommitAt(w6ReadPathMVCC(b, tCommit), muts, mvcc.CommitRelaxed); err != nil {
		b.Fatalf("CommitAt: %v", err)
	}

	readTS := w6ReadPathTS(2000)
	maxUncTS := w6ReadPathTS(2050)
	recSSI := &TxnRecord{
		ID:        w6ReadPathTxnID(99),
		Isolation: IsolationSerializable,
		ReadTS:    readTS,
	}
	recSI := &TxnRecord{
		ID:        w6ReadPathTxnID(100),
		Isolation: IsolationSnapshot,
		ReadTS:    readTS,
	}

	b.Run("SSI_UncertaintyWindow", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			k := keys[i&(numKeys-1)]
			v, found, _, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, recSSI, k, maxUncTS)
			if err != nil || !found || len(v) != len(val) {
				b.Fatalf("read failed: len=%d found=%v err=%v", len(v), found, err)
			}
		}
	})

	b.Run("SI_NoUncertaintyWindow", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			k := keys[i&(numKeys-1)]
			v, found, _, err := h.store.readKeyWithRecoveryAndCache(ctx, nil, h.gate, h.cache, recSI, k, hlc.Timestamp{})
			if err != nil || !found || len(v) != len(val) {
				b.Fatalf("read failed: len=%d found=%v err=%v", len(v), found, err)
			}
		}
	})

	b.Run("DirectReadKey", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			k := keys[i&(numKeys-1)]
			v, found, err := h.store.ReadKey(ctx, recSSI, k)
			if err != nil || !found || len(v) != len(val) {
				b.Fatalf("ReadKey failed: len=%d found=%v err=%v", len(v), found, err)
			}
		}
	})
}
