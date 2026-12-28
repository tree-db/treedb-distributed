package txn

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	treedb "treedb.dev"

	"github.com/tree-db/treedb-distributed/hlc"
)

type w8StagePreventHarness struct {
	db    *treedb.DB
	store *IntentStore
	cache *ReadTSCache
	gate  *localRangeEntry
	clk   *hlc.Clock
}

func w8StagePreventSetup(tb testing.TB) *w8StagePreventHarness {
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
	return &w8StagePreventHarness{
		db:    db,
		store: store,
		cache: cache,
		gate:  gate,
		clk:   clk,
	}
}

func w8StagePreventTS(ms int64) hlc.Timestamp {
	return hlc.Timestamp{WallTime: ms * int64(time.Millisecond), Logical: 0}
}

func w8StagePreventTxnID(n byte) TxnID {
	var id TxnID
	id[0] = 0x57 // 'W'
	id[1] = 0x08
	id[15] = n
	return id
}

func w8StagePreventMakeTxn(n byte, anchor []byte, readMS, commitMS int64) *TxnRecord {
	return &TxnRecord{
		ID:        w8StagePreventTxnID(n),
		Epoch:     3,
		Priority:  42,
		AnchorKey: anchor,
		State:     TxnStaging,
		ReadTS:    w8StagePreventTS(readMS),
		CommitTS:  w8StagePreventTS(commitMS),
	}
}

func w8StagePreventMergeReference(existing, txnParticipants [][]byte, norm []WriteIntent) [][]byte {
	out := txnParticipants
	if existing != nil {
		out = mergeParticipants(existing, out)
	}
	for i := range norm {
		out = mergeParticipants(out, [][]byte{norm[i].Key})
	}
	return out
}

func w8StagePreventAssertBytesSlicesEqual(t *testing.T, got, want [][]byte) {
	t.Helper()
	if (got == nil) != (want == nil) {
		t.Fatalf("nil mismatch: got=%v want=%v", got, want)
	}
	if len(got) != len(want) {
		t.Fatalf("len=%d, want %d (got=%q want=%q)", len(got), len(want), got, want)
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("idx=%d got=%q want=%q", i, got[i], want[i])
		}
	}
}

func TestW8StagePrevent_MergeParticipantsWithIntentsParity(t *testing.T) {
	cases := []struct {
		name     string
		existing [][]byte
		txnParts [][]byte
		norm     []WriteIntent
	}{
		{
			name: "all_nil",
		},
		{
			name:     "all_empty_entries",
			existing: [][]byte{nil, {}},
			txnParts: [][]byte{{}},
			norm:     []WriteIntent{{Key: nil}, {Key: []byte{}}},
		},
		{
			name:     "existing_nil_dedups_txn_and_norm",
			existing: nil,
			txnParts: [][]byte{nil, []byte("a"), []byte("b"), []byte("a"), {}},
			norm: []WriteIntent{
				{Key: []byte("b")},
				{Key: []byte("c")},
				{Key: []byte("a")},
			},
		},
		{
			name:     "total_exact_8_linear_path",
			existing: [][]byte{[]byte("e1"), nil, []byte("e2")},
			txnParts: [][]byte{[]byte("e2"), []byte("t1")},
			norm: []WriteIntent{
				{Key: []byte("t1")},
				{Key: []byte("n1")},
				{Key: []byte("e1")},
			},
		},
		{
			name:     "total_exact_9_map_path",
			existing: [][]byte{[]byte("e1"), []byte("e2"), []byte("e3")},
			txnParts: [][]byte{[]byte("e2"), []byte("t1"), []byte("t2")},
			norm: []WriteIntent{
				{Key: []byte("t1")},
				{Key: []byte("n1")},
				{Key: []byte("n2")},
			},
		},
		{
			name:     "large_dups_across_all_three_sources",
			existing: [][]byte{nil, []byte("k0"), []byte("k1"), []byte("k2"), []byte("k3"), []byte("k1")},
			txnParts: [][]byte{{}, []byte("k3"), []byte("k4"), []byte("k5"), []byte("k0")},
			norm: []WriteIntent{
				{Key: []byte("k5")},
				{Key: []byte("k6")},
				{Key: []byte("k2")},
				{Key: []byte("k7")},
				{Key: []byte("k8")},
				{Key: []byte{}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mergeParticipantsWithIntents(tc.existing, tc.txnParts, tc.norm)
			want := w8StagePreventMergeReference(tc.existing, tc.txnParts, tc.norm)
			// For all_nil with len(norm)==0, reference returns nil and new returns nil.
			w8StagePreventAssertBytesSlicesEqual(t, got, want)
		})
	}

	t.Run("clone_isolation_linear_and_map", func(t *testing.T) {
		for _, extra := range []int{0, 6} {
			e := []byte("e1")
			tp := []byte("t1")
			nk := []byte("n1")
			existing := [][]byte{e}
			txnParts := [][]byte{tp}
			norm := []WriteIntent{{Key: nk}}
			for i := 0; i < extra; i++ {
				norm = append(norm, WriteIntent{Key: []byte(fmt.Sprintf("x%d", i))})
			}
			got := mergeParticipantsWithIntents(existing, txnParts, norm)
			e[0] = 'X'
			tp[0] = 'Y'
			nk[0] = 'Z'
			if string(got[0]) != "e1" || string(got[1]) != "t1" || string(got[2]) != "n1" {
				t.Fatalf("extra=%d clone mutated: got=%q", extra, got)
			}
		}
	})
}

func TestW8StagePrevent_HasPreventIntentGuard(t *testing.T) {
	ctx := context.Background()
	h := w8StagePreventSetup(t)
	txnID := w8StagePreventTxnID(41)
	otherID := w8StagePreventTxnID(42)

	// Cover short keys as well as keys around and above 99 bytes (128 - 29B header).
	keys := []struct {
		name string
		key  []byte
	}{
		{name: "short", key: []byte("k1")},
		{name: "inline_99", key: bytes.Repeat([]byte("a"), 99)},
		{name: "spill_100", key: bytes.Repeat([]byte("b"), 100)},
		{name: "spill_256", key: bytes.Repeat([]byte("c"), 256)},
	}

	for _, tc := range keys {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := h.store.HasPreventIntentGuard(txnID, tc.key); err != nil || got {
				t.Fatalf("before write: got=%v err=%v, want false/nil", got, err)
			}
			if err := h.store.WritePreventIntentGuard(ctx, txnID, tc.key); err != nil {
				t.Fatalf("WritePreventIntentGuard: %v", err)
			}
			if got, err := h.store.HasPreventIntentGuard(txnID, tc.key); err != nil || !got {
				t.Fatalf("after write: got=%v err=%v, want true/nil", got, err)
			}
			if got, err := h.store.HasPreventIntentGuard(otherID, tc.key); err != nil || got {
				t.Fatalf("other txn: got=%v err=%v, want false/nil", got, err)
			}
			wantEnc := append([]byte("\x00sys/prevent/"), txnID[:]...)
			wantEnc = append(wantEnc, tc.key...)
			if gotEnc := EncodePreventIntentKey(txnID, tc.key); !bytes.Equal(wantEnc, gotEnc) {
				t.Fatalf("PreventIntentKey bytes changed: got=%q want=%q", gotEnc, wantEnc)
			}
		})
	}
}

func TestW8StagePrevent_StageAnchorReuseExistingStaging(t *testing.T) {
	ctx := context.Background()
	h := w8StagePreventSetup(t)
	anchor := []byte("w8/anchor")

	// Initial stage creates STAGING record with 3 participants.
	txn1 := w8StagePreventMakeTxn(51, anchor, 100, 120)
	txn1.Participants = [][]byte{[]byte("w8/init-dup"), []byte("w8/init-dup"), {}}
	intents1 := []WriteIntent{
		{Key: []byte("w8/k1"), Value: []byte("v1")},
		{Key: []byte("w8/k2"), Value: []byte("v2")},
	}
	if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn1, intents1, true); err != nil {
		t.Fatalf("initial stageIntentBatchWithCache: %v", err)
	}

	// Second stage at higher epoch reuses existing STAGING record and merges participants.
	txn2 := w8StagePreventMakeTxn(51, anchor, 100, 140)
	txn2.Epoch = 4
	txn2.Participants = [][]byte{[]byte("w8/k2"), []byte("w8/t2")}
	intents2 := []WriteIntent{
		{Key: []byte("w8/k1"), Value: []byte("v1-v2")},
		{Key: []byte("w8/k3"), Value: []byte("v3")},
		{Key: []byte("w8/k4"), Value: []byte("v4")},
		{Key: []byte("w8/k5"), Value: []byte("v5")},
		{Key: []byte("w8/k6"), Value: []byte("v6")},
	}
	gotTS, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn2, intents2, true)
	if err != nil {
		t.Fatalf("second stageIntentBatchWithCache: %v", err)
	}
	if gotTS != txn2.CommitTS {
		t.Fatalf("commitTS=%v, want %v", gotTS, txn2.CommitTS)
	}

	rec, found, err := h.store.getTxnRecordRawEncoded(EncodeTxnRecordKey(anchor, txn2.ID))
	if err != nil || !found {
		t.Fatalf("getTxnRecordRawEncoded: found=%v err=%v", found, err)
	}
	if rec.State != TxnStaging || rec.Epoch != 4 || rec.CommitTS != txn2.CommitTS {
		t.Fatalf("unexpected rec: %+v", rec)
	}
	wantParts := [][]byte{
		[]byte("w8/init-dup"),
		[]byte("w8/k1"),
		[]byte("w8/k2"),
		[]byte("w8/t2"),
		[]byte("w8/k3"),
		[]byte("w8/k4"),
		[]byte("w8/k5"),
		[]byte("w8/k6"),
	}
	w8StagePreventAssertBytesSlicesEqual(t, rec.Participants, wantParts)

	// Stale epoch must be rejected via reused latchKeys[0] lookup.
	stale := w8StagePreventMakeTxn(51, anchor, 100, 150)
	stale.Epoch = 3
	if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, stale, intents2[:1], true); err != ErrTxnAborted {
		t.Fatalf("stale epoch err=%v, want ErrTxnAborted", err)
	}
}

func BenchmarkStageIntentBatch_MultiKeyParticipants(b *testing.B) {
	ctx := context.Background()
	for _, n := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("N%d_Anchor", n), func(b *testing.B) {
			h := w8StagePreventSetup(b)
			anchor := []byte("w8bench/anchor")
			intents := make([]WriteIntent, n)
			for i := 0; i < n; i++ {
				intents[i] = WriteIntent{
					Key:   []byte(fmt.Sprintf("w8bench/key/%02d", i)),
					Value: []byte("payload-value-0123456789"),
				}
			}
			txn := w8StagePreventMakeTxn(byte(n+1), anchor, 100, 120)

			// Seed initial STAGING record + intents so repeated iterations exercise
			// existingOwn reuse and participant merging.
			if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn, intents, true); err != nil {
				b.Fatalf("warmup stageIntentBatchWithCache: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn, intents, true); err != nil {
					b.Fatalf("stageIntentBatchWithCache: %v", err)
				}
			}
		})
	}
}
