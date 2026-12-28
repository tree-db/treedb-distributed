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

type w7StageAllocHarness struct {
	db    *treedb.DB
	store *IntentStore
	cache *ReadTSCache
	gate  *localRangeEntry
	clk   *hlc.Clock
}

func w7StageAllocSetup(tb testing.TB) *w7StageAllocHarness {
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
	return &w7StageAllocHarness{
		db:    db,
		store: store,
		cache: cache,
		gate:  gate,
		clk:   clk,
	}
}

func w7StageAllocTS(ms int64) hlc.Timestamp {
	return hlc.Timestamp{WallTime: ms * int64(time.Millisecond), Logical: 0}
}

func w7StageAllocTxnID(n byte) TxnID {
	var id TxnID
	id[0] = 0x57 // 'W'
	id[1] = 0x07
	id[15] = n
	return id
}

func w7StageAllocMakeTxn(n byte, anchor []byte, readMS, commitMS int64) *TxnRecord {
	return &TxnRecord{
		ID:        w7StageAllocTxnID(n),
		Epoch:     3,
		Priority:  42,
		AnchorKey: anchor,
		State:     TxnStaging,
		ReadTS:    w7StageAllocTS(readMS),
		CommitTS:  w7StageAllocTS(commitMS),
	}
}

func TestW7StageAlloc_NormalizeIntentsAndStagingIntents(t *testing.T) {
	readTS := w7StageAllocTS(10)
	provTS := w7StageAllocTS(25)
	txn := w7StageAllocMakeTxn(1, []byte("anchor-0"), 10, 25)

	modes := []struct {
		name   string
		fn     func(*TxnRecord, []WriteIntent) ([]WriteIntent, error)
		wantTS hlc.Timestamp
	}{
		{
			name: "normalizeStagingIntents",
			fn: func(tr *TxnRecord, in []WriteIntent) ([]WriteIntent, error) {
				return normalizeStagingIntents(tr, in, provTS)
			},
			wantTS: provTS,
		},
		{
			name:   "normalizeIntents",
			fn:     normalizeIntents,
			wantTS: readTS,
		},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			t.Run("n0", func(t *testing.T) {
				got, err := mode.fn(txn, nil)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got != nil {
					t.Fatalf("got %v, want nil", got)
				}
				got, err = mode.fn(txn, []WriteIntent{})
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got != nil {
					t.Fatalf("got %v, want nil", got)
				}
			})

			t.Run("n1_and_clone_isolation", func(t *testing.T) {
				k := []byte("k1")
				v := []byte("v1")
				in := []WriteIntent{{Key: k, Value: v}}
				got, err := mode.fn(txn, in)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if len(got) != 1 {
					t.Fatalf("len=%d, want 1", len(got))
				}
				k[0] = 'X'
				v[0] = 'Y'
				if !bytes.Equal(got[0].Key, []byte("k1")) || !bytes.Equal(got[0].Value, []byte("v1")) {
					t.Fatalf("clone mutated: key=%q val=%q", got[0].Key, got[0].Value)
				}
				if !bytes.Equal(got[0].AnchorKey, txn.AnchorKey) {
					t.Fatalf("anchor=%q, want %q", got[0].AnchorKey, txn.AnchorKey)
				}
				if got[0].TxnID != txn.ID || got[0].Epoch != txn.Epoch || got[0].Priority != txn.Priority {
					t.Fatalf("txn metadata mismatch: %+v", got[0])
				}
				if got[0].ProvisionalTS != mode.wantTS {
					t.Fatalf("ProvisionalTS=%v, want %v", got[0].ProvisionalTS, mode.wantTS)
				}
				txnCopy := txn.Clone()
				origAnchor := txnCopy.AnchorKey[0]
				txnCopy.AnchorKey[0] = 'Z'
				if got[0].AnchorKey[0] != origAnchor {
					t.Fatalf("anchor clone mutated: got=%q", got[0].AnchorKey)
				}
			})

			t.Run("n4_dups_last_write_wins", func(t *testing.T) {
				customAnchor := []byte("custom-anchor")
				k0 := []byte("a")
				v0 := []byte("first")
				v0New := []byte("second")
				in := []WriteIntent{
					{Key: k0, Value: v0},
					{Key: []byte("b"), Value: []byte("vb")},
					{Key: []byte("a"), Value: v0New, AnchorKey: customAnchor},
					{Key: []byte("c"), Value: []byte("vc")},
				}
				got, err := mode.fn(txn, in)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if len(got) != 3 {
					t.Fatalf("len=%d, want 3", len(got))
				}
				// Mutate inputs to verify clone isolation on multi-element path.
				k0[0] = 'Q'
				v0[0] = 'Q'
				v0New[0] = 'Q'
				customAnchor[0] = 'Q'

				wantKeys := []string{"a", "b", "c"}
				wantVals := []string{"second", "vb", "vc"}
				for i := range wantKeys {
					if string(got[i].Key) != wantKeys[i] || string(got[i].Value) != wantVals[i] {
						t.Fatalf("idx=%d got (%q,%q), want (%q,%q)", i, got[i].Key, got[i].Value, wantKeys[i], wantVals[i])
					}
					if got[i].ProvisionalTS != mode.wantTS {
						t.Fatalf("idx=%d ProvisionalTS=%v, want %v", i, got[i].ProvisionalTS, mode.wantTS)
					}
				}
				if string(got[0].AnchorKey) != "custom-anchor" {
					t.Fatalf("got[0].AnchorKey=%q, want custom-anchor", got[0].AnchorKey)
				}
				if string(got[1].AnchorKey) != "anchor-0" {
					t.Fatalf("got[1].AnchorKey=%q, want anchor-0", got[1].AnchorKey)
				}
			})

			t.Run("n12_map_path_dups_last_write_wins", func(t *testing.T) {
				in := make([]WriteIntent, 12)
				for i := 0; i < 10; i++ {
					in[i] = WriteIntent{
						Key:   []byte(fmt.Sprintf("k%02d", i)),
						Value: []byte(fmt.Sprintf("v%02d", i)),
					}
				}
				// Overwrite index 2 and index 7; should preserve first-seen order.
				in[10] = WriteIntent{Key: []byte("k02"), Value: []byte("v02-new")}
				in[11] = WriteIntent{Key: []byte("k07"), Value: []byte("v07-new")}
				got, err := mode.fn(txn, in)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if len(got) != 10 {
					t.Fatalf("len=%d, want 10", len(got))
				}
				in[10].Value[0] = 'X'
				for i := 0; i < 10; i++ {
					wantKey := fmt.Sprintf("k%02d", i)
					wantVal := fmt.Sprintf("v%02d", i)
					if i == 2 {
						wantVal = "v02-new"
					} else if i == 7 {
						wantVal = "v07-new"
					}
					if string(got[i].Key) != wantKey || string(got[i].Value) != wantVal {
						t.Fatalf("idx=%d got (%q,%q), want (%q,%q)", i, got[i].Key, got[i].Value, wantKey, wantVal)
					}
					if got[i].ProvisionalTS != mode.wantTS {
						t.Fatalf("idx=%d ProvisionalTS=%v, want %v", i, got[i].ProvisionalTS, mode.wantTS)
					}
				}
			})

			t.Run("empty_key_errors", func(t *testing.T) {
				cases := [][]WriteIntent{
					{{Key: nil, Value: []byte("v")}},
					{{Key: []byte("a")}, {Key: []byte{}, Value: []byte("v")}},
					func() []WriteIntent {
						s := make([]WriteIntent, 12)
						for i := range s {
							s[i] = WriteIntent{Key: []byte(fmt.Sprintf("k%02d", i))}
						}
						s[11].Key = nil
						return s
					}(),
				}
				for idx, tc := range cases {
					if _, err := mode.fn(txn, tc); !errors.Is(err, ErrInvalidRecord) {
						t.Fatalf("case %d: err=%v, want ErrInvalidRecord", idx, err)
					}
				}
			})
		})
	}
}

func TestW7StageAlloc_MergeParticipants(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		if got := mergeParticipants(nil, nil); got != nil {
			t.Fatalf("got %v, want nil", got)
		}
		if got := mergeParticipants([][]byte{{}}, [][]byte{nil}); len(got) != 0 {
			t.Fatalf("got %v, want empty", got)
		}
	})

	t.Run("small_linear_path", func(t *testing.T) {
		p1 := []byte("p1")
		p2 := []byte("p2")
		base := [][]byte{nil, p1, {}, p2}
		add := [][]byte{[]byte("p2"), []byte("p3"), []byte("p1"), []byte("p4")}
		got := mergeParticipants(base, add)
		p1[0] = 'X'
		p2[0] = 'Y'
		want := []string{"p1", "p2", "p3", "p4"}
		if len(got) != len(want) {
			t.Fatalf("len=%d, want %d (%q)", len(got), len(want), got)
		}
		for i, w := range want {
			if string(got[i]) != w {
				t.Fatalf("idx=%d got %q, want %q", i, got[i], w)
			}
		}
	})

	t.Run("large_map_path", func(t *testing.T) {
		base := [][]byte{
			nil,
			[]byte("k0"), []byte("k1"), []byte("k2"),
			[]byte("k3"), []byte("k1"), []byte("k4"),
		}
		add := [][]byte{
			{},
			[]byte("k5"), []byte("k3"), []byte("k6"),
			[]byte("k7"), []byte("k8"), []byte("k0"),
		}
		got := mergeParticipants(base, add)
		base[1][0] = 'Z'
		add[1][0] = 'Z'
		want := []string{"k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8"}
		if len(got) != len(want) {
			t.Fatalf("len=%d, want %d (%q)", len(got), len(want), got)
		}
		for i, w := range want {
			if string(got[i]) != w {
				t.Fatalf("idx=%d got %q, want %q", i, got[i], w)
			}
		}
	})
}

func TestW7StageAlloc_StageIntentBatchWithCache(t *testing.T) {
	ctx := context.Background()

	t.Run("stage_anchor_true_and_dup_keys", func(t *testing.T) {
		h := w7StageAllocSetup(t)
		anchor := []byte("w7/anchor")
		txn := w7StageAllocMakeTxn(11, anchor, 100, 120)
		intents := []WriteIntent{
			{Key: []byte("w7/k1"), Value: []byte("v1-old")},
			{Key: []byte("w7/k2"), Value: []byte("v2")},
			{Key: []byte("w7/k1"), Value: []byte("v1-new")},
			{Key: []byte("w7/k3"), Value: []byte("v3")},
		}
		gotTS, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn, intents, true)
		if err != nil {
			t.Fatalf("stageIntentBatchWithCache: %v", err)
		}
		if gotTS != txn.CommitTS {
			t.Fatalf("commitTS=%v, want %v", gotTS, txn.CommitTS)
		}

		// Verify persisted anchor TxnRecord at EncodeTxnRecordKey.
		recRaw, err := h.db.Get(EncodeTxnRecordKey(anchor, txn.ID))
		if err != nil || recRaw == nil {
			t.Fatalf("anchor record missing: raw=%v err=%v", recRaw, err)
		}
		rec, err := DecodeTxnRecord(recRaw)
		if err != nil {
			t.Fatalf("DecodeTxnRecord: %v", err)
		}
		if rec.State != TxnStaging || rec.CommitTS != txn.CommitTS {
			t.Fatalf("unexpected anchor rec: %+v", rec)
		}
		if len(rec.Participants) != 3 {
			t.Fatalf("participants=%q, want 3 unique keys", rec.Participants)
		}

		// Verify persisted intent keys and last-write-wins value.
		want := map[string]string{"w7/k1": "v1-new", "w7/k2": "v2", "w7/k3": "v3"}
		for k, v := range want {
			raw, err := h.db.Get(EncodeIntentKey([]byte(k)))
			if err != nil || raw == nil {
				t.Fatalf("intent %s missing: err=%v", k, err)
			}
			in, err := DecodeWriteIntent(raw)
			if err != nil {
				t.Fatalf("DecodeWriteIntent(%s): %v", k, err)
			}
			if string(in.Value) != v || in.TxnID != txn.ID || in.ProvisionalTS != txn.CommitTS {
				t.Fatalf("intent %s mismatch: %+v", k, in)
			}
		}
	})

	t.Run("stage_anchor_false", func(t *testing.T) {
		h := w7StageAllocSetup(t)
		anchor := []byte("w7/remote-anchor")
		txn := w7StageAllocMakeTxn(12, anchor, 100, 120)
		intents := []WriteIntent{
			{Key: []byte("w7/p1"), Value: []byte("vp1")},
			{Key: []byte("w7/p2"), Value: []byte("vp2")},
		}
		if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn, intents, false); err != nil {
			t.Fatalf("stageIntentBatchWithCache: %v", err)
		}
		if raw, err := h.db.Get(EncodeTxnRecordKey(anchor, txn.ID)); err != nil || raw != nil {
			t.Fatalf("unexpected anchor record persisted: raw=%v err=%v", raw, err)
		}
		for _, in := range intents {
			raw, err := h.db.Get(EncodeIntentKey(in.Key))
			if err != nil || raw == nil {
				t.Fatalf("intent %q missing: err=%v", in.Key, err)
			}
			dec, err := DecodeWriteIntent(raw)
			if err != nil {
				t.Fatalf("DecodeWriteIntent: %v", err)
			}
			if !bytes.Equal(dec.Value, in.Value) || !bytes.Equal(dec.AnchorKey, anchor) {
				t.Fatalf("intent mismatch: %+v", dec)
			}
		}
	})
}

func TestW7StageAlloc_ResolveIntentBatchExact(t *testing.T) {
	ctx := context.Background()

	t.Run("commit_updates_anchor_and_cleans_intents", func(t *testing.T) {
		h := w7StageAllocSetup(t)
		anchor := []byte("w7/c-anchor")
		keys := [][]byte{anchor, []byte("w7/c-k2"), []byte("w7/c-k3")}
		txn := w7StageAllocMakeTxn(21, anchor, 100, 130)
		intents := []WriteIntent{
			{Key: keys[0], Value: []byte("va")},
			{Key: keys[1], Value: []byte("v2")},
			{Key: keys[2], Value: []byte("v3")},
		}
		if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn, intents, true); err != nil {
			t.Fatalf("stage: %v", err)
		}
		finalTS := w7StageAllocTS(145)
		if err := h.store.resolveIntentBatchExact(ctx, txn.ID, TxnCommitted, finalTS, keys); err != nil {
			t.Fatalf("resolve commit: %v", err)
		}

		rec, found, err := h.store.getTxnRecordRaw(anchor, txn.ID)
		if err != nil || !found {
			t.Fatalf("anchor record missing: found=%v err=%v", found, err)
		}
		if rec.State != TxnCommitted || rec.CommitTS != finalTS {
			t.Fatalf("anchor record = %+v, want COMMITTED @ %v", rec, finalTS)
		}
		mvccTS, err := finalTS.ToMVCCUint64()
		if err != nil {
			t.Fatalf("ToMVCCUint64: %v", err)
		}
		for i, k := range keys {
			if raw, gerr := h.db.Get(EncodeIntentKey(k)); gerr != nil || raw != nil {
				t.Fatalf("intent %q not deleted: raw=%v err=%v", k, raw, gerr)
			}
			got, gerr := h.store.mvcc.GetAt(k, mvccTS)
			if gerr != nil || got.State != mvcc.Present || !bytes.Equal(got.Value, intents[i].Value) {
				t.Fatalf("mvcc[%q] = %+v err=%v, want %q", k, got, gerr, intents[i].Value)
			}
		}
	})

	t.Run("conflict_aborted_anchor_overrides_commit", func(t *testing.T) {
		h := w7StageAllocSetup(t)
		anchor := []byte("w7/x-anchor")
		keys := [][]byte{anchor, []byte("w7/x-k2")}
		txn := w7StageAllocMakeTxn(22, anchor, 100, 130)
		intents := []WriteIntent{
			{Key: keys[0], Value: []byte("va")},
			{Key: keys[1], Value: []byte("v2")},
		}
		if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn, intents, true); err != nil {
			t.Fatalf("stage: %v", err)
		}
		// Abort first via FinalizeStagingRecord semantics (direct raw update).
		aborted := txn.Clone()
		aborted.State = TxnAborted
		abortedRaw, err := aborted.MarshalBinary()
		if err != nil {
			t.Fatalf("MarshalBinary: %v", err)
		}
		if err := h.store.setRaw(EncodeTxnRecordKey(anchor, txn.ID), abortedRaw); err != nil {
			t.Fatalf("setRaw aborted: %v", err)
		}

		// Resolving as COMMITTED must defer to the ABORTED anchor record.
		finalTS := w7StageAllocTS(150)
		if err := h.store.resolveIntentBatchExact(ctx, txn.ID, TxnCommitted, finalTS, keys); err != nil {
			t.Fatalf("resolve: %v", err)
		}
		rec, found, err := h.store.getTxnRecordRaw(anchor, txn.ID)
		if err != nil || !found || rec.State != TxnAborted {
			t.Fatalf("anchor=%+v found=%v err=%v, want ABORTED", rec, found, err)
		}
		mvccTS, _ := finalTS.ToMVCCUint64()
		for _, k := range keys {
			if raw, gerr := h.db.Get(EncodeIntentKey(k)); gerr != nil || raw != nil {
				t.Fatalf("intent %q not deleted: raw=%v err=%v", k, raw, gerr)
			}
			got, gerr := h.store.mvcc.GetAt(k, mvccTS)
			if gerr != nil || got.State != mvcc.Absent {
				t.Fatalf("mvcc[%q] = %+v err=%v, want Absent", k, got, gerr)
			}
		}
	})

	t.Run("already_committed_idempotent_resolve", func(t *testing.T) {
		h := w7StageAllocSetup(t)
		anchor := []byte("w7/id-anchor")
		keys := [][]byte{anchor, []byte("w7/id-k2")}
		txn := w7StageAllocMakeTxn(24, anchor, 100, 130)
		intents := []WriteIntent{
			{Key: keys[0], Value: []byte("va")},
			{Key: keys[1], Value: []byte("v2")},
		}
		if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn, intents, true); err != nil {
			t.Fatalf("stage: %v", err)
		}
		committedTS := w7StageAllocTS(140)
		committed := txn.Clone()
		committed.State = TxnCommitted
		committed.CommitTS = committedTS
		raw, err := committed.MarshalBinary()
		if err != nil {
			t.Fatalf("MarshalBinary: %v", err)
		}
		if err := h.store.setRaw(EncodeTxnRecordKey(anchor, txn.ID), raw); err != nil {
			t.Fatalf("setRaw committed: %v", err)
		}
		// Calling resolveIntentBatchExact with a different commitTS must use the anchor's CommitTS.
		if err := h.store.resolveIntentBatchExact(ctx, txn.ID, TxnCommitted, w7StageAllocTS(199), keys); err != nil {
			t.Fatalf("resolve already committed: %v", err)
		}
		mvccTS, _ := committedTS.ToMVCCUint64()
		for i, k := range keys {
			if raw, gerr := h.db.Get(EncodeIntentKey(k)); gerr != nil || raw != nil {
				t.Fatalf("intent %q not deleted: raw=%v err=%v", k, raw, gerr)
			}
			got, gerr := h.store.mvcc.GetAt(k, mvccTS)
			if gerr != nil || got.State != mvcc.Present || !bytes.Equal(got.Value, intents[i].Value) {
				t.Fatalf("mvcc[%q] = %+v err=%v, want %q", k, got, gerr, intents[i].Value)
			}
		}
	})

	t.Run("abort_updates_anchor_and_cleans_intents", func(t *testing.T) {
		h := w7StageAllocSetup(t)
		anchor := []byte("w7/a-anchor")
		keys := [][]byte{anchor, []byte("w7/a-k2")}
		txn := w7StageAllocMakeTxn(23, anchor, 100, 130)
		intents := []WriteIntent{
			{Key: keys[0], Value: []byte("va")},
			{Key: keys[1], Value: []byte("v2")},
		}
		if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn, intents, true); err != nil {
			t.Fatalf("stage: %v", err)
		}
		if err := h.store.resolveIntentBatchExact(ctx, txn.ID, TxnAborted, hlc.Timestamp{}, keys); err != nil {
			t.Fatalf("resolve abort: %v", err)
		}
		rec, found, err := h.store.getTxnRecordRaw(anchor, txn.ID)
		if err != nil || !found || rec.State != TxnAborted {
			t.Fatalf("anchor=%+v found=%v err=%v, want ABORTED", rec, found, err)
		}
		for _, k := range keys {
			if raw, gerr := h.db.Get(EncodeIntentKey(k)); gerr != nil || raw != nil {
				t.Fatalf("intent %q not deleted: raw=%v err=%v", k, raw, gerr)
			}
		}
	})
}

func BenchmarkStageIntentBatch_SingleAndMultiKey(b *testing.B) {
	ctx := context.Background()
	cases := []struct {
		name        string
		n           int
		stageAnchor bool
	}{
		{name: "N1_Anchor", n: 1, stageAnchor: true},
		{name: "N1_NoAnchor", n: 1, stageAnchor: false},
		{name: "N4_Anchor", n: 4, stageAnchor: true},
		{name: "N12_Anchor", n: 12, stageAnchor: true},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			h := w7StageAllocSetup(b)
			anchor := []byte("bench/anchor")
			intents := make([]WriteIntent, tc.n)
			for i := 0; i < tc.n; i++ {
				intents[i] = WriteIntent{
					Key:   []byte(fmt.Sprintf("bench/key/%02d", i)),
					Value: []byte("payload-value-0123456789"),
				}
			}
			txn := w7StageAllocMakeTxn(byte(tc.n+1), anchor, 100, 120)

			// Warm once so repeated iterations exercise a steady-state DB.
			if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn, intents, tc.stageAnchor); err != nil {
				b.Fatalf("warmup stageIntentBatchWithCache: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := h.store.stageIntentBatchWithCache(ctx, nil, h.gate, h.cache, txn, intents, tc.stageAnchor); err != nil {
					b.Fatalf("stageIntentBatchWithCache: %v", err)
				}
			}
		})
	}
}
