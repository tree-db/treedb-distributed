package txn

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

type w6CoordReadStubRPC struct {
	val         []byte
	found       bool
	readKeyFn   func(ctx context.Context, shardID string, txn *TxnRecord, key []byte) ([]byte, bool, hlc.Timestamp, error)
	routeKeyFn  func(key []byte) (string, error)
	singleRngFn func(ctx context.Context, shardID string, txn *TxnRecord, writes []WriteIntent, readKeys [][]byte, readSpans []KeySpan) (hlc.Timestamp, error)
	refreshFn   func(ctx context.Context, shardID string, txnID TxnID, readTS, commitTS hlc.Timestamp, keys [][]byte, spans []KeySpan) error
}

func (r *w6CoordReadStubRPC) RouteKey(key []byte) (string, error) {
	if r.routeKeyFn != nil {
		return r.routeKeyFn(key)
	}
	return "s0", nil
}

func (r *w6CoordReadStubRPC) RouteSpan(start, end []byte) ([]ShardRoute, error) {
	return []ShardRoute{{ShardID: "s0", Start: start, End: end}}, nil
}

func (r *w6CoordReadStubRPC) ReadKey(ctx context.Context, shardID string, txn *TxnRecord, key []byte) ([]byte, bool, hlc.Timestamp, error) {
	if r.readKeyFn != nil {
		return r.readKeyFn(ctx, shardID, txn, key)
	}
	return r.val, r.found, hlc.Timestamp{}, nil
}

func (r *w6CoordReadStubRPC) ScanSpan(context.Context, string, *TxnRecord, []byte, []byte) ([]KVEntry, error) {
	return nil, nil
}

func (r *w6CoordReadStubRPC) RefreshReadSpans(ctx context.Context, shardID string, txnID TxnID, readTS, commitTS hlc.Timestamp, keys [][]byte, spans []KeySpan) error {
	if r.refreshFn != nil {
		return r.refreshFn(ctx, shardID, txnID, readTS, commitTS, keys, spans)
	}
	return nil
}

func (r *w6CoordReadStubRPC) StageIntentBatch(_ context.Context, _ string, txn *TxnRecord, _ []WriteIntent, _ bool) (hlc.Timestamp, error) {
	return txn.CommitTS, nil
}

func (r *w6CoordReadStubRPC) CommitSingleRange(ctx context.Context, shardID string, txn *TxnRecord, writes []WriteIntent, readKeys [][]byte, readSpans []KeySpan) (hlc.Timestamp, error) {
	if r.singleRngFn != nil {
		return r.singleRngFn(ctx, shardID, txn, writes, readKeys, readSpans)
	}
	return txn.CommitTS, nil
}

func (r *w6CoordReadStubRPC) ResolveIntentBatch(context.Context, string, TxnID, TxnState, hlc.Timestamp, [][]byte) error {
	return nil
}

func (r *w6CoordReadStubRPC) ProbeOrPreventIntent(context.Context, string, TxnID, []byte, hlc.Timestamp) (ProbeIntentStatus, error) {
	return ProbeIntentPresent, nil
}

func (r *w6CoordReadStubRPC) FinalizeStagingRecord(_ context.Context, _ string, anchorKey []byte, txnID TxnID, state TxnState, commitTS hlc.Timestamp, expectedEpoch uint32) (TxnRecord, error) {
	return TxnRecord{
		ID:        txnID,
		AnchorKey: anchorKey,
		State:     state,
		CommitTS:  commitTS,
		Epoch:     expectedEpoch,
	}, nil
}

func (r *w6CoordReadStubRPC) PushTxnRecord(context.Context, string, *TxnRecord, []byte, TxnID, hlc.Timestamp, time.Duration) (TxnRecord, error) {
	return TxnRecord{}, ErrTxnNotFound
}

func w6CoordReadNewCoordinator(tb testing.TB, rpc ShardRPC) *TxnCoordinator {
	tb.Helper()
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		tb.Fatalf("hlc.NewClock: %v", err)
	}
	coord, err := NewTxnCoordinator(CoordinatorConfig{
		RPC:                 rpc,
		Clock:               clk,
		AsyncResolveWorkers: 1,
	})
	if err != nil {
		tb.Fatalf("NewTxnCoordinator: %v", err)
	}
	tb.Cleanup(coord.Close)
	return coord
}

func TestW6CoordRead_GetFencedThenSIGetNoReadRecLeak(t *testing.T) {
	ctx := context.Background()
	var (
		seenRecs []TxnRecord
		seenPtrs []*TxnRecord
	)
	rpc := &w6CoordReadStubRPC{
		readKeyFn: func(_ context.Context, _ string, rec *TxnRecord, _ []byte) ([]byte, bool, hlc.Timestamp, error) {
			seenPtrs = append(seenPtrs, rec)
			seenRecs = append(seenRecs, rec.Clone())
			// Dirty extra fields on the first call to prove full-struct-literal reset.
			if len(seenRecs) == 1 {
				rec.AnchorKey = []byte("dirty-anchor")
				rec.State = TxnStaging
				rec.Participants = [][]byte{[]byte("dirty-p")}
			}
			return []byte("v"), true, hlc.Timestamp{}, nil
		},
	}
	coord := w6CoordReadNewCoordinator(t, rpc)

	tx := coord.Begin(IsolationSnapshot)
	if _, found, err := tx.GetFenced(ctx, []byte("meta/schema")); err != nil || !found {
		t.Fatalf("GetFenced: found=%v err=%v", found, err)
	}
	if _, found, err := tx.Get(ctx, []byte("row/1")); err != nil || !found {
		t.Fatalf("Get: found=%v err=%v", found, err)
	}

	if len(seenRecs) != 2 {
		t.Fatalf("expected 2 ReadKey calls, got %d", len(seenRecs))
	}
	if seenPtrs[0] != &tx.readRec || seenPtrs[1] != &tx.readRec {
		t.Fatalf("expected ReadKey to reuse &tx.readRec across calls")
	}

	fenced := seenRecs[0]
	if fenced.Isolation != IsolationSerializable {
		t.Fatalf("GetFenced Isolation = %v, want SERIALIZABLE", fenced.Isolation)
	}
	if fenced.LastHeartbeat.IsZero() {
		t.Fatalf("GetFenced LastHeartbeat = zero, want non-zero uncertainty ceiling")
	}

	si := seenRecs[1]
	if si.Isolation != IsolationSnapshot {
		t.Fatalf("SI Get Isolation leaked: got %v, want SNAPSHOT", si.Isolation)
	}
	if !si.LastHeartbeat.IsZero() {
		t.Fatalf("SI Get LastHeartbeat leaked: got %v, want zero", si.LastHeartbeat)
	}
	if si.AnchorKey != nil || si.State != TxnPending || si.Participants != nil {
		t.Fatalf("SI Get dirty fields leaked: anchor=%q state=%v participants=%v", si.AnchorKey, si.State, si.Participants)
	}
}

func TestW6CoordRead_ReadKeySliceDedupAndMapPromotion(t *testing.T) {
	ctx := context.Background()

	t.Run("SI_ZeroTouch", func(t *testing.T) {
		rpc := &w6CoordReadStubRPC{val: []byte("v"), found: true}
		coord := w6CoordReadNewCoordinator(t, rpc)
		tx := coord.Begin(IsolationSnapshot)
		for i := 0; i < 10; i++ {
			if _, found, err := tx.Get(ctx, []byte(fmt.Sprintf("si/%02d", i))); err != nil || !found {
				t.Fatalf("SI Get(%d): found=%v err=%v", i, found, err)
			}
		}
		if tx.readKeys != nil {
			t.Fatalf("SI readKeys = %v, want nil", tx.readKeys)
		}
		if tx.readKeyIndex != nil {
			t.Fatalf("SI readKeyIndex = %v, want nil", tx.readKeyIndex)
		}
		if tx.hasTrackedReads() {
			t.Fatalf("SI hasTrackedReads() = true, want false")
		}
	})

	t.Run("SSI_LinearScanUpTo8_ThenPromoteToMap", func(t *testing.T) {
		var (
			commitReadKeys  [][]byte
			refreshReadKeys [][]byte
		)
		rpc := &w6CoordReadStubRPC{
			val:   []byte("v"),
			found: true,
			singleRngFn: func(_ context.Context, _ string, rec *TxnRecord, _ []WriteIntent, readKeys [][]byte, _ []KeySpan) (hlc.Timestamp, error) {
				commitReadKeys = cloneKeys(readKeys)
				return rec.CommitTS, nil
			},
			refreshFn: func(_ context.Context, _ string, _ TxnID, _, _ hlc.Timestamp, keys [][]byte, _ []KeySpan) error {
				refreshReadKeys = cloneKeys(keys)
				return nil
			},
		}
		coord := w6CoordReadNewCoordinator(t, rpc)
		tx := coord.Begin(IsolationSerializable)

		// Read 8 distinct keys + duplicates, mutating caller buffer after each Get.
		wantFirst8 := make([][]byte, 8)
		for i := 0; i < 8; i++ {
			buf := []byte(fmt.Sprintf("k/%02d", i))
			wantFirst8[i] = bytes.Clone(buf)
			if _, found, err := tx.Get(ctx, buf); err != nil || !found {
				t.Fatalf("Get(%d): found=%v err=%v", i, found, err)
			}
			// Mutate caller key slice to verify cloning.
			buf[0] = 'X'
		}
		// Duplicate reads within <=8 must not grow slice or allocate readKeySet.
		for i := 0; i < 8; i++ {
			if _, found, err := tx.Get(ctx, wantFirst8[i]); err != nil || !found {
				t.Fatalf("dup Get(%d): found=%v err=%v", i, found, err)
			}
		}
		if len(tx.readKeys) != 8 {
			t.Fatalf("len(tx.readKeys) = %d, want 8", len(tx.readKeys))
		}
		if tx.readKeyIndex != nil {
			t.Fatalf("tx.readKeyIndex promoted early at len=%d", len(tx.readKeys))
		}

		// 9th distinct key triggers lazy promotion to readKeyIndex.
		wantAll := append([][]byte(nil), wantFirst8...)
		for i := 8; i < 12; i++ {
			k := []byte(fmt.Sprintf("k/%02d", i))
			wantAll = append(wantAll, k)
			if _, found, err := tx.Get(ctx, k); err != nil || !found {
				t.Fatalf("Get(%d): found=%v err=%v", i, found, err)
			}
			if i == 8 && tx.readKeyIndex == nil {
				t.Fatalf("expected tx.readKeyIndex to be promoted at 9th distinct key")
			}
		}
		// Duplicate reads after promotion must resolve in O(1) via readKeyIndex,
		// return the exact stored key slice, and never duplicate entries in tx.readKeys.
		for i := 0; i < 12; i++ {
			freshKey := bytes.Clone(wantAll[i])
			gotTracked := tx.recordFencedPointRead(freshKey)
			if &gotTracked[0] != &tx.readKeys[i][0] {
				t.Fatalf("post-promote recordFencedPointRead(%d) did not reuse stored slice", i)
			}
			if _, found, err := tx.Get(ctx, freshKey); err != nil || !found {
				t.Fatalf("post-promote dup Get(%d): found=%v err=%v", i, found, err)
			}
		}
		// Also verify SSI GetForUpdate on an already-tracked key >8 reuses the
		// exact stored slice from tx.readKeys[idx] via readKeyIndex.
		if _, found, err := tx.GetForUpdate(ctx, bytes.Clone(wantAll[10])); err != nil || !found {
			t.Fatalf("post-promote GetForUpdate(10): found=%v err=%v", found, err)
		}
		bw10, ok := tx.writes[string(wantAll[10])]
		if !ok || &bw10.key[0] != &tx.readKeys[10][0] {
			t.Fatalf("post-promote GetForUpdate(10) did not reuse tx.readKeys[10] slice")
		}

		if len(tx.readKeys) != 12 {
			t.Fatalf("len(tx.readKeys) = %d, want 12", len(tx.readKeys))
		}
		if len(tx.readKeyIndex) != 12 {
			t.Fatalf("len(tx.readKeyIndex) = %d, want 12", len(tx.readKeyIndex))
		}
		for i, want := range wantAll {
			if !bytes.Equal(tx.readKeys[i], want) {
				t.Fatalf("tx.readKeys[%d] = %q, want %q", i, tx.readKeys[i], want)
			}
			if idx, ok := tx.readKeyIndex[string(want)]; !ok || idx != i {
				t.Fatalf("tx.readKeyIndex[%q] = (%d, %v), want (%d, true)", want, idx, ok, i)
			}
		}

		// Force refreshAllReadSpans and commitSingleRange to verify deterministic insertion order.
		tx.commitTS = nextMVCCSafeTimestamp(tx.refreshedTS)
		if err := tx.Put([]byte("w/1"), []byte("val")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		if len(refreshReadKeys) != len(wantAll) {
			t.Fatalf("refreshReadKeys len = %d, want %d", len(refreshReadKeys), len(wantAll))
		}
		if len(commitReadKeys) != len(wantAll) {
			t.Fatalf("commitReadKeys len = %d, want %d", len(commitReadKeys), len(wantAll))
		}
		for i, want := range wantAll {
			if !bytes.Equal(refreshReadKeys[i], want) {
				t.Fatalf("refreshReadKeys[%d] = %q, want %q", i, refreshReadKeys[i], want)
			}
			if !bytes.Equal(commitReadKeys[i], want) {
				t.Fatalf("commitReadKeys[%d] = %q, want %q", i, commitReadKeys[i], want)
			}
		}
	})
}

func TestW6CoordRead_GetForUpdateValueIsolationAndWriteConflict(t *testing.T) {
	ctx := context.Background()

	t.Run("CallerMutationIsolationAndKeyReuse", func(t *testing.T) {
		var committedWrites []WriteIntent
		rpc := &w6CoordReadStubRPC{
			readKeyFn: func(_ context.Context, _ string, _ *TxnRecord, _ []byte) ([]byte, bool, hlc.Timestamp, error) {
				return []byte("orig-value"), true, hlc.Timestamp{}, nil
			},
			singleRngFn: func(_ context.Context, _ string, rec *TxnRecord, writes []WriteIntent, _ [][]byte, _ []KeySpan) (hlc.Timestamp, error) {
				committedWrites = make([]WriteIntent, len(writes))
				for i, w := range writes {
					committedWrites[i] = w.Clone()
				}
				return rec.CommitTS, nil
			},
		}
		coord := w6CoordReadNewCoordinator(t, rpc)
		tx := coord.Begin(IsolationSerializable)

		keyBuf := []byte("acct/1")
		val, found, err := tx.GetForUpdate(ctx, keyBuf)
		if err != nil || !found {
			t.Fatalf("GetForUpdate: found=%v err=%v", found, err)
		}
		// Mutate both caller keyBuf and returned val in-place.
		keyBuf[0] = 'Z'
		val[0] = 'X'

		// Verify SSI GetForUpdate reused the cloned key from recordFencedPointRead.
		bw, ok := tx.writes["acct/1"]
		if !ok {
			t.Fatalf("missing acct/1 in tx.writes")
		}
		if len(tx.readKeys) != 1 || &bw.key[0] != &tx.readKeys[0][0] {
			t.Fatalf("expected SSI GetForUpdate to reuse cloned key from tx.readKeys")
		}

		// Commit and verify tx.writes was completely isolated from caller mutations.
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if len(committedWrites) != 1 {
			t.Fatalf("committedWrites len = %d, want 1", len(committedWrites))
		}
		if string(committedWrites[0].Key) != "acct/1" {
			t.Fatalf("committed key = %q, want acct/1", committedWrites[0].Key)
		}
		if string(committedWrites[0].Value) != "orig-value" {
			t.Fatalf("committed value = %q, want orig-value (caller mutation leaked!)", committedWrites[0].Value)
		}
	})

	t.Run("WriteConflictEnforcement", func(t *testing.T) {
		db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db")))
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })
		mvccStore := mvcc.New(db)

		clk, err := hlc.NewClock(hlc.Config{})
		if err != nil {
			t.Fatalf("hlc.NewClock: %v", err)
		}
		router := NewLocalShardRouter(nil)
		store, err := NewIntentStore(IntentStoreConfig{
			DB:    db,
			MVCC:  mvccStore,
			Clock: clk,
			OwnsAnchorFunc: func(anchorKey []byte) bool {
				sid, rerr := router.RouteKey(anchorKey)
				return rerr == nil && sid == "s0"
			},
		})
		if err != nil {
			t.Fatalf("NewIntentStore: %v", err)
		}
		if err := router.SetRanges([]LocalRangeSpec{
			{ID: "s0", Store: store},
		}); err != nil {
			t.Fatalf("SetRanges: %v", err)
		}
		coord, err := NewTxnCoordinator(CoordinatorConfig{
			RPC:                 router,
			Clock:               clk,
			AsyncResolveWorkers: 1,
		})
		if err != nil {
			t.Fatalf("NewTxnCoordinator: %v", err)
		}
		t.Cleanup(coord.Close)

		key := []byte("lock/row1")
		// Seed initial row.
		seed := coord.Begin(IsolationSnapshot)
		if err := seed.Put(key, []byte("v0")); err != nil {
			t.Fatalf("seed.Put: %v", err)
		}
		if err := seed.Commit(ctx); err != nil {
			t.Fatalf("seed.Commit: %v", err)
		}

		// tx1 locks key via GetForUpdate under SI.
		tx1 := coord.Begin(IsolationSnapshot)
		v, found, err := tx1.GetForUpdate(ctx, key)
		if err != nil || !found || string(v) != "v0" {
			t.Fatalf("tx1.GetForUpdate = (%q, %v, %v), want (v0, true, nil)", v, found, err)
		}

		// Concurrent tx2 updates and commits key before tx1 commits.
		tx2 := coord.Begin(IsolationSnapshot)
		if err := tx2.Put(key, []byte("v1")); err != nil {
			t.Fatalf("tx2.Put: %v", err)
		}
		if err := tx2.Commit(ctx); err != nil {
			t.Fatalf("tx2.Commit: %v", err)
		}

		// tx1 must fail with a retryable write conflict rather than silently overwriting v1.
		err = tx1.Commit(ctx)
		if !IsRetryableConflict(err) {
			t.Fatalf("tx1.Commit err = %v, want retryable write conflict", err)
		}
	})
}

func BenchmarkCoordinatorTx_GetAndGetForUpdate(b *testing.B) {
	ctx := context.Background()
	rpc := &w6CoordReadStubRPC{
		val:   []byte("payload-value-0123456789"),
		found: true,
	}
	coord := w6CoordReadNewCoordinator(b, rpc)

	keys := make([][]byte, 12)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("bench/key/%02d", i))
	}

	b.Run("SSI_Get_1Key", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx := coord.Begin(IsolationSerializable)
			val, found, err := tx.Get(ctx, keys[0])
			if err != nil || !found || len(val) == 0 {
				b.Fatalf("Get: val=%q found=%v err=%v", val, found, err)
			}
		}
	})

	b.Run("SSI_Get_4Keys", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx := coord.Begin(IsolationSerializable)
			for j := 0; j < 4; j++ {
				val, found, err := tx.Get(ctx, keys[j])
				if err != nil || !found || len(val) == 0 {
					b.Fatalf("Get(%d): val=%q found=%v err=%v", j, val, found, err)
				}
			}
		}
	})

	b.Run("SSI_Get_12Keys", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx := coord.Begin(IsolationSerializable)
			for j := 0; j < 12; j++ {
				val, found, err := tx.Get(ctx, keys[j])
				if err != nil || !found || len(val) == 0 {
					b.Fatalf("Get(%d): val=%q found=%v err=%v", j, val, found, err)
				}
			}
		}
	})

	b.Run("SI_Get_1Key", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx := coord.Begin(IsolationSnapshot)
			val, found, err := tx.Get(ctx, keys[0])
			if err != nil || !found || len(val) == 0 {
				b.Fatalf("Get: val=%q found=%v err=%v", val, found, err)
			}
		}
	})

	b.Run("SI_Get_4Keys", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx := coord.Begin(IsolationSnapshot)
			for j := 0; j < 4; j++ {
				val, found, err := tx.Get(ctx, keys[j])
				if err != nil || !found || len(val) == 0 {
					b.Fatalf("Get(%d): val=%q found=%v err=%v", j, val, found, err)
				}
			}
		}
	})

	b.Run("SSI_GetForUpdate_1Key", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx := coord.Begin(IsolationSerializable)
			val, found, err := tx.GetForUpdate(ctx, keys[0])
			if err != nil || !found || len(val) == 0 {
				b.Fatalf("GetForUpdate: val=%q found=%v err=%v", val, found, err)
			}
		}
	})

	b.Run("SSI_GetForUpdate_4Keys", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx := coord.Begin(IsolationSerializable)
			for j := 0; j < 4; j++ {
				val, found, err := tx.GetForUpdate(ctx, keys[j])
				if err != nil || !found || len(val) == 0 {
					b.Fatalf("GetForUpdate(%d): val=%q found=%v err=%v", j, val, found, err)
				}
			}
		}
	})
}
