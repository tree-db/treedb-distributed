package txn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestReplicatedTxnStore_CodecAndErrorRoundTrip(t *testing.T) {
	if IsReplicatedTxnPayload(nil) || IsReplicatedTxnPayload([]byte{0x01, 0x01, 0x00}) ||
		IsReplicatedTxnPayload([]byte{'G', 0x01, 0x00}) ||
		IsReplicatedTxnPayload([]byte{0x00, 'T', 'S', 'M', 0x01, 0x01}) {
		t.Fatalf("IsReplicatedTxnPayload falsely matched non-txn payload")
	}

	var id TxnID
	id[0], id[15] = 0xAA, 0x55
	cmd := ReplicatedTxnCommand{
		Op:        ReplicatedOpProbeOrPreventIntent,
		NowTS:     hlc.Timestamp{WallTime: 1_000_000, Logical: 3},
		TxnID:     id,
		Key:       []byte("sql/orders/ord-1"),
		CommitTS:  hlc.Timestamp{WallTime: 1_000_500, Logical: 1},
		AnchorKey: []byte("sql/orders/ord-1"),
	}
	raw, err := EncodeReplicatedTxnCommand(cmd)
	if err != nil {
		t.Fatalf("EncodeReplicatedTxnCommand: %v", err)
	}
	if !IsReplicatedTxnPayload(raw) {
		t.Fatalf("IsReplicatedTxnPayload returned false for encoded command")
	}
	decoded, err := DecodeReplicatedTxnCommand(raw)
	if err != nil {
		t.Fatalf("DecodeReplicatedTxnCommand: %v", err)
	}
	if decoded.Op != cmd.Op || decoded.TxnID != cmd.TxnID || !bytes.Equal(decoded.Key, cmd.Key) || decoded.CommitTS != cmd.CommitTS {
		t.Fatalf("decoded command mismatch: got %+v want %+v", decoded, cmd)
	}

	// Verify lossless error round-trip for every structured txn error class.
	errCases := []struct {
		name  string
		err   error
		check func(error) bool
	}{
		{
			name: "serialization_write_too_old",
			err:  newSerializationError("fcw", ErrWriteTooOld),
			check: func(e error) bool {
				var se *SerializationError
				return errors.Is(e, ErrSerializationFailure) && errors.Is(e, ErrWriteTooOld) && errors.As(e, &se) && se.SQLState() == "40001"
			},
		},
		{
			name: "commit_ts_bumped",
			err:  &CommitTSBumpedError{MinCommitTS: hlc.Timestamp{WallTime: 2_000_000, Logical: 7}},
			check: func(e error) bool {
				var be *CommitTSBumpedError
				return errors.As(e, &be) && be.MinCommitTS == (hlc.Timestamp{WallTime: 2_000_000, Logical: 7})
			},
		},
		{
			name: "uncertainty_bump",
			err:  &UncertaintyBumpError{ObservedTS: hlc.Timestamp{WallTime: 3_000_000, Logical: 2}},
			check: func(e error) bool {
				var ue *UncertaintyBumpError
				return errors.As(e, &ue) && ue.ObservedTS == (hlc.Timestamp{WallTime: 3_000_000, Logical: 2})
			},
		},
		{
			name:  "intent_prevented",
			err:   ErrIntentPrevented,
			check: func(e error) bool { return errors.Is(e, ErrIntentPrevented) && errors.Is(e, ErrTxnAborted) },
		},
		{
			name: "out_of_range",
			err:  ErrOutOfRangeBounds,
			check: func(e error) bool {
				return errors.Is(e, ErrOutOfRangeBounds) && errors.Is(e, replication.ErrOutOfRangeBounds)
			},
		},
		{
			name:  "range_split",
			err:   ErrRangeSplit,
			check: func(e error) bool { return errors.Is(e, ErrRangeSplit) },
		},
		{
			name:  "txn_not_found",
			err:   ErrTxnNotFound,
			check: func(e error) bool { return errors.Is(e, ErrTxnNotFound) },
		},
		{
			name:  "txn_wounded",
			err:   ErrTxnWounded,
			check: func(e error) bool { return errors.Is(e, ErrTxnWounded) && errors.Is(e, ErrTxnAborted) },
		},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			got := DecodeTxnError(EncodeTxnError(tc.err))
			if !tc.check(got) {
				t.Fatalf("error round-trip %s failed: in=%v out=%v", tc.name, tc.err, got)
			}
		})
	}
}

func TestReplicatedTxnStore_BoundsFencingAndFollowerReplayDeterminism(t *testing.T) {
	openReplica := func(name string, bounds replication.RangeBounds) (*ReplicatedTxnStore, *treedb.DB) {
		t.Helper()
		db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), name)))
		if err != nil {
			t.Fatalf("open %s db: %v", name, err)
		}
		t.Cleanup(func() { _ = db.Close() })
		clk, err := hlc.NewClock(hlc.Config{})
		if err != nil {
			t.Fatalf("clock %s: %v", name, err)
		}
		rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
			DB:    db,
			Clock: clk,
			BoundsForPartition: func(partID string) (replication.RangeBounds, bool) {
				if partID == "range-1" {
					return bounds, true
				}
				return replication.RangeBounds{}, false
			},
		})
		if err != nil {
			t.Fatalf("NewReplicatedTxnStore %s: %v", name, err)
		}
		return rs, db
	}

	bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	leader, _ := openReplica("leader", bounds)
	follower, _ := openReplica("follower", bounds)

	applyBoth := func(index uint64, cmd ReplicatedTxnCommand) (ReplicatedTxnOutcome, error) {
		t.Helper()
		payload, err := EncodeReplicatedTxnCommand(cmd)
		if err != nil {
			t.Fatalf("encode cmd idx %d: %v", index, err)
		}
		env := replication.CommandEnvelope{
			Version: replication.EnvelopeVersionV1,
			Watermark: replication.Watermark{
				PartitionID: "range-1",
				Epoch:       1,
				Term:        1,
				Index:       index,
			},
			IdempotencyKey: "k-" + string(rune('0'+index)),
			Payload:        payload,
		}
		lResp, lErr := leader.Apply(nil, env)
		fResp, fErr := follower.Apply(nil, env)
		if (lErr == nil) != (fErr == nil) {
			t.Fatalf("idx %d error divergence: leader=%v follower=%v", index, lErr, fErr)
		}
		if lErr != nil {
			return ReplicatedTxnOutcome{}, lErr
		}
		if !bytes.Equal(lResp, fResp) {
			t.Fatalf("idx %d outcome divergence:\nleader=%s\nfollower=%s", index, string(lResp), string(fResp))
		}
		out, derr := decodeReplicatedOutcome(lResp)
		if derr != nil {
			t.Fatalf("idx %d decode outcome: %v", index, derr)
		}
		return out, nil
	}

	futureTS := hlc.Timestamp{WallTime: time.Now().Add(100 * time.Millisecond).UnixNano(), Logical: 4}
	txn1 := TxnID{1}
	txn2 := TxnID{2}

	// 1. Out-of-bounds command MUST fail closed with ErrOutOfRangeBounds on both replicas.
	if _, err := applyBoth(1, ReplicatedTxnCommand{
		Op:    ReplicatedOpCommitSingleRange,
		NowTS: futureTS,
		Txn: &TxnRecord{
			ID:        txn1,
			AnchorKey: []byte("z/oob"),
			ReadTS:    futureTS,
			CommitTS:  futureTS,
		},
		Intents: []WriteIntent{{TxnID: txn1, Key: []byte("z/oob"), Value: []byte("nope"), Op: IntentPut}},
	}); !errors.Is(err, ErrOutOfRangeBounds) || !errors.Is(err, replication.ErrOutOfRangeBounds) {
		t.Fatalf("expected ErrOutOfRangeBounds, got %v", err)
	}

	// 2. Stage + Finalize + Resolve cross-range txn1 deterministically on both replicas.
	stageOut, err := applyBoth(2, ReplicatedTxnCommand{
		Op:          ReplicatedOpStageIntentBatch,
		NowTS:       futureTS,
		StageAnchor: true,
		Txn: &TxnRecord{
			ID:           txn1,
			AnchorKey:    []byte("acct/a1"),
			State:        TxnStaging,
			Isolation:    IsolationSerializable,
			Epoch:        1,
			ReadTS:       futureTS,
			CommitTS:     futureTS,
			Participants: [][]byte{[]byte("acct/a1")},
		},
		Intents: []WriteIntent{{TxnID: txn1, AnchorKey: []byte("acct/a1"), Key: []byte("acct/a1"), Value: []byte("100"), Op: IntentPut}},
	})
	if err != nil || stageOut.Err != nil || stageOut.CommitTS != futureTS {
		t.Fatalf("stage txn1 failed: out=%+v err=%v", stageOut, err)
	}

	finOut, err := applyBoth(3, ReplicatedTxnCommand{
		Op:            ReplicatedOpFinalizeStagingRecord,
		NowTS:         futureTS,
		AnchorKey:     []byte("acct/a1"),
		TxnID:         txn1,
		State:         TxnCommitted,
		CommitTS:      futureTS,
		ExpectedEpoch: 1,
	})
	if err != nil || finOut.Err != nil || finOut.Record == nil || finOut.Record.State != TxnCommitted {
		t.Fatalf("finalize txn1 failed: out=%+v err=%v", finOut, err)
	}

	resOut, err := applyBoth(4, ReplicatedTxnCommand{
		Op:       ReplicatedOpResolveIntentBatch,
		NowTS:    futureTS,
		TxnID:    txn1,
		State:    TxnCommitted,
		CommitTS: futureTS,
		Keys:     [][]byte{[]byte("acct/a1")},
	})
	if err != nil || resOut.Err != nil {
		t.Fatalf("resolve txn1 failed: out=%+v err=%v", resOut, err)
	}
	// Duplicate replay of ResolveIntentBatch must be 100% idempotent.
	resReplay, err := applyBoth(4, ReplicatedTxnCommand{
		Op:       ReplicatedOpResolveIntentBatch,
		NowTS:    futureTS,
		TxnID:    txn1,
		State:    TxnCommitted,
		CommitTS: futureTS,
		Keys:     [][]byte{[]byte("acct/a1")},
	})
	if err != nil || resReplay.Err != nil {
		t.Fatalf("resolve txn1 replay failed: out=%+v err=%v", resReplay, err)
	}

	// 3. CommitSingleRange + duplicate crash-replay at exact (Epoch, Index) must be idempotent!
	ts2 := nextMVCCSafeTimestamp(futureTS)
	c1Cmd := ReplicatedTxnCommand{
		Op:    ReplicatedOpCommitSingleRange,
		NowTS: ts2,
		Txn: &TxnRecord{
			ID:        txn2,
			AnchorKey: []byte("acct/b1"),
			Isolation: IsolationSerializable,
			ReadTS:    ts2,
			CommitTS:  ts2,
		},
		Intents: []WriteIntent{{TxnID: txn2, AnchorKey: []byte("acct/b1"), Key: []byte("acct/b1"), Value: []byte("250"), Op: IntentPut}},
	}
	c1Out, err := applyBoth(5, c1Cmd)
	if err != nil || c1Out.Err != nil || c1Out.CommitTS != ts2 {
		t.Fatalf("CommitSingleRange failed: out=%+v err=%v", c1Out, err)
	}
	c1Replay, err := applyBoth(5, c1Cmd)
	if err != nil || c1Replay.Err != nil || c1Replay.CommitTS != ts2 {
		t.Fatalf("CommitSingleRange replay failed: out=%+v err=%v", c1Replay, err)
	}

	// Verify both leader & follower MVCC stores match 100%, and follower HLC advanced >= ts2!
	for _, k := range []struct {
		key  string
		want string
	}{{"acct/a1", "100"}, {"acct/b1", "250"}} {
		lv, lok, lerr := leader.IntentStore().ReadKey(context.Background(), &TxnRecord{ReadTS: nextMVCCSafeTimestamp(ts2)}, []byte(k.key))
		fv, fok, ferr := follower.IntentStore().ReadKey(context.Background(), &TxnRecord{ReadTS: nextMVCCSafeTimestamp(ts2)}, []byte(k.key))
		if lerr != nil || ferr != nil || !lok || !fok || string(lv) != k.want || string(fv) != k.want {
			t.Fatalf("key %s mismatch: leader=(%q,%v,%v) follower=(%q,%v,%v) want=%q", k.key, lv, lok, lerr, fv, fok, ferr, k.want)
		}
	}
	if followerNow := follower.Clock().Now(); followerNow.Less(ts2) {
		t.Fatalf("follower HLC %s did not advance >= committed ts %s", followerNow, ts2)
	}
}

func TestReplicatedTxnStore_ReadTSCachePromotionFloor(t *testing.T) {
	c := NewReadTSCache()
	t1 := hlc.Timestamp{WallTime: 10_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 20_000, Logical: 2}
	c.RecordPoint([]byte("k1"), t1, TxnID{1})
	c.RaiseLowWater(t2)
	if got := c.MaxReadExcluding([]byte("k-unseen"), TxnID{2}); got != t2 {
		t.Fatalf("MaxReadExcluding after RaiseLowWater = %s, want %s", got, t2)
	}

	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{DB: db})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}
	parentCache := rs.getOrCreateCacheEntry("range-1").cache
	parentCache.RecordPoint([]byte("k-right"), t2, TxnID{9})
	rs.SplitReadTSCache("range-1", "range-2")
	childCache := rs.getOrCreateCacheEntry("range-2").cache
	if got := childCache.MaxReadExcluding([]byte("k-right"), TxnID{8}); got != t2 {
		t.Fatalf("SplitReadTSCache lost parent read timestamp: got %s want %s", got, t2)
	}
}

// TestReplicatedTxnStore_CoLocatedParticipantResolveDoesNotMutateRemoteAnchor
// verifies that when a single SharedDB node hosts BOTH the anchor range
// ("range-1" [nil, "m")) and a participant range ("range-2" ["m", nil)),
// applying ResolveIntentBatch inside the participant range's Raft Apply never
// reads, depends on, or mutates the out-of-range anchor record (even if the
// volatile node-wide localAnchors cache happens to contain it).
func TestReplicatedTxnStore_CoLocatedParticipantResolveDoesNotMutateRemoteAnchor(t *testing.T) {
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "shared-db")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	boundsByPart := map[string]replication.RangeBounds{
		"range-1": {StartKey: nil, EndKey: []byte("m")},
		"range-2": {StartKey: []byte("m"), EndKey: nil},
	}
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		BoundsForPartition: func(partID string) (replication.RangeBounds, bool) {
			b, ok := boundsByPart[partID]
			return b, ok
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	applyOn := func(partID string, idx uint64, cmd ReplicatedTxnCommand) (ReplicatedTxnOutcome, error) {
		payload, encErr := EncodeReplicatedTxnCommand(cmd)
		if encErr != nil {
			t.Fatalf("EncodeReplicatedTxnCommand: %v", encErr)
		}
		resp, appErr := rs.Apply(nil, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Index: idx},
			Payload:   payload,
		})
		if appErr != nil {
			return ReplicatedTxnOutcome{}, appErr
		}
		out, decErr := decodeReplicatedOutcome(resp)
		if decErr != nil {
			t.Fatalf("decodeReplicatedOutcome: %v", decErr)
		}
		return out, nil
	}

	ts1 := hlc.Timestamp{WallTime: time.Now().Add(50 * time.Millisecond).UnixNano(), Logical: 1}
	txn1 := TxnID{0xA1}
	anchor1 := []byte("a/anchor1")
	part1 := []byte("z/part1")

	// Stage anchor1 on range-1 and part1 on range-2.
	if out, err := applyOn("range-1", 1, ReplicatedTxnCommand{
		Op:          ReplicatedOpStageIntentBatch,
		NowTS:       ts1,
		StageAnchor: true,
		Txn: &TxnRecord{
			ID:           txn1,
			AnchorKey:    anchor1,
			State:        TxnStaging,
			Isolation:    IsolationSerializable,
			Epoch:        1,
			ReadTS:       ts1,
			CommitTS:     ts1,
			Participants: [][]byte{anchor1, part1},
		},
		Intents: []WriteIntent{{TxnID: txn1, AnchorKey: anchor1, Key: anchor1, Value: []byte("va1"), Op: IntentPut}},
	}); err != nil || out.Err != nil {
		t.Fatalf("stage anchor1 on range-1: out=%+v err=%v", out, err)
	}
	// Poison the volatile node-wide localAnchors cache to verify Apply ignores it.
	rs.IntentStore().rememberAnchor(txn1, anchor1)

	if out, err := applyOn("range-2", 1, ReplicatedTxnCommand{
		Op:          ReplicatedOpStageIntentBatch,
		NowTS:       ts1,
		StageAnchor: false,
		Txn: &TxnRecord{
			ID:        txn1,
			AnchorKey: anchor1,
			State:     TxnStaging,
			Isolation: IsolationSerializable,
			Epoch:     1,
			ReadTS:    ts1,
			CommitTS:  ts1,
		},
		Intents: []WriteIntent{{TxnID: txn1, AnchorKey: anchor1, Key: part1, Value: []byte("vz1"), Op: IntentPut}},
	}); err != nil || out.Err != nil {
		t.Fatalf("stage part1 on range-2: out=%+v err=%v", out, err)
	}

	// 1. ResolveIntentBatch(COMMITTED) on participant range-2 MUST commit part1
	//    without mutating range-1's STAGING anchor1 record.
	if out, err := applyOn("range-2", 2, ReplicatedTxnCommand{
		Op:       ReplicatedOpResolveIntentBatch,
		NowTS:    ts1,
		TxnID:    txn1,
		State:    TxnCommitted,
		CommitTS: ts1,
		Keys:     [][]byte{part1},
	}); err != nil || out.Err != nil {
		t.Fatalf("resolve part1 COMMITTED on range-2: out=%+v err=%v", out, err)
	}
	rec1, found, err := rs.IntentStore().getTxnRecordRaw(anchor1, txn1)
	if err != nil || !found {
		t.Fatalf("getTxnRecordRaw(anchor1): found=%v err=%v", found, err)
	}
	if rec1.State != TxnStaging {
		t.Fatalf("participant range-2 mutated remote anchor1 state to %v, want TxnStaging", rec1.State)
	}
	valZ1, okZ1, err := rs.IntentStore().ReadKey(context.Background(), &TxnRecord{ReadTS: nextMVCCSafeTimestamp(ts1)}, part1)
	if err != nil || !okZ1 || string(valZ1) != "vz1" {
		t.Fatalf("part1 after participant resolve = (%q, %v, %v), want (vz1, true, nil)", valZ1, okZ1, err)
	}

	// 2. Finalize anchor1 to COMMITTED on its own range-1, then verify a
	//    participant range-2 ResolveIntentBatch(ABORTED) for txn1 does NOT peek
	//    at range-1's COMMITTED anchor1 or fail with "cannot abort committed txn".
	if out, err := applyOn("range-1", 2, ReplicatedTxnCommand{
		Op:            ReplicatedOpFinalizeStagingRecord,
		NowTS:         ts1,
		AnchorKey:     anchor1,
		TxnID:         txn1,
		State:         TxnCommitted,
		CommitTS:      ts1,
		ExpectedEpoch: 1,
	}); err != nil || out.Err != nil || out.Record == nil || out.Record.State != TxnCommitted {
		t.Fatalf("finalize anchor1 on range-1: out=%+v err=%v", out, err)
	}
	if out, err := applyOn("range-2", 3, ReplicatedTxnCommand{
		Op:    ReplicatedOpResolveIntentBatch,
		NowTS: ts1,
		TxnID: txn1,
		State: TxnAborted,
		Keys:  [][]byte{[]byte("z/part1-extra")},
	}); err != nil || out.Err != nil {
		t.Fatalf("participant range-2 ABORT resolve unexpectedly depended on remote range-1 anchor: out=%+v err=%v", out, err)
	}

	// 3. Stage txn2 (anchor2 on range-1, part2 on range-2) and apply ABORTED on
	//    participant range-2 -> anchor2 in range-1 must remain TxnStaging, and
	//    subsequent ResolveIntentBatch on anchor's OWN range-1 transitions it!
	ts2 := nextMVCCSafeTimestamp(ts1)
	txn2 := TxnID{0xA2}
	anchor2 := []byte("a/anchor2")
	part2 := []byte("z/part2")
	if out, err := applyOn("range-1", 3, ReplicatedTxnCommand{
		Op:          ReplicatedOpStageIntentBatch,
		NowTS:       ts2,
		StageAnchor: true,
		Txn: &TxnRecord{
			ID:           txn2,
			AnchorKey:    anchor2,
			State:        TxnStaging,
			Isolation:    IsolationSerializable,
			Epoch:        1,
			ReadTS:       ts2,
			CommitTS:     ts2,
			Participants: [][]byte{anchor2, part2},
		},
		Intents: []WriteIntent{{TxnID: txn2, AnchorKey: anchor2, Key: anchor2, Value: []byte("va2"), Op: IntentPut}},
	}); err != nil || out.Err != nil {
		t.Fatalf("stage anchor2 on range-1: out=%+v err=%v", out, err)
	}
	rs.IntentStore().rememberAnchor(txn2, anchor2)
	if out, err := applyOn("range-2", 4, ReplicatedTxnCommand{
		Op:          ReplicatedOpStageIntentBatch,
		NowTS:       ts2,
		StageAnchor: false,
		Txn: &TxnRecord{
			ID:        txn2,
			AnchorKey: anchor2,
			State:     TxnStaging,
			Isolation: IsolationSerializable,
			Epoch:     1,
			ReadTS:    ts2,
			CommitTS:  ts2,
		},
		Intents: []WriteIntent{{TxnID: txn2, AnchorKey: anchor2, Key: part2, Value: []byte("vz2"), Op: IntentPut}},
	}); err != nil || out.Err != nil {
		t.Fatalf("stage part2 on range-2: out=%+v err=%v", out, err)
	}
	if out, err := applyOn("range-2", 5, ReplicatedTxnCommand{
		Op:    ReplicatedOpResolveIntentBatch,
		NowTS: ts2,
		TxnID: txn2,
		State: TxnAborted,
		Keys:  [][]byte{part2},
	}); err != nil || out.Err != nil {
		t.Fatalf("resolve part2 ABORTED on range-2: out=%+v err=%v", out, err)
	}
	rec2, found, err := rs.IntentStore().getTxnRecordRaw(anchor2, txn2)
	if err != nil || !found || rec2.State != TxnStaging {
		t.Fatalf("anchor2 after participant range-2 abort: found=%v state=%v err=%v, want TxnStaging", found, rec2.State, err)
	}
	if _, hasIntent, err := rs.IntentStore().getIntentRaw(part2); err != nil || hasIntent {
		t.Fatalf("part2 intent should be deleted after abort: hasIntent=%v err=%v", hasIntent, err)
	}
	if out, err := applyOn("range-1", 4, ReplicatedTxnCommand{
		Op:       ReplicatedOpResolveIntentBatch,
		NowTS:    ts2,
		TxnID:    txn2,
		State:    TxnCommitted,
		CommitTS: ts2,
		Keys:     [][]byte{anchor2},
	}); err != nil || out.Err != nil {
		t.Fatalf("resolve anchor2 COMMITTED on owning range-1: out=%+v err=%v", out, err)
	}
	rec2After, found, err := rs.IntentStore().getTxnRecordRaw(anchor2, txn2)
	if err != nil || !found || rec2After.State != TxnCommitted {
		t.Fatalf("anchor2 after owning range-1 resolve: found=%v state=%v err=%v, want TxnCommitted", found, rec2After.State, err)
	}
}

// TestReplicatedTxnStore_ApplyPropagatesStorageErrors verifies that
// ReplicatedTxnStore.Apply only encodes allowlisted deterministic transaction
// validation/conflict errors as nonfatal outcomes and propagates ALL storage
// failures (both non-ErrClosed storage write errors and treedb.ErrClosed) as
// non-nil Go errors so StateApplier never advances its durable watermark past
// an unapplied committed command.
func TestReplicatedTxnStore_ApplyPropagatesStorageErrors(t *testing.T) {
	// 1. Verify explicit allowlist classification directly.
	deterministicErrs := []error{
		ErrInvalidRecord,
		ErrInvalidConfig,
		ErrTxnAborted,
		ErrTxnWounded,
		ErrTxnNotFound,
		ErrWriteTooOld,
		ErrReadRestart,
		ErrIntentConflict,
		ErrIntentPrevented,
		hlc.ErrInvalidTimestamp,
		&CommitTSBumpedError{MinCommitTS: hlc.Timestamp{WallTime: 10_000}},
		&UncertaintyBumpError{ObservedTS: hlc.Timestamp{WallTime: 20_000}},
		newSerializationError("conflict", ErrWriteTooOld),
	}
	for _, err := range deterministicErrs {
		out, goErr := classifyApplyErr(err)
		if goErr != nil || out.Err == nil {
			t.Fatalf("classifyApplyErr(%v) = (out=%+v, goErr=%v), want encoded nonfatal outcome", err, out, goErr)
		}
	}
	storageErrs := []error{
		treedb.ErrClosed,
		virtuallog.ErrClosed,
		ErrOutOfRangeBounds,
		os.ErrPermission,
		io.ErrUnexpectedEOF,
		errors.New("simulated disk EIO"),
	}
	for _, err := range storageErrs {
		out, goErr := classifyApplyErr(err)
		if !errors.Is(goErr, err) || out.Err != nil {
			t.Fatalf("classifyApplyErr(%v) = (out=%+v, goErr=%v), want non-nil Go error propagation", err, out, goErr)
		}
	}

	// 2. Real non-ErrClosed storage failure: pre-seed a DB with one staged
	//    intent, then reopen the DB ReadOnly=true so writes return a genuine
	//    non-ErrClosed storage error from treedb/mvcc. Every mutating Apply op
	//    MUST return a non-nil Go error (never a nil-error encoded reply).
	dbDir := filepath.Join(t.TempDir(), "ro-db")
	rwDB, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, dbDir))
	if err != nil {
		t.Fatalf("treedb.Open rw: %v", err)
	}
	rwStore, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{DB: rwDB})
	if err != nil {
		_ = rwDB.Close()
		t.Fatalf("NewReplicatedTxnStore rw: %v", err)
	}
	ts := hlc.Timestamp{WallTime: time.Now().UnixNano(), Logical: 1}
	stagedID := TxnID{0x51}
	stagePayload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:          ReplicatedOpStageIntentBatch,
		NowTS:       ts,
		StageAnchor: true,
		Txn: &TxnRecord{
			ID:           stagedID,
			AnchorKey:    []byte("k/staged"),
			State:        TxnStaging,
			Isolation:    IsolationSerializable,
			Epoch:        1,
			ReadTS:       ts,
			CommitTS:     ts,
			Participants: [][]byte{[]byte("k/staged")},
		},
		Intents: []WriteIntent{{TxnID: stagedID, AnchorKey: []byte("k/staged"), Key: []byte("k/staged"), Value: []byte("v"), Op: IntentPut}},
	})
	if err != nil {
		_ = rwDB.Close()
		t.Fatalf("encode seed stage: %v", err)
	}
	if _, err := rwStore.Apply(nil, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "range-1", Epoch: 1, Index: 1},
		Payload:   stagePayload,
	}); err != nil {
		_ = rwDB.Close()
		t.Fatalf("seed stage apply: %v", err)
	}
	if err := rwDB.Close(); err != nil {
		t.Fatalf("close rwDB: %v", err)
	}

	roDB, err := treedb.Open(treedb.Options{Dir: dbDir, ReadOnly: true})
	if err != nil {
		t.Fatalf("treedb.Open ro: %v", err)
	}
	roStore, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{DB: roDB})
	if err != nil {
		_ = roDB.Close()
		t.Fatalf("NewReplicatedTxnStore ro: %v", err)
	}

	ts2 := nextMVCCSafeTimestamp(ts)
	roCases := []struct {
		name string
		cmd  ReplicatedTxnCommand
	}{
		{
			name: "CommitSingleRange",
			cmd: ReplicatedTxnCommand{
				Op:    ReplicatedOpCommitSingleRange,
				NowTS: ts2,
				Txn:   &TxnRecord{ID: TxnID{0x52}, AnchorKey: []byte("k/single"), Isolation: IsolationSerializable, ReadTS: ts2, CommitTS: ts2},
				Intents: []WriteIntent{{
					TxnID: TxnID{0x52}, AnchorKey: []byte("k/single"), Key: []byte("k/single"), Value: []byte("v1"), Op: IntentPut,
				}},
			},
		},
		{
			name: "StageIntentBatch",
			cmd: ReplicatedTxnCommand{
				Op:          ReplicatedOpStageIntentBatch,
				NowTS:       ts2,
				StageAnchor: true,
				Txn:         &TxnRecord{ID: TxnID{0x53}, AnchorKey: []byte("k/stage2"), State: TxnStaging, Isolation: IsolationSerializable, Epoch: 1, ReadTS: ts2, CommitTS: ts2},
				Intents:     []WriteIntent{{TxnID: TxnID{0x53}, AnchorKey: []byte("k/stage2"), Key: []byte("k/stage2"), Value: []byte("v2"), Op: IntentPut}},
			},
		},
		{
			name: "ResolveIntentBatch",
			cmd: ReplicatedTxnCommand{
				Op:       ReplicatedOpResolveIntentBatch,
				NowTS:    ts2,
				TxnID:    stagedID,
				State:    TxnCommitted,
				CommitTS: ts2,
				Keys:     [][]byte{[]byte("k/staged")},
			},
		},
		{
			name: "ProbeOrPreventIntent",
			cmd: ReplicatedTxnCommand{
				Op:       ReplicatedOpProbeOrPreventIntent,
				NowTS:    ts2,
				TxnID:    TxnID{0x54},
				Key:      []byte("k/prevent"),
				CommitTS: ts2,
			},
		},
		{
			name: "FinalizeStagingRecord",
			cmd: ReplicatedTxnCommand{
				Op:        ReplicatedOpFinalizeStagingRecord,
				NowTS:     ts2,
				AnchorKey: []byte("k/staged"),
				TxnID:     stagedID,
				State:     TxnCommitted,
				CommitTS:  ts2,
			},
		},
		{
			name: "PushTxnRecord",
			cmd: ReplicatedTxnCommand{
				Op:           ReplicatedOpPushTxnRecord,
				NowTS:        ts2,
				AnchorKey:    []byte("k/missing-anchor"),
				TxnID:        TxnID{0x55},
				FenceMissing: true,
			},
		},
	}

	for i, tc := range roCases {
		payload, err := EncodeReplicatedTxnCommand(tc.cmd)
		if err != nil {
			_ = roDB.Close()
			t.Fatalf("encode %s: %v", tc.name, err)
		}
		resp, err := roStore.Apply(nil, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "range-1", Epoch: 1, Index: uint64(i + 2)},
			Payload:   payload,
		})
		if err == nil {
			_ = roDB.Close()
			t.Fatalf("%s on read-only DB: expected non-nil Go storage error from Apply, got nil (resp=%s)", tc.name, string(resp))
		}
		if errors.Is(err, treedb.ErrClosed) {
			_ = roDB.Close()
			t.Fatalf("%s on read-only DB: expected non-ErrClosed storage error, got ErrClosed: %v", tc.name, err)
		}
	}

	// 3. Closed DB also propagates treedb.ErrClosed as a non-nil Go error.
	if err := roDB.Close(); err != nil {
		t.Fatalf("close roDB: %v", err)
	}
	payload, err := EncodeReplicatedTxnCommand(roCases[0].cmd)
	if err != nil {
		t.Fatalf("encode closed case: %v", err)
	}
	if resp, err := roStore.Apply(nil, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "range-1", Epoch: 1, Index: 99},
		Payload:   payload,
	}); !errors.Is(err, treedb.ErrClosed) {
		t.Fatalf("Apply on closed DB = (resp=%s, err=%v), want treedb.ErrClosed", string(resp), err)
	}
}

type promotionTestClockSource struct {
	wallNano        atomic.Int64
	uncertaintyNano int64
}

func (f *promotionTestClockSource) NowUnixNano() (int64, int64, bool) {
	return f.wallNano.Load(), f.uncertaintyNano, true
}

type memTestLoglet struct {
	mu           sync.Mutex
	partitionID  string
	epoch        uint64
	term         atomic.Uint64
	beforeAppend func()
	records      []virtuallog.Record
	sealed       bool
	closed       bool
}

func (m *memTestLoglet) currentTerm() uint64 {
	if t := m.term.Load(); t > 0 {
		return t
	}
	return 1
}

func (m *memTestLoglet) Tier() virtuallog.Tier { return virtuallog.TierHotSafekeeper }
func (m *memTestLoglet) Epoch() uint64         { return m.epoch }
func (m *memTestLoglet) Append(_ context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	if m.beforeAppend != nil {
		m.beforeAppend()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	if m.sealed {
		return replication.Watermark{}, virtuallog.ErrEpochSealed
	}
	idx := uint64(len(m.records) + 1)
	wm := replication.Watermark{PartitionID: m.partitionID, Epoch: m.epoch, Index: idx, Term: m.currentTerm()}
	m.records = append(m.records, virtuallog.Record{
		Watermark:      wm,
		IdempotencyKey: env.IdempotencyKey,
		Payload:        bytes.Clone(env.Payload),
	})
	return wm, nil
}
func (m *memTestLoglet) ReadRange(_ context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if fromIndex == 0 {
		fromIndex = 1
	}
	start := int(fromIndex - 1)
	if start >= len(m.records) {
		return nil, nil
	}
	end := len(m.records)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	out := make([]virtuallog.Record, end-start)
	copy(out, m.records[start:end])
	return out, nil
}
func (m *memTestLoglet) Seal(_ context.Context) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sealed = true
	return uint64(len(m.records)), nil
}
func (m *memTestLoglet) Watermark(_ context.Context) (replication.Watermark, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return replication.Watermark{PartitionID: m.partitionID, Epoch: m.epoch, Index: uint64(len(m.records)), Term: m.currentTerm()}, nil
}
func (m *memTestLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	return m.Watermark(ctx)
}
func (m *memTestLoglet) Close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	return nil
}

// TestReplicatedTxnStore_PromotionFloorCoversClockUncertainty verifies that
// when a newly promoted primary's physical clock lags the prior leader by less
// than MaxOffset, ensureLeaderReadyForWrite raises its ReadTSCache low-water
// floor to at least Now() + MaxOffset (strictly above linearizable reads
// acknowledged by the faster prior leader) and bumps stale writes via
// CommitTSBumpedError.
func TestReplicatedTxnStore_PromotionFloorCoversClockUncertainty(t *testing.T) {
	ctx := context.Background()
	const maxOffset = 250 * time.Millisecond
	const skew = 150 * time.Millisecond // < maxOffset
	baseWall := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC).UnixNano()

	// Prior leader B's physical clock is ahead of newly promoted leader A by skew (< MaxOffset).
	srcA := &promotionTestClockSource{uncertaintyNano: int64(maxOffset)}
	srcA.wallNano.Store(baseWall)
	srcB := &promotionTestClockSource{uncertaintyNano: int64(maxOffset)}
	srcB.wallNano.Store(baseWall + int64(skew))

	clkA, err := hlc.NewClock(hlc.Config{Source: srcA, MaxOffset: maxOffset})
	if err != nil {
		t.Fatalf("NewClock A: %v", err)
	}
	clkB, err := hlc.NewClock(hlc.Config{Source: srcB, MaxOffset: maxOffset})
	if err != nil {
		t.Fatalf("NewClock B: %v", err)
	}

	// Prior leader B acknowledges a linearizable read at readTSB (baseWall + 150ms).
	readTSB := clkB.Now()

	dbA, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "dbA")))
	if err != nil {
		t.Fatalf("treedb.Open dbA: %v", err)
	}
	defer func() { _ = dbA.Close() }()

	var leaderTerm atomic.Uint64
	leaderTerm.Store(1)
	const partID = "range-1"
	bounds := replication.RangeBounds{}

	rsA, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB:    dbA,
		Clock: clkA,
		BoundsForPartition: func(pid string) (replication.RangeBounds, bool) {
			if pid == partID {
				return bounds, true
			}
			return replication.RangeBounds{}, false
		},
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, leaderTerm.Load()
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore A: %v", err)
	}

	hostA, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-a",
		SharedDB:    dbA,
		RangeBounds: &bounds,
		Loglet:      &memTestLoglet{partitionID: partID, epoch: 1},
		ApplyFunc:   rsA.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost A: %v", err)
	}
	defer func() { _ = hostA.Close() }()

	// Promote leader A while its physical clock still lags B by 150ms.
	leaderTerm.Store(3)
	if _, _, _, _, _, err := rsA.ensureLeaderReadyForWrite(ctx, hostA); err != nil {
		t.Fatalf("ensureLeaderReadyForWrite A: %v", err)
	}

	wantMinFloor := hlc.Timestamp{WallTime: baseWall + int64(maxOffset)}
	gotFloor := rsA.ReadTSCacheLowWater(partID)
	if gotFloor.Less(wantMinFloor) {
		t.Fatalf("promotion ReadTSCacheLowWater = %s, want >= %s (now + MaxOffset)", gotFloor, wantMinFloor)
	}
	if !readTSB.Less(gotFloor) {
		t.Fatalf("promotion ReadTSCacheLowWater = %s did not cover prior leader readTSB %s", gotFloor, readTSB)
	}

	// A write on newly promoted leader A with CommitTS == readTSB MUST be bumped
	// above readTSB via CommitTSBumpedError.
	staleID := TxnID{0x99}
	staleRec := &TxnRecord{
		ID:            staleID,
		AnchorKey:     []byte("k/skew"),
		State:         TxnStaging,
		Isolation:     IsolationSerializable,
		Epoch:         1,
		ReadTS:        readTSB,
		CommitTS:      readTSB,
		LastHeartbeat: readTSB,
		Participants:  [][]byte{[]byte("k/skew")},
	}
	_, stageErr := rsA.ExecuteStageIntentBatch(ctx, hostA, nil, staleRec, []WriteIntent{{
		TxnID: staleID, AnchorKey: []byte("k/skew"), Key: []byte("k/skew"), Value: []byte("stale"), Op: IntentPut,
	}}, true)
	var bumpErr *CommitTSBumpedError
	if !errors.As(stageErr, &bumpErr) {
		t.Fatalf("ExecuteStageIntentBatch at prior leader readTSB %s: expected CommitTSBumpedError, got %v", readTSB, stageErr)
	}
	if !readTSB.Less(bumpErr.MinCommitTS) || !gotFloor.Less(bumpErr.MinCommitTS) {
		t.Fatalf("CommitTSBumpedError.MinCommitTS = %s, want > readTSB (%s) and > floor (%s)", bumpErr.MinCommitTS, readTSB, gotFloor)
	}

	// Verify repeated rapid promotions do NOT compound +MaxOffset past PhysicalNow() + MaxOffset.
	_, _ = clkA.Update(gotFloor)
	leaderTerm.Store(5)
	if _, _, _, _, _, err := rsA.ensureLeaderReadyForWrite(ctx, hostA); err != nil {
		t.Fatalf("second ensureLeaderReadyForWrite A: %v", err)
	}
	gotFloor2 := rsA.ReadTSCacheLowWater(partID)
	maxAllowed := hlc.Timestamp{WallTime: baseWall + int64(maxOffset) + int64(time.Millisecond)}
	if maxAllowed.Less(gotFloor2) {
		t.Fatalf("repeated promotion compounded ReadTSCacheLowWater to %s (> %s)", gotFloor2, maxAllowed)
	}
}

// TestReplicatedTxnStore_CommitSingleRangeIdempotentAcrossRetryAndFailover
// verifies that retrying CommitSingleRange for the same TxnID after a lost
// HTTP reply (both on the same leader and on a newly promoted leader at a new
// Raft index, even when CommitTS > ReadTS and ReadTSCache floor was raised)
// returns the original CommitTS idempotently instead of colliding with its own
// committed MVCC writes.
func TestReplicatedTxnStore_CommitSingleRangeIdempotentAcrossRetryAndFailover(t *testing.T) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-1pc-idem")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const partID = "range-1"
	bounds := replication.RangeBounds{}
	var leaderTerm atomic.Uint64
	leaderTerm.Store(1)

	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		BoundsForPartition: func(pid string) (replication.RangeBounds, bool) {
			return bounds, pid == partID
		},
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, leaderTerm.Load()
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	loglet := &memTestLoglet{partitionID: partID, epoch: 1}
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &bounds,
		Loglet:      loglet,
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	// 1. First CommitSingleRange where ReadTSCache promotion bumps CommitTS > ReadTS.
	txnID := TxnID{0xC1, 0x01}
	key := []byte("acct/counter")
	readTS := rs.Clock().Now()
	rec := &TxnRecord{
		ID:        txnID,
		AnchorKey: key,
		Isolation: IsolationSerializable,
		ReadTS:    readTS,
		CommitTS:  readTS,
	}
	writes := []WriteIntent{{TxnID: txnID, AnchorKey: key, Key: key, Value: []byte("42"), Op: IntentPut}}

	ts1, err := rs.ExecuteCommitSingleRange(ctx, host, nil, rec, writes, nil, nil, false)
	if err != nil {
		t.Fatalf("first ExecuteCommitSingleRange: %v", err)
	}
	if !readTS.Less(ts1) {
		t.Fatalf("expected initial promotion floor to bump ts1 (%s) > readTS (%s)", ts1, readTS)
	}

	// 2. Retry the exact same CommitSingleRange on the same leader (lost HTTP reply).
	ts2, err := rs.ExecuteCommitSingleRange(ctx, host, nil, rec, writes, nil, nil, false)
	if err != nil {
		t.Fatalf("same-leader retry ExecuteCommitSingleRange: %v", err)
	}
	if ts2 != ts1 {
		t.Fatalf("same-leader retry commitTS = %s, want original %s", ts2, ts1)
	}

	// 3. Simulate a duplicate Raft Apply at a BRAND NEW log index (e.g. retry
	//    arriving after leader failover where StateApplier idempotency cache
	//    does not deduplicate the proposal). Must STILL return ts1 with nil error!
	dupPayload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:      ReplicatedOpCommitSingleRange,
		NowTS:   nextMVCCSafeTimestamp(ts1),
		Txn:     &TxnRecord{ID: txnID, AnchorKey: key, Isolation: IsolationSerializable, ReadTS: readTS, CommitTS: nextMVCCSafeTimestamp(ts1)},
		Intents: writes,
	})
	if err != nil {
		t.Fatalf("EncodeReplicatedTxnCommand dup: %v", err)
	}
	rawResp, err := rs.Apply(nil, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Index: 99},
		Payload:   dupPayload,
	})
	if err != nil {
		t.Fatalf("duplicate Apply at new index: %v", err)
	}
	dupOut, err := decodeReplicatedOutcome(rawResp)
	if err != nil || dupOut.Err != nil || dupOut.CommitTS != ts1 {
		t.Fatalf("duplicate Apply outcome = (%+v, %v), want CommitTS=%s err=nil", dupOut, err, ts1)
	}

	// 4. Simulate leader failover (term 1 -> 3) AND hasRemoteReads=true retry:
	//    fast-path lookupCommitted1PC must return ts1 without spurious CommitTSBumpedError!
	leaderTerm.Store(3)
	ts3, err := rs.ExecuteCommitSingleRange(ctx, host, nil, rec, writes, nil, nil, true)
	if err != nil {
		t.Fatalf("post-failover retry ExecuteCommitSingleRange: %v", err)
	}
	if ts3 != ts1 {
		t.Fatalf("post-failover retry commitTS = %s, want original %s", ts3, ts1)
	}
}

func TestReplicatedTxnStore_ExecuteScanSpanPagePagination(t *testing.T) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-scan-page")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const partID = "range-1"
	bounds := replication.RangeBounds{}
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		BoundsForPartition: func(pid string) (replication.RangeBounds, bool) {
			return bounds, pid == partID
		},
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, 1
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &bounds,
		Loglet:      &memTestLoglet{partitionID: partID, epoch: 1},
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	const total = 12
	writes := make([]WriteIntent, 0, total)
	tid := TxnID{0xD1}
	for i := 0; i < total; i++ {
		k := []byte("scan/item-" + string(rune('a'+i)))
		v := bytes.Repeat([]byte{byte('A' + i)}, 80)
		writes = append(writes, WriteIntent{TxnID: tid, AnchorKey: []byte("scan/item-a"), Key: k, Value: v, Op: IntentPut})
	}
	now := rs.Clock().Now()
	commitTS, err := rs.ExecuteCommitSingleRange(ctx, host, nil, &TxnRecord{
		ID: tid, AnchorKey: []byte("scan/item-a"), Isolation: IsolationSerializable, ReadTS: now, CommitTS: now,
	}, writes, nil, nil, false)
	if err != nil {
		t.Fatalf("seed ExecuteCommitSingleRange: %v", err)
	}

	readRec := &TxnRecord{ID: TxnID{0xD2}, Isolation: IsolationSerializable, ReadTS: nextMVCCSafeTimestamp(commitTS)}
	full, err := rs.ExecuteScanSpan(ctx, host, nil, readRec, []byte("scan/"), []byte("scan0"))
	if err != nil || len(full) != total {
		t.Fatalf("ExecuteScanSpan = (%d entries, %v), want %d", len(full), err, total)
	}

	var paged []KVEntry
	pages := 0
	curStart := []byte("scan/")
	for {
		chunk, nextStart, more, perr := rs.ExecuteScanSpanPage(ctx, host, nil, readRec, curStart, []byte("scan0"), 450)
		if perr != nil {
			t.Fatalf("ExecuteScanSpanPage page %d: %v", pages, perr)
		}
		pages++
		paged = append(paged, chunk...)
		if !more {
			break
		}
		if len(nextStart) == 0 || bytes.Compare(nextStart, curStart) <= 0 {
			t.Fatalf("non-monotonic nextStart %q <= %q", nextStart, curStart)
		}
		curStart = nextStart
	}
	if pages < 3 {
		t.Fatalf("expected >= 3 paginated pages, got %d", pages)
	}
	if len(paged) != len(full) {
		t.Fatalf("paginated count = %d, want %d", len(paged), len(full))
	}
	for i := range full {
		if !bytes.Equal(paged[i].Key, full[i].Key) || !bytes.Equal(paged[i].Value, full[i].Value) {
			t.Fatalf("entry %d mismatch: got (%q,%d) want (%q,%d)", i, paged[i].Key, len(paged[i].Value), full[i].Key, len(full[i].Value))
		}
	}
}

// TestReplicatedTxnStore_RaftTermChangeRejectsStaleCacheProposal verifies that:
//  1. Apply deterministically rejects an envelope with ExpectedTerm=3 committed
//     at env.Watermark.Term=5 without mutating KV state.
//  2. When leadership moves A (term 3) -> B (serves read) -> A (term 5) AFTER
//     ReadTSCache validation and BEFORE Raft commit, ExecuteStageIntentBatch
//     and ExecuteCommitSingleRange re-prime ReadTSCache at term 5 and retry
//     instead of committing a stale-validated write under the old term.
func TestReplicatedTxnStore_RaftTermChangeRejectsStaleCacheProposal(t *testing.T) {
	ctx := context.Background()
	const maxOffset = 250 * time.Millisecond
	baseWall := time.Date(2026, 12, 26, 15, 0, 0, 0, time.UTC).UnixNano()

	src := &promotionTestClockSource{uncertaintyNano: int64(maxOffset)}
	src.wallNano.Store(baseWall)
	clk, err := hlc.NewClock(hlc.Config{Source: src, MaxOffset: maxOffset})
	if err != nil {
		t.Fatalf("NewClock: %v", err)
	}

	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-term-fence")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const partID = "range-1"
	bounds := replication.RangeBounds{}
	var liveTerm atomic.Uint64
	liveTerm.Store(3)

	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB:    db,
		Clock: clk,
		BoundsForPartition: func(pid string) (replication.RangeBounds, bool) {
			return bounds, pid == partID
		},
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, liveTerm.Load()
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	// 1. Direct Apply test: ExpectedTerm=3 committed at Watermark.Term=5 MUST
	//    return ErrLeaderTermChanged without mutating MVCC or intents.
	ts0 := hlc.Timestamp{WallTime: baseWall + int64(maxOffset) + int64(time.Millisecond)}
	directKey := []byte("term/direct")
	directPayload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:           ReplicatedOpCommitSingleRange,
		NowTS:        ts0,
		ExpectedTerm: 3,
		Txn:          &TxnRecord{ID: TxnID{0xE1}, AnchorKey: directKey, Isolation: IsolationSerializable, ReadTS: ts0, CommitTS: ts0},
		Intents:      []WriteIntent{{TxnID: TxnID{0xE1}, AnchorKey: directKey, Key: directKey, Value: []byte("must-not-commit"), Op: IntentPut}},
	})
	if err != nil {
		t.Fatalf("encode direct cmd: %v", err)
	}
	resp, err := rs.Apply(nil, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Index: 1, Term: 5},
		Payload:   directPayload,
	})
	if err != nil {
		t.Fatalf("Apply mismatched term returned fatal error: %v", err)
	}
	out, err := decodeReplicatedOutcome(resp)
	if err != nil || !errors.Is(DecodeTxnError(out.Err), ErrLeaderTermChanged) {
		t.Fatalf("Apply mismatched term outcome = (%+v, %v), want ErrLeaderTermChanged", out, err)
	}
	if _, found, rerr := rs.IntentStore().ReadKey(ctx, &TxnRecord{ReadTS: nextMVCCSafeTimestamp(ts0)}, directKey); rerr != nil || found {
		t.Fatalf("mismatched term mutated KV state: found=%v err=%v", found, rerr)
	}

	// 2. Live PartitionHost test: prime A at term 3, then inject a simulated
	//    A (term 3) -> B (reads at baseWall+400ms) -> A (term 5) transition
	//    RIGHT before Raft Append! ExecuteStageIntentBatch must NOT commit at
	//    old CommitTS; it must catch ErrLeaderTermChanged, re-prime ReadTSCache
	//    at term 5 (advancing floor past B's read), and return CommitTSBumpedError!
	var flipped atomic.Bool
	loglet := &memTestLoglet{partitionID: partID, epoch: 1}
	loglet.term.Store(3)
	loglet.beforeAppend = func() {
		if flipped.CompareAndSwap(false, true) {
			// Advance physical clock by 100ms and Raft term 3 -> 5 right before Append.
			src.wallNano.Store(baseWall + int64(100*time.Millisecond))
			loglet.term.Store(5)
			liveTerm.Store(5)
		}
	}
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-a",
		SharedDB:    db,
		RangeBounds: &bounds,
		Loglet:      loglet,
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	if _, _, _, _, _, err := rs.ensureLeaderReadyForWrite(ctx, host); err != nil {
		t.Fatalf("initial prime term 3: %v", err)
	}
	floorTerm3 := rs.ReadTSCacheLowWater(partID)
	staleCommitTS := nextMVCCSafeTimestamp(floorTerm3) // valid at term 3, stale after term 5 re-prime!
	stageKey := []byte("term/stage")
	stageID := TxnID{0xE2}
	_, stageErr := rs.ExecuteStageIntentBatch(ctx, host, nil, &TxnRecord{
		ID:            stageID,
		AnchorKey:     stageKey,
		State:         TxnStaging,
		Isolation:     IsolationSerializable,
		Epoch:         1,
		ReadTS:        staleCommitTS,
		CommitTS:      staleCommitTS,
		LastHeartbeat: staleCommitTS,
		Participants:  [][]byte{stageKey},
	}, []WriteIntent{{TxnID: stageID, AnchorKey: stageKey, Key: stageKey, Value: []byte("v"), Op: IntentPut}}, true)

	var bumpErr *CommitTSBumpedError
	if !errors.As(stageErr, &bumpErr) {
		t.Fatalf("ExecuteStageIntentBatch across term 3->5 flip: expected CommitTSBumpedError after re-priming term 5, got %v", stageErr)
	}
	floorTerm5 := rs.ReadTSCacheLowWater(partID)
	if !staleCommitTS.Less(floorTerm5) || !staleCommitTS.Less(bumpErr.MinCommitTS) {
		t.Fatalf("expected term-5 re-primed floor (%s) and MinCommitTS (%s) > staleCommitTS (%s)", floorTerm5, bumpErr.MinCommitTS, staleCommitTS)
	}
}

// TestReplicatedTxnStore_CommitSingleRangeTimestampBumpRetryDoesNotReplayCachedBump
// verifies that when a 1PC commit with remote reads hits CommitTSBumpedError
// inside Apply (caching the bump under the first proposal's idempotency key),
// retrying ExecuteCommitSingleRange with the SAME TxnID and Epoch but the
// bumped CommitTS uses a distinct idempotency key and commits cleanly.
func TestReplicatedTxnStore_CommitSingleRangeTimestampBumpRetryDoesNotReplayCachedBump(t *testing.T) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-1pc-bump")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const partID = "range-1"
	bounds := replication.RangeBounds{}
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		BoundsForPartition: func(pid string) (replication.RangeBounds, bool) {
			return bounds, pid == partID
		},
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, 1
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &bounds,
		Loglet:      &memTestLoglet{partitionID: partID, epoch: 1},
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	// Seed key k1 at an MVCC timestamp > initial ReadTSCache floor, then have
	// txn2 start at ReadTS == seedTS (same timestamp, no conflict with ReadTSCache!)
	// and attempt 1PC with hasRemoteReads=true. Inside Apply, MVCC equal-TS
	// raises effCommitTS > readTS and returns CommitTSBumpedError (cached in
	// StateApplier's idempotency table!).
	if _, _, _, _, _, err := rs.ensureLeaderReadyForWrite(ctx, host); err != nil {
		t.Fatalf("prime: %v", err)
	}
	key := []byte("bump/k1")
	seedTS := nextMVCCSafeTimestamp(rs.ReadTSCacheLowWater(partID))
	seedID := TxnID{0xF1}
	committedSeedTS, err := rs.ExecuteCommitSingleRange(ctx, host, nil, &TxnRecord{
		ID: seedID, AnchorKey: key, Isolation: IsolationSerializable, ReadTS: seedTS, CommitTS: seedTS,
	}, []WriteIntent{{TxnID: seedID, AnchorKey: key, Key: key, Value: []byte("v1"), Op: IntentPut}}, nil, nil, false)
	if err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	txn2ID := TxnID{0xF2}
	rec2 := &TxnRecord{
		ID:           txn2ID,
		AnchorKey:    key,
		Isolation:    IsolationSerializable,
		Epoch:        1,
		ReadTS:       committedSeedTS,
		CommitTS:     committedSeedTS,
		Participants: [][]byte{[]byte("remote/read-key")},
	}
	writes2 := []WriteIntent{{TxnID: txn2ID, AnchorKey: key, Key: key, Value: []byte("v2"), Op: IntentPut}}

	// Attempt 1: Apply sees latest.Timestamp == commitMVCC, raises effCommitTS,
	// and returns CommitTSBumpedError because hasRemoteReads=true.
	_, err = rs.ExecuteCommitSingleRange(ctx, host, nil, rec2, writes2, nil, nil, true)
	var bumpErr *CommitTSBumpedError
	if !errors.As(err, &bumpErr) {
		t.Fatalf("attempt 1 expected CommitTSBumpedError, got %v", err)
	}

	// Attempt 2: CoordinatorTx refreshes remote reads (updating CommitTS AND
	// LastHeartbeat to bumpErr.MinCommitTS without changing Epoch!) and retries.
	// Must NOT replay the cached CommitTSBumpedError from Attempt 1!
	rec2Retry := rec2.Clone()
	rec2Retry.CommitTS = bumpErr.MinCommitTS
	rec2Retry.LastHeartbeat = bumpErr.MinCommitTS
	gotTS, err := rs.ExecuteCommitSingleRange(ctx, host, nil, &rec2Retry, writes2, nil, nil, true)
	if err != nil {
		t.Fatalf("attempt 2 after CommitTS bump failed (replayed cached bump?): %v", err)
	}
	if gotTS != bumpErr.MinCommitTS {
		t.Fatalf("attempt 2 CommitTS = %s, want %s", gotTS, bumpErr.MinCommitTS)
	}
	val, found, err := rs.IntentStore().ReadKey(ctx, &TxnRecord{ReadTS: nextMVCCSafeTimestamp(gotTS)}, key)
	if err != nil || !found || string(val) != "v2" {
		t.Fatalf("read after attempt 2 = (%q, %v, %v), want (v2, true, nil)", val, found, err)
	}
}

func TestReplicatedTxnStore_ExecuteScanSpanPageStreamsEarlyAndProtectsScannedInterval(t *testing.T) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-scan-stream")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const partID = "range-1"
	bounds := replication.RangeBounds{}
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		BoundsForPartition: func(pid string) (replication.RangeBounds, bool) {
			return bounds, pid == partID
		},
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, 1
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &bounds,
		Loglet:      &memTestLoglet{partitionID: partID, epoch: 1},
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	const total = 1000
	writes := make([]WriteIntent, 0, total)
	seedID := TxnID{0xA1}
	anchor := []byte("row/0000")
	for i := 0; i < total; i++ {
		k := []byte(fmt.Sprintf("row/%04d", i))
		v := bytes.Repeat([]byte{byte('a' + (i % 26))}, 40)
		writes = append(writes, WriteIntent{TxnID: seedID, AnchorKey: anchor, Key: k, Value: v, Op: IntentPut})
	}
	seedTS := rs.Clock().Now()
	commitTS, err := rs.ExecuteCommitSingleRange(ctx, host, nil, &TxnRecord{
		ID: seedID, AnchorKey: anchor, Isolation: IsolationSerializable, ReadTS: seedTS, CommitTS: seedTS,
	}, writes, nil, nil, false)
	if err != nil {
		t.Fatalf("seed ExecuteCommitSingleRange: %v", err)
	}

	// Stage a conflicting intent at row 500 (far past page 1) with higher priority
	// so a reader encountering it cannot wound it and blocks until timeout.
	row500 := []byte("row/0500")
	readTS := nextMVCCSafeTimestamp(commitTS)
	blockerID := TxnID{0xB2}
	blockerRec := &TxnRecord{
		ID:            blockerID,
		AnchorKey:     row500,
		State:         TxnPending,
		Isolation:     IsolationSerializable,
		Priority:      1000,
		ReadTS:        readTS,
		LastHeartbeat: readTS,
	}
	if err := rs.IntentStore().WriteIntentBatch(ctx, blockerRec, []WriteIntent{{
		TxnID:     blockerID,
		AnchorKey: row500,
		Key:       row500,
		Value:     []byte("uncommitted"),
		Op:        IntentPut,
	}}); err != nil {
		t.Fatalf("WriteIntentBatch blocker row 500: %v", err)
	}

	// Place a newer committed version at row 750 inside an SSI uncertainty window
	// above readTS to confirm page 1 also skips out-of-page uncertainty checks.
	row750 := []byte("row/0750")
	uncTS := nextMVCCSafeTimestamp(readTS)
	uncID := TxnID{0xB3}
	uncCommitTS, err := rs.ExecuteCommitSingleRange(ctx, host, nil, &TxnRecord{
		ID: uncID, AnchorKey: row750, Isolation: IsolationSerializable, ReadTS: uncTS, CommitTS: uncTS,
	}, []WriteIntent{{TxnID: uncID, AnchorKey: row750, Key: row750, Value: []byte("uncertain"), Op: IntentPut}}, nil, nil, false)
	if err != nil {
		t.Fatalf("commit uncertain row 750: %v", err)
	}

	readRec := &TxnRecord{
		ID:            TxnID{0xB4},
		Isolation:     IsolationSerializable,
		Priority:      1,
		ReadTS:        readTS,
		LastHeartbeat: uncCommitTS,
	}

	// Page 1 with a small budget must stop early: it must NOT block on row 500's
	// conflicting intent and must NOT bump on row 750's uncertain version.
	const pageBytes = 1000
	page1, nextStart, more, err := rs.ExecuteScanSpanPage(ctx, host, nil, readRec, []byte("row/"), []byte("row0"), pageBytes)
	if err != nil {
		t.Fatalf("ExecuteScanSpanPage page 1 failed (did it scan past page budget?): %v", err)
	}
	if !more || len(nextStart) == 0 || len(page1) == 0 || len(page1) >= 20 {
		t.Fatalf("unexpected page 1 result: len=%d nextStart=%q more=%v", len(page1), nextStart, more)
	}

	// ReadTSCache must cover [row/, nextStart) and MUST NOT cover row 500 or nextStart itself.
	cache := rs.primePrimaryCache(partID, 1, 1)
	if got := cache.MaxReadExcluding(page1[0].Key, TxnID{0xFF}); got.Less(readTS) {
		t.Fatalf("ReadTSCache missing scanned key %q: got %s, want >= %s", page1[0].Key, got, readTS)
	}
	gapKey := append(bytes.Clone(page1[0].Key), 0x00)
	if got := cache.MaxReadExcluding(gapKey, TxnID{0xFF}); got.Less(readTS) {
		t.Fatalf("ReadTSCache missing scanned gap %q: got %s, want >= %s", gapKey, got, readTS)
	}
	if got := cache.MaxReadExcluding(row500, TxnID{0xFF}); !got.Less(readTS) {
		t.Fatalf("ReadTSCache unexpectedly covered uninspected row 500: got %s >= %s", got, readTS)
	}
	if got := cache.MaxReadExcluding(nextStart, TxnID{0xFF}); !got.Less(readTS) {
		t.Fatalf("ReadTSCache unexpectedly covered exclusive nextStart %q: got %s >= %s", nextStart, got, readTS)
	}

	// Paginating forward from page 1 must hit row 500's conflict when reaching it.
	shortCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	cur := nextStart
	hitConflict := false
	for i := 0; i < total; i++ {
		_, ns, m, perr := rs.ExecuteScanSpanPage(shortCtx, host, nil, readRec, cur, []byte("row0"), pageBytes)
		if errors.Is(perr, context.DeadlineExceeded) {
			hitConflict = true
			break
		}
		if perr != nil {
			t.Fatalf("unexpected error while paging toward row 500: %v", perr)
		}
		if !m {
			break
		}
		cur = ns
	}
	if !hitConflict {
		t.Fatalf("expected multi-page scan to block on conflicting intent at row 500")
	}

	// Abort the blocker intent at row 500; paging from row 0 with ReadTS=readTS
	// must now reach row 750 and return UncertaintyBumpError.
	if err := rs.IntentStore().ResolveIntentBatch(ctx, blockerID, TxnAborted, hlc.Timestamp{}, [][]byte{row500}); err != nil {
		t.Fatalf("abort blocker row 500: %v", err)
	}
	cur = []byte("row/")
	hitUnc := false
	for i := 0; i < total; i++ {
		_, ns, m, perr := rs.ExecuteScanSpanPage(ctx, host, nil, readRec, cur, []byte("row0"), pageBytes)
		var uncErr *UncertaintyBumpError
		if errors.As(perr, &uncErr) {
			if uncErr.ObservedTS != uncCommitTS {
				t.Fatalf("UncertaintyBumpError.ObservedTS = %s, want %s", uncErr.ObservedTS, uncCommitTS)
			}
			hitUnc = true
			break
		}
		if perr != nil {
			t.Fatalf("unexpected error while paging toward row 750: %v", perr)
		}
		if !m {
			break
		}
		cur = ns
	}
	if !hitUnc {
		t.Fatalf("expected multi-page scan to hit UncertaintyBumpError at row 750")
	}

	// With ReadTS past uncCommitTS, full multi-page scan must match all 1,000 rows exactly.
	finalRec := &TxnRecord{ID: TxnID{0xB5}, Isolation: IsolationSerializable, ReadTS: nextMVCCSafeTimestamp(uncCommitTS)}
	var paged []KVEntry
	cur = []byte("row/")
	pages := 0
	for {
		chunk, ns, m, perr := rs.ExecuteScanSpanPage(ctx, host, nil, finalRec, cur, []byte("row0"), pageBytes)
		if perr != nil {
			t.Fatalf("final ExecuteScanSpanPage page %d: %v", pages, perr)
		}
		pages++
		paged = append(paged, chunk...)
		if !m {
			break
		}
		if len(ns) == 0 || bytes.Compare(ns, cur) <= 0 {
			t.Fatalf("non-monotonic nextStart %q <= %q", ns, cur)
		}
		cur = ns
	}
	if pages < 100 || len(paged) != total {
		t.Fatalf("final paginated scan = (%d rows across %d pages), want %d rows across >=100 pages", len(paged), pages, total)
	}
	for i := 0; i < total; i++ {
		wantKey := []byte(fmt.Sprintf("row/%04d", i))
		wantVal := bytes.Repeat([]byte{byte('a' + (i % 26))}, 40)
		if i == 750 {
			wantVal = []byte("uncertain")
		}
		if !bytes.Equal(paged[i].Key, wantKey) || !bytes.Equal(paged[i].Value, wantVal) {
			t.Fatalf("row %d mismatch: got (%q,%q) want (%q,%q)", i, paged[i].Key, paged[i].Value, wantKey, wantVal)
		}
	}
}

func TestReplicatedTxnStore_ExecuteScanSpanPageOwnIntentsAndOversizedRow(t *testing.T) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-scan-own")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const partID = "range-1"
	bounds := replication.RangeBounds{}
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		BoundsForPartition: func(pid string) (replication.RangeBounds, bool) {
			return bounds, pid == partID
		},
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, 1
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &bounds,
		Loglet:      &memTestLoglet{partitionID: partID, epoch: 1},
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	// Seed committed rows k/01, k/03, k/05, k/07, k/09, k/11.
	seedID := TxnID{0xC1}
	seedWrites := make([]WriteIntent, 0, 6)
	for _, s := range []string{"k/01", "k/03", "k/05", "k/07", "k/09", "k/11"} {
		k := []byte(s)
		seedWrites = append(seedWrites, WriteIntent{
			TxnID: seedID, AnchorKey: []byte("k/01"), Key: k, Value: bytes.Repeat([]byte("v"), 60), Op: IntentPut,
		})
	}
	now := rs.Clock().Now()
	commitTS, err := rs.ExecuteCommitSingleRange(ctx, host, nil, &TxnRecord{
		ID: seedID, AnchorKey: []byte("k/01"), Isolation: IsolationSerializable, ReadTS: now, CommitTS: now,
	}, seedWrites, nil, nil, false)
	if err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	// Stage own intents: inserts (k/00, k/04, k/12), normal update (k/03),
	// oversized update (k/07 > maxBytes), and deletes (k/01, k/05, k/11).
	ownID := TxnID{0xC2}
	readTS := nextMVCCSafeTimestamp(commitTS)
	ownRec := &TxnRecord{
		ID:            ownID,
		AnchorKey:     []byte("k/00"),
		State:         TxnPending,
		Isolation:     IsolationSerializable,
		ReadTS:        readTS,
		LastHeartbeat: readTS,
	}
	oversizedVal := bytes.Repeat([]byte("X"), 600)
	ownIntents := []WriteIntent{
		{TxnID: ownID, AnchorKey: []byte("k/00"), Key: []byte("k/00"), Value: []byte("ins-first"), Op: IntentPut},
		{TxnID: ownID, AnchorKey: []byte("k/00"), Key: []byte("k/01"), Op: IntentDelete},
		{TxnID: ownID, AnchorKey: []byte("k/00"), Key: []byte("k/03"), Value: []byte("upd-03"), Op: IntentPut},
		{TxnID: ownID, AnchorKey: []byte("k/00"), Key: []byte("k/04"), Value: []byte("ins-mid"), Op: IntentPut},
		{TxnID: ownID, AnchorKey: []byte("k/00"), Key: []byte("k/05"), Op: IntentDelete},
		{TxnID: ownID, AnchorKey: []byte("k/00"), Key: []byte("k/07"), Value: oversizedVal, Op: IntentPut},
		{TxnID: ownID, AnchorKey: []byte("k/00"), Key: []byte("k/11"), Op: IntentDelete},
		{TxnID: ownID, AnchorKey: []byte("k/00"), Key: []byte("k/12"), Value: []byte("ins-last"), Op: IntentPut},
	}
	if err := rs.IntentStore().WriteIntentBatch(ctx, ownRec, ownIntents); err != nil {
		t.Fatalf("WriteIntentBatch own intents: %v", err)
	}

	full, err := rs.ExecuteScanSpan(ctx, host, nil, ownRec, []byte("k/"), []byte("k0"))
	if err != nil {
		t.Fatalf("ExecuteScanSpan full: %v", err)
	}

	const maxBytes = 350
	var paged []KVEntry
	cur := []byte("k/")
	sawOversizedSoloPage := false
	for {
		chunk, ns, more, perr := rs.ExecuteScanSpanPage(ctx, host, nil, ownRec, cur, []byte("k0"), maxBytes)
		if perr != nil {
			t.Fatalf("ExecuteScanSpanPage(%q): %v", cur, perr)
		}
		if len(chunk) == 1 && bytes.Equal(chunk[0].Key, []byte("k/07")) {
			sawOversizedSoloPage = true
			if !more {
				t.Fatalf("expected oversized row page k/07 to set more=true")
			}
		}
		paged = append(paged, chunk...)
		if !more {
			break
		}
		if len(ns) == 0 || bytes.Compare(ns, cur) <= 0 {
			t.Fatalf("non-monotonic nextStart %q <= %q", ns, cur)
		}
		cur = ns
	}
	if !sawOversizedSoloPage {
		t.Fatalf("expected oversized row k/07 to be emitted alone on its own page")
	}
	if len(paged) != len(full) {
		t.Fatalf("paginated count = %d, want %d", len(paged), len(full))
	}
	for i := range full {
		if !bytes.Equal(paged[i].Key, full[i].Key) || !bytes.Equal(paged[i].Value, full[i].Value) {
			t.Fatalf("entry %d mismatch: got (%q,%d) want (%q,%d)", i, paged[i].Key, len(paged[i].Value), full[i].Key, len(full[i].Value))
		}
	}
}

func TestReplicatedTxnStore_Pending1PCMarkerDoesNotAckRetry(t *testing.T) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-1pc-pending")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const partID = "range-1"
	bounds := replication.RangeBounds{}
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		BoundsForPartition: func(pid string) (replication.RangeBounds, bool) {
			return bounds, pid == partID
		},
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, 3
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	loglet := &memTestLoglet{partitionID: partID, epoch: 1}
	loglet.term.Store(3)
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &bounds,
		Loglet:      loglet,
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	// Simulate an MVCC write failure right after persisting the pending 1PC marker.
	txnID := TxnID{0xF9, 0x01}
	key := []byte("pending/k1")
	ts := rs.Clock().Now()
	markerKey := encodeSingleRangeAppliedKey(partID)
	markerVal := encodeSingleRangeAppliedVal(1, 1, txnID, ts)
	if err := rs.persist1PCPending(partID, txnID, ts, markerKey, markerVal); err != nil {
		t.Fatalf("persist1PCPending: %v", err)
	}

	// 1. lookupCommitted1PC must NOT treat pending as committed.
	if _, found, lerr := rs.lookupCommitted1PC(partID, txnID); lerr != nil || found {
		t.Fatalf("lookupCommitted1PC(pending) = (found=%v, err=%v), want (false, nil)", found, lerr)
	}

	// 2. Term-mismatch Apply must reject with ErrLeaderTermChanged instead of
	//    acknowledging the incomplete pending marker.
	rec := &TxnRecord{ID: txnID, AnchorKey: key, Isolation: IsolationSerializable, ReadTS: ts, CommitTS: ts}
	writes := []WriteIntent{{TxnID: txnID, AnchorKey: key, Key: key, Value: []byte("durable-val"), Op: IntentPut}}
	mismatchPayload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:           ReplicatedOpCommitSingleRange,
		NowTS:        ts,
		ExpectedTerm: 2,
		Txn:          rec,
		Intents:      writes,
	})
	if err != nil {
		t.Fatalf("encode mismatch cmd: %v", err)
	}
	resp, err := rs.Apply(nil, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Index: 2, Term: 3},
		Payload:   mismatchPayload,
	})
	if err != nil {
		t.Fatalf("term-mismatch Apply error: %v", err)
	}
	out, err := decodeReplicatedOutcome(resp)
	if err != nil || !errors.Is(DecodeTxnError(out.Err), ErrLeaderTermChanged) {
		t.Fatalf("term-mismatch Apply on pending marker = (%+v, %v), want ErrLeaderTermChanged", out, err)
	}
	if _, found, rerr := rs.IntentStore().ReadKey(ctx, &TxnRecord{ReadTS: nextMVCCSafeTimestamp(ts)}, key); rerr != nil || found {
		t.Fatalf("expected MVCC key absent before pending marker finishes: found=%v err=%v", found, rerr)
	}

	// 3. Leader retry must NOT short-circuit on the pending marker: it must
	//    propose & replay the Apply, write MVCC at ts, and promote to committed.
	gotTS, err := rs.ExecuteCommitSingleRange(ctx, host, nil, rec, writes, nil, nil, false)
	if err != nil {
		t.Fatalf("ExecuteCommitSingleRange completion of pending marker: %v", err)
	}
	if gotTS != ts {
		t.Fatalf("completed CommitTS = %s, want original %s", gotTS, ts)
	}
	val, found, rerr := rs.IntentStore().ReadKey(ctx, &TxnRecord{ReadTS: nextMVCCSafeTimestamp(ts)}, key)
	if rerr != nil || !found || string(val) != "durable-val" {
		t.Fatalf("MVCC read after completion = (%q, %v, %v), want (durable-val, true, nil)", val, found, rerr)
	}
	if committedTS, ok, lerr := rs.lookupCommitted1PC(partID, txnID); lerr != nil || !ok || committedTS != ts {
		t.Fatalf("lookupCommitted1PC after completion = (%s, %v, %v), want (%s, true, nil)", committedTS, ok, lerr, ts)
	}

	// 4. Once committed, a term-mismatch Apply now safely returns the original CommitTS.
	resp2, err := rs.Apply(nil, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Index: 3, Term: 3},
		Payload:   mismatchPayload,
	})
	if err != nil {
		t.Fatalf("post-commit term-mismatch Apply error: %v", err)
	}
	out2, err := decodeReplicatedOutcome(resp2)
	if err != nil || out2.Err != nil || out2.CommitTS != ts {
		t.Fatalf("post-commit term-mismatch Apply = (%+v, %v), want CommitTS=%s err=nil", out2, err, ts)
	}
}

func TestReplicatedTxnStore_Committed1PCRetrySurvivesRangeSplitBounds(t *testing.T) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-1pc-split")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const partID = "range-1"
	var boundsMu sync.RWMutex
	curBounds := replication.RangeBounds{}
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		BoundsForPartition: func(pid string) (replication.RangeBounds, bool) {
			boundsMu.RLock()
			defer boundsMu.RUnlock()
			return curBounds, pid == partID
		},
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, 1
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &curBounds,
		Loglet:      &memTestLoglet{partitionID: partID, epoch: 1},
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	// 1. Commit a 1PC txn at "z/key" while range-1 owns the full keyspace.
	txnID := TxnID{0xFA, 0x01}
	key := []byte("z/key")
	ts := rs.Clock().Now()
	rec := &TxnRecord{ID: txnID, AnchorKey: key, Isolation: IsolationSerializable, ReadTS: ts, CommitTS: ts}
	writes := []WriteIntent{{TxnID: txnID, AnchorKey: key, Key: key, Value: []byte("committed-before-split"), Op: IntentPut}}
	commitTS, err := rs.ExecuteCommitSingleRange(ctx, host, nil, rec, writes, nil, nil, false)
	if err != nil {
		t.Fatalf("initial ExecuteCommitSingleRange: %v", err)
	}

	// 2. Narrow range-1 bounds to ["", "m") simulating a split moving "z/key" to range-2.
	narrowBounds := replication.RangeBounds{EndKey: []byte("m")}
	boundsMu.Lock()
	curBounds = narrowBounds
	boundsMu.Unlock()
	_ = host.Close()
	host2, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &narrowBounds,
		Loglet:      &memTestLoglet{partitionID: partID, epoch: 2},
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost narrow: %v", err)
	}
	defer func() { _ = host2.Close() }()

	// 3. Retry of the already-committed 1PC txn must STILL return its durable
	//    CommitTS on both ExecuteCommitSingleRange and Apply!
	retryTS, err := rs.ExecuteCommitSingleRange(ctx, host2, nil, rec, writes, nil, nil, false)
	if err != nil || retryTS != commitTS {
		t.Fatalf("post-split retry ExecuteCommitSingleRange = (%s, %v), want (%s, nil)", retryTS, err, commitTS)
	}
	dupPayload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:      ReplicatedOpCommitSingleRange,
		NowTS:   nextMVCCSafeTimestamp(commitTS),
		Txn:     rec,
		Intents: writes,
	})
	if err != nil {
		t.Fatalf("encode dup cmd: %v", err)
	}
	rawResp, err := rs.Apply(nil, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: partID, Epoch: 2, Index: 10, Term: 1},
		Payload:   dupPayload,
	})
	if err != nil {
		t.Fatalf("post-split retry Apply error: %v", err)
	}
	out, err := decodeReplicatedOutcome(rawResp)
	if err != nil || out.Err != nil || out.CommitTS != commitTS {
		t.Fatalf("post-split retry Apply outcome = (%+v, %v), want CommitTS=%s err=nil", out, err, commitTS)
	}

	// 4. A brand-new uncommitted txn targeting "z/key" must still fail with ErrOutOfRangeBounds.
	newID := TxnID{0xFA, 0x02}
	_, err = rs.ExecuteCommitSingleRange(ctx, host2, nil,
		&TxnRecord{ID: newID, AnchorKey: key, Isolation: IsolationSerializable, ReadTS: nextMVCCSafeTimestamp(commitTS), CommitTS: nextMVCCSafeTimestamp(commitTS)},
		[]WriteIntent{{TxnID: newID, AnchorKey: key, Key: key, Value: []byte("new"), Op: IntentPut}},
		nil, nil, false)
	if !errors.Is(err, ErrOutOfRangeBounds) {
		t.Fatalf("new uncommitted post-split txn err = %v, want ErrOutOfRangeBounds", err)
	}
}

func TestReplicatedTxnStore_SplitReadTSCacheMergesExistingChildCache(t *testing.T) {
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-split-cache")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{DB: db})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	parent := rs.getOrCreateCacheEntry("range-1").cache
	child := rs.getOrCreateCacheEntry("range-2").cache

	t1 := hlc.Timestamp{WallTime: 100}
	t2 := hlc.Timestamp{WallTime: 200}
	t3 := hlc.Timestamp{WallTime: 300}
	txA := TxnID{0x0A}
	txB := TxnID{0x0B}

	parent.RaiseLowWater(t1)
	parent.RecordPoint([]byte("k-parent"), t3, txA)
	parent.RecordPoint([]byte("k-shared"), t2, txA)
	parent.RecordSpan([]byte("a"), []byte("d"), t3, txA)

	child.RecordPoint([]byte("k-child"), t3, txB)
	child.RecordPoint([]byte("k-shared"), t2, txB)
	child.RecordSpan([]byte("a"), []byte("d"), t2, txB)
	child.RecordSpan([]byte("m"), []byte("z"), t2, txB)

	rs.SplitReadTSCache("range-1", "range-2")

	if got := child.LowWater(); got != t1 {
		t.Fatalf("child LowWater = %s, want %s", got, t1)
	}
	if got := child.MaxReadExcluding([]byte("k-parent"), TxnID{}); got != t3 {
		t.Fatalf("child lost parent point fence: got %s, want %s", got, t3)
	}
	if got := child.MaxReadExcluding([]byte("k-child"), TxnID{}); got != t3 {
		t.Fatalf("child lost own point fence: got %s, want %s", got, t3)
	}
	// Two distinct txns read k-shared at t2, so excluding txA must still report t2.
	if got := child.MaxReadExcluding([]byte("k-shared"), txA); got != t2 {
		t.Fatalf("child k-shared excl txA = %s, want %s", got, t2)
	}
	if got := child.MaxReadExcluding([]byte("b"), TxnID{}); got != t3 {
		t.Fatalf("child lost parent span fence: got %s, want %s", got, t3)
	}
	// Overlapping [a, d) span with distinct owners (child@t2(B) merged with parent@t3(A))
	// must clear soleTxn so neither A nor B is excluded from reading beneath t2/t3.
	if got := child.MaxReadExcluding([]byte("b"), txA); got.Less(t2) {
		t.Fatalf("child [a,d) excl txA = %s, want >= %s", got, t2)
	}
	if got := child.MaxReadExcluding([]byte("b"), txB); got.Less(t2) {
		t.Fatalf("child [a,d) excl txB = %s, want >= %s", got, t2)
	}
	if got := child.MaxReadExcluding([]byte("n"), TxnID{}); got != t2 {
		t.Fatalf("child lost own span fence: got %s, want %s", got, t2)
	}
}

func TestReplicatedTxnStore_ClockUpdateErrorRejectedBeforeReadProtection(t *testing.T) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-clock-err")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	const partID = "range-1"
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, 1
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &replication.RangeBounds{},
		Loglet:      &memTestLoglet{partitionID: partID, epoch: 1},
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	defer func() { _ = host.Close() }()

	base := rs.Clock().Now()
	futureTS := hlc.Timestamp{WallTime: base.WallTime + int64(24*time.Hour)}
	rec := &TxnRecord{ID: TxnID{0xCC, 0x01}, Isolation: IsolationSerializable, ReadTS: futureTS}

	if _, _, _, err := rs.ExecuteReadKey(ctx, host, nil, rec, []byte("k1")); err == nil {
		t.Fatalf("expected ExecuteReadKey to reject far-future ReadTS")
	}
	if _, _, _, err := rs.ExecuteScanSpanPage(ctx, host, nil, rec, []byte("a"), []byte("z"), 1024); err == nil {
		t.Fatalf("expected ExecuteScanSpanPage to reject far-future ReadTS")
	}
	if err := rs.ExecuteRefreshReadSpans(ctx, host, nil, rec.ID, base, futureTS, [][]byte{[]byte("k1")}, nil); err == nil {
		t.Fatalf("expected ExecuteRefreshReadSpans to reject far-future CommitTS")
	}
	cache := rs.getOrCreateCacheEntry(partID).cache
	if got := cache.MaxReadExcluding([]byte("k1"), TxnID{}); !got.Less(futureTS) {
		t.Fatalf("rejected future timestamp leaked into ReadTSCache: got %s >= %s", got, futureTS)
	}
}

// gatedAmbiguousLoglet wraps memTestLoglet to simulate a Raft proposal that
// may have been enqueued before the caller's context cancels: the first
// non-fence Append blocks on gateCh; if ctx cancels first, Append returns
// ctx.Err() while still committing the entry once gateCh closes, and any
// subsequent Append (such as ReplicatedOpFence) orders strictly behind gateCh.
type gatedAmbiguousLoglet struct {
	*memTestLoglet
	gateCh         chan struct{}
	firstEntered   chan struct{}
	firstCommitted chan struct{}
	enteredOnce    sync.Once
	committedOnce  sync.Once
	gateFirst      atomic.Bool
}

func (g *gatedAmbiguousLoglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	if g.gateFirst.CompareAndSwap(true, false) {
		g.enteredOnce.Do(func() { close(g.firstEntered) })
		select {
		case <-g.gateCh:
			wm, err := g.memTestLoglet.Append(ctx, env)
			g.committedOnce.Do(func() { close(g.firstCommitted) })
			return wm, err
		case <-ctx.Done():
			// Simulate an enqueued Raft proposal that still commits once gateCh closes.
			envCopy := env
			envCopy.Payload = bytes.Clone(env.Payload)
			go func() {
				<-g.gateCh
				_, _ = g.memTestLoglet.Append(context.Background(), envCopy)
				g.committedOnce.Do(func() { close(g.firstCommitted) })
			}()
			return replication.Watermark{}, ctx.Err()
		}
	}
	// Order any follow-up barrier/proposal strictly AFTER the enqueued first
	// proposal commits (matching Raft FIFO log ordering).
	select {
	case <-g.firstCommitted:
		return g.memTestLoglet.Append(ctx, env)
	case <-ctx.Done():
		return replication.Watermark{}, ctx.Err()
	}
}

func TestReplicatedTxnStore_AmbiguousProposeCancellationKeepsLatchFenced(t *testing.T) {
	t.Run("commit_single_range_fenced_until_apply", func(t *testing.T) {
		ctx := context.Background()
		db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-ambig-1pc")))
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		const partID = "range-1"
		rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
			DB: db,
			IsLocalLeader: func(pid string) (bool, uint64) {
				return pid == partID, 1
			},
		})
		if err != nil {
			t.Fatalf("NewReplicatedTxnStore: %v", err)
		}
		loglet := &gatedAmbiguousLoglet{
			memTestLoglet:  &memTestLoglet{partitionID: partID, epoch: 1},
			gateCh:         make(chan struct{}),
			firstEntered:   make(chan struct{}),
			firstCommitted: make(chan struct{}),
		}
		loglet.gateFirst.Store(true)

		host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID: partID,
			OwnerID:     "node-1",
			SharedDB:    db,
			RangeBounds: &replication.RangeBounds{},
			Loglet:      loglet,
			ApplyFunc:   rs.Apply,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost: %v", err)
		}
		defer func() { _ = host.Close() }()

		key := []byte("k-ambig")
		baseTS := rs.Clock().Now()
		// Prime leader cache before starting gated proposal.
		if _, _, _, err := rs.ExecuteReadKey(ctx, host, nil, &TxnRecord{ID: TxnID{0x01}, Isolation: IsolationSerializable, ReadTS: baseTS}, key); err != nil {
			t.Fatalf("prime ExecuteReadKey: %v", err)
		}

		writeTS := nextMVCCSafeTimestamp(rs.ReadTSCacheLowWater(partID))
		writeCtx, cancelWrite := context.WithCancel(ctx)
		writeDone := make(chan error, 1)
		go func() {
			_, werr := rs.ExecuteCommitSingleRange(writeCtx, host, nil,
				&TxnRecord{ID: TxnID{0xA1}, AnchorKey: key, Isolation: IsolationSerializable, ReadTS: writeTS, CommitTS: writeTS},
				[]WriteIntent{{TxnID: TxnID{0xA1}, AnchorKey: key, Key: key, Value: []byte("v-committed"), Op: IntentPut}},
				nil, nil, false)
			writeDone <- werr
		}()

		<-loglet.firstEntered
		cancelWrite()
		if werr := <-writeDone; !errors.Is(werr, context.Canceled) {
			t.Fatalf("ExecuteCommitSingleRange err = %v, want context.Canceled", werr)
		}

		// A conflicting read on the same key MUST stay fenced while gateCh is still closed.
		readTS := nextMVCCSafeTimestamp(writeTS)
		type readRes struct {
			val   []byte
			found bool
			err   error
		}
		readDone := make(chan readRes, 1)
		go func() {
			v, f, _, rerr := rs.ExecuteReadKey(ctx, host, nil,
				&TxnRecord{ID: TxnID{0xA2}, Isolation: IsolationSerializable, ReadTS: readTS}, key)
			readDone <- readRes{val: v, found: f, err: rerr}
		}()

		select {
		case r := <-readDone:
			t.Fatalf("conflicting read bypassed ambiguous write latch before proposal applied: got (%q, %v, %v)", r.val, r.found, r.err)
		case <-time.After(60 * time.Millisecond):
		}

		// Release gate: the ambiguous proposal commits, then the background
		// ReplicatedOpFence barrier applies strictly after it and releases the latch.
		close(loglet.gateCh)

		select {
		case r := <-readDone:
			if r.err != nil || !r.found || !bytes.Equal(r.val, []byte("v-committed")) {
				t.Fatalf("post-drain ExecuteReadKey = (%q, %v, %v), want (v-committed, true, nil)", r.val, r.found, r.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for conflicting read to unblock after proposal applied")
		}
		rs.WaitAmbiguousDrains()
	})

	t.Run("stage_intent_batch_fenced_until_term_change", func(t *testing.T) {
		ctx := context.Background()
		db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-ambig-stage")))
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		const partID = "range-1"
		var curTerm atomic.Uint64
		curTerm.Store(1)
		rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
			DB: db,
			IsLocalLeader: func(pid string) (bool, uint64) {
				return pid == partID, curTerm.Load()
			},
		})
		if err != nil {
			t.Fatalf("NewReplicatedTxnStore: %v", err)
		}
		loglet := &gatedAmbiguousLoglet{
			memTestLoglet:  &memTestLoglet{partitionID: partID, epoch: 1},
			gateCh:         make(chan struct{}),
			firstEntered:   make(chan struct{}),
			firstCommitted: make(chan struct{}),
		}
		loglet.gateFirst.Store(true)

		host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID: partID,
			OwnerID:     "node-1",
			SharedDB:    db,
			RangeBounds: &replication.RangeBounds{},
			Loglet:      loglet,
			ApplyFunc:   rs.Apply,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost: %v", err)
		}
		defer func() { _ = host.Close() }()

		key := []byte("k-stage-ambig")
		if _, _, _, err := rs.ExecuteReadKey(ctx, host, nil, &TxnRecord{ID: TxnID{0x01}, Isolation: IsolationSerializable, ReadTS: rs.Clock().Now()}, key); err != nil {
			t.Fatalf("prime ExecuteReadKey: %v", err)
		}

		stageTS := nextMVCCSafeTimestamp(rs.ReadTSCacheLowWater(partID))
		stageCtx, cancelStage := context.WithCancel(ctx)
		stageDone := make(chan error, 1)
		go func() {
			_, serr := rs.ExecuteStageIntentBatch(stageCtx, host, nil,
				&TxnRecord{ID: TxnID{0xB1}, AnchorKey: key, Isolation: IsolationSerializable, ReadTS: stageTS, CommitTS: stageTS},
				[]WriteIntent{{TxnID: TxnID{0xB1}, AnchorKey: key, Key: key, Value: []byte("staged"), Op: IntentPut}},
				true)
			stageDone <- serr
		}()

		<-loglet.firstEntered
		cancelStage()
		if serr := <-stageDone; !errors.Is(serr, context.Canceled) {
			t.Fatalf("ExecuteStageIntentBatch err = %v, want context.Canceled", serr)
		}

		// Conflicting read must stay blocked while term == 1 and gateCh is closed.
		readDone := make(chan error, 1)
		go func() {
			_, _, _, rerr := rs.ExecuteReadKey(ctx, host, nil,
				&TxnRecord{ID: TxnID{0xB2}, Isolation: IsolationSerializable, ReadTS: nextMVCCSafeTimestamp(stageTS)}, key)
			readDone <- rerr
		}()
		select {
		case rerr := <-readDone:
			t.Fatalf("conflicting read bypassed ambiguous stage latch: %v", rerr)
		case <-time.After(60 * time.Millisecond):
		}

		// Advancing Raft term proves the ExpectedTerm=1 proposal cannot apply.
		curTerm.Store(2)
		select {
		case rerr := <-readDone:
			if rerr != nil {
				t.Fatalf("ExecuteReadKey after term change: %v", rerr)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for latch release after term change")
		}
		rs.WaitAmbiguousDrains()
		close(loglet.gateCh)
	})

	t.Run("close_unblocks_without_leaking_latches", func(t *testing.T) {
		ctx := context.Background()
		db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-ambig-close")))
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		const partID = "range-1"
		rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
			DB: db,
			IsLocalLeader: func(pid string) (bool, uint64) {
				return pid == partID, 1
			},
		})
		if err != nil {
			t.Fatalf("NewReplicatedTxnStore: %v", err)
		}
		loglet := &gatedAmbiguousLoglet{
			memTestLoglet:  &memTestLoglet{partitionID: partID, epoch: 1},
			gateCh:         make(chan struct{}),
			firstEntered:   make(chan struct{}),
			firstCommitted: make(chan struct{}),
		}
		loglet.gateFirst.Store(true)

		host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID: partID,
			OwnerID:     "node-1",
			SharedDB:    db,
			RangeBounds: &replication.RangeBounds{},
			Loglet:      loglet,
			ApplyFunc:   rs.Apply,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost: %v", err)
		}

		key := []byte("k-close-ambig")
		if _, _, _, err := rs.ExecuteReadKey(ctx, host, nil, &TxnRecord{ID: TxnID{0x01}, Isolation: IsolationSerializable, ReadTS: rs.Clock().Now()}, key); err != nil {
			t.Fatalf("prime ExecuteReadKey: %v", err)
		}
		writeTS := nextMVCCSafeTimestamp(rs.ReadTSCacheLowWater(partID))
		writeCtx, cancelWrite := context.WithCancel(ctx)
		writeDone := make(chan error, 1)
		go func() {
			_, werr := rs.ExecuteCommitSingleRange(writeCtx, host, nil,
				&TxnRecord{ID: TxnID{0xC1}, AnchorKey: key, Isolation: IsolationSerializable, ReadTS: writeTS, CommitTS: writeTS},
				[]WriteIntent{{TxnID: TxnID{0xC1}, AnchorKey: key, Key: key, Value: []byte("v"), Op: IntentPut}},
				nil, nil, false)
			writeDone <- werr
		}()
		<-loglet.firstEntered
		cancelWrite()
		if werr := <-writeDone; !errors.Is(werr, context.Canceled) {
			t.Fatalf("ExecuteCommitSingleRange err = %v, want context.Canceled", werr)
		}

		// Closing host MUST unblock the background drain cleanly and promptly.
		closeDone := make(chan error, 1)
		go func() {
			cerr := host.Close()
			rs.WaitAmbiguousDrains()
			closeDone <- cerr
		}()
		select {
		case cerr := <-closeDone:
			if cerr != nil {
				t.Fatalf("host.Close: %v", cerr)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("host.Close / WaitAmbiguousDrains deadlocked on ambiguous latch drain")
		}
		close(loglet.gateCh)
	})

	t.Run("latch_stays_held_past_fence_attempt_timeout_and_reader_cancels_cleanly", func(t *testing.T) {
		ctx := context.Background()
		db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-ambig-retry-cancel")))
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		const partID = "range-1"
		var (
			isLead  atomic.Bool
			curTerm atomic.Uint64
		)
		isLead.Store(true)
		curTerm.Store(1)
		rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
			DB: db,
			IsLocalLeader: func(pid string) (bool, uint64) {
				return pid == partID && isLead.Load(), curTerm.Load()
			},
		})
		if err != nil {
			t.Fatalf("NewReplicatedTxnStore: %v", err)
		}
		// Force short per-attempt fence timeout so the drain retries multiple
		// times while the proposal is still stalled in validatedTerm=1.
		rs.ambiguousFenceTimeout = 25 * time.Millisecond
		defer rs.Close()

		loglet := &gatedAmbiguousLoglet{
			memTestLoglet:  &memTestLoglet{partitionID: partID, epoch: 1},
			gateCh:         make(chan struct{}),
			firstEntered:   make(chan struct{}),
			firstCommitted: make(chan struct{}),
		}
		loglet.gateFirst.Store(true)

		host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID: partID,
			OwnerID:     "node-1",
			SharedDB:    db,
			RangeBounds: &replication.RangeBounds{},
			Loglet:      loglet,
			ApplyFunc:   rs.Apply,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost: %v", err)
		}
		defer func() { _ = host.Close() }()

		key := []byte("k-retry-cancel")
		if _, _, _, err := rs.ExecuteReadKey(ctx, host, nil, &TxnRecord{ID: TxnID{0x01}, Isolation: IsolationSerializable, ReadTS: rs.Clock().Now()}, key); err != nil {
			t.Fatalf("prime ExecuteReadKey: %v", err)
		}

		writeTS := nextMVCCSafeTimestamp(rs.ReadTSCacheLowWater(partID))
		writeCtx, cancelWrite := context.WithCancel(ctx)
		writeDone := make(chan error, 1)
		go func() {
			_, werr := rs.ExecuteCommitSingleRange(writeCtx, host, nil,
				&TxnRecord{ID: TxnID{0xE1}, AnchorKey: key, Isolation: IsolationSerializable, ReadTS: writeTS, CommitTS: writeTS},
				[]WriteIntent{{TxnID: TxnID{0xE1}, AnchorKey: key, Key: key, Value: []byte("v-eventually"), Op: IntentPut}},
				nil, nil, false)
			writeDone <- werr
		}()
		<-loglet.firstEntered
		cancelWrite()
		if werr := <-writeDone; !errors.Is(werr, context.Canceled) {
			t.Fatalf("ExecuteCommitSingleRange err = %v, want context.Canceled", werr)
		}

		// Wait past several 25ms per-attempt fence timeouts AND toggle temporary
		// non-leader in the SAME validatedTerm=1: the latch MUST stay held!
		isLead.Store(false)
		time.Sleep(60 * time.Millisecond)
		isLead.Store(true)
		time.Sleep(60 * time.Millisecond)

		// (a) A conflicting read with a short context timeout MUST unblock
		// promptly with context.DeadlineExceeded (proving LatchManager is
		// context-cancellable AND the latch is still held past attempt timeouts!).
		readTS := nextMVCCSafeTimestamp(writeTS)
		shortCtx, shortCancel := context.WithTimeout(ctx, 40*time.Millisecond)
		start := time.Now()
		_, _, _, rerr := rs.ExecuteReadKey(shortCtx, host, nil,
			&TxnRecord{ID: TxnID{0xE2}, Isolation: IsolationSerializable, ReadTS: readTS}, key)
		elapsed := time.Since(start)
		shortCancel()
		if !errors.Is(rerr, context.DeadlineExceeded) {
			t.Fatalf("conflicting read err = %v, want context.DeadlineExceeded", rerr)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("conflicting read took %s to honor 40ms context deadline", elapsed)
		}

		// Also verify multi-key AcquirePoints and AcquireSpan honor ctx cancellation cleanly.
		ptsCtx, ptsCancel := context.WithTimeout(ctx, 30*time.Millisecond)
		if _, perr := rs.store.latches.AcquirePoints(ptsCtx, [][]byte{[]byte("a-other"), EncodeIntentKey(key)}, true); !errors.Is(perr, context.DeadlineExceeded) {
			t.Fatalf("AcquirePoints err = %v, want context.DeadlineExceeded", perr)
		}
		ptsCancel()
		// Ensure the non-conflicting partial key "a-other" was cleanly unlocked on cancel.
		gOther, oerr := rs.store.latches.AcquirePoint(ctx, []byte("a-other"), true)
		if oerr != nil {
			t.Fatalf("partial latch leaked on AcquirePoints cancel: %v", oerr)
		}
		gOther.Release()

		spanCtx, spanCancel := context.WithTimeout(ctx, 30*time.Millisecond)
		if _, serr := rs.store.latches.AcquireSpan(spanCtx, []byte(IntentKeyPrefix), prefixUpperBound([]byte(IntentKeyPrefix)), false); !errors.Is(serr, context.DeadlineExceeded) {
			t.Fatalf("AcquireSpan err = %v, want context.DeadlineExceeded", serr)
		}
		spanCancel()

		// (b) Now release the gate: the ambiguous proposal commits, the retry
		// ReplicatedOpFence applies strictly after it, and a subsequent read
		// observes "v-eventually"!
		close(loglet.gateCh)
		rs.WaitAmbiguousDrains()

		val, found, _, rerr := rs.ExecuteReadKey(ctx, host, nil,
			&TxnRecord{ID: TxnID{0xE3}, Isolation: IsolationSerializable, ReadTS: readTS}, key)
		if rerr != nil || !found || !bytes.Equal(val, []byte("v-eventually")) {
			t.Fatalf("post-drain ExecuteReadKey = (%q, %v, %v), want (v-eventually, true, nil)", val, found, rerr)
		}
	})
}

func TestReplicatedTxnStore_MergeCarriesRightReadFenceAcrossDifferentLeaders(t *testing.T) {
	ctx := context.Background()
	const maxOffset = 250 * time.Millisecond
	baseWall := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC).UnixNano()

	// Node B (prior leader of range-2) leads Node A (leader of range-1) by 100ms (< MaxOffset).
	srcA := &promotionTestClockSource{uncertaintyNano: int64(maxOffset)}
	srcA.wallNano.Store(baseWall)
	clkA, err := hlc.NewClock(hlc.Config{Source: srcA, MaxOffset: maxOffset})
	if err != nil {
		t.Fatalf("NewClock A: %v", err)
	}
	srcB := &promotionTestClockSource{uncertaintyNano: int64(maxOffset)}
	srcB.wallNano.Store(baseWall + int64(100*time.Millisecond))
	clkB, err := hlc.NewClock(hlc.Config{Source: srcB, MaxOffset: maxOffset})
	if err != nil {
		t.Fatalf("NewClock B: %v", err)
	}

	dbA, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-merge-a")))
	if err != nil {
		t.Fatalf("treedb.Open A: %v", err)
	}
	defer func() { _ = dbA.Close() }()
	dbB, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-merge-b")))
	if err != nil {
		t.Fatalf("treedb.Open B: %v", err)
	}
	defer func() { _ = dbB.Close() }()

	var leftHost, rightHostA *virtuallog.PartitionHost
	rsA, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB:    dbA,
		Clock: clkA,
		BoundsForPartition: func(partID string) (replication.RangeBounds, bool) {
			if partID == "range-1" && leftHost != nil {
				return leftHost.RangeBounds()
			}
			if partID == "range-2" && rightHostA != nil {
				return rightHostA.RangeBounds()
			}
			return replication.RangeBounds{}, false
		},
		IsLocalLeader: func(pid string) (bool, uint64) { return true, 1 },
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore A: %v", err)
	}
	rsB, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB:    dbB,
		Clock: clkB,
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == "range-2", 1
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore B: %v", err)
	}

	leftBounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	rightBounds := replication.RangeBounds{StartKey: []byte("m"), EndKey: nil}

	leftHost, err = virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "range-1",
		OwnerID:     "node-a",
		SharedDB:    dbA,
		RangeBounds: &leftBounds,
		RangeEpoch:  1,
		Loglet:      &memTestLoglet{partitionID: "range-1", epoch: 1},
		ApplyFunc:   rsA.Apply,
		OnBeforeMergePublish: func(leftPartID, rightPartID string, wall int64, logical uint32) {
			rsA.InstallMergeReadFence(leftPartID, rightPartID, hlc.Timestamp{WallTime: wall, Logical: logical})
		},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost left: %v", err)
	}
	defer func() { _ = leftHost.Close() }()

	rightHostA, err = virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "range-2",
		OwnerID:     "node-a",
		SharedDB:    dbA,
		RangeBounds: &rightBounds,
		RangeEpoch:  1,
		Loglet:      &memTestLoglet{partitionID: "range-2", epoch: 1},
		ApplyFunc:   rsA.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost rightA: %v", err)
	}
	defer func() { _ = rightHostA.Close() }()

	rightHostB, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "range-2",
		OwnerID:     "node-b",
		SharedDB:    dbB,
		RangeBounds: &rightBounds,
		RangeEpoch:  1,
		Loglet:      &memTestLoglet{partitionID: "range-2", epoch: 1},
		ApplyFunc:   rsB.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost rightB: %v", err)
	}
	defer func() { _ = rightHostB.Close() }()

	// Prime Node A's left range BEFORE the read on Node B, and advance clocks so
	// Node A's existing left lowWater is BELOW Node B's read ts_R!
	if _, _, _, err := rsA.ExecuteReadKey(ctx, leftHost, nil, &TxnRecord{ID: TxnID{0x01}, Isolation: IsolationSerializable, ReadTS: clkA.Now()}, []byte("b/init")); err != nil {
		t.Fatalf("prime leftHost: %v", err)
	}
	// Advance wall clocks by 500ms so range-1's old lowWater (base+250ms) is stale relative to ts_R!
	srcA.wallNano.Add(int64(500 * time.Millisecond))
	srcB.wallNano.Add(int64(500 * time.Millisecond))

	// Node B serves a linearizable read on absorbed key "m/key" at ts_R!
	tsR := clkB.Now()
	if _, _, _, err := rsB.ExecuteReadKey(ctx, rightHostB, nil, &TxnRecord{ID: TxnID{0x02}, Isolation: IsolationSerializable, ReadTS: tsR}, []byte("m/key")); err != nil {
		t.Fatalf("Node B ExecuteReadKey on range-2: %v", err)
	}

	// Now merge range-2 into range-1 on Node A (note: Node A's local range-2 cache is EMPTY!).
	sealedWM, err := rightHostA.FreezeForMerge(ctx, "range-1", 1)
	if err != nil {
		t.Fatalf("FreezeForMerge: %v", err)
	}
	fence := rsA.CaptureMergeReadFence("range-2")
	if fence.Less(tsR) {
		t.Fatalf("CaptureMergeReadFence = %s < ts_R %s", fence, tsR)
	}
	if _, err := leftHost.ProposeMergeBarrier(ctx, virtuallog.MergeBarrierPayload{
		LeftPartitionID:       "range-1",
		RightPartitionID:      "range-2",
		RightRangeID:          2,
		RightStartKey:         []byte("m"),
		RightEndKey:           nil,
		RightSealedEpoch:      sealedWM.Epoch,
		RightSealedIndex:      sealedWM.Index,
		RightReadFenceWall:    fence.WallTime,
		RightReadFenceLogical: fence.Logical,
		NextRangeEpoch:        2,
	}); err != nil {
		t.Fatalf("ProposeMergeBarrier: %v", err)
	}

	// A subsequent write to absorbed key "m/key" on surviving range-1 with an
	// old commitTS <= ts_R MUST commit strictly above ts_R!
	staleTS := clkA.Now() // <= ts_R because Node A lags Node B by 100ms
	if !staleTS.Less(tsR) {
		t.Fatalf("expected staleTS %s < ts_R %s", staleTS, tsR)
	}
	commitTS, err := rsA.ExecuteCommitSingleRange(ctx, leftHost, nil,
		&TxnRecord{ID: TxnID{0x03}, AnchorKey: []byte("m/key"), Isolation: IsolationSerializable, ReadTS: staleTS, CommitTS: staleTS},
		[]WriteIntent{{TxnID: TxnID{0x03}, AnchorKey: []byte("m/key"), Key: []byte("m/key"), Value: []byte("post-merge"), Op: IntentPut}},
		nil, nil, false)
	if err != nil {
		t.Fatalf("post-merge ExecuteCommitSingleRange: %v", err)
	}
	if !tsR.Less(commitTS) {
		t.Fatalf("post-merge write committed at %s <= pre-merge right read ts_R %s", commitTS, tsR)
	}
}

func TestReplicatedTxnStore_Committed1PCOutcomeSurvivesMergeRetirement(t *testing.T) {
	ctx := context.Background()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-1pc-merge")))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	var leftHost, rightHost *virtuallog.PartitionHost
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		BoundsForPartition: func(partID string) (replication.RangeBounds, bool) {
			if partID == "range-1" && leftHost != nil {
				return leftHost.RangeBounds()
			}
			if partID == "range-2" && rightHost != nil {
				return rightHost.RangeBounds()
			}
			return replication.RangeBounds{}, false
		},
		IsLocalLeader: func(pid string) (bool, uint64) { return true, 1 },
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore: %v", err)
	}

	leftBounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	rightBounds := replication.RangeBounds{StartKey: []byte("m"), EndKey: nil}

	leftHost, err = virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "range-1",
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &leftBounds,
		RangeEpoch:  1,
		Loglet:      &memTestLoglet{partitionID: "range-1", epoch: 1},
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost left: %v", err)
	}
	defer func() { _ = leftHost.Close() }()

	rightHost, err = virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: "range-2",
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &rightBounds,
		RangeEpoch:  1,
		Loglet:      &memTestLoglet{partitionID: "range-2", epoch: 1},
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost right: %v", err)
	}
	defer func() { _ = rightHost.Close() }()

	// 1. Commit a 1PC transaction on range-2.
	key := []byte("m/lost-reply")
	txnID := TxnID{0xE1, 0x01}
	baseTS := rs.Clock().Now()
	rec := &TxnRecord{ID: txnID, AnchorKey: key, Isolation: IsolationSerializable, ReadTS: baseTS, CommitTS: baseTS}
	writes := []WriteIntent{{TxnID: txnID, AnchorKey: key, Key: key, Value: []byte("v1"), Op: IntentPut}}

	origCommitTS, err := rs.ExecuteCommitSingleRange(ctx, rightHost, nil, rec, writes, nil, nil, false)
	if err != nil {
		t.Fatalf("initial ExecuteCommitSingleRange on range-2: %v", err)
	}

	// Verify a pending-only 1PC record is NEVER returned by LookupCommitted1PC.
	pendingID := TxnID{0xE1, 0x02}
	if err := rs.persist1PCPending("range-2", pendingID, origCommitTS, nil, nil); err != nil {
		t.Fatalf("persist1PCPending: %v", err)
	}
	if _, found, err := rs.LookupCommitted1PC("range-2", pendingID); err != nil || found {
		t.Fatalf("LookupCommitted1PC returned pending entry: found=%v err=%v", found, err)
	}
	if _, found, err := rs.LookupCommitted1PC("range-1", pendingID); err != nil || found {
		t.Fatalf("LookupCommitted1PC on left returned pending entry: found=%v err=%v", found, err)
	}

	// 2. Simulate lost 1PC reply followed by merge retirement of range-2 into range-1.
	sealedWM, err := rightHost.FreezeForMerge(ctx, "range-1", 1)
	if err != nil {
		t.Fatalf("FreezeForMerge: %v", err)
	}
	mergeRes, err := leftHost.ProposeMergeBarrier(ctx, virtuallog.MergeBarrierPayload{
		LeftPartitionID:  "range-1",
		RightPartitionID: "range-2",
		RightRangeID:     2,
		RightStartKey:    []byte("m"),
		RightEndKey:      nil,
		RightSealedEpoch: sealedWM.Epoch,
		RightSealedIndex: sealedWM.Index,
		NextRangeEpoch:   2,
	})
	if err != nil {
		t.Fatalf("ProposeMergeBarrier: %v", err)
	}
	rightHost.MarkMergedInto(mergeRes.Merged)

	// 3. Outcome-only lookup for retired range-2 returns exact origCommitTS.
	gotRetired, found, err := rs.LookupCommitted1PC("range-2", txnID)
	if err != nil || !found || gotRetired != origCommitTS {
		t.Fatalf("LookupCommitted1PC(range-2) = (%s, %v, %v), want (%s, true, nil)", gotRetired, found, err, origCommitTS)
	}

	// 4. Retrying ExecuteCommitSingleRange on surviving merged range-1 recovers
	//    the exact original CommitTS instead of returning ErrWriteTooOld!
	retryTS, err := rs.ExecuteCommitSingleRange(ctx, leftHost, nil, rec, writes, nil, nil, false)
	if err != nil || retryTS != origCommitTS {
		t.Fatalf("post-merge retry ExecuteCommitSingleRange on range-1 = (%s, %v), want (%s, nil)", retryTS, err, origCommitTS)
	}

	// 5. Replaying Apply on surviving range-1 also recovers exact origCommitTS.
	dupPayload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:      ReplicatedOpCommitSingleRange,
		NowTS:   nextMVCCSafeTimestamp(origCommitTS),
		Txn:     rec,
		Intents: writes,
	})
	if err != nil {
		t.Fatalf("encode dup cmd: %v", err)
	}
	rawResp, err := rs.Apply(nil, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "range-1", Epoch: 1, Index: 99, Term: 1},
		Payload:   dupPayload,
	})
	if err != nil {
		t.Fatalf("post-merge Apply error: %v", err)
	}
	out, err := decodeReplicatedOutcome(rawResp)
	if err != nil || out.Err != nil || out.CommitTS != origCommitTS {
		t.Fatalf("post-merge Apply outcome = (%+v, %v), want CommitTS=%s err=nil", out, err, origCommitTS)
	}
}

func TestReplicatedTxnStore_PromotionDerivedTimestampOnLaggingPeer(t *testing.T) {
	ctx := context.Background()
	const maxOffset = 250 * time.Millisecond
	const lag = 100 * time.Millisecond
	baseWall := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC).UnixNano()

	// Peer A leads Peer B by 100ms (< MaxOffset=250ms).
	srcA := &promotionTestClockSource{uncertaintyNano: int64(maxOffset)}
	srcA.wallNano.Store(baseWall + int64(lag))
	clkA, err := hlc.NewClock(hlc.Config{Source: srcA, MaxOffset: maxOffset})
	if err != nil {
		t.Fatalf("NewClock A: %v", err)
	}
	srcB := &promotionTestClockSource{uncertaintyNano: int64(maxOffset)}
	srcB.wallNano.Store(baseWall)
	clkB, err := hlc.NewClock(hlc.Config{Source: srcB, MaxOffset: maxOffset})
	if err != nil {
		t.Fatalf("NewClock B: %v", err)
	}

	dbA, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-lag-a")))
	if err != nil {
		t.Fatalf("treedb.Open A: %v", err)
	}
	defer func() { _ = dbA.Close() }()
	dbB, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, filepath.Join(t.TempDir(), "db-lag-b")))
	if err != nil {
		t.Fatalf("treedb.Open B: %v", err)
	}
	defer func() { _ = dbB.Close() }()

	const partID = "range-1"
	rsA, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{DB: dbA, Clock: clkA})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore A: %v", err)
	}
	rsB, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB:    dbB,
		Clock: clkB,
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, 1
		},
	})
	if err != nil {
		t.Fatalf("NewReplicatedTxnStore B: %v", err)
	}
	hostB, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-b",
		SharedDB:    dbB,
		RangeBounds: &replication.RangeBounds{},
		Loglet:      &memTestLoglet{partitionID: partID, epoch: 1},
		ApplyFunc:   rsB.Apply,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost B: %v", err)
	}
	defer func() { _ = hostB.Close() }()

	// (a) Promotion-derived timestamp on Peer A exceeds Peer B's phys + MaxOffset
	// by ~100ms, yet lies within the bounded 2*MaxOffset promotion window.
	promoTS := nextMVCCSafeTimestamp(rsA.promotionReadTSFloor())
	if _, uerr := clkB.Update(promoTS); !errors.Is(uerr, hlc.ErrClockSkewExceeded) {
		t.Fatalf("expected raw clkB.Update(promoTS) to fail with ErrClockSkewExceeded, got %v", uerr)
	}

	// Simulate Peer B's physical clock advancing past the 100ms lag shortly after.
	go func() {
		time.Sleep(15 * time.Millisecond)
		srcB.wallNano.Add(int64(110 * time.Millisecond))
	}()

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rec := &TxnRecord{ID: TxnID{0xD1, 0x01}, Isolation: IsolationSerializable, ReadTS: promoTS}
	if _, _, _, err := rsB.ExecuteReadKey(readCtx, hostB, nil, rec, []byte("k1")); err != nil {
		t.Fatalf("ExecuteReadKey with promotion-derived ts failed after catch-up: %v", err)
	}

	// Test ExecuteScanSpanPage and ExecuteRefreshReadSpans with a fresh promotion-derived ts.
	srcA.wallNano.Add(int64(200 * time.Millisecond))
	srcB.wallNano.Add(int64(200 * time.Millisecond))
	promoTS2 := nextMVCCSafeTimestamp(rsA.promotionReadTSFloor())
	go func() {
		time.Sleep(15 * time.Millisecond)
		srcB.wallNano.Add(int64(110 * time.Millisecond))
	}()
	rec2 := &TxnRecord{ID: TxnID{0xD1, 0x02}, Isolation: IsolationSerializable, ReadTS: promoTS2}
	if _, _, _, err := rsB.ExecuteScanSpanPage(readCtx, hostB, nil, rec2, []byte("a"), []byte("z"), 1024); err != nil {
		t.Fatalf("ExecuteScanSpanPage with promotion-derived ts failed after catch-up: %v", err)
	}

	srcA.wallNano.Add(int64(200 * time.Millisecond))
	srcB.wallNano.Add(int64(200 * time.Millisecond))
	promoTS3 := nextMVCCSafeTimestamp(rsA.promotionReadTSFloor())
	go func() {
		time.Sleep(15 * time.Millisecond)
		srcB.wallNano.Add(int64(110 * time.Millisecond))
	}()
	if err := rsB.ExecuteRefreshReadSpans(readCtx, hostB, nil, TxnID{0xD1, 0x03}, promoTS2, promoTS3, [][]byte{[]byte("k1")}, nil); err != nil {
		t.Fatalf("ExecuteRefreshReadSpans with promotion-derived ts failed after catch-up: %v", err)
	}

	// Post-merge-fence timestamp (~2.5*MaxOffset ahead of lagging Peer B) MUST
	// also succeed cleanly after Peer B's physical clock catches up!
	mergeFenceTS := nextMVCCSafeTimestamp(rsA.CaptureMergeReadFence("range-2"))
	if _, uerr := clkB.Update(mergeFenceTS); !errors.Is(uerr, hlc.ErrClockSkewExceeded) {
		t.Fatalf("expected raw clkB.Update(mergeFenceTS) to fail with ErrClockSkewExceeded, got %v", uerr)
	}
	go func() {
		time.Sleep(15 * time.Millisecond)
		// Advance Peer B by 400ms so mergeFenceTS (~600ms ahead of B) falls within B + MaxOffset (250ms).
		srcB.wallNano.Add(int64(400 * time.Millisecond))
	}()
	recMerge := &TxnRecord{ID: TxnID{0xD1, 0x04}, Isolation: IsolationSerializable, ReadTS: mergeFenceTS}
	if _, _, _, err := rsB.ExecuteReadKey(readCtx, hostB, nil, recMerge, []byte("k-merge-fence")); err != nil {
		t.Fatalf("ExecuteReadKey with post-merge-fence ts (~2.5*MaxOffset) failed after catch-up: %v", err)
	}

	// (b) Far-future timestamps (+10s and year 2100) MUST be rejected IMMEDIATELY
	// without sleeping or recording any read protection.
	for _, tc := range []struct {
		name string
		ts   hlc.Timestamp
	}{
		{name: "plus_10s", ts: hlc.Timestamp{WallTime: srcB.wallNano.Load() + int64(10*time.Second)}},
		{name: "year_2100", ts: hlc.Timestamp{WallTime: time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			badRec := &TxnRecord{ID: TxnID{0xD2}, Isolation: IsolationSerializable, ReadTS: tc.ts}
			if _, _, _, err := rsB.ExecuteReadKey(ctx, hostB, nil, badRec, []byte("k-bad")); !errors.Is(err, hlc.ErrClockSkewExceeded) {
				t.Fatalf("ExecuteReadKey(%s) err = %v, want ErrClockSkewExceeded", tc.name, err)
			}
			if _, _, _, err := rsB.ExecuteScanSpanPage(ctx, hostB, nil, badRec, []byte("a"), []byte("z"), 1024); !errors.Is(err, hlc.ErrClockSkewExceeded) {
				t.Fatalf("ExecuteScanSpanPage(%s) err = %v, want ErrClockSkewExceeded", tc.name, err)
			}
			if err := rsB.ExecuteRefreshReadSpans(ctx, hostB, nil, badRec.ID, promoTS3, tc.ts, [][]byte{[]byte("k-bad")}, nil); !errors.Is(err, hlc.ErrClockSkewExceeded) {
				t.Fatalf("ExecuteRefreshReadSpans(%s) err = %v, want ErrClockSkewExceeded", tc.name, err)
			}
			if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
				t.Fatalf("far-future rejection (%s) slept unexpectedly: %s", tc.name, elapsed)
			}
			cache := rsB.getOrCreateCacheEntry(partID).cache
			if got := cache.MaxReadExcluding([]byte("k-bad"), TxnID{}); !got.Less(tc.ts) {
				t.Fatalf("rejected %s timestamp leaked into ReadTSCache: got %s >= %s", tc.name, got, tc.ts)
			}
		})
	}
}
