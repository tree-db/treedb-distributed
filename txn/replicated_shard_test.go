package txn

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/hlc"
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
