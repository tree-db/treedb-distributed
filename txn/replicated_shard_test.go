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
