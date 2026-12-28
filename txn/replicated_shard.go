package txn

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	// ReplicatedTxnAppliedKeyPrefix stores a single O(1) crash-idempotency
	// marker per range ("\x00sys/txn_applied/<partitionID>") so
	// CommitSingleRange replays after a crash prior to watermark commit are
	// strictly idempotent without accumulating per-txn keys.
	ReplicatedTxnAppliedKeyPrefix = "\x00sys/txn_applied/"

	// ReplicatedTxn1PCKeyPrefix stores bounded deterministic per-(partition,
	// txnID) committed 1PC outcomes ("\x00sys/txn_1pc/<partitionID>/t/<txnID>")
	// managed by a fixed-size per-partition ring ("\x00sys/txn_1pc_ring/...") so
	// lost-reply HTTP retries and post-failover retries of CommitSingleRange
	// return the original CommitTS idempotently instead of colliding with their
	// own committed MVCC writes.
	ReplicatedTxn1PCKeyPrefix       = "\x00sys/txn_1pc/"
	replicatedTxn1PCGlobalKeyPrefix = "\x00sys/txn_1pc_global/t/"
	replicatedTxn1PCRingKeyPrefix   = "\x00sys/txn_1pc_ring/"
	replicatedTxn1PCRetention       = uint64(4096)

	ambiguousFenceAttemptTimeout = 2 * time.Second
	ambiguousFenceRetryBackoff   = 20 * time.Millisecond

	replicatedTxnAppliedRecordLen = 1 + 8 + 8 + 16 + hlc.EncodedBytesLen
	replicatedTxnAppliedVersionV1 = byte(1)

	replicatedTxn1PCRecordLen = 1 + hlc.EncodedBytesLen
)

// replicatedTxnMagic tags Raft command envelopes carrying deterministic
// IntentStore mutations. Its leading byte 'T' (0x54) is strictly disjoint from
// Split/Merge barriers (0x00), raw KV commands (0x01), and gateway payloads
// ('G' = 0x47).
var replicatedTxnMagic = [4]byte{'T', 'X', 'N', 0x01}

// ErrOutOfRangeBounds indicates a transaction command or linearizable read
// targeted a key or span outside the range's active [StartKey, EndKey) bounds.
// Wrapping replication.ErrOutOfRangeBounds integrates directly with
// virtuallog.PartitionHost's deterministic no-op watermark advance and
// RangeEpochMismatchError hint generation.
var ErrOutOfRangeBounds = fmt.Errorf("txn: %w", replication.ErrOutOfRangeBounds)

// ErrLeaderTermChanged indicates a write proposal validated against a range
// primary's volatile ReadTSCache at ExpectedTerm was committed by Raft in a
// different consensus term (e.g. after an A -> B -> A re-election). Apply
// rejects it deterministically without mutating KV state so the primary
// re-primes its ReadTSCache for the new term and retries.
var ErrLeaderTermChanged = errors.New("txn: leader Raft term changed before commit")

// ReplicatedTxnOp identifies the deterministic IntentStore mutation carried in
// a Raft command envelope.
type ReplicatedTxnOp uint8

const (
	ReplicatedOpStageIntentBatch ReplicatedTxnOp = iota + 1
	ReplicatedOpCommitSingleRange
	ReplicatedOpResolveIntentBatch
	ReplicatedOpProbeOrPreventIntent
	ReplicatedOpFinalizeStagingRecord
	ReplicatedOpPushTxnRecord
	ReplicatedOpFence
)

// ReplicatedTxnCommand is the deterministic Raft payload for all durable
// MVCC / WriteIntent / TxnRecord / PreventIntentGuard state mutations.
// All timestamps (NowTS, ReadTS, CommitTS) are fixed by the proposer so leader
// and follower state-machine applies produce bit-identical state without ever
// calling time.Now() inside Apply.
type ReplicatedTxnCommand struct {
	Op            ReplicatedTxnOp `json:"op"`
	NowTS         hlc.Timestamp   `json:"now_ts"`
	Txn           *TxnRecord      `json:"txn,omitempty"`
	Pusher        *TxnRecord      `json:"pusher,omitempty"`
	Intents       []WriteIntent   `json:"intents,omitempty"`
	StageAnchor   bool            `json:"stage_anchor,omitempty"`
	ReadKeys      [][]byte        `json:"read_keys,omitempty"`
	ReadSpans     []KeySpan       `json:"read_spans,omitempty"`
	HasRemoteRead bool            `json:"has_remote_read,omitempty"`
	TxnID         TxnID           `json:"txn_id,omitempty"`
	State         TxnState        `json:"state,omitempty"`
	CommitTS      hlc.Timestamp   `json:"commit_ts,omitempty"`
	Keys          [][]byte        `json:"keys,omitempty"`
	Key           []byte          `json:"key,omitempty"`
	AnchorKey     []byte          `json:"anchor_key,omitempty"`
	ExpectedEpoch uint32          `json:"expected_epoch,omitempty"`
	ExpectedTerm  uint64          `json:"expected_term,omitempty"`
	TTL           time.Duration   `json:"ttl,omitempty"`
	FenceMissing  bool            `json:"fence_missing,omitempty"`
}

// EncodedTxnError losslessly carries structured transaction errors across Raft
// apply responses and inter-node HTTP/mTLS ShardRPC calls.
type EncodedTxnError struct {
	Kind       string        `json:"kind,omitempty"`
	CauseKind  string        `json:"cause_kind,omitempty"`
	Message    string        `json:"message,omitempty"`
	MinCommit  hlc.Timestamp `json:"min_commit,omitempty"`
	ObservedTS hlc.Timestamp `json:"observed_ts,omitempty"`
}

const (
	errKindSerialization     = "serialization"
	errKindWriteTooOld       = "write_too_old"
	errKindReadRestart       = "read_restart"
	errKindTxnAborted        = "txn_aborted"
	errKindTxnWounded        = "txn_wounded"
	errKindIntentConflict    = "intent_conflict"
	errKindIntentPrevented   = "intent_prevented"
	errKindTxnNotFound       = "txn_not_found"
	errKindInvalidRecord     = "invalid_record"
	errKindInvalidConfig     = "invalid_config"
	errKindCommitTSBumped    = "commit_ts_bumped"
	errKindUncertaintyBump   = "uncertainty_bump"
	errKindRangeSplit        = "range_split"
	errKindOutOfRange        = "out_of_range"
	errKindLeaderTermChanged = "leader_term_changed"
	errKindClockSkew         = "clock_skew"
	errKindGeneric           = "generic"
)

// EncodeTxnError converts a Go error into a lossless wire representation.
func EncodeTxnError(err error) *EncodedTxnError {
	if err == nil {
		return nil
	}
	var bumpErr *CommitTSBumpedError
	if errors.As(err, &bumpErr) {
		return &EncodedTxnError{
			Kind:      errKindCommitTSBumped,
			Message:   err.Error(),
			MinCommit: bumpErr.MinCommitTS,
		}
	}
	var uncErr *UncertaintyBumpError
	if errors.As(err, &uncErr) {
		return &EncodedTxnError{
			Kind:       errKindUncertaintyBump,
			Message:    err.Error(),
			ObservedTS: uncErr.ObservedTS,
		}
	}
	var serErr *SerializationError
	if errors.As(err, &serErr) {
		return &EncodedTxnError{
			Kind:      errKindSerialization,
			CauseKind: classifyBaseTxnErr(serErr.Cause),
			Message:   serErr.Msg,
		}
	}
	return &EncodedTxnError{
		Kind:    classifyBaseTxnErr(err),
		Message: err.Error(),
	}
}

func classifyBaseTxnErr(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, ErrIntentPrevented):
		return errKindIntentPrevented
	case errors.Is(err, ErrTxnWounded):
		return errKindTxnWounded
	case errors.Is(err, ErrWriteTooOld):
		return errKindWriteTooOld
	case errors.Is(err, ErrReadRestart):
		return errKindReadRestart
	case errors.Is(err, ErrIntentConflict):
		return errKindIntentConflict
	case errors.Is(err, ErrTxnAborted):
		return errKindTxnAborted
	case errors.Is(err, ErrTxnNotFound):
		return errKindTxnNotFound
	case errors.Is(err, ErrRangeSplit):
		return errKindRangeSplit
	case errors.Is(err, ErrOutOfRangeBounds), errors.Is(err, replication.ErrOutOfRangeBounds):
		return errKindOutOfRange
	case errors.Is(err, ErrLeaderTermChanged):
		return errKindLeaderTermChanged
	case errors.Is(err, hlc.ErrClockSkewExceeded):
		return errKindClockSkew
	case errors.Is(err, ErrInvalidRecord):
		return errKindInvalidRecord
	case errors.Is(err, ErrInvalidConfig):
		return errKindInvalidConfig
	default:
		return errKindGeneric
	}
}

func baseErrFromKind(kind, msg string) error {
	switch kind {
	case "":
		return nil
	case errKindIntentPrevented:
		return ErrIntentPrevented
	case errKindTxnWounded:
		return fmt.Errorf("%w: %w", ErrTxnWounded, ErrTxnAborted)
	case errKindWriteTooOld:
		return ErrWriteTooOld
	case errKindReadRestart:
		return ErrReadRestart
	case errKindIntentConflict:
		return ErrIntentConflict
	case errKindTxnAborted:
		return ErrTxnAborted
	case errKindTxnNotFound:
		return ErrTxnNotFound
	case errKindRangeSplit:
		return ErrRangeSplit
	case errKindOutOfRange:
		return ErrOutOfRangeBounds
	case errKindLeaderTermChanged:
		return ErrLeaderTermChanged
	case errKindClockSkew:
		if msg != "" {
			return fmt.Errorf("%w: %s", hlc.ErrClockSkewExceeded, msg)
		}
		return hlc.ErrClockSkewExceeded
	case errKindInvalidRecord:
		if msg != "" {
			return fmt.Errorf("%w: %s", ErrInvalidRecord, msg)
		}
		return ErrInvalidRecord
	case errKindInvalidConfig:
		if msg != "" {
			return fmt.Errorf("%w: %s", ErrInvalidConfig, msg)
		}
		return ErrInvalidConfig
	default:
		if msg == "" {
			return errors.New("txn: remote error")
		}
		return errors.New(msg)
	}
}

// DecodeTxnError reconstructs the typed Go error from an EncodedTxnError.
func DecodeTxnError(e *EncodedTxnError) error {
	if e == nil || e.Kind == "" {
		return nil
	}
	switch e.Kind {
	case errKindCommitTSBumped:
		return &CommitTSBumpedError{MinCommitTS: e.MinCommit}
	case errKindUncertaintyBump:
		return &UncertaintyBumpError{ObservedTS: e.ObservedTS}
	case errKindSerialization:
		msg := e.Message
		if msg == "" {
			msg = "serialization failure; retry transaction"
		}
		return newSerializationError(msg, baseErrFromKind(e.CauseKind, ""))
	default:
		return baseErrFromKind(e.Kind, e.Message)
	}
}

// ReplicatedTxnOutcome is the deterministic result returned in
// AppendResult.Response by ReplicatedTxnStore.Apply so the proposing range
// primary captures exact return values without leaking external waiters while
// Raft log replay on followers never wedges on logical transaction errors.
type ReplicatedTxnOutcome struct {
	CommitTS       hlc.Timestamp     `json:"commit_ts,omitempty"`
	Record         *TxnRecord        `json:"record,omitempty"`
	ProbeStatus    ProbeIntentStatus `json:"probe_status,omitempty"`
	ConflictIntent *WriteIntent      `json:"conflict_intent,omitempty"`
	Err            *EncodedTxnError  `json:"err,omitempty"`
}

// IsReplicatedTxnPayload reports whether raw is a tagged deterministic
// ReplicatedTxnCommand envelope.
func IsReplicatedTxnPayload(raw []byte) bool {
	return len(raw) > len(replicatedTxnMagic) &&
		raw[0] == replicatedTxnMagic[0] &&
		raw[1] == replicatedTxnMagic[1] &&
		raw[2] == replicatedTxnMagic[2] &&
		raw[3] == replicatedTxnMagic[3]
}

// EncodeReplicatedTxnCommand encodes cmd into a tagged deterministic Raft
// payload.
func EncodeReplicatedTxnCommand(cmd ReplicatedTxnCommand) ([]byte, error) {
	body, err := json.Marshal(cmd)
	if err != nil {
		return nil, fmt.Errorf("txn: encode replicated command: %w", err)
	}
	out := make([]byte, len(replicatedTxnMagic)+len(body))
	copy(out[:len(replicatedTxnMagic)], replicatedTxnMagic[:])
	copy(out[len(replicatedTxnMagic):], body)
	return out, nil
}

// DecodeReplicatedTxnCommand decodes a tagged deterministic Raft payload.
func DecodeReplicatedTxnCommand(raw []byte) (ReplicatedTxnCommand, error) {
	if !IsReplicatedTxnPayload(raw) {
		return ReplicatedTxnCommand{}, fmt.Errorf("%w: not a replicated txn payload", ErrInvalidRecord)
	}
	var cmd ReplicatedTxnCommand
	if err := json.Unmarshal(raw[len(replicatedTxnMagic):], &cmd); err != nil {
		return ReplicatedTxnCommand{}, fmt.Errorf("%w: decode replicated txn command: %v", ErrInvalidRecord, err)
	}
	return cmd, nil
}

func encodeReplicatedOutcome(out ReplicatedTxnOutcome) ([]byte, error) {
	return json.Marshal(out)
}

func decodeReplicatedOutcome(raw []byte) (ReplicatedTxnOutcome, error) {
	if len(raw) == 0 {
		return ReplicatedTxnOutcome{}, fmt.Errorf("%w: empty replicated txn apply response", ErrInvalidRecord)
	}
	var out ReplicatedTxnOutcome
	if err := json.Unmarshal(raw, &out); err != nil {
		return ReplicatedTxnOutcome{}, fmt.Errorf("%w: decode replicated txn apply response: %v", ErrInvalidRecord, err)
	}
	return out, nil
}

// FenceMissingFromContext reports whether ctx carries the missing-anchor
// tombstone fencing flag used by PushTxnRecord during conflict resolution.
func FenceMissingFromContext(ctx context.Context) bool {
	return shouldFenceOnMissing(ctx)
}

// WithFenceMissing returns a derived context requesting PushTxnRecord to write
// an ABORTED tombstone if the target anchor TxnRecord does not yet exist.
func WithFenceMissing(ctx context.Context) context.Context {
	return withFenceOnMissing(ctx)
}

// RaiseLowWater monotonically raises c's low-water floor to at least ts so a
// newly promoted range primary or restarted node protects prior SSI/SI read
// timestamps across failovers without Raft-logging every read.
func (c *ReadTSCache) RaiseLowWater(ts hlc.Timestamp) {
	if c == nil || ts.IsZero() {
		return
	}
	c.mu.Lock()
	if c.lowWater.Less(ts) {
		c.lowWater = ts
	}
	c.mu.Unlock()
}

// LowWater returns the current conservative low-water floor of c.
func (c *ReadTSCache) LowWater() hlc.Timestamp {
	if c == nil {
		return hlc.Timestamp{}
	}
	c.mu.RLock()
	lw := c.lowWater
	c.mu.RUnlock()
	return lw
}

// MergeFrom merges all low-water, point, and span entries from other into c
// without dropping any existing read fences in c. It snapshots other before
// locking c so concurrent merges cannot deadlock.
func (c *ReadTSCache) MergeFrom(other *ReadTSCache) {
	if c == nil || other == nil || c == other {
		return
	}
	c.mergeFromSnapshot(other.Clone())
}

func (c *ReadTSCache) mergeFromSnapshot(src *ReadTSCache) {
	if c == nil || src == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lowWater.Less(src.lowWater) {
		c.lowWater = src.lowWater
	}
	for k, pe := range src.points {
		if !c.lowWater.Less(pe.ts) {
			continue
		}
		cur, ok := c.points[k]
		if !ok {
			if len(c.points) >= maxReadTSCacheEntries {
				c.evictPointsLocked()
				if !c.lowWater.Less(pe.ts) {
					continue
				}
			}
			c.points[k] = pe
			continue
		}
		switch cmp := cur.ts.Compare(pe.ts); {
		case cmp < 0:
			prev := cur.ts
			if cur.soleTxn == pe.soleTxn && !cur.hasMulti && !pe.hasMulti {
				prev = pe.prevTS
				if prev.Less(cur.prevTS) {
					prev = cur.prevTS
				}
			} else if prev.Less(pe.prevTS) {
				prev = pe.prevTS
			}
			merged := pe
			merged.prevTS = prev
			if pe.soleTxn != cur.soleTxn || cur.hasMulti {
				merged.hasMulti = pe.hasMulti || (cur.hasMulti && !cur.ts.Less(pe.ts))
			}
			c.points[k] = merged
		case cmp == 0:
			if cur.soleTxn != pe.soleTxn || cur.hasMulti || pe.hasMulti {
				cur.soleTxn = TxnID{}
				cur.hasMulti = true
			}
			if cur.prevTS.Less(pe.prevTS) {
				cur.prevTS = pe.prevTS
			}
			c.points[k] = cur
		default:
			if cur.soleTxn != pe.soleTxn || pe.hasMulti {
				if cur.prevTS.Less(pe.ts) {
					cur.prevTS = pe.ts
				}
			} else if cur.prevTS.Less(pe.prevTS) {
				cur.prevTS = pe.prevTS
			}
			c.points[k] = cur
		}
	}
	for _, sp := range src.spans {
		if !c.lowWater.Less(sp.ts) {
			continue
		}
		merged := false
		for i := range c.spans {
			cur := &c.spans[i]
			if bytes.Equal(cur.start, sp.start) && bytes.Equal(cur.end, sp.end) {
				switch cmp := cur.ts.Compare(sp.ts); {
				case cmp < 0:
					if cur.soleTxn != sp.soleTxn {
						cur.soleTxn = TxnID{}
					}
					cur.ts = sp.ts
				case cmp == 0 && cur.soleTxn != sp.soleTxn:
					cur.soleTxn = TxnID{}
				case cmp > 0 && cur.soleTxn != sp.soleTxn:
					cur.soleTxn = TxnID{}
				}
				merged = true
				break
			}
		}
		if merged {
			continue
		}
		if len(c.spans) >= maxReadTSSpanEntries {
			for _, existing := range c.spans {
				if c.lowWater.Less(existing.ts) {
					c.lowWater = existing.ts
				}
			}
			c.spans = c.spans[:0]
			if !c.lowWater.Less(sp.ts) {
				continue
			}
		}
		c.spans = append(c.spans, readTSSpanEntry{
			start:   bytes.Clone(sp.start),
			end:     bytes.Clone(sp.end),
			ts:      sp.ts,
			soleTxn: sp.soleTxn,
		})
	}
}

// ReplicatedTxnStoreConfig configures a node-wide ReplicatedTxnStore mounted
// over a RangeManager's SharedDB.
type ReplicatedTxnStoreConfig struct {
	DB                   *treedb.DB
	MVCC                 *mvcc.Store
	Clock                *hlc.Clock
	World                *dst.World
	HeartbeatTTL         time.Duration
	StagingRecoveryGrace time.Duration
	// BoundsForPartition resolves the active [StartKey, EndKey) bounds for a
	// range partition ID (e.g. "range-1") during Raft Apply and linearizable
	// reads. Returning (_, false) allows unbounded execution (e.g. single-host
	// unit tests or pre-split initial replay).
	BoundsForPartition func(partitionID string) (replication.RangeBounds, bool)
	// IsLocalLeader optionally verifies that this node is currently the active
	// Raft leader for partitionID (returning the current Raft term if known).
	// When nil, any RolePrimary PartitionHost is accepted as leader.
	IsLocalLeader func(partitionID string) (isLeader bool, term uint64)
}

type rangeReadCacheEntry struct {
	cache            *ReadTSCache
	primed           bool
	lastLeaderTerm   uint64
	lastLeaderEpoch  uint64
	lastLeaderChange uint64
}

// ReplicatedTxnStore wraps ONE node-wide *mvcc.Store + *txn.IntentStore over a
// RangeManager's SharedDB, applying all durable transaction state mutations
// deterministically through each owning range's Raft log while serving
// linearizable reads and volatile per-range ReadTSCache protection on range
// primaries.
type ReplicatedTxnStore struct {
	db                 *treedb.DB
	store              *IntentStore
	clock              *hlc.Clock
	world              *dst.World
	boundsForPartition func(partitionID string) (replication.RangeBounds, bool)
	isLocalLeader      func(partitionID string) (bool, uint64)

	rpcMu      sync.RWMutex
	clusterRPC ShardRPC

	cacheMu     sync.Mutex
	rangeCaches map[string]*rangeReadCacheEntry

	nonce   string
	propSeq atomic.Uint64

	ambiguousFenceTimeout time.Duration // optional override for tests; defaults to ambiguousFenceAttemptTimeout
	closed                atomic.Bool
	closeOnce             sync.Once
	closeCh               dst.Chan[struct{}]
	drainWG               sync.WaitGroup
}

// NewReplicatedTxnStore constructs a node-wide ReplicatedTxnStore over cfg.DB.
func NewReplicatedTxnStore(cfg ReplicatedTxnStoreConfig) (*ReplicatedTxnStore, error) {
	if cfg.DB == nil {
		return nil, fmt.Errorf("%w: nil DB", ErrInvalidConfig)
	}
	w := dst.Or(cfg.World)
	clk := cfg.Clock
	if clk == nil {
		var err error
		clk, err = hlc.NewClock(hlc.Config{Source: hlc.NewDSTClockSource(w, hlc.DefaultMaxOffset)})
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	mvccStore := cfg.MVCC
	if mvccStore == nil {
		mvccStore = mvcc.New(cfg.DB)
	}
	var nonceBuf [8]byte
	if _, err := rand.Read(nonceBuf[:]); err != nil {
		binary.BigEndian.PutUint64(nonceBuf[:], uint64(clk.Now().WallTime))
	}

	rs := &ReplicatedTxnStore{
		db:                 cfg.DB,
		clock:              clk,
		world:              w,
		boundsForPartition: cfg.BoundsForPartition,
		isLocalLeader:      cfg.IsLocalLeader,
		rangeCaches:        make(map[string]*rangeReadCacheEntry),
		nonce:              hex.EncodeToString(nonceBuf[:]),
		closeCh:            dst.MakeChan[struct{}](w, 0),
	}

	st, err := NewIntentStore(IntentStoreConfig{
		DB:                   cfg.DB,
		MVCC:                 mvccStore,
		Clock:                clk,
		World:                w,
		HeartbeatTTL:         cfg.HeartbeatTTL,
		StagingRecoveryGrace: cfg.StagingRecoveryGrace,
		Durable:              false, // Raft GroupWAL provides durability; SharedDB applies deterministically.
		PushTxnFunc:          rs.pushTxnViaClusterRPC,
	})
	if err != nil {
		return nil, err
	}
	rs.store = st
	return rs, nil
}

// IntentStore returns the underlying shared *IntentStore.
func (rs *ReplicatedTxnStore) IntentStore() *IntentStore { return rs.store }

// MVCC returns the underlying shared *mvcc.Store.
func (rs *ReplicatedTxnStore) MVCC() *mvcc.Store { return rs.store.MVCC() }

// Clock returns the node's HLC clock.
func (rs *ReplicatedTxnStore) Clock() *hlc.Clock { return rs.clock }

// SetClusterRPC attaches the cluster-wide ShardRPC used when conflict
// resolution needs to push remote anchors or recover STAGING transactions.
func (rs *ReplicatedTxnStore) SetClusterRPC(rpc ShardRPC) {
	rs.rpcMu.Lock()
	rs.clusterRPC = rpc
	rs.rpcMu.Unlock()
}

func (rs *ReplicatedTxnStore) getClusterRPC() ShardRPC {
	rs.rpcMu.RLock()
	rpc := rs.clusterRPC
	rs.rpcMu.RUnlock()
	return rpc
}

func (rs *ReplicatedTxnStore) pushTxnViaClusterRPC(
	ctx context.Context,
	pusher *TxnRecord,
	targetAnchor []byte,
	targetID TxnID,
	now hlc.Timestamp,
	ttl time.Duration,
) (TxnRecord, error) {
	rpc := rs.getClusterRPC()
	if rpc == nil {
		return rs.store.PushTxnRecord(ctx, pusher, targetAnchor, targetID, now, ttl)
	}
	sid, err := rpc.RouteKey(targetAnchor)
	if err != nil {
		return TxnRecord{}, err
	}
	return rpc.PushTxnRecord(ctx, sid, pusher, targetAnchor, targetID, now, ttl)
}

func (rs *ReplicatedTxnStore) nextIdemKey(op string, txnID TxnID) string {
	return fmt.Sprintf("txn:%s:%s:%s:%d", op, txnID.String(), rs.nonce, rs.propSeq.Add(1))
}

func (rs *ReplicatedTxnStore) getOrCreateCacheEntry(partID string) *rangeReadCacheEntry {
	rs.cacheMu.Lock()
	defer rs.cacheMu.Unlock()
	e := rs.rangeCaches[partID]
	if e == nil {
		e = &rangeReadCacheEntry{cache: NewReadTSCache()}
		rs.rangeCaches[partID] = e
	}
	return e
}

// SplitReadTSCache clones parentPartID's ReadTSCache into rightPartID so
// mid-flight range splits preserve reader timestamps on the newly booted child.
func (rs *ReplicatedTxnStore) SplitReadTSCache(parentPartID, rightPartID string) {
	if rs == nil || parentPartID == "" || rightPartID == "" {
		return
	}
	rs.cacheMu.Lock()
	defer rs.cacheMu.Unlock()
	parent := rs.rangeCaches[parentPartID]
	if parent == nil {
		return
	}
	cloned := parent.cache.Clone()
	if existing := rs.rangeCaches[rightPartID]; existing != nil {
		existing.cache.mergeFromSnapshot(cloned)
		return
	}
	rs.rangeCaches[rightPartID] = &rangeReadCacheEntry{
		cache: cloned,
	}
}

// CaptureMergeReadFence computes the conservative ReadTSCache fence for
// rightPartID after FreezeForMerge seals the right range:
//
//	max(rightCache.MaxTimestamp(), clock.Now(), clock.PhysicalNow() + 2*clock.MaxOffset())
//
// Using 2*MaxOffset covers reads acknowledged by a different former right
// leader whose physical clock led this executor by up to MaxOffset and which
// accepted a client-supplied ReadTS up to MaxOffset ahead of its own clock,
// while MaxTimestamp() preserves any higher local read timestamps.
func (rs *ReplicatedTxnStore) CaptureMergeReadFence(rightPartID string) hlc.Timestamp {
	if rs == nil {
		return hlc.Timestamp{}
	}
	fence := rs.promotionReadTSFloor()
	if maxOffset := rs.clock.MaxOffset(); maxOffset > 0 {
		phys := rs.clock.PhysicalNow()
		twoOffsetNano := 2 * maxOffset.Nanoseconds()
		var twoSkewFloor hlc.Timestamp
		if phys.WallTime > math.MaxInt64-twoOffsetNano {
			twoSkewFloor = hlc.Timestamp{WallTime: math.MaxInt64}
		} else {
			twoSkewFloor = hlc.Timestamp{WallTime: phys.WallTime + twoOffsetNano}
		}
		if fence.Less(twoSkewFloor) {
			fence = twoSkewFloor
		}
	}
	if rightPartID == "" {
		return fence
	}
	rs.cacheMu.Lock()
	entry := rs.rangeCaches[rightPartID]
	rs.cacheMu.Unlock()
	if entry != nil && entry.cache != nil {
		if maxTS := entry.cache.MaxTimestamp(); fence.Less(maxTS) {
			fence = maxTS
		}
	}
	return fence
}

// InstallMergeReadFence installs rightPartID's carried ReadTSCache fence onto
// leftPartID BEFORE writes to the expanded merged range are admitted. It merges
// any local rightPartID cache entries into leftPartID and raises leftPartID's
// low-water floor to at least fence (falling back to promotionReadTSFloor when
// fence is zero).
func (rs *ReplicatedTxnStore) InstallMergeReadFence(leftPartID, rightPartID string, fence hlc.Timestamp) {
	if rs == nil || leftPartID == "" {
		return
	}
	if fence.IsZero() {
		fence = rs.promotionReadTSFloor()
	}
	rs.cacheMu.Lock()
	leftEntry := rs.rangeCaches[leftPartID]
	if leftEntry == nil {
		leftEntry = &rangeReadCacheEntry{cache: NewReadTSCache()}
		rs.rangeCaches[leftPartID] = leftEntry
	}
	var rightSnap *ReadTSCache
	if rightPartID != "" && rightPartID != leftPartID {
		if rightEntry := rs.rangeCaches[rightPartID]; rightEntry != nil && rightEntry.cache != nil {
			rightSnap = rightEntry.cache.Clone()
		}
	}
	rs.cacheMu.Unlock()

	if rightSnap != nil {
		leftEntry.cache.mergeFromSnapshot(rightSnap)
	}
	leftEntry.cache.RaiseLowWater(fence)
}

// WaitAmbiguousDrains blocks until all background ambiguous-cancellation latch
// drains started by ExecuteCommitSingleRange / ExecuteStageIntentBatch have
// released their latches and exited.
func (rs *ReplicatedTxnStore) WaitAmbiguousDrains() {
	if rs == nil {
		return
	}
	rs.drainWG.Wait()
}

// Close signals any active ambiguous-cancellation latch drains to stop and
// waits for them to release their latches and exit cleanly.
func (rs *ReplicatedTxnStore) Close() {
	if rs == nil {
		return
	}
	rs.closed.Store(true)
	rs.closeOnce.Do(func() {
		if rs.closeCh != (dst.Chan[struct{}]{}) {
			rs.closeCh.Close()
		}
	})
	rs.drainWG.Wait()
}

// MarkNotLeader clears the primary-primed bit for partID so that if this node
// later regains Raft leadership (even after a zero-write term on another node),
// its next read or write re-syncs linearizably and bumps ReadTSCache low-water.
func (rs *ReplicatedTxnStore) MarkNotLeader(partID string) {
	if rs == nil || partID == "" {
		return
	}
	rs.cacheMu.Lock()
	if e := rs.rangeCaches[partID]; e != nil {
		e.primed = false
	}
	rs.cacheMu.Unlock()
}

// checkSpanWithinBounds reports whether half-open interval [start, end) lies
// completely inside bounds [bounds.StartKey, bounds.EndKey).
func checkSpanWithinBounds(bounds replication.RangeBounds, start, end []byte) bool {
	if len(bounds.StartKey) > 0 {
		if len(start) == 0 || bytes.Compare(start, bounds.StartKey) < 0 {
			return false
		}
	}
	if len(bounds.EndKey) > 0 {
		if len(end) == 0 || bytes.Compare(end, bounds.EndKey) > 0 {
			return false
		}
	}
	if len(end) > 0 && len(start) > 0 && bytes.Compare(start, end) > 0 {
		return false
	}
	return true
}

func checkCommandBounds(bounds replication.RangeBounds, cmd *ReplicatedTxnCommand) bool {
	switch cmd.Op {
	case ReplicatedOpStageIntentBatch:
		for i := range cmd.Intents {
			if !bounds.ContainsKey(cmd.Intents[i].Key) {
				return false
			}
		}
		if cmd.StageAnchor && cmd.Txn != nil && len(cmd.Txn.AnchorKey) > 0 {
			if !bounds.ContainsKey(cmd.Txn.AnchorKey) {
				return false
			}
		}
		return true

	case ReplicatedOpCommitSingleRange:
		for i := range cmd.Intents {
			if !bounds.ContainsKey(cmd.Intents[i].Key) {
				return false
			}
		}
		for _, rk := range cmd.ReadKeys {
			if !bounds.ContainsKey(rk) {
				return false
			}
		}
		for _, sp := range cmd.ReadSpans {
			if !checkSpanWithinBounds(bounds, sp.Start, sp.End) {
				return false
			}
		}
		return true

	case ReplicatedOpResolveIntentBatch:
		for _, k := range cmd.Keys {
			if !bounds.ContainsKey(k) {
				return false
			}
		}
		return true

	case ReplicatedOpProbeOrPreventIntent:
		return bounds.ContainsKey(cmd.Key)

	case ReplicatedOpFinalizeStagingRecord, ReplicatedOpPushTxnRecord:
		return bounds.ContainsKey(cmd.AnchorKey)

	case ReplicatedOpFence:
		return true

	default:
		return false
	}
}

// observeDeterministicTimestamps advances the node's HLC clock using only the
// deterministic timestamps carried inside cmd so followers remain monotonically
// >= all committed entries without ever calling time.Now() inside Raft apply.
func (rs *ReplicatedTxnStore) observeDeterministicTimestamps(cmd *ReplicatedTxnCommand) {
	if rs.clock == nil || cmd == nil {
		return
	}
	bump := func(ts hlc.Timestamp) {
		if !ts.IsZero() {
			_, _ = rs.clock.Update(ts)
		}
	}
	bump(cmd.NowTS)
	bump(cmd.CommitTS)
	if cmd.Txn != nil {
		bump(cmd.Txn.ReadTS)
		bump(cmd.Txn.CommitTS)
		bump(cmd.Txn.LastHeartbeat)
	}
	if cmd.Pusher != nil {
		bump(cmd.Pusher.ReadTS)
		bump(cmd.Pusher.CommitTS)
	}
}

// Apply deterministically executes a committed ReplicatedTxnCommand envelope
// on both range leaders and followers inside PartitionHost's StateApplier.
//
// Invariants:
//   - Never invokes time.Now(), network RPCs, or blocking waits.
//   - Enforces [StartKey, EndKey) bounds via ErrOutOfRangeBounds so concurrent
//     splits/merges deterministically reject out-of-range proposals without
//     mutating state.
//   - Encodes all logical transaction errors in the returned response bytes
//     with a nil Go error so follower log replay never wedges.
func (rs *ReplicatedTxnStore) Apply(_ treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
	cmd, err := DecodeReplicatedTxnCommand(env.Payload)
	if err != nil {
		return encodeReplicatedOutcome(ReplicatedTxnOutcome{Err: EncodeTxnError(err)})
	}

	// Check durable committed 1PC outcome BEFORE range-bounds and Raft-term
	// checks so a lost-reply retry for an already-committed 1PC transaction
	// still returns its exact CommitTS even after a split moved those keys.
	if cmd.Op == ReplicatedOpCommitSingleRange && cmd.Txn != nil && !cmd.Txn.ID.IsZero() {
		if prevTS, found, lerr := rs.lookupCommitted1PC(env.Watermark.PartitionID, cmd.Txn.ID); lerr != nil {
			return nil, lerr
		} else if found {
			return encodeReplicatedOutcome(ReplicatedTxnOutcome{CommitTS: prevTS})
		}
	}

	var (
		bounds    replication.RangeBounds
		hasBounds bool
	)
	if rs.boundsForPartition != nil && env.Watermark.PartitionID != "" {
		bounds, hasBounds = rs.boundsForPartition(env.Watermark.PartitionID)
		if hasBounds && !checkCommandBounds(bounds, &cmd) {
			return nil, ErrOutOfRangeBounds
		}
	}

	// Deterministic Raft-term fence: if a ReadTSCache-validated write proposal
	// (StageIntentBatch / CommitSingleRange) committed in a different Raft term
	// than the term under which the primary validated its volatile ReadTSCache,
	// reject deterministically without mutating KV state so the primary
	// re-primes its ReadTSCache floor for the new term and retries.
	if cmd.ExpectedTerm > 0 && env.Watermark.Term > 0 && env.Watermark.Term != cmd.ExpectedTerm {
		return encodeReplicatedOutcome(ReplicatedTxnOutcome{Err: EncodeTxnError(ErrLeaderTermChanged)})
	}

	rs.observeDeterministicTimestamps(&cmd)

	var out ReplicatedTxnOutcome
	switch cmd.Op {
	case ReplicatedOpStageIntentBatch:
		out, err = rs.applyStageIntentBatch(&cmd)
	case ReplicatedOpCommitSingleRange:
		out, err = rs.applyCommitSingleRange(env.Watermark, &cmd)
	case ReplicatedOpResolveIntentBatch:
		out, err = rs.applyResolveIntentBatch(bounds, hasBounds, &cmd)
	case ReplicatedOpProbeOrPreventIntent:
		out, err = rs.applyProbeOrPreventIntent(&cmd)
	case ReplicatedOpFinalizeStagingRecord:
		out, err = rs.applyFinalizeStagingRecord(&cmd)
	case ReplicatedOpPushTxnRecord:
		out, err = rs.applyPushTxnRecord(&cmd)
	case ReplicatedOpFence:
		out = ReplicatedTxnOutcome{}
	default:
		out = ReplicatedTxnOutcome{
			Err: EncodeTxnError(fmt.Errorf("%w: unknown replicated txn op %d", ErrInvalidRecord, cmd.Op)),
		}
	}
	if err != nil {
		// Propagate all non-deterministic/storage errors so StateApplier refuses
		// to advance its durable watermark past an unapplied committed command.
		return nil, err
	}
	return encodeReplicatedOutcome(out)
}

// isDeterministicTxnErr reports whether err belongs to the explicit allowlist
// of deterministic transaction validation/conflict/codec errors that produce
// identical outcomes across all replicas given identical KV state. Every error
// outside this allowlist (including treedb/mvcc storage I/O failures,
// treedb.ErrClosed, virtuallog.ErrClosed, or local system errors) MUST
// propagate out of Apply as a non-nil Go error so StateApplier does not advance
// its durable watermark past an unapplied committed Raft entry.
func isDeterministicTxnErr(err error) bool {
	if err == nil {
		return false
	}
	var bumpErr *CommitTSBumpedError
	var uncErr *UncertaintyBumpError
	var serErr *SerializationError
	if errors.As(err, &bumpErr) || errors.As(err, &uncErr) || errors.As(err, &serErr) {
		return true
	}
	return errors.Is(err, ErrInvalidRecord) ||
		errors.Is(err, ErrInvalidConfig) ||
		errors.Is(err, ErrTxnAborted) ||
		errors.Is(err, ErrTxnWounded) ||
		errors.Is(err, ErrTxnNotFound) ||
		errors.Is(err, ErrWriteTooOld) ||
		errors.Is(err, ErrReadRestart) ||
		errors.Is(err, ErrIntentConflict) ||
		errors.Is(err, ErrIntentPrevented) ||
		errors.Is(err, ErrLeaderTermChanged) ||
		errors.Is(err, hlc.ErrInvalidTimestamp)
}

func classifyApplyErr(err error) (ReplicatedTxnOutcome, error) {
	if isDeterministicTxnErr(err) {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(err)}, nil
	}
	return ReplicatedTxnOutcome{}, err
}

func (rs *ReplicatedTxnStore) applyStageIntentBatch(cmd *ReplicatedTxnCommand) (ReplicatedTxnOutcome, error) {
	s := rs.store
	txnRec := cmd.Txn
	if txnRec == nil || txnRec.ID.IsZero() || len(cmd.Intents) == 0 {
		return ReplicatedTxnOutcome{
			Err: EncodeTxnError(fmt.Errorf("%w: txn, ID, and >=1 intent required", ErrInvalidRecord)),
		}, nil
	}
	if txnRec.State == TxnAborted {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(ErrTxnAborted)}, nil
	}
	commitTS := txnRec.CommitTS
	if commitTS.IsZero() {
		commitTS = txnRec.ReadTS
	}
	if commitTS.IsZero() {
		commitTS = cmd.NowTS
	}
	readTS := txnRec.ReadTS
	if readTS.IsZero() {
		readTS = commitTS
	}
	readMVCC, err := readTS.ToMVCCUint64()
	if err != nil {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(err)}, nil
	}
	commitMVCC, err := commitTS.ToMVCCUint64()
	if err != nil {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(err)}, nil
	}
	norm, err := normalizeStagingIntents(txnRec, cmd.Intents, commitTS)
	if err != nil {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(err)}, nil
	}

	// 1. Check PreventIntentGuard for every key before anything else.
	for i := range norm {
		prevented, perr := s.HasPreventIntentGuard(txnRec.ID, norm[i].Key)
		if perr != nil {
			return classifyApplyErr(perr)
		}
		if prevented {
			return ReplicatedTxnOutcome{Err: EncodeTxnError(ErrIntentPrevented)}, nil
		}
	}

	// 2. Check existing anchor TxnRecord if staging anchor.
	var existingOwn *TxnRecord
	if cmd.StageAnchor {
		rec, found, rerr := s.getTxnRecordRaw(txnRec.AnchorKey, txnRec.ID)
		if rerr != nil {
			return classifyApplyErr(rerr)
		}
		if found {
			switch rec.State {
			case TxnAborted:
				return ReplicatedTxnOutcome{
					Err: EncodeTxnError(newSerializationError("transaction aborted/wounded", ErrTxnAborted)),
				}, nil
			case TxnCommitted:
				return ReplicatedTxnOutcome{CommitTS: rec.CommitTS}, nil
			case TxnStaging:
				if txnRec.Epoch < rec.Epoch {
					return ReplicatedTxnOutcome{Err: EncodeTxnError(ErrTxnAborted)}, nil
				}
			}
			existingOwn = &rec
		}
	}

	// 3. Check conflicting intents on all keys (non-blocking: return conflict to leader!).
	for i := range norm {
		ex, found, rerr := s.getIntentRaw(norm[i].Key)
		if rerr != nil {
			return classifyApplyErr(rerr)
		}
		if found && ex.TxnID != txnRec.ID {
			cp := ex.Clone()
			return ReplicatedTxnOutcome{ConflictIntent: &cp}, nil
		}
	}

	// 4. First-committer-wins MVCC write-write conflict check.
	var bumpTS hlc.Timestamp
	for i := range norm {
		latest, gerr := s.mvcc.GetAt(norm[i].Key, math.MaxUint64)
		if gerr != nil {
			return classifyApplyErr(gerr)
		}
		if latest.State != mvcc.Absent {
			if latest.Timestamp > readMVCC {
				return ReplicatedTxnOutcome{
					Err: EncodeTxnError(newSerializationError("first-committer-wins write-write conflict", ErrWriteTooOld)),
				}, nil
			}
			if latest.Timestamp >= commitMVCC {
				cand := nextMVCCSafeTimestamp(mvccUint64ToHLC(latest.Timestamp))
				if bumpTS.Less(cand) {
					bumpTS = cand
				}
			}
		}
	}
	if !bumpTS.IsZero() {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(&CommitTSBumpedError{MinCommitTS: bumpTS})}, nil
	}

	// 5. Atomically persist intents (+ STAGING TxnRecord on anchor shard).
	ops := make([]intentKVOp, 0, len(norm)+1)
	if cmd.StageAnchor {
		rec := txnRec.Clone()
		rec.State = TxnStaging
		rec.CommitTS = commitTS
		if rec.LastHeartbeat.Less(cmd.NowTS) {
			rec.LastHeartbeat = cmd.NowTS
		}
		if existingOwn != nil {
			rec.Participants = mergeParticipants(existingOwn.Participants, rec.Participants)
		}
		for i := range norm {
			rec.Participants = mergeParticipants(rec.Participants, [][]byte{norm[i].Key})
		}
		raw, merr := rec.MarshalBinary()
		if merr != nil {
			return ReplicatedTxnOutcome{Err: EncodeTxnError(merr)}, nil
		}
		ops = append(ops, intentKVOp{key: EncodeTxnRecordKey(rec.AnchorKey, rec.ID), val: raw})
	}
	for i := range norm {
		raw, merr := norm[i].MarshalBinary()
		if merr != nil {
			return ReplicatedTxnOutcome{Err: EncodeTxnError(merr)}, nil
		}
		ops = append(ops, intentKVOp{key: EncodeIntentKey(norm[i].Key), val: raw})
	}
	if werr := s.writeRawOps(ops); werr != nil {
		return classifyApplyErr(werr)
	}
	return ReplicatedTxnOutcome{CommitTS: commitTS}, nil
}

func encodeSingleRangeAppliedKey(partitionID string) []byte {
	out := make([]byte, len(ReplicatedTxnAppliedKeyPrefix)+len(partitionID))
	copy(out, ReplicatedTxnAppliedKeyPrefix)
	copy(out[len(ReplicatedTxnAppliedKeyPrefix):], partitionID)
	return out
}

func encodeSingleRangeAppliedVal(epoch, index uint64, txnID TxnID, commitTS hlc.Timestamp) []byte {
	buf := make([]byte, 0, replicatedTxnAppliedRecordLen)
	buf = append(buf, replicatedTxnAppliedVersionV1)
	buf = binary.BigEndian.AppendUint64(buf, epoch)
	buf = binary.BigEndian.AppendUint64(buf, index)
	buf = append(buf, txnID[:]...)
	buf = commitTS.AppendBytes(buf)
	return buf
}

func decodeSingleRangeAppliedVal(raw []byte) (epoch, index uint64, txnID TxnID, commitTS hlc.Timestamp, ok bool) {
	if len(raw) != replicatedTxnAppliedRecordLen || raw[0] != replicatedTxnAppliedVersionV1 {
		return 0, 0, TxnID{}, hlc.Timestamp{}, false
	}
	epoch = binary.BigEndian.Uint64(raw[1:9])
	index = binary.BigEndian.Uint64(raw[9:17])
	copy(txnID[:], raw[17:33])
	ts, err := hlc.DecodeBytes(raw[33:])
	if err != nil {
		return 0, 0, TxnID{}, hlc.Timestamp{}, false
	}
	return epoch, index, txnID, ts, true
}

func encodeSingleRange1PCKey(partitionID string, txnID TxnID) []byte {
	out := make([]byte, 0, len(ReplicatedTxn1PCKeyPrefix)+len(partitionID)+3+len(txnID))
	out = append(out, ReplicatedTxn1PCKeyPrefix...)
	out = append(out, partitionID...)
	out = append(out, '/', 't', '/')
	out = append(out, txnID[:]...)
	return out
}

func encodeGlobal1PCKey(txnID TxnID) []byte {
	out := make([]byte, 0, len(replicatedTxn1PCGlobalKeyPrefix)+len(txnID))
	out = append(out, replicatedTxn1PCGlobalKeyPrefix...)
	out = append(out, txnID[:]...)
	return out
}

func encodeSingleRange1PCRingSeqKey(partitionID string) []byte {
	out := make([]byte, 0, len(replicatedTxn1PCRingKeyPrefix)+len(partitionID)+4)
	out = append(out, replicatedTxn1PCRingKeyPrefix...)
	out = append(out, partitionID...)
	out = append(out, '/', 's', 'e', 'q')
	return out
}

func encodeSingleRange1PCRingSlotKey(partitionID string, slot uint64) []byte {
	out := make([]byte, 0, len(replicatedTxn1PCRingKeyPrefix)+len(partitionID)+3+8)
	out = append(out, replicatedTxn1PCRingKeyPrefix...)
	out = append(out, partitionID...)
	out = append(out, '/', 'i', '/')
	out = binary.BigEndian.AppendUint64(out, slot)
	return out
}

type singleRange1PCState uint8

const (
	singleRange1PCNone      singleRange1PCState = 0
	singleRange1PCPending   singleRange1PCState = 1
	singleRange1PCCommitted singleRange1PCState = 2
)

func encodeSingleRange1PCVal(state singleRange1PCState, commitTS hlc.Timestamp) []byte {
	buf := make([]byte, 0, replicatedTxn1PCRecordLen)
	buf = append(buf, byte(state))
	return commitTS.AppendBytes(buf)
}

func (rs *ReplicatedTxnStore) lookup1PC(partitionID string, txnID TxnID) (hlc.Timestamp, singleRange1PCState, error) {
	if partitionID == "" || txnID.IsZero() {
		return hlc.Timestamp{}, singleRange1PCNone, nil
	}
	raw, err := rs.store.db.Get(encodeSingleRange1PCKey(partitionID, txnID))
	if err != nil {
		if errors.Is(err, treedb.ErrKeyNotFound) {
			return hlc.Timestamp{}, singleRange1PCNone, nil
		}
		return hlc.Timestamp{}, singleRange1PCNone, err
	}
	if len(raw) == 0 {
		return hlc.Timestamp{}, singleRange1PCNone, nil
	}
	if len(raw) != replicatedTxn1PCRecordLen {
		return hlc.Timestamp{}, singleRange1PCNone, fmt.Errorf("%w: single-range 1PC marker len %d", ErrInvalidRecord, len(raw))
	}
	st := singleRange1PCState(raw[0])
	if st != singleRange1PCPending && st != singleRange1PCCommitted {
		return hlc.Timestamp{}, singleRange1PCNone, fmt.Errorf("%w: single-range 1PC marker state %d", ErrInvalidRecord, raw[0])
	}
	ts, derr := hlc.DecodeBytes(raw[1:])
	if derr != nil {
		return hlc.Timestamp{}, singleRange1PCNone, derr
	}
	return ts, st, nil
}

func (rs *ReplicatedTxnStore) lookupGlobalCommitted1PC(txnID TxnID) (hlc.Timestamp, bool, error) {
	if txnID.IsZero() {
		return hlc.Timestamp{}, false, nil
	}
	raw, err := rs.store.db.Get(encodeGlobal1PCKey(txnID))
	if err != nil {
		if errors.Is(err, treedb.ErrKeyNotFound) {
			return hlc.Timestamp{}, false, nil
		}
		return hlc.Timestamp{}, false, err
	}
	if len(raw) == 0 {
		return hlc.Timestamp{}, false, nil
	}
	if len(raw) != replicatedTxn1PCRecordLen {
		return hlc.Timestamp{}, false, fmt.Errorf("%w: global 1PC marker len %d", ErrInvalidRecord, len(raw))
	}
	if singleRange1PCState(raw[0]) != singleRange1PCCommitted {
		return hlc.Timestamp{}, false, nil
	}
	ts, derr := hlc.DecodeBytes(raw[1:])
	if derr != nil {
		return hlc.Timestamp{}, false, derr
	}
	return ts, true, nil
}

func (rs *ReplicatedTxnStore) lookupCommitted1PC(partitionID string, txnID TxnID) (hlc.Timestamp, bool, error) {
	ts, st, err := rs.lookup1PC(partitionID, txnID)
	if err != nil {
		return hlc.Timestamp{}, false, err
	}
	if st == singleRange1PCCommitted {
		return ts, true, nil
	}
	return rs.lookupGlobalCommitted1PC(txnID)
}

// LookupCommitted1PC checks whether txnID has a durable committed 1PC outcome
// (either under partitionID or in the bounded SharedDB committed-only index
// after merge retirement). Pending entries are never returned.
func (rs *ReplicatedTxnStore) LookupCommitted1PC(partitionID string, txnID TxnID) (hlc.Timestamp, bool, error) {
	if rs == nil || rs.store == nil || txnID.IsZero() {
		return hlc.Timestamp{}, false, nil
	}
	return rs.lookupCommitted1PC(partitionID, txnID)
}

func (rs *ReplicatedTxnStore) persist1PCPending(partitionID string, txnID TxnID, commitTS hlc.Timestamp, markerKey, markerVal []byte) error {
	ops := make([]intentKVOp, 0, 5)
	if len(markerKey) > 0 {
		ops = append(ops, intentKVOp{key: markerKey, val: markerVal})
	}
	if partitionID != "" && !txnID.IsZero() {
		seqKey := encodeSingleRange1PCRingSeqKey(partitionID)
		rawSeq, err := rs.store.db.Get(seqKey)
		if err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
			return err
		}
		var seq uint64
		if len(rawSeq) == 8 {
			seq = binary.BigEndian.Uint64(rawSeq)
		}
		slot := seq % replicatedTxn1PCRetention
		slotKey := encodeSingleRange1PCRingSlotKey(partitionID, slot)
		oldSlot, err := rs.store.db.Get(slotKey)
		if err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
			return err
		}
		if len(oldSlot) == len(TxnID{}) {
			var evictedID TxnID
			copy(evictedID[:], oldSlot)
			if evictedID != txnID && !evictedID.IsZero() {
				ops = append(ops,
					intentKVOp{
						key: encodeSingleRange1PCKey(partitionID, evictedID),
						del: true,
					},
					intentKVOp{
						key: encodeGlobal1PCKey(evictedID),
						del: true,
					},
				)
			}
		}
		nextSeqBuf := make([]byte, 8)
		binary.BigEndian.PutUint64(nextSeqBuf, seq+1)
		ops = append(ops,
			intentKVOp{key: encodeSingleRange1PCKey(partitionID, txnID), val: encodeSingleRange1PCVal(singleRange1PCPending, commitTS)},
			intentKVOp{key: slotKey, val: append([]byte(nil), txnID[:]...)},
			intentKVOp{key: seqKey, val: nextSeqBuf},
		)
	}
	if len(ops) == 0 {
		return nil
	}
	return rs.store.writeRawOps(ops)
}

func (rs *ReplicatedTxnStore) mark1PCCommitted(partitionID string, txnID TxnID, commitTS hlc.Timestamp) error {
	if partitionID == "" || txnID.IsZero() {
		return nil
	}
	val := encodeSingleRange1PCVal(singleRange1PCCommitted, commitTS)
	return rs.store.writeRawOps([]intentKVOp{
		{key: encodeSingleRange1PCKey(partitionID, txnID), val: val},
		{key: encodeGlobal1PCKey(txnID), val: val},
	})
}

func (rs *ReplicatedTxnStore) applyCommitSingleRange(wm replication.Watermark, cmd *ReplicatedTxnCommand) (ReplicatedTxnOutcome, error) {
	s := rs.store
	txnRec := cmd.Txn
	if txnRec == nil || txnRec.ID.IsZero() || len(cmd.Intents) == 0 {
		return ReplicatedTxnOutcome{
			Err: EncodeTxnError(fmt.Errorf("%w: single-range commit requires txn and >=1 write", ErrInvalidRecord)),
		}, nil
	}
	readTS := txnRec.ReadTS
	if readTS.IsZero() {
		readTS = cmd.NowTS
	}
	commitTS := txnRec.CommitTS
	if commitTS.IsZero() || commitTS.Less(readTS) {
		commitTS = readTS
	}
	readMVCC, err := readTS.ToMVCCUint64()
	if err != nil {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(err)}, nil
	}
	norm, err := normalizeStagingIntents(txnRec, cmd.Intents, commitTS)
	if err != nil {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(err)}, nil
	}

	// Retry/failover & crash idempotency check: if this TxnID already committed
	// via CommitSingleRange on this partition (either on an earlier Raft index
	// whose HTTP reply was lost before leader failover, or before a crash prior
	// to watermark commit), finish MVCC idempotently at the exact original
	// CommitTS and return it without conflicting with its own committed writes.
	if prevTS, prevState, lerr := rs.lookup1PC(wm.PartitionID, txnRec.ID); lerr != nil {
		return classifyApplyErr(lerr)
	} else if prevState != singleRange1PCNone {
		effMVCC, cerr := prevTS.ToMVCCUint64()
		if cerr != nil {
			return ReplicatedTxnOutcome{Err: EncodeTxnError(cerr)}, nil
		}
		muts := make([]mvcc.Mutation, len(norm))
		for i := range norm {
			muts[i] = mvcc.Mutation{
				Key:    norm[i].Key,
				Value:  norm[i].Value,
				Delete: norm[i].Op == IntentDelete,
			}
		}
		if cerr := s.commitMVCCIdempotent(effMVCC, muts); cerr != nil {
			return classifyApplyErr(cerr)
		}
		if prevState == singleRange1PCPending {
			if merr := rs.mark1PCCommitted(wm.PartitionID, txnRec.ID, prevTS); merr != nil {
				return classifyApplyErr(merr)
			}
		}
		return ReplicatedTxnOutcome{CommitTS: prevTS}, nil
	} else if globalTS, globalFound, gerr := rs.lookupGlobalCommitted1PC(txnRec.ID); gerr != nil {
		return classifyApplyErr(gerr)
	} else if globalFound {
		return ReplicatedTxnOutcome{CommitTS: globalTS}, nil
	}

	// Crash-idempotency fallback marker for exact (PartitionID, Epoch, Index, TxnID).
	var markerKey []byte
	if wm.PartitionID != "" && wm.Index > 0 {
		markerKey = encodeSingleRangeAppliedKey(wm.PartitionID)
		rawMarker, merr := s.db.Get(markerKey)
		if merr != nil && !errors.Is(merr, treedb.ErrKeyNotFound) {
			return classifyApplyErr(merr)
		}
		if len(rawMarker) > 0 {
			mEpoch, mIndex, mTxnID, mCommitTS, ok := decodeSingleRangeAppliedVal(rawMarker)
			if ok && mEpoch == wm.Epoch && mIndex == wm.Index && mTxnID == txnRec.ID {
				effMVCC, cerr := mCommitTS.ToMVCCUint64()
				if cerr != nil {
					return ReplicatedTxnOutcome{Err: EncodeTxnError(cerr)}, nil
				}
				muts := make([]mvcc.Mutation, len(norm))
				for i := range norm {
					muts[i] = mvcc.Mutation{
						Key:    norm[i].Key,
						Value:  norm[i].Value,
						Delete: norm[i].Op == IntentDelete,
					}
				}
				if cerr := s.commitMVCCIdempotent(effMVCC, muts); cerr != nil {
					return classifyApplyErr(cerr)
				}
				return ReplicatedTxnOutcome{CommitTS: mCommitTS}, nil
			}
		}
	}

	// 1. Check conflicting intents on write keys.
	for i := range norm {
		ex, found, rerr := s.getIntentRaw(norm[i].Key)
		if rerr != nil {
			return classifyApplyErr(rerr)
		}
		if found && ex.TxnID != txnRec.ID {
			cp := ex.Clone()
			return ReplicatedTxnOutcome{ConflictIntent: &cp}, nil
		}
	}

	// 2. Check MVCC write-write conflicts & compute deterministic effCommitTS.
	effCommitTS := commitTS
	for i := range norm {
		latest, gerr := s.mvcc.GetAt(norm[i].Key, math.MaxUint64)
		if gerr != nil {
			return classifyApplyErr(gerr)
		}
		if latest.State != mvcc.Absent {
			if latest.Timestamp > readMVCC {
				return ReplicatedTxnOutcome{
					Err: EncodeTxnError(newSerializationError("first-committer-wins write-write conflict", ErrWriteTooOld)),
				}, nil
			}
			effMVCC, _ := effCommitTS.ToMVCCUint64()
			if latest.Timestamp >= effMVCC {
				cand := nextMVCCSafeTimestamp(mvccUint64ToHLC(latest.Timestamp))
				if effCommitTS.Less(cand) {
					effCommitTS = cand
				}
			}
		}
	}

	// 3. Validate tracked reads if effCommitTS > refreshedTS.
	hasTrackedReads := txnRec.Isolation == IsolationSerializable || len(cmd.ReadKeys) > 0 || len(cmd.ReadSpans) > 0 || cmd.HasRemoteRead
	refreshedTS := readTS
	if !txnRec.LastHeartbeat.IsZero() && refreshedTS.Less(txnRec.LastHeartbeat) {
		refreshedTS = txnRec.LastHeartbeat
	}
	if hasTrackedReads && refreshedTS.Less(effCommitTS) {
		if cmd.HasRemoteRead {
			return ReplicatedTxnOutcome{Err: EncodeTxnError(&CommitTSBumpedError{MinCommitTS: effCommitTS})}, nil
		}
		refMVCC, merr := refreshedTS.ToMVCCUint64()
		if merr != nil {
			return ReplicatedTxnOutcome{Err: EncodeTxnError(merr)}, nil
		}
		effMVCC, merr := effCommitTS.ToMVCCUint64()
		if merr != nil {
			return ReplicatedTxnOutcome{Err: EncodeTxnError(merr)}, nil
		}
		conflictIntent, dirty, rerr := s.checkRefreshLocked(txnRec.ID, refMVCC, effMVCC, effCommitTS, cmd.ReadKeys, cmd.ReadSpans)
		if rerr != nil {
			return classifyApplyErr(rerr)
		}
		if conflictIntent != nil {
			cp := conflictIntent.Clone()
			return ReplicatedTxnOutcome{ConflictIntent: &cp}, nil
		}
		if dirty {
			return ReplicatedTxnOutcome{
				Err: EncodeTxnError(newSerializationError("SSI read refresh detected concurrent write", ErrReadRestart)),
			}, nil
		}
	}

	// 4. Persist crash-idempotency marker + bounded per-TxnID pending 1PC marker
	//    BEFORE committing MVCC writes, then promote to committed strictly AFTER
	//    commitMVCCIdempotent succeeds so neither leader fast-path retries nor
	//    term-mismatch Apply ever acknowledge an incomplete write.
	effMVCC, merr := effCommitTS.ToMVCCUint64()
	if merr != nil {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(merr)}, nil
	}
	var markerVal []byte
	if len(markerKey) > 0 {
		markerVal = encodeSingleRangeAppliedVal(wm.Epoch, wm.Index, txnRec.ID, effCommitTS)
	}
	if werr := rs.persist1PCPending(wm.PartitionID, txnRec.ID, effCommitTS, markerKey, markerVal); werr != nil {
		return classifyApplyErr(werr)
	}
	muts := make([]mvcc.Mutation, len(norm))
	for i := range norm {
		muts[i] = mvcc.Mutation{
			Key:    norm[i].Key,
			Value:  norm[i].Value,
			Delete: norm[i].Op == IntentDelete,
		}
	}
	if cerr := s.commitMVCCIdempotent(effMVCC, muts); cerr != nil {
		return classifyApplyErr(cerr)
	}
	if merr := rs.mark1PCCommitted(wm.PartitionID, txnRec.ID, effCommitTS); merr != nil {
		return classifyApplyErr(merr)
	}
	return ReplicatedTxnOutcome{CommitTS: effCommitTS}, nil
}

// discoverPartitionAnchor discovers the transaction's anchor key strictly from
// deterministic persisted state within the applying partition's [StartKey,
// EndKey) bounds. It intentionally NEVER consults the node-wide volatile
// localAnchors cache so co-located participant ranges on a SharedDB node cannot
// observe or mutate another range's anchor record outside that anchor range's
// Raft log.
func (rs *ReplicatedTxnStore) discoverPartitionAnchor(bounds replication.RangeBounds, hasBounds bool, txnID TxnID, keys [][]byte) ([]byte, error) {
	s := rs.store
	inBounds := func(k []byte) bool {
		return len(k) > 0 && (!hasBounds || bounds.ContainsKey(k))
	}
	for _, k := range keys {
		if !inBounds(k) {
			continue
		}
		_, found, err := s.getTxnRecordRaw(k, txnID)
		if err != nil {
			return nil, err
		}
		if found {
			return k, nil
		}
	}
	for _, k := range keys {
		if !inBounds(k) {
			continue
		}
		in, ok, err := s.getIntentRaw(k)
		if err != nil {
			return nil, err
		}
		if !ok || in.TxnID != txnID || !inBounds(in.AnchorKey) {
			continue
		}
		_, recFound, rerr := s.getTxnRecordRaw(in.AnchorKey, txnID)
		if rerr != nil {
			return nil, rerr
		}
		if recFound {
			return in.AnchorKey, nil
		}
	}
	return nil, nil
}

func (rs *ReplicatedTxnStore) applyResolveIntentBatch(bounds replication.RangeBounds, hasBounds bool, cmd *ReplicatedTxnCommand) (ReplicatedTxnOutcome, error) {
	s := rs.store
	txnID := cmd.TxnID
	state := cmd.State
	commitTS := cmd.CommitTS
	keys := cmd.Keys
	if txnID.IsZero() || !state.IsTerminal() {
		return ReplicatedTxnOutcome{
			Err: EncodeTxnError(fmt.Errorf("%w: non-zero txnID and terminal state required", ErrInvalidRecord)),
		}, nil
	}

	anchorKey, aerr := rs.discoverPartitionAnchor(bounds, hasBounds, txnID, keys)
	if aerr != nil {
		return classifyApplyErr(aerr)
	}
	var rec *TxnRecord
	alreadyCommitted := false
	if len(anchorKey) > 0 {
		existing, found, rerr := s.getTxnRecordRaw(anchorKey, txnID)
		if rerr != nil {
			return classifyApplyErr(rerr)
		}
		if found {
			switch {
			case state == TxnCommitted && existing.State == TxnAborted:
				state, commitTS = TxnAborted, hlc.Timestamp{}
			case state == TxnCommitted && existing.State == TxnCommitted:
				alreadyCommitted = true
				if !existing.CommitTS.IsZero() {
					commitTS = existing.CommitTS
				}
			case state == TxnAborted && existing.State == TxnCommitted:
				return ReplicatedTxnOutcome{
					Err: EncodeTxnError(fmt.Errorf("%w: cannot abort committed txn", ErrInvalidRecord)),
				}, nil
			}
			rec = &existing
		}
	}

	mutations, deleteKeys, maxProvTS, err := s.collectIntentsToResolve(txnID, state, keys)
	if err != nil {
		return classifyApplyErr(err)
	}

	if state == TxnCommitted {
		if commitTS.IsZero() {
			commitTS = maxProvTS
		}
		if commitTS.IsZero() {
			commitTS = cmd.NowTS
		}
		commitMVCC, cerr := commitTS.ToMVCCUint64()
		if cerr != nil {
			return ReplicatedTxnOutcome{Err: EncodeTxnError(cerr)}, nil
		}
		if rec != nil && !alreadyCommitted {
			rec.State = TxnCommitted
			rec.CommitTS = commitTS
			rawRec, merr := rec.MarshalBinary()
			if merr != nil {
				return ReplicatedTxnOutcome{Err: EncodeTxnError(merr)}, nil
			}
			if serr := s.setRaw(EncodeTxnRecordKey(rec.AnchorKey, rec.ID), rawRec); serr != nil {
				return classifyApplyErr(serr)
			}
		}
		if len(mutations) > 0 {
			if cerr := s.commitMVCCIdempotent(commitMVCC, mutations); cerr != nil {
				return classifyApplyErr(cerr)
			}
		}
		if derr := s.deleteIntentKeysLocked(deleteKeys); derr != nil {
			return classifyApplyErr(derr)
		}
	} else {
		if perr := s.persistAbortLocked(rec, deleteKeys); perr != nil {
			return classifyApplyErr(perr)
		}
	}

	if len(anchorKey) > 0 {
		s.forgetAnchor(txnID)
	}
	s.waitQueue.NotifyResolved(txnID, TxnResolution{TxnID: txnID, State: state, CommitTS: commitTS})
	return ReplicatedTxnOutcome{CommitTS: commitTS}, nil
}

func (rs *ReplicatedTxnStore) applyProbeOrPreventIntent(cmd *ReplicatedTxnCommand) (ReplicatedTxnOutcome, error) {
	s := rs.store
	if cmd.TxnID.IsZero() || len(cmd.Key) == 0 {
		return ReplicatedTxnOutcome{
			Err: EncodeTxnError(fmt.Errorf("%w: probe requires txnID and key", ErrInvalidRecord)),
		}, nil
	}
	if _, err := cmd.CommitTS.ToMVCCUint64(); err != nil {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(err)}, nil
	}
	in, found, err := s.getIntentRaw(cmd.Key)
	if err != nil {
		return classifyApplyErr(err)
	}
	if found && in.TxnID == cmd.TxnID {
		if in.ProvisionalTS.LessEq(cmd.CommitTS) {
			return ReplicatedTxnOutcome{ProbeStatus: ProbeIntentPresent}, nil
		}
		return ReplicatedTxnOutcome{ProbeStatus: ProbeIntentNewerEpoch}, nil
	}

	g := PreventIntentGuard{
		TxnID:     cmd.TxnID,
		Key:       bytes.Clone(cmd.Key),
		CreatedAt: cmd.NowTS,
	}
	raw, merr := g.MarshalBinary()
	if merr != nil {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(merr)}, nil
	}
	if serr := s.setRaw(EncodePreventIntentKey(cmd.TxnID, cmd.Key), raw); serr != nil {
		return classifyApplyErr(serr)
	}
	return ReplicatedTxnOutcome{ProbeStatus: ProbeIntentPrevented}, nil
}

func (rs *ReplicatedTxnStore) applyFinalizeStagingRecord(cmd *ReplicatedTxnCommand) (ReplicatedTxnOutcome, error) {
	s := rs.store
	if cmd.TxnID.IsZero() || len(cmd.AnchorKey) == 0 || !cmd.State.IsTerminal() {
		return ReplicatedTxnOutcome{
			Err: EncodeTxnError(fmt.Errorf("%w: finalize requires anchor, txnID, terminal state", ErrInvalidRecord)),
		}, nil
	}
	recKey := EncodeTxnRecordKey(cmd.AnchorKey, cmd.TxnID)
	rec, found, err := s.getTxnRecordRaw(cmd.AnchorKey, cmd.TxnID)
	if err != nil {
		return classifyApplyErr(err)
	}
	if !found {
		rec = TxnRecord{
			ID:            cmd.TxnID,
			AnchorKey:     bytes.Clone(cmd.AnchorKey),
			State:         cmd.State,
			CommitTS:      cmd.CommitTS,
			LastHeartbeat: cmd.NowTS,
		}
		if cmd.State == TxnCommitted && rec.CommitTS.IsZero() {
			rec.CommitTS = cmd.NowTS
		}
	} else if rec.State.IsTerminal() {
		cp := rec.Clone()
		return ReplicatedTxnOutcome{Record: &cp}, nil
	} else if cmd.State == TxnAborted && cmd.ExpectedEpoch > 0 &&
		(rec.Epoch > cmd.ExpectedEpoch || (!cmd.CommitTS.IsZero() && cmd.CommitTS.Less(rec.CommitTS))) {
		cp := rec.Clone()
		return ReplicatedTxnOutcome{Record: &cp}, nil
	} else {
		rec.State = cmd.State
		if cmd.State == TxnCommitted {
			if !cmd.CommitTS.IsZero() && rec.CommitTS.Less(cmd.CommitTS) {
				rec.CommitTS = cmd.CommitTS
			}
			if rec.CommitTS.IsZero() {
				rec.CommitTS = cmd.NowTS
			}
		}
	}

	raw, merr := rec.MarshalBinary()
	if merr != nil {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(merr)}, nil
	}
	if serr := s.setRaw(recKey, raw); serr != nil {
		return classifyApplyErr(serr)
	}
	s.waitQueue.NotifyResolved(cmd.TxnID, TxnResolution{TxnID: cmd.TxnID, State: rec.State, CommitTS: rec.CommitTS})
	cp := rec.Clone()
	return ReplicatedTxnOutcome{Record: &cp}, nil
}

func (rs *ReplicatedTxnStore) applyPushTxnRecord(cmd *ReplicatedTxnCommand) (ReplicatedTxnOutcome, error) {
	s := rs.store
	if cmd.TxnID.IsZero() {
		return ReplicatedTxnOutcome{
			Err: EncodeTxnError(fmt.Errorf("%w: zero target txnID", ErrInvalidRecord)),
		}, nil
	}
	ttl := cmd.TTL
	if ttl <= 0 {
		ttl = s.heartbeatTTL
	}
	now := cmd.NowTS
	recKey := EncodeTxnRecordKey(cmd.AnchorKey, cmd.TxnID)
	rec, found, err := s.getTxnRecordRaw(cmd.AnchorKey, cmd.TxnID)
	if err != nil {
		return classifyApplyErr(err)
	}

	shouldAbort := func(r TxnRecord) bool {
		if r.State != TxnPending {
			return false
		}
		return now.WallTime-r.LastHeartbeat.WallTime > int64(ttl) ||
			(cmd.Pusher != nil && !cmd.Pusher.ID.IsZero() && cmd.Pusher.ID != r.ID &&
				ShouldWound(cmd.Pusher.Priority, cmd.Pusher.ID, r.Priority, r.ID))
	}

	if !found {
		if !cmd.FenceMissing {
			return ReplicatedTxnOutcome{Err: EncodeTxnError(ErrTxnNotFound)}, nil
		}
		rec = TxnRecord{
			ID:            cmd.TxnID,
			AnchorKey:     bytes.Clone(cmd.AnchorKey),
			State:         TxnAborted,
			LastHeartbeat: now,
		}
	} else {
		if rec.State != TxnPending || !shouldAbort(rec) {
			cp := rec.Clone()
			return ReplicatedTxnOutcome{Record: &cp}, nil
		}
		rec.State = TxnAborted
	}

	raw, merr := rec.MarshalBinary()
	if merr != nil {
		return ReplicatedTxnOutcome{Err: EncodeTxnError(merr)}, nil
	}
	if serr := s.setRaw(recKey, raw); serr != nil {
		return classifyApplyErr(serr)
	}
	s.waitQueue.NotifyResolved(cmd.TxnID, TxnResolution{TxnID: cmd.TxnID, State: TxnAborted})
	cp := rec.Clone()
	return ReplicatedTxnOutcome{Record: &cp}, nil
}

// --- Leader-Side Linearizable Execution Helpers ---

// ensureLinearizableLeader verifies leadership, catches up local SharedDB state
// to the range's linearizable Raft watermark, and conservatively raises the
// range's ReadTSCache floor whenever the range is opened or promoted to a new
// Raft term.
func (rs *ReplicatedTxnStore) ensureLinearizableLeader(ctx context.Context, host *virtuallog.PartitionHost) (*ReadTSCache, replication.RangeBounds, bool, uint64, error) {
	if host == nil {
		return nil, replication.RangeBounds{}, false, 0, virtuallog.ErrNoActiveLoglet
	}
	if host.Role() != virtuallog.RolePrimary {
		return nil, replication.RangeBounds{}, false, 0, virtuallog.ErrReadOnlyReplica
	}
	if host.IsRetired() {
		return nil, replication.RangeBounds{}, false, 0, ErrOutOfRangeBounds
	}

	partID := hostPartitionID(host)
	var term uint64
	if rs.isLocalLeader != nil {
		isLead, t := rs.isLocalLeader(partID)
		if !isLead {
			return nil, replication.RangeBounds{}, false, 0, virtuallog.ErrNotLeader
		}
		term = t
	}

	var wm replication.Watermark
	err := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
		if host.IsRetired() {
			return ErrOutOfRangeBounds
		}
		if ap := host.Applier(); ap != nil && partID != "" {
			if gotWM, werr := ap.AppliedWatermark(partID); werr == nil {
				wm = gotWM
			}
		}
		return nil
	})
	if err != nil {
		return nil, replication.RangeBounds{}, false, 0, err
	}

	if rs.isLocalLeader != nil {
		isLead, t := rs.isLocalLeader(partID)
		if !isLead {
			return nil, replication.RangeBounds{}, false, 0, virtuallog.ErrNotLeader
		}
		if t > term {
			term = t
		}
	}
	if wm.Term > term {
		term = wm.Term
	}
	epoch := wm.Epoch
	if vl := host.VirtualLog(); vl != nil {
		if vl.Epoch() > epoch {
			epoch = vl.Epoch()
		}
	}

	bounds, hasBounds := host.RangeBounds()
	cache := rs.primePrimaryCache(partID, epoch, term)
	return cache, bounds, hasBounds, term, nil
}

// ensureLeaderReadyForWrite ensures a newly opened or newly promoted range
// primary has replayed all prior-term committed entries and raised its
// ReadTSCache low-water floor BEFORE serving writes, returning the validated
// live Raft term so write proposals can fence against mid-flight re-elections.
func (rs *ReplicatedTxnStore) ensureLeaderReadyForWrite(ctx context.Context, host *virtuallog.PartitionHost) (*ReadTSCache, replication.RangeBounds, bool, uint64, uint64, error) {
	if host == nil {
		return nil, replication.RangeBounds{}, false, 0, 0, virtuallog.ErrNoActiveLoglet
	}
	if host.Role() != virtuallog.RolePrimary {
		return nil, replication.RangeBounds{}, false, 0, 0, virtuallog.ErrReadOnlyReplica
	}
	if host.IsRetired() {
		return nil, replication.RangeBounds{}, false, 0, 0, ErrOutOfRangeBounds
	}
	partID := hostPartitionID(host)
	var term uint64
	if rs.isLocalLeader != nil {
		isLead, t := rs.isLocalLeader(partID)
		if !isLead {
			return nil, replication.RangeBounds{}, false, 0, 0, virtuallog.ErrNotLeader
		}
		term = t
	}
	var epoch uint64
	if vl := host.VirtualLog(); vl != nil {
		epoch = vl.Epoch()
	}

	entry := rs.getOrCreateCacheEntry(partID)
	rs.cacheMu.Lock()
	needsPrime := !entry.primed || term > entry.lastLeaderTerm || epoch > entry.lastLeaderEpoch
	primedTerm := entry.lastLeaderTerm
	rs.cacheMu.Unlock()

	if needsPrime {
		cache, bounds, hasBounds, verifiedTerm, err := rs.ensureLinearizableLeader(ctx, host)
		if err != nil {
			return nil, replication.RangeBounds{}, false, 0, 0, err
		}
		return cache, bounds, hasBounds, host.RangeEpoch(), verifiedTerm, nil
	}

	if primedTerm > term {
		term = primedTerm
	}
	bounds, hasBounds := host.RangeBounds()
	return entry.cache, bounds, hasBounds, host.RangeEpoch(), term, nil
}

// ReadTSCacheLowWater returns the current conservative ReadTSCache low-water
// floor for partitionID, or the zero Timestamp if not initialized.
func (rs *ReplicatedTxnStore) ReadTSCacheLowWater(partitionID string) hlc.Timestamp {
	if rs == nil || partitionID == "" {
		return hlc.Timestamp{}
	}
	rs.cacheMu.Lock()
	entry := rs.rangeCaches[partitionID]
	rs.cacheMu.Unlock()
	if entry == nil || entry.cache == nil {
		return hlc.Timestamp{}
	}
	return entry.cache.LowWater()
}

// promotionReadTSFloor computes the conservative ReadTSCache low-water floor
// for a newly opened or newly promoted range primary:
//
//	max(clock.Now(), clock.PhysicalNow() + clock.MaxOffset())
//
// Anchoring the MaxOffset uncertainty window to PhysicalNow() covers any
// linearizable read timestamp acknowledged by a prior leader whose physical
// clock led this node within the permitted MaxOffset skew bound while strictly
// preventing repeated failovers or range splits from compounding +MaxOffset
// beyond physical time + MaxOffset.
func (rs *ReplicatedTxnStore) promotionReadTSFloor() hlc.Timestamp {
	now := rs.clock.Now()
	maxOffset := rs.clock.MaxOffset()
	if maxOffset <= 0 {
		return now
	}
	phys := rs.clock.PhysicalNow()
	offsetNano := maxOffset.Nanoseconds()
	var skewFloor hlc.Timestamp
	if phys.WallTime > math.MaxInt64-offsetNano {
		skewFloor = hlc.Timestamp{WallTime: math.MaxInt64}
	} else {
		skewFloor = hlc.Timestamp{WallTime: phys.WallTime + offsetNano}
	}
	if now.Less(skewFloor) {
		return skewFloor
	}
	return now
}

func (rs *ReplicatedTxnStore) primePrimaryCache(partID string, epoch, term uint64) *ReadTSCache {
	entry := rs.getOrCreateCacheEntry(partID)
	rs.cacheMu.Lock()
	defer rs.cacheMu.Unlock()
	if !entry.primed || term > entry.lastLeaderTerm || epoch > entry.lastLeaderEpoch {
		entry.cache.RaiseLowWater(rs.promotionReadTSFloor())
		entry.primed = true
		if term > entry.lastLeaderTerm {
			entry.lastLeaderTerm = term
		}
		if epoch > entry.lastLeaderEpoch {
			entry.lastLeaderEpoch = epoch
		}
	}
	return entry.cache
}

func hostPartitionID(host *virtuallog.PartitionHost) string {
	if host == nil {
		return ""
	}
	if vl := host.VirtualLog(); vl != nil {
		return vl.PartitionID()
	}
	return ""
}

// resolveConflictReplicated resolves a blocking intent strictly outside
// ApplyFunc, dbMu, and LatchManager, routing ALL durable mutations (PushTxn,
// RecoverStagingTxn, and ResolveIntentBatch) through rpc (and therefore Raft).
func (rs *ReplicatedTxnStore) resolveConflictReplicated(
	ctx context.Context,
	rpc ShardRPC,
	pusher *TxnRecord,
	conflict WriteIntent,
	wound bool,
	wh *WaitHandle,
) (TxnRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s := rs.store
	resolveSingleViaRPC := func(id TxnID, state TxnState, commitTS hlc.Timestamp, key []byte) error {
		if rpc == nil {
			return s.resolveSingleIntent(ctx, id, state, commitTS, key)
		}
		sid, rerr := rpc.RouteKey(key)
		if rerr != nil {
			return rerr
		}
		return rpc.ResolveIntentBatch(ctx, sid, id, state, commitTS, [][]byte{key})
	}

	if wh != nil && wh.hasRes && wh.res.State.IsTerminal() {
		res := wh.res
		return TxnRecord{ID: res.TxnID, State: res.State, CommitTS: res.CommitTS},
			resolveSingleViaRPC(conflict.TxnID, res.State, res.CommitTS, conflict.Key)
	}

	now := s.clock.Now()
	holderRec, err := s.pushTxn(ctx, pusher, conflict.AnchorKey, conflict.TxnID, now, s.heartbeatTTL)
	if errors.Is(err, ErrTxnNotFound) {
		if now.WallTime-conflict.ProvisionalTS.WallTime > int64(s.heartbeatTTL) || wound {
			fenced, ferr := s.pushTxn(withFenceOnMissing(ctx), pusher, conflict.AnchorKey, conflict.TxnID, now, s.heartbeatTTL)
			if ferr != nil {
				wh.Close()
				return TxnRecord{}, ferr
			}
			holderRec = fenced
		} else {
			holderRec = TxnRecord{ID: conflict.TxnID, State: TxnPending, LastHeartbeat: conflict.ProvisionalTS}
		}
	} else if err != nil {
		wh.Close()
		return TxnRecord{}, err
	}

	now = s.clock.Now()
	if holderRec.State == TxnStaging && rpc != nil {
		if s.stagingRecoveryGrace > 0 {
			baseTS := holderRec.LastHeartbeat
			if baseTS.IsZero() {
				baseTS = conflict.ProvisionalTS
			}
			age := time.Duration(now.WallTime - baseTS.WallTime)
			if age < 0 {
				age = 0
			}
			if age < s.stagingRecoveryGrace {
				if wh == nil {
					wh = s.waitQueue.RegisterWait(conflict.TxnID)
				}
				if wh.hasRes && wh.res.State.IsTerminal() {
					res := wh.res
					s.stagingGraceResolved.Add(1)
					return TxnRecord{ID: res.TxnID, State: res.State, CommitTS: res.CommitTS},
						resolveSingleViaRPC(conflict.TxnID, res.State, res.CommitTS, conflict.Key)
				}
				waitDur := s.stagingRecoveryGrace - age
				graceCtx, cancel := dst.WithTimeout(s.world, ctx, waitDur)
				res, werr := wh.Wait(graceCtx)
				cancel()
				wh = nil
				if werr == nil && res.State.IsTerminal() {
					s.stagingGraceResolved.Add(1)
					return TxnRecord{ID: res.TxnID, State: res.State, CommitTS: res.CommitTS},
						resolveSingleViaRPC(conflict.TxnID, res.State, res.CommitTS, conflict.Key)
				}
				if ctx.Err() != nil {
					return TxnRecord{}, ctx.Err()
				}
				s.stagingGraceTimeouts.Add(1)

				intentKey := EncodeIntentKey(conflict.Key)
				rguard, lerr := s.latches.AcquirePoint(ctx, intentKey, false)
				if lerr != nil {
					return TxnRecord{}, lerr
				}
				stillPresent, found, gerr := s.getIntentRaw(conflict.Key)
				rguard.Release()
				if gerr != nil {
					return TxnRecord{}, gerr
				}
				if !found || stillPresent.TxnID != conflict.TxnID {
					return holderRec, nil
				}
				now = s.clock.Now()
				refreshed, perr := s.pushTxn(ctx, pusher, conflict.AnchorKey, conflict.TxnID, now, s.heartbeatTTL)
				if perr != nil && !errors.Is(perr, ErrTxnNotFound) {
					return TxnRecord{}, perr
				}
				if perr == nil {
					holderRec = refreshed
					if holderRec.State.IsTerminal() {
						return holderRec, resolveSingleViaRPC(conflict.TxnID, holderRec.State, holderRec.CommitTS, conflict.Key)
					}
					if holderRec.State != TxnStaging {
						return holderRec, nil
					}
				}
			}
		}
		wh.Close()
		recovered, rerr := s.recoverStagingSingleflight(ctx, rpc, holderRec)
		if rerr != nil {
			return TxnRecord{}, rerr
		}
		return recovered, resolveSingleViaRPC(conflict.TxnID, recovered.State, recovered.CommitTS, conflict.Key)
	}

	if holderRec.State.IsTerminal() {
		wh.Close()
		return holderRec, resolveSingleViaRPC(conflict.TxnID, holderRec.State, holderRec.CommitTS, conflict.Key)
	}

	if wh == nil {
		wh = s.waitQueue.RegisterWait(conflict.TxnID)
	}
	rem := max(s.heartbeatTTL-time.Duration(now.WallTime-holderRec.LastHeartbeat.WallTime), 10*time.Millisecond)
	waitCtx, cancel := dst.WithTimeout(s.world, ctx, rem+time.Millisecond)
	res, werr := wh.Wait(waitCtx)
	cancel()
	if werr != nil {
		if ctx.Err() != nil {
			return TxnRecord{}, ctx.Err()
		}
		return holderRec, nil
	}
	if res.State.IsTerminal() {
		return TxnRecord{ID: res.TxnID, State: res.State, CommitTS: res.CommitTS}, nil
	}
	return holderRec, nil
}

// updateClockWithSkewWait updates rs.clock with ts, reconciling bounded
// promotion-floor- and merge-fence-induced skew rejections on lagging peers:
// when a promoted or merged peer raised its ReadTSCache floor up to
// physical + 2*MaxOffset, a valid timestamp just above that floor can exceed a
// lagging peer's physical + MaxOffset while remaining within <= 3*MaxOffset
// (+ 1ms MVCC tick margin). In that bounded window we sleep until the local
// physical clock catches up (respecting ctx cancellation/deadline) and retry
// Clock.Update; far-future timestamps exceeding the window are rejected
// immediately before any read protection is recorded.
func (rs *ReplicatedTxnStore) updateClockWithSkewWait(ctx context.Context, ts hlc.Timestamp) (hlc.Timestamp, error) {
	if rs.clock == nil || ts.IsZero() {
		return ts, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		updated, err := rs.clock.Update(ts)
		if err == nil {
			return updated, nil
		}
		if !errors.Is(err, hlc.ErrClockSkewExceeded) {
			return hlc.Timestamp{}, err
		}
		maxOffset := rs.clock.MaxOffset()
		if maxOffset <= 0 {
			return hlc.Timestamp{}, err
		}
		physNow := rs.clock.PhysicalNow().WallTime
		if ts.WallTime <= physNow {
			continue
		}
		maxAllowedSkew := 3*maxOffset.Nanoseconds() + int64(time.Millisecond)
		if physNow <= math.MaxInt64-maxAllowedSkew && ts.WallTime > physNow+maxAllowedSkew {
			return hlc.Timestamp{}, err
		}
		waitNanos := (ts.WallTime - physNow) - maxOffset.Nanoseconds()
		if waitNanos < int64(time.Millisecond) {
			waitNanos = int64(time.Millisecond)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return hlc.Timestamp{}, ctxErr
		}
		timer := rs.world.NewTimer(time.Duration(waitNanos))
		var ctxDone bool
		dst.Select2(rs.world,
			dst.OnRecv(timer.C, func(_ time.Time, _ bool) {}),
			dst.OnRecv(dst.Done(ctx), func(_ struct{}, _ bool) { ctxDone = true }),
		)
		timer.Stop()
		if ctxDone {
			return hlc.Timestamp{}, ctx.Err()
		}
	}
}

// isDefinitePreSubmitProposeErr reports whether err from ProposeWithRangeCheck
// proves the proposal was rejected before Raft enqueue or cannot apply on this
// primary in validatedTerm, allowing immediate exclusive write latch release.
func isDefinitePreSubmitProposeErr(err error) bool {
	if err == nil {
		return true
	}
	return errors.Is(err, virtuallog.ErrNotLeader) ||
		errors.Is(err, virtuallog.ErrReadOnlyReplica) ||
		errors.Is(err, virtuallog.ErrFenced) ||
		errors.Is(err, virtuallog.ErrEpochSealed) ||
		errors.Is(err, virtuallog.ErrRangeEpochMismatch) ||
		errors.Is(err, virtuallog.ErrRangeRetired) ||
		errors.Is(err, virtuallog.ErrPendingBarrierUnpublished) ||
		errors.Is(err, virtuallog.ErrClosed) ||
		errors.Is(err, virtuallog.ErrNoActiveLoglet) ||
		errors.Is(err, virtuallog.ErrInvalidConfig) ||
		errors.Is(err, virtuallog.ErrStaleEpoch) ||
		errors.Is(err, ErrOutOfRangeBounds) ||
		errors.Is(err, replication.ErrOutOfRangeBounds) ||
		errors.Is(err, ErrLeaderTermChanged)
}

func (rs *ReplicatedTxnStore) isAmbiguousDrainResolved(
	host *virtuallog.PartitionHost,
	partID string,
	validatedTerm uint64,
) bool {
	if rs.closed.Load() || host == nil || host.IsClosed() || host.IsRetired() {
		return true
	}
	if validatedTerm > 0 {
		if rs.isLocalLeader != nil {
			if _, curTerm := rs.isLocalLeader(partID); curTerm > validatedTerm {
				return true
			}
		}
		if wm, err := host.Watermark(); err == nil && wm.Term > validatedTerm {
			return true
		}
	} else if host.Role() != virtuallog.RolePrimary {
		return true
	}
	return false
}

func (rs *ReplicatedTxnStore) sleepInterruptible(d time.Duration) bool {
	timer := rs.world.NewTimer(d)
	defer timer.Stop()
	var stopped bool
	dst.Select2(rs.world,
		dst.OnRecv(rs.closeCh, func(_ struct{}, _ bool) { stopped = true }),
		dst.OnRecv(timer.C, func(_ time.Time, _ bool) {}),
	)
	return !stopped
}

// releaseLatchAfterAmbiguousPropose transfers exclusive write latch ownership
// to a background drain when ProposeWithRangeCheck returns an ambiguous
// cancellation/deadline error after the proposal may have been enqueued into
// Raft. Conflicting readers/writers stay fenced (and may cancel their own
// latch wait via ctx.Done) until one of the definitive proofs holds:
//  1. A follow-up deterministic ReplicatedOpFence barrier applies in Raft FIFO
//     order (proving any earlier enqueued proposal has already applied), OR
//  2. The Raft term strictly advances past validatedTerm (proving the
//     ExpectedTerm-fenced proposal can no longer apply), OR
//  3. The PartitionHost closes/retires or ReplicatedTxnStore.Close is called.
//
// It NEVER releases the latch on a wall-clock timeout while the original
// proposal can still apply in validatedTerm.
func (rs *ReplicatedTxnStore) releaseLatchAfterAmbiguousPropose(
	host *virtuallog.PartitionHost,
	partID string,
	validatedTerm uint64,
	guard LatchGuard,
) {
	if host == nil {
		guard.Release()
		return
	}
	fencePayload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:           ReplicatedOpFence,
		ExpectedTerm: validatedTerm,
	})
	if err != nil {
		rs.MarkNotLeader(partID)
		guard.Release()
		return
	}
	idemKey := rs.nextIdemKey("fence", TxnID{})
	attemptTimeout := rs.ambiguousFenceTimeout
	if attemptTimeout <= 0 {
		attemptTimeout = ambiguousFenceAttemptTimeout
	}
	rs.drainWG.Add(1)
	go func() {
		defer rs.drainWG.Done()
		defer guard.Release()

		for {
			if rs.isAmbiguousDrainResolved(host, partID, validatedTerm) {
				return
			}
			// If we temporarily stepped down in the same validatedTerm, do NOT
			// release early: keep polling until term > validatedTerm, host
			// closes/retires, or leadership resumes so we can commit the fence.
			if host.Role() != virtuallog.RolePrimary {
				if !rs.sleepInterruptible(ambiguousFenceRetryBackoff) {
					return
				}
				continue
			}
			if rs.isLocalLeader != nil {
				if isLead, curTerm := rs.isLocalLeader(partID); !isLead {
					if validatedTerm > 0 && curTerm > validatedTerm {
						return
					}
					if !rs.sleepInterruptible(ambiguousFenceRetryBackoff) {
						return
					}
					continue
				}
			}

			attemptCtx, cancel := dst.WithTimeout(rs.world, context.Background(), attemptTimeout)

			// Cancel attemptCtx promptly if host begins closing, retires,
			// advances past validatedTerm, or rs.Close() is called so
			// host.Close() never blocks on appendMu waiting for a stalled proposal.
			stopWatch := dst.MakeChan[struct{}](rs.world, 0)
			var watchWG sync.WaitGroup
			watchWG.Add(1)
			go func() {
				defer watchWG.Done()
				ticker := rs.world.NewTicker(10 * time.Millisecond)
				defer ticker.Stop()
				for {
					var stopped bool
					dst.Select3(rs.world,
						dst.OnRecv(stopWatch, func(_ struct{}, _ bool) { stopped = true }),
						dst.OnRecv(rs.closeCh, func(_ struct{}, _ bool) { stopped = true; cancel() }),
						dst.OnRecv(ticker.C, func(_ time.Time, _ bool) {}),
					)
					if stopped {
						return
					}
					if rs.isAmbiguousDrainResolved(host, partID, validatedTerm) {
						cancel()
						return
					}
				}
			}()

			res, perr := host.Propose(attemptCtx, idemKey, fencePayload, nil)
			stopWatch.Close()
			watchWG.Wait()
			cancel()

			if perr == nil {
				if out, derr := decodeReplicatedOutcome(res.Response); derr == nil && out.Err != nil {
					if errors.Is(DecodeTxnError(out.Err), ErrLeaderTermChanged) {
						rs.MarkNotLeader(partID)
					}
				}
				return
			}
			if errors.Is(perr, virtuallog.ErrClosed) ||
				errors.Is(perr, virtuallog.ErrRangeRetired) ||
				errors.Is(perr, virtuallog.ErrRangeEpochMismatch) ||
				errors.Is(perr, ErrLeaderTermChanged) {
				return
			}
			if rs.isAmbiguousDrainResolved(host, partID, validatedTerm) {
				return
			}
			if !rs.sleepInterruptible(ambiguousFenceRetryBackoff) {
				return
			}
		}
	}()
}

// ExecuteReadKey serves a linearizable transactional point read on the owning
// range primary while protecting the read timestamp in the range's ReadTSCache.
func (rs *ReplicatedTxnStore) ExecuteReadKey(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	rpc ShardRPC,
	txnRec *TxnRecord,
	key []byte,
) ([]byte, bool, hlc.Timestamp, error) {
	if len(key) == 0 {
		return nil, false, hlc.Timestamp{}, fmt.Errorf("%w: empty key", ErrInvalidRecord)
	}
	eff := TxnRecord{Isolation: IsolationSerializable}
	if txnRec != nil {
		eff = *txnRec
	}
	if eff.ReadTS.IsZero() {
		eff.ReadTS = rs.clock.Now()
	} else if _, err := rs.updateClockWithSkewWait(ctx, eff.ReadTS); err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	readMVCC, err := eff.ReadTS.ToMVCCUint64()
	if err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	var maxUncTS hlc.Timestamp
	var maxUncMVCC uint64
	if eff.Isolation == IsolationSerializable && !eff.ReadTS.IsZero() && !eff.LastHeartbeat.IsZero() {
		maxUncTS = eff.LastHeartbeat
		if eff.ReadTS.Less(maxUncTS) {
			maxUncMVCC, _ = maxUncTS.ToMVCCUint64()
		}
	}

	latchKey := EncodeIntentKey(key)
	for {
		if ctx != nil && ctx.Err() != nil {
			return nil, false, hlc.Timestamp{}, ctx.Err()
		}
		cache, bounds, hasBounds, _, err := rs.ensureLinearizableLeader(ctx, host)
		if err != nil {
			return nil, false, hlc.Timestamp{}, err
		}
		if hasBounds && !bounds.ContainsKey(key) {
			return nil, false, hlc.Timestamp{}, ErrOutOfRangeBounds
		}

		guard, err := rs.store.latches.AcquirePoint(ctx, latchKey, false)
		if err != nil {
			return nil, false, hlc.Timestamp{}, err
		}

		var (
			val       []byte
			found     bool
			commitTS  hlc.Timestamp
			conflict  *WriteIntent
			wh        *WaitHandle
			wound     bool
			uncErr    *UncertaintyBumpError
			boundsErr error
		)
		rerr := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(_ *treedb.DB) error {
			if host.IsRetired() {
				boundsErr = ErrOutOfRangeBounds
				return nil
			}
			if curBounds, ok := host.RangeBounds(); ok && !curBounds.ContainsKey(key) {
				boundsErr = ErrOutOfRangeBounds
				return nil
			}
			intent, hasIntent, ierr := rs.store.getIntentRawEncoded(latchKey)
			if ierr != nil {
				return ierr
			}
			if hasIntent {
				if !eff.ID.IsZero() && intent.TxnID == eff.ID {
					val = bytes.Clone(intent.Value)
					found = intent.Op != IntentDelete
					commitTS = intent.ProvisionalTS
					return nil
				}
				skipIntent := false
				if eff.Isolation == IsolationSnapshot && eff.ReadTS.Less(intent.ProvisionalTS) {
					skipIntent = true
				} else if eff.Isolation == IsolationSerializable && maxUncMVCC > 0 {
					if provMVCC, perr := intent.ProvisionalTS.ToMVCCUint64(); perr == nil && provMVCC > maxUncMVCC {
						skipIntent = true
					}
				} else if eff.Isolation == IsolationSerializable && maxUncMVCC == 0 && eff.ReadTS.Less(intent.ProvisionalTS) {
					skipIntent = true
				}
				if !skipIntent {
					cp := intent.Clone()
					conflict = &cp
					wound = !eff.ID.IsZero() && ShouldWound(eff.Priority, eff.ID, intent.Priority, intent.TxnID)
					if !wound {
						wh = rs.store.waitQueue.RegisterWait(intent.TxnID)
					}
					return nil
				}
			}

			// Check HLC uncertainty window (ReadTS, MaxTS] under SSI.
			// When maxUncMVCC > readMVCC and no version exists in (readMVCC, maxUncMVCC],
			// uncRes is already the exact MVCC version at readMVCC — reuse it directly
			// unless readMVCC falls at or beneath the MVCC discard floor (in which case
			// fall through to GetAt(key, readMVCC) so ErrReadBeforeDiscardFloor is never bypassed).
			var (
				res  mvcc.Result
				gerr error
			)
			reuseUnc := false
			if maxUncMVCC > readMVCC {
				uncRes, uerr := rs.store.mvcc.GetAt(key, maxUncMVCC)
				if uerr != nil {
					return uerr
				}
				if uncRes.State != mvcc.Absent && uncRes.Timestamp > readMVCC {
					uncErr = &UncertaintyBumpError{ObservedTS: mvccUint64ToHLC(uncRes.Timestamp)}
					return nil
				}
				if floor, ferr := rs.store.mvcc.DiscardFloor(); ferr == nil && readMVCC > 0 && (floor == 0 || readMVCC > floor) {
					res = uncRes
					reuseUnc = true
				}
			}
			if !reuseUnc {
				res, gerr = rs.store.mvcc.GetAt(key, readMVCC)
				if gerr != nil {
					return gerr
				}
			}
			cache.RecordPoint(key, eff.ReadTS, eff.ID)
			if res.State == mvcc.Present {
				val = res.Value
				found = true
				commitTS = mvccUint64ToHLC(res.Timestamp)
			}
			return nil
		})
		guard.Release()

		if rerr != nil {
			wh.Close()
			return nil, false, hlc.Timestamp{}, rerr
		}
		if boundsErr != nil {
			wh.Close()
			return nil, false, hlc.Timestamp{}, boundsErr
		}
		if uncErr != nil {
			wh.Close()
			return nil, false, hlc.Timestamp{}, uncErr
		}
		if conflict != nil {
			effCopy := eff
			holderRec, herr := rs.resolveConflictReplicated(ctx, rpc, &effCopy, *conflict, wound, wh)
			if herr != nil {
				return nil, false, hlc.Timestamp{}, herr
			}
			if eff.Isolation == IsolationSerializable && holderRec.State == TxnCommitted && eff.ReadTS.Less(holderRec.CommitTS) {
				if maxUncTS.IsZero() || holderRec.CommitTS.LessEq(maxUncTS) {
					return nil, false, hlc.Timestamp{}, &UncertaintyBumpError{ObservedTS: holderRec.CommitTS}
				}
			}
			continue
		}
		return val, found, commitTS, nil
	}
}

// ExecuteScanSpan serves a linearizable transactional range scan on the owning
// range primary while recording [start, end) in the range's ReadTSCache.
func (rs *ReplicatedTxnStore) ExecuteScanSpan(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	rpc ShardRPC,
	txnRec *TxnRecord,
	start, end []byte,
) ([]KVEntry, error) {
	entries, _, _, err := rs.ExecuteScanSpanPage(ctx, host, rpc, txnRec, start, end, 0)
	return entries, err
}

// ExecuteScanSpanPage serves one bounded page of a linearizable transactional
// range scan [start, end) on the owning range primary by streaming intents and
// MVCC versions in lexicographical key order and stopping as soon as maxBytes
// is reached (after emitting at least one entry). It records the exact
// inspected interval in the range's ReadTSCache: [start, nextStart) when
// more is true, or [start, end) when the scan reaches end. When maxBytes > 0
// and the estimated wire size reaches maxBytes before exhausting [start, end),
// it returns (page, nextStart, true, nil) so remote HTTP callers can paginate
// cleanly at the exact same ReadTS without exceeding per-RPC payload limits.
func (rs *ReplicatedTxnStore) ExecuteScanSpanPage(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	rpc ShardRPC,
	txnRec *TxnRecord,
	start, end []byte,
	maxBytes int,
) ([]KVEntry, []byte, bool, error) {
	return rs.ExecuteScanSpanPageLimit(ctx, host, rpc, txnRec, start, end, maxBytes, 0)
}

// ExecuteScanSpanPageLimit serves one bounded page of a linearizable
// transactional range scan [start, end), stopping early once either maxBytes
// (after emitting at least one row) or maxEntries live rows have been collected.
func (rs *ReplicatedTxnStore) ExecuteScanSpanPageLimit(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	rpc ShardRPC,
	txnRec *TxnRecord,
	start, end []byte,
	maxBytes int,
	maxEntries int,
) ([]KVEntry, []byte, bool, error) {
	eff := TxnRecord{Isolation: IsolationSerializable}
	if txnRec != nil {
		eff = *txnRec
	}
	if eff.ReadTS.IsZero() {
		eff.ReadTS = rs.clock.Now()
	} else if _, err := rs.updateClockWithSkewWait(ctx, eff.ReadTS); err != nil {
		return nil, nil, false, err
	}
	readMVCC, err := eff.ReadTS.ToMVCCUint64()
	if err != nil {
		return nil, nil, false, err
	}
	var maxUncTS hlc.Timestamp
	var maxUncMVCC uint64
	if eff.Isolation == IsolationSerializable && !eff.ReadTS.IsZero() && !eff.LastHeartbeat.IsZero() {
		maxUncTS = eff.LastHeartbeat
		if eff.ReadTS.Less(maxUncTS) {
			maxUncMVCC, _ = maxUncTS.ToMVCCUint64()
		}
	}

	spanStart := EncodeIntentKey(start)
	var spanEnd []byte
	if len(end) > 0 {
		spanEnd = EncodeIntentKey(end)
	} else {
		spanEnd = prefixUpperBound([]byte(IntentKeyPrefix))
	}

	for {
		if ctx != nil && ctx.Err() != nil {
			return nil, nil, false, ctx.Err()
		}
		cache, bounds, hasBounds, _, err := rs.ensureLinearizableLeader(ctx, host)
		if err != nil {
			return nil, nil, false, err
		}
		if hasBounds && !checkSpanWithinBounds(bounds, start, end) {
			return nil, nil, false, ErrOutOfRangeBounds
		}

		guard, err := rs.store.latches.AcquireSpan(ctx, spanStart, spanEnd, false)
		if err != nil {
			return nil, nil, false, err
		}

		var (
			out       []KVEntry
			nextStart []byte
			more      bool
			blocker   *WriteIntent
			wh        *WaitHandle
			wound     bool
			uncErr    *UncertaintyBumpError
			boundsErr error
		)
		rerr := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(_ *treedb.DB) error {
			if host.IsRetired() {
				boundsErr = ErrOutOfRangeBounds
				return nil
			}
			if curBounds, ok := host.RangeBounds(); ok && !checkSpanWithinBounds(curBounds, start, end) {
				boundsErr = ErrOutOfRangeBounds
				return nil
			}
			intentStart := []byte(IntentKeyPrefix)
			if len(start) > 0 {
				intentStart = EncodeIntentKey(start)
			}
			intentEnd := prefixUpperBound([]byte(IntentKeyPrefix))
			if len(end) > 0 {
				intentEnd = EncodeIntentKey(end)
			}
			iterMVCC := readMVCC
			if maxUncMVCC > readMVCC {
				iterMVCC = maxUncMVCC
			}

			iit, ierr := rs.store.db.Iterator(intentStart, intentEnd)
			if ierr != nil {
				return ierr
			}
			mit, merr := rs.store.mvcc.IterateVersions(mvcc.VersionIteratorOptions{
				LowerBound:    start,
				UpperBound:    end,
				ReadTimestamp: iterMVCC,
			})
			if merr != nil {
				_ = iit.Close()
				return merr
			}
			closeIters := func() error {
				return errors.Join(iit.Error(), mit.Error(), iit.Close(), mit.Close())
			}

			acc := 0
			intentPrefix := []byte(IntentKeyPrefix)
			for iit.Valid() || mit.Valid() {
				var (
					hasIntent bool
					hasMVCC   bool
					iKey      []byte
					mv        mvcc.Version
				)
				if iit.Valid() {
					rawKey := iit.Key()
					if !bytes.HasPrefix(rawKey, intentPrefix) {
						_ = closeIters()
						return fmt.Errorf("%w: intent iterator key missing prefix", ErrInvalidRecord)
					}
					hasIntent = true
					iKey = rawKey[len(intentPrefix):]
				}
				if mit.Valid() {
					hasMVCC = true
					mv = mit.EntryView()
				}

				useIntent := hasIntent && (!hasMVCC || bytes.Compare(iKey, mv.Key) <= 0)
				useMVCC := hasMVCC && (!hasIntent || bytes.Compare(mv.Key, iKey) <= 0)
				curKey := iKey
				if !useIntent {
					curKey = mv.Key
				}

				// Once the page budget is already exhausted (after emitting at
				// least one row), stop immediately on the next key without
				// decoding its intent or checking conflict/uncertainty.
				if maxBytes > 0 && len(out) > 0 && acc >= maxBytes {
					nextStart = bytes.Clone(curKey)
					more = true
					break
				}

				var (
					hasOwn bool
					ownIn  WriteIntent
				)
				if useIntent {
					in, derr := DecodeWriteIntent(iit.Value())
					if derr != nil {
						_ = closeIters()
						return derr
					}
					if !eff.ID.IsZero() && in.TxnID == eff.ID {
						hasOwn = true
						ownIn = in
					} else {
						skip := false
						if eff.Isolation == IsolationSnapshot && eff.ReadTS.Less(in.ProvisionalTS) {
							skip = true
						}
						if eff.Isolation == IsolationSerializable {
							limit := eff.ReadTS
							if !maxUncTS.IsZero() && limit.Less(maxUncTS) {
								limit = maxUncTS
							}
							if limit.Less(in.ProvisionalTS) {
								skip = true
							}
						}
						if !skip {
							cp := in.Clone()
							blocker = &cp
							wound = !eff.ID.IsZero() && ShouldWound(eff.Priority, eff.ID, in.Priority, in.TxnID)
							if !wound {
								wh = rs.store.waitQueue.RegisterWait(in.TxnID)
							}
							if cerr := closeIters(); cerr != nil {
								return cerr
							}
							return nil
						}
					}
				}

				if useMVCC && maxUncMVCC > readMVCC && mv.Timestamp > readMVCC {
					uncErr = &UncertaintyBumpError{ObservedTS: mvccUint64ToHLC(mv.Timestamp)}
					if cerr := closeIters(); cerr != nil {
						return cerr
					}
					return nil
				}

				if hasOwn {
					if ownIn.Op != IntentDelete {
						if maxEntries > 0 && len(out) >= maxEntries {
							nextStart = bytes.Clone(curKey)
							more = true
							break
						}
						// Account conservatively for JSON + base64 expansion (~1.34x -> 2x).
						entryEst := len(ownIn.Key)*2 + len(ownIn.Value)*2 + 96
						if maxBytes > 0 && len(out) > 0 && acc+entryEst > maxBytes {
							nextStart = bytes.Clone(curKey)
							more = true
							break
						}
						out = append(out, KVEntry{Key: ownIn.Key, Value: ownIn.Value, CommitTS: ownIn.ProvisionalTS})
						acc += entryEst
					}
				} else if useMVCC && mv.State == mvcc.Present {
					if maxEntries > 0 && len(out) >= maxEntries {
						nextStart = bytes.Clone(curKey)
						more = true
						break
					}
					// Account conservatively for JSON + base64 expansion (~1.34x -> 2x).
					entryEst := len(mv.Key)*2 + len(mv.Value)*2 + 96
					if maxBytes > 0 && len(out) > 0 && acc+entryEst > maxBytes {
						nextStart = bytes.Clone(curKey)
						more = true
						break
					}
					out = append(out, KVEntry{Key: bytes.Clone(mv.Key), Value: bytes.Clone(mv.Value), CommitTS: mvccUint64ToHLC(mv.Timestamp)})
					acc += entryEst
				}

				if useIntent {
					iit.Next()
				}
				if useMVCC {
					mit.NextKey()
				}
			}
			if cerr := closeIters(); cerr != nil {
				return cerr
			}
			if more {
				cache.RecordSpan(start, nextStart, eff.ReadTS, eff.ID)
			} else {
				cache.RecordSpan(start, end, eff.ReadTS, eff.ID)
			}
			return nil
		})
		guard.Release()

		if rerr != nil {
			wh.Close()
			return nil, nil, false, rerr
		}
		if boundsErr != nil {
			wh.Close()
			return nil, nil, false, boundsErr
		}
		if uncErr != nil {
			wh.Close()
			return nil, nil, false, uncErr
		}
		if blocker != nil {
			holderRec, herr := rs.resolveConflictReplicated(ctx, rpc, &eff, *blocker, wound, wh)
			if herr != nil {
				return nil, nil, false, herr
			}
			if eff.Isolation == IsolationSerializable && holderRec.State == TxnCommitted && eff.ReadTS.Less(holderRec.CommitTS) {
				if maxUncTS.IsZero() || holderRec.CommitTS.LessEq(maxUncTS) {
					return nil, nil, false, &UncertaintyBumpError{ObservedTS: holderRec.CommitTS}
				}
			}
			continue
		}
		return out, nextStart, more, nil
	}
}

// ExecuteRefreshReadSpans validates SSI read spans in (readTS, commitTS] on
// the owning range primary and advances ReadTSCache to commitTS.
func (rs *ReplicatedTxnStore) ExecuteRefreshReadSpans(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	rpc ShardRPC,
	txnID TxnID,
	readTS, commitTS hlc.Timestamp,
	keys [][]byte,
	spans []KeySpan,
) error {
	if !readTS.Less(commitTS) {
		return nil
	}
	if _, err := rs.updateClockWithSkewWait(ctx, commitTS); err != nil {
		return err
	}
	readMVCC, err := readTS.ToMVCCUint64()
	if err != nil {
		return err
	}
	commitMVCC, err := commitTS.ToMVCCUint64()
	if err != nil {
		return err
	}
	pusher := &TxnRecord{ID: txnID, Isolation: IsolationSerializable, ReadTS: readTS}
	latchKeys := make([][]byte, 0, len(keys))
	for _, k := range keys {
		latchKeys = append(latchKeys, EncodeIntentKey(k))
	}

	checkRefreshBounds := func(bounds replication.RangeBounds) bool {
		for _, k := range keys {
			if !bounds.ContainsKey(k) {
				return false
			}
		}
		for _, sp := range spans {
			if !checkSpanWithinBounds(bounds, sp.Start, sp.End) {
				return false
			}
		}
		return true
	}

	for {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		cache, bounds, hasBounds, _, err := rs.ensureLinearizableLeader(ctx, host)
		if err != nil {
			return err
		}
		if hasBounds && !checkRefreshBounds(bounds) {
			return ErrOutOfRangeBounds
		}

		var guard LatchGuard
		if len(spans) > 0 {
			guard, err = rs.store.latches.AcquireSpan(ctx, []byte(IntentKeyPrefix), prefixUpperBound([]byte(IntentKeyPrefix)), false)
		} else {
			guard, err = rs.store.latches.AcquirePoints(ctx, latchKeys, false)
		}
		if err != nil {
			return err
		}

		var (
			conflict  *WriteIntent
			wh        *WaitHandle
			wound     bool
			dirty     bool
			boundsErr error
		)
		rerr := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(_ *treedb.DB) error {
			if host.IsRetired() {
				boundsErr = ErrOutOfRangeBounds
				return nil
			}
			if curBounds, ok := host.RangeBounds(); ok && !checkRefreshBounds(curBounds) {
				boundsErr = ErrOutOfRangeBounds
				return nil
			}
			c, d, cerr := rs.store.checkRefreshLocked(txnID, readMVCC, commitMVCC, commitTS, keys, spans)
			if cerr != nil {
				return cerr
			}
			if c != nil {
				cp := c.Clone()
				conflict = &cp
				wound = ShouldWound(pusher.Priority, pusher.ID, c.Priority, c.TxnID)
				if !wound {
					wh = rs.store.waitQueue.RegisterWait(c.TxnID)
				}
				return nil
			}
			dirty = d
			if !dirty {
				for _, k := range keys {
					cache.RecordPoint(k, commitTS, txnID)
				}
				for _, sp := range spans {
					cache.RecordSpan(sp.Start, sp.End, commitTS, txnID)
				}
			}
			return nil
		})
		guard.Release()

		if rerr != nil {
			wh.Close()
			return rerr
		}
		if boundsErr != nil {
			wh.Close()
			return boundsErr
		}
		if conflict != nil {
			if _, herr := rs.resolveConflictReplicated(ctx, rpc, pusher, *conflict, wound, wh); herr != nil {
				return herr
			}
			continue
		}
		if dirty {
			return newSerializationError("SSI read refresh detected concurrent write", ErrReadRestart)
		}
		return nil
	}
}

// ExecuteStageIntentBatch checks the primary's ReadTSCache under exclusive
// latches and proposes a deterministic StageIntentBatch command through Raft.
func (rs *ReplicatedTxnStore) ExecuteStageIntentBatch(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	rpc ShardRPC,
	txnRec *TxnRecord,
	intents []WriteIntent,
	stageAnchor bool,
) (hlc.Timestamp, error) {
	if txnRec == nil || txnRec.ID.IsZero() || len(intents) == 0 {
		return hlc.Timestamp{}, fmt.Errorf("%w: txn, ID, and >=1 intent required", ErrInvalidRecord)
	}
	if txnRec.State == TxnAborted {
		return hlc.Timestamp{}, ErrTxnAborted
	}
	commitTS := txnRec.CommitTS
	if commitTS.IsZero() {
		commitTS = txnRec.ReadTS
	}
	if commitTS.IsZero() {
		commitTS = rs.clock.Now()
	} else {
		_, _ = rs.clock.Update(commitTS)
	}
	readTS := txnRec.ReadTS
	if readTS.IsZero() {
		readTS = commitTS
	}
	norm, err := normalizeStagingIntents(txnRec, intents, commitTS)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	latchKeys := buildLatchKeys(stageAnchor, txnRec.AnchorKey, txnRec.ID, norm)

	partID := hostPartitionID(host)
	for {
		if ctx != nil && ctx.Err() != nil {
			return hlc.Timestamp{}, ctx.Err()
		}
		_, bounds, hasBounds, _, _, err := rs.ensureLeaderReadyForWrite(ctx, host)
		if err != nil {
			return hlc.Timestamp{}, err
		}
		if hasBounds {
			for i := range norm {
				if !bounds.ContainsKey(norm[i].Key) {
					return hlc.Timestamp{}, ErrOutOfRangeBounds
				}
			}
			if stageAnchor && len(txnRec.AnchorKey) > 0 && !bounds.ContainsKey(txnRec.AnchorKey) {
				return hlc.Timestamp{}, ErrOutOfRangeBounds
			}
		}

		guard, err := rs.store.latches.AcquirePoints(ctx, latchKeys, true)
		if err != nil {
			return hlc.Timestamp{}, err
		}

		// Re-verify live Raft term & ReadTSCache priming AFTER acquiring write
		// latches so any leadership transition during latch wait is caught, and
		// fence the Raft proposal with ExpectedTerm=validatedTerm.
		cache, curBounds, curHasBounds, rangeEpoch, validatedTerm, err := rs.ensureLeaderReadyForWrite(ctx, host)
		if err != nil {
			guard.Release()
			return hlc.Timestamp{}, err
		}
		if curHasBounds {
			for i := range norm {
				if !curBounds.ContainsKey(norm[i].Key) {
					guard.Release()
					return hlc.Timestamp{}, ErrOutOfRangeBounds
				}
			}
			if stageAnchor && len(txnRec.AnchorKey) > 0 && !curBounds.ContainsKey(txnRec.AnchorKey) {
				guard.Release()
				return hlc.Timestamp{}, ErrOutOfRangeBounds
			}
		}

		// Enforce volatile ReadTSCache strictly under exclusive write latch BEFORE
		// proposing to Raft so leader & follower Apply remain 100% deterministic.
		var bumpTS hlc.Timestamp
		for i := range norm {
			if rt := cache.MaxReadExcluding(norm[i].Key, txnRec.ID); !rt.IsZero() && !rt.Less(commitTS) {
				cand := nextMVCCSafeTimestamp(rt)
				if bumpTS.Less(cand) {
					bumpTS = cand
				}
			}
		}
		if !bumpTS.IsZero() {
			guard.Release()
			return hlc.Timestamp{}, &CommitTSBumpedError{MinCommitTS: bumpTS}
		}

		txnCopy := txnRec.Clone()
		txnCopy.ReadTS = readTS
		txnCopy.CommitTS = commitTS
		payload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
			Op:           ReplicatedOpStageIntentBatch,
			NowTS:        rs.clock.Now(),
			Txn:          &txnCopy,
			Intents:      norm,
			StageAnchor:  stageAnchor,
			ExpectedTerm: validatedTerm,
		})
		if err != nil {
			guard.Release()
			return hlc.Timestamp{}, err
		}

		if ctx != nil && ctx.Err() != nil {
			guard.Release()
			return hlc.Timestamp{}, ctx.Err()
		}
		res, perr := host.ProposeWithRangeCheck(ctx, rangeEpoch, norm[0].Key, rs.nextIdemKey("stage", txnRec.ID), payload, nil)
		if perr != nil {
			if isDefinitePreSubmitProposeErr(perr) {
				guard.Release()
			} else {
				rs.releaseLatchAfterAmbiguousPropose(host, partID, validatedTerm, guard)
			}
			return hlc.Timestamp{}, perr
		}
		outcome, derr := decodeReplicatedOutcome(res.Response)
		if derr != nil {
			guard.Release()
			return hlc.Timestamp{}, derr
		}
		if outcome.ConflictIntent != nil {
			conflict := *outcome.ConflictIntent
			wound := ShouldWound(txnRec.Priority, txnRec.ID, conflict.Priority, conflict.TxnID)
			var wh *WaitHandle
			if !wound {
				wh = rs.store.waitQueue.RegisterWait(conflict.TxnID)
			}
			guard.Release()
			holderRec, herr := rs.resolveConflictReplicated(ctx, rpc, txnRec, conflict, wound, wh)
			if herr != nil {
				return hlc.Timestamp{}, herr
			}
			if holderRec.State == TxnCommitted && readTS.Less(holderRec.CommitTS) {
				return hlc.Timestamp{}, newSerializationError("write-write conflict", ErrWriteTooOld)
			}
			continue
		}
		guard.Release()
		if outcome.Err != nil {
			decErr := DecodeTxnError(outcome.Err)
			if errors.Is(decErr, ErrLeaderTermChanged) {
				rs.MarkNotLeader(partID)
				continue
			}
			return hlc.Timestamp{}, decErr
		}
		return outcome.CommitTS, nil
	}
}

// ExecuteCommitSingleRange runs the 1-phase single-range fast path on the range
// primary through Raft while enforcing ReadTSCache under exclusive latches.
func (rs *ReplicatedTxnStore) ExecuteCommitSingleRange(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	rpc ShardRPC,
	txnRec *TxnRecord,
	writes []WriteIntent,
	localReadKeys [][]byte,
	localReadSpans []KeySpan,
	hasRemoteReads bool,
) (hlc.Timestamp, error) {
	if txnRec == nil || txnRec.ID.IsZero() || len(writes) == 0 {
		return hlc.Timestamp{}, fmt.Errorf("%w: single-range commit requires txn and >=1 write", ErrInvalidRecord)
	}
	readTS := txnRec.ReadTS
	if readTS.IsZero() {
		readTS = rs.clock.Now()
	} else {
		_, _ = rs.clock.Update(readTS)
	}
	commitTS := txnRec.CommitTS
	if commitTS.IsZero() || commitTS.Less(readTS) {
		commitTS = readTS
	} else {
		_, _ = rs.clock.Update(commitTS)
	}
	norm, err := normalizeStagingIntents(txnRec, writes, commitTS)
	if err != nil {
		return hlc.Timestamp{}, err
	}

	hasTrackedReads := txnRec.Isolation == IsolationSerializable || len(localReadKeys) > 0 || len(localReadSpans) > 0 || hasRemoteReads
	useSpanLatch := hasTrackedReads && len(localReadSpans) > 0
	var (
		latchKeys            [][]byte
		unionStart, unionEnd []byte
	)
	if useSpanLatch {
		unionStart, unionEnd = computeEncodedIntentUnionSpan(norm, localReadKeys, localReadSpans)
	} else {
		latchKeys = make([][]byte, 0, len(norm)+len(localReadKeys))
		for i := range norm {
			latchKeys = append(latchKeys, EncodeIntentKey(norm[i].Key))
		}
		if hasTrackedReads {
			for _, rk := range localReadKeys {
				latchKeys = append(latchKeys, EncodeIntentKey(rk))
			}
		}
	}

	partID := hostPartitionID(host)
	var conflictRetry uint64
	for {
		if ctx != nil && ctx.Err() != nil {
			return hlc.Timestamp{}, ctx.Err()
		}
		_, bounds, hasBounds, _, _, err := rs.ensureLeaderReadyForWrite(ctx, host)
		if err != nil {
			return hlc.Timestamp{}, err
		}
		// Fast-path idempotency check BEFORE bounds validation so a lost-reply
		// retry for an already-committed 1PC transaction still returns its exact
		// durable CommitTS even after a split moved those keys off this range.
		if partID != "" {
			var (
				prevTS    hlc.Timestamp
				prevFound bool
			)
			rerr := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(_ *treedb.DB) error {
				var lerr error
				prevTS, prevFound, lerr = rs.lookupCommitted1PC(partID, txnRec.ID)
				return lerr
			})
			if rerr != nil {
				return hlc.Timestamp{}, rerr
			}
			if prevFound {
				return prevTS, nil
			}
		}
		if hasBounds {
			for i := range norm {
				if !bounds.ContainsKey(norm[i].Key) {
					return hlc.Timestamp{}, ErrOutOfRangeBounds
				}
			}
			for _, rk := range localReadKeys {
				if !bounds.ContainsKey(rk) {
					return hlc.Timestamp{}, ErrOutOfRangeBounds
				}
			}
			for _, sp := range localReadSpans {
				if !checkSpanWithinBounds(bounds, sp.Start, sp.End) {
					return hlc.Timestamp{}, ErrOutOfRangeBounds
				}
			}
		}

		var guard LatchGuard
		if useSpanLatch {
			guard, err = rs.store.latches.AcquireSpan(ctx, unionStart, unionEnd, true)
		} else {
			guard, err = rs.store.latches.AcquirePoints(ctx, latchKeys, true)
		}
		if err != nil {
			return hlc.Timestamp{}, err
		}

		// Re-verify live Raft term & ReadTSCache priming AFTER acquiring write
		// latches so any leadership transition during latch wait is caught, and
		// fence the Raft proposal with ExpectedTerm=validatedTerm.
		cache, curBounds, curHasBounds, rangeEpoch, validatedTerm, err := rs.ensureLeaderReadyForWrite(ctx, host)
		if err != nil {
			guard.Release()
			return hlc.Timestamp{}, err
		}
		// Re-check committed 1PC outcome under the latch BEFORE curHasBounds.
		if partID != "" {
			var (
				prevTS    hlc.Timestamp
				prevFound bool
			)
			rerr := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(_ *treedb.DB) error {
				var lerr error
				prevTS, prevFound, lerr = rs.lookupCommitted1PC(partID, txnRec.ID)
				return lerr
			})
			if rerr != nil {
				guard.Release()
				return hlc.Timestamp{}, rerr
			}
			if prevFound {
				guard.Release()
				return prevTS, nil
			}
		}
		if curHasBounds {
			for i := range norm {
				if !curBounds.ContainsKey(norm[i].Key) {
					guard.Release()
					return hlc.Timestamp{}, ErrOutOfRangeBounds
				}
			}
			for _, rk := range localReadKeys {
				if !curBounds.ContainsKey(rk) {
					guard.Release()
					return hlc.Timestamp{}, ErrOutOfRangeBounds
				}
			}
			for _, sp := range localReadSpans {
				if !checkSpanWithinBounds(curBounds, sp.Start, sp.End) {
					guard.Release()
					return hlc.Timestamp{}, ErrOutOfRangeBounds
				}
			}
		}

		effCommitTS := commitTS
		for i := range norm {
			if rt := cache.MaxReadExcluding(norm[i].Key, txnRec.ID); !rt.IsZero() && !rt.Less(effCommitTS) {
				cand := nextMVCCSafeTimestamp(rt)
				if effCommitTS.Less(cand) {
					effCommitTS = cand
				}
			}
		}
		refreshedTS := readTS
		if !txnRec.LastHeartbeat.IsZero() && refreshedTS.Less(txnRec.LastHeartbeat) {
			refreshedTS = txnRec.LastHeartbeat
		}
		if hasTrackedReads && refreshedTS.Less(effCommitTS) && hasRemoteReads {
			guard.Release()
			return hlc.Timestamp{}, &CommitTSBumpedError{MinCommitTS: effCommitTS}
		}

		txnCopy := txnRec.Clone()
		txnCopy.ReadTS = readTS
		txnCopy.CommitTS = effCommitTS
		payload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
			Op:            ReplicatedOpCommitSingleRange,
			NowTS:         rs.clock.Now(),
			Txn:           &txnCopy,
			Intents:       norm,
			ReadKeys:      localReadKeys,
			ReadSpans:     localReadSpans,
			HasRemoteRead: hasRemoteReads,
			ExpectedTerm:  validatedTerm,
		})
		if err != nil {
			guard.Release()
			return hlc.Timestamp{}, err
		}

		if ctx != nil && ctx.Err() != nil {
			guard.Release()
			return hlc.Timestamp{}, ctx.Err()
		}
		// Include input commitTS and validatedTerm in the proposal idempotency
		// key so identical lost-reply HTTP retries deduplicate cleanly while
		// CommitTSBumpedError retries (higher req.CommitTS) and post-term-change
		// retries (higher validatedTerm) execute freshly instead of replaying a
		// cached bump/term-change error.
		idemKey := fmt.Sprintf("txn:commit1p:%s:e%d:ts%d.%d:t%d:c%d",
			txnRec.ID.String(), txnRec.Epoch, commitTS.WallTime, commitTS.Logical, validatedTerm, conflictRetry)
		res, perr := host.ProposeWithRangeCheck(ctx, rangeEpoch, norm[0].Key, idemKey, payload, nil)
		if perr != nil {
			if isDefinitePreSubmitProposeErr(perr) {
				guard.Release()
			} else {
				rs.releaseLatchAfterAmbiguousPropose(host, partID, validatedTerm, guard)
			}
			return hlc.Timestamp{}, perr
		}
		outcome, derr := decodeReplicatedOutcome(res.Response)
		if derr != nil {
			guard.Release()
			return hlc.Timestamp{}, derr
		}
		if outcome.ConflictIntent != nil {
			conflict := *outcome.ConflictIntent
			wound := ShouldWound(txnRec.Priority, txnRec.ID, conflict.Priority, conflict.TxnID)
			var wh *WaitHandle
			if !wound {
				wh = rs.store.waitQueue.RegisterWait(conflict.TxnID)
			}
			guard.Release()
			holderRec, herr := rs.resolveConflictReplicated(ctx, rpc, txnRec, conflict, wound, wh)
			if herr != nil {
				return hlc.Timestamp{}, herr
			}
			if holderRec.State == TxnCommitted && readTS.Less(holderRec.CommitTS) {
				return hlc.Timestamp{}, newSerializationError("write-write conflict", ErrWriteTooOld)
			}
			conflictRetry++
			continue
		}
		if outcome.Err == nil && hasTrackedReads && refreshedTS.Less(outcome.CommitTS) {
			for _, rk := range localReadKeys {
				cache.RecordPoint(rk, outcome.CommitTS, txnRec.ID)
			}
			for _, sp := range localReadSpans {
				cache.RecordSpan(sp.Start, sp.End, outcome.CommitTS, txnRec.ID)
			}
		}
		guard.Release()
		if outcome.Err != nil {
			decErr := DecodeTxnError(outcome.Err)
			if errors.Is(decErr, ErrLeaderTermChanged) {
				rs.MarkNotLeader(partID)
				continue
			}
			return hlc.Timestamp{}, decErr
		}
		return outcome.CommitTS, nil
	}
}

// ExecuteResolveIntentBatch proposes a deterministic ResolveIntentBatch through
// the owning range's Raft log.
func (rs *ReplicatedTxnStore) ExecuteResolveIntentBatch(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	txnID TxnID,
	state TxnState,
	commitTS hlc.Timestamp,
	keys [][]byte,
) error {
	if txnID.IsZero() || !state.IsTerminal() {
		return fmt.Errorf("%w: non-zero txnID and terminal state required", ErrInvalidRecord)
	}
	if len(keys) == 0 {
		return nil
	}
	_, bounds, hasBounds, rangeEpoch, _, err := rs.ensureLeaderReadyForWrite(ctx, host)
	if err != nil {
		return err
	}
	if hasBounds {
		for _, k := range keys {
			if !bounds.ContainsKey(k) {
				return ErrOutOfRangeBounds
			}
		}
	}
	if !commitTS.IsZero() {
		_, _ = rs.clock.Update(commitTS)
	}
	payload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:       ReplicatedOpResolveIntentBatch,
		NowTS:    rs.clock.Now(),
		TxnID:    txnID,
		State:    state,
		CommitTS: commitTS,
		Keys:     cloneKeys(keys),
	})
	if err != nil {
		return err
	}
	res, err := host.ProposeWithRangeCheck(ctx, rangeEpoch, keys[0], rs.nextIdemKey("resolve", txnID), payload, nil)
	if err != nil {
		return err
	}
	outcome, err := decodeReplicatedOutcome(res.Response)
	if err != nil {
		return err
	}
	return DecodeTxnError(outcome.Err)
}

// ExecuteProbeOrPreventIntent proposes a deterministic ProbeOrPreventIntent
// through the owning range's Raft log.
func (rs *ReplicatedTxnStore) ExecuteProbeOrPreventIntent(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	txnID TxnID,
	key []byte,
	commitTS hlc.Timestamp,
) (ProbeIntentStatus, error) {
	if txnID.IsZero() || len(key) == 0 {
		return 0, fmt.Errorf("%w: probe requires txnID and key", ErrInvalidRecord)
	}
	_, bounds, hasBounds, rangeEpoch, _, err := rs.ensureLeaderReadyForWrite(ctx, host)
	if err != nil {
		return 0, err
	}
	if hasBounds && !bounds.ContainsKey(key) {
		return 0, ErrOutOfRangeBounds
	}
	if !commitTS.IsZero() {
		_, _ = rs.clock.Update(commitTS)
	}
	payload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:       ReplicatedOpProbeOrPreventIntent,
		NowTS:    rs.clock.Now(),
		TxnID:    txnID,
		Key:      bytes.Clone(key),
		CommitTS: commitTS,
	})
	if err != nil {
		return 0, err
	}
	res, err := host.ProposeWithRangeCheck(ctx, rangeEpoch, key, rs.nextIdemKey("probe", txnID), payload, nil)
	if err != nil {
		return 0, err
	}
	outcome, err := decodeReplicatedOutcome(res.Response)
	if err != nil {
		return 0, err
	}
	if outcome.Err != nil {
		return 0, DecodeTxnError(outcome.Err)
	}
	return outcome.ProbeStatus, nil
}

// ExecuteFinalizeStagingRecord proposes a deterministic FinalizeStagingRecord
// through the owning range's Raft log.
func (rs *ReplicatedTxnStore) ExecuteFinalizeStagingRecord(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	anchorKey []byte,
	txnID TxnID,
	state TxnState,
	commitTS hlc.Timestamp,
	expectedEpoch uint32,
) (TxnRecord, error) {
	if txnID.IsZero() || len(anchorKey) == 0 || !state.IsTerminal() {
		return TxnRecord{}, fmt.Errorf("%w: finalize requires anchor, txnID, terminal state", ErrInvalidRecord)
	}
	_, bounds, hasBounds, rangeEpoch, _, err := rs.ensureLeaderReadyForWrite(ctx, host)
	if err != nil {
		return TxnRecord{}, err
	}
	if hasBounds && !bounds.ContainsKey(anchorKey) {
		return TxnRecord{}, ErrOutOfRangeBounds
	}
	if !commitTS.IsZero() {
		_, _ = rs.clock.Update(commitTS)
	}
	payload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:            ReplicatedOpFinalizeStagingRecord,
		NowTS:         rs.clock.Now(),
		AnchorKey:     bytes.Clone(anchorKey),
		TxnID:         txnID,
		State:         state,
		CommitTS:      commitTS,
		ExpectedEpoch: expectedEpoch,
	})
	if err != nil {
		return TxnRecord{}, err
	}
	res, err := host.ProposeWithRangeCheck(ctx, rangeEpoch, anchorKey, rs.nextIdemKey("finalize", txnID), payload, nil)
	if err != nil {
		return TxnRecord{}, err
	}
	outcome, err := decodeReplicatedOutcome(res.Response)
	if err != nil {
		return TxnRecord{}, err
	}
	if outcome.Err != nil {
		return TxnRecord{}, DecodeTxnError(outcome.Err)
	}
	if outcome.Record == nil {
		return TxnRecord{}, nil
	}
	return outcome.Record.Clone(), nil
}

// ExecutePushTxnRecord proposes a deterministic PushTxnRecord through the
// owning range's Raft log.
func (rs *ReplicatedTxnStore) ExecutePushTxnRecord(
	ctx context.Context,
	host *virtuallog.PartitionHost,
	pusher *TxnRecord,
	anchorKey []byte,
	txnID TxnID,
	now hlc.Timestamp,
	ttl time.Duration,
) (TxnRecord, error) {
	if txnID.IsZero() {
		return TxnRecord{}, fmt.Errorf("%w: zero target txnID", ErrInvalidRecord)
	}
	_, bounds, hasBounds, rangeEpoch, _, err := rs.ensureLeaderReadyForWrite(ctx, host)
	if err != nil {
		return TxnRecord{}, err
	}
	if hasBounds && !bounds.ContainsKey(anchorKey) {
		return TxnRecord{}, ErrOutOfRangeBounds
	}
	if now.IsZero() {
		now = rs.clock.Now()
	} else {
		_, _ = rs.clock.Update(now)
	}
	var pusherCopy *TxnRecord
	if pusher != nil {
		cp := pusher.Clone()
		pusherCopy = &cp
	}
	payload, err := EncodeReplicatedTxnCommand(ReplicatedTxnCommand{
		Op:           ReplicatedOpPushTxnRecord,
		NowTS:        now,
		Pusher:       pusherCopy,
		AnchorKey:    bytes.Clone(anchorKey),
		TxnID:        txnID,
		TTL:          ttl,
		FenceMissing: shouldFenceOnMissing(ctx),
	})
	if err != nil {
		return TxnRecord{}, err
	}
	res, err := host.ProposeWithRangeCheck(ctx, rangeEpoch, anchorKey, rs.nextIdemKey("push", txnID), payload, nil)
	if err != nil {
		return TxnRecord{}, err
	}
	outcome, err := decodeReplicatedOutcome(res.Response)
	if err != nil {
		return TxnRecord{}, err
	}
	if outcome.Err != nil {
		return TxnRecord{}, DecodeTxnError(outcome.Err)
	}
	if outcome.Record == nil {
		return TxnRecord{}, nil
	}
	return outcome.Record.Clone(), nil
}
