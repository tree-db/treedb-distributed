package txn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/hlc"
)

// PushTxnFunc routes PushTxnRecord calls for remote AnchorKeys across shards.
type PushTxnFunc func(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error)

type ctxKeyFenceMissing struct{}

func withFenceOnMissing(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxKeyFenceMissing{}, true)
}

func shouldFenceOnMissing(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(ctxKeyFenceMissing{}).(bool)
	return v
}

// DefaultStagingRecoveryGrace is the brief grace window readers/writers wait
// on IntentWaitQueue when encountering a freshly staged TxnStaging intent
// before launching synchronous RecoverStagingTxn. Waiting avoids thundering-herd
// ProbeOrPreventIntent / FinalizeStagingRecord contention against the
// coordinator's asyncResolveWorker while recovering crashed coordinators well
// below DefaultTxnHeartbeatTTL.
const DefaultStagingRecoveryGrace = 25 * time.Millisecond

type IntentStoreConfig struct {
	DB                   *treedb.DB
	MVCC                 *mvcc.Store // single shared mvcc.Store per *treedb.DB
	Latches              *LatchManager
	WaitQueue            *IntentWaitQueue
	Clock                *hlc.Clock
	World                *dst.World
	HeartbeatTTL         time.Duration
	StagingRecoveryGrace time.Duration // 0 => DefaultStagingRecoveryGrace; <0 => disable grace wait
	Durable              bool
	PushTxnFunc          PushTxnFunc
	OwnsAnchorFunc       func(anchorKey []byte) bool
}

// StagingRecoveryStats summarizes STAGING conflict grace-wait hits, coalesced
// singleflight waits, and synchronous RecoverStagingTxn invocations.
type StagingRecoveryStats struct {
	GraceResolved    uint64
	GraceTimeouts    uint64
	SingleflightHits uint64
	RecoveriesRun    uint64
}

type stagingRecoveryCall struct {
	done         dst.Chan[struct{}]
	rec          TxnRecord
	err          error
	leaderCtxErr error
	panicked     bool
}

// IntentStore pairs a shared *treedb.DB and single *mvcc.Store with striped
// latches, IntentWaitQueue, Wound-Wait resolution, and Heartbeat TTL recovery.
type IntentStore struct {
	db                   *treedb.DB
	mvcc                 *mvcc.Store
	latches              *LatchManager
	waitQueue            *IntentWaitQueue
	clock                *hlc.Clock
	world                *dst.World
	heartbeatTTL         time.Duration
	stagingRecoveryGrace time.Duration
	durable              bool
	orderedWALRelaxed    bool // true iff backing DB resolved to ProfileCommandWALRelaxed
	pushTxnFn            PushTxnFunc
	ownsAnchorFn         func([]byte) bool

	anchorMu     dst.Mutex
	localAnchors map[TxnID][]byte
	coalescer    *commitCoalescer

	recoverMu  dst.Mutex
	recovering map[TxnID]*stagingRecoveryCall

	stagingGraceResolved    atomic.Uint64
	stagingGraceTimeouts    atomic.Uint64
	stagingSingleflightHits atomic.Uint64
	stagingRecoveriesRun    atomic.Uint64
}

func NewIntentStore(cfg IntentStoreConfig) (*IntentStore, error) {
	if cfg.DB == nil {
		return nil, fmt.Errorf("%w: nil DB", ErrInvalidConfig)
	}
	w := dst.Or(cfg.World)
	mvccStore, latches, wq, clk := cfg.MVCC, cfg.Latches, cfg.WaitQueue, cfg.Clock
	if mvccStore == nil {
		mvccStore = mvcc.New(cfg.DB)
	}
	if latches == nil {
		latches = NewLatchManager(w)
	}
	if wq == nil {
		wq = NewIntentWaitQueue(w)
	}
	if clk == nil {
		var err error
		if clk, err = hlc.NewClock(hlc.Config{Source: hlc.NewDSTClockSource(w, hlc.DefaultMaxOffset)}); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	ttl := cfg.HeartbeatTTL
	if ttl <= 0 {
		ttl = DefaultTxnHeartbeatTTL
	}
	grace := cfg.StagingRecoveryGrace
	if grace == 0 {
		grace = DefaultStagingRecoveryGrace
	} else if grace < 0 {
		grace = 0
	}
	if grace > ttl {
		grace = ttl
	}
	orderedWALRelaxed := false
	if stats := cfg.DB.Stats(); stats != nil {
		orderedWALRelaxed = stats["treedb.profile.resolved"] == string(treedb.ProfileCommandWALRelaxed)
	}
	return &IntentStore{
		db: cfg.DB, mvcc: mvccStore, latches: latches, waitQueue: wq,
		clock: clk, world: w, heartbeatTTL: ttl, stagingRecoveryGrace: grace,
		durable: cfg.Durable, orderedWALRelaxed: orderedWALRelaxed,
		pushTxnFn: cfg.PushTxnFunc, ownsAnchorFn: cfg.OwnsAnchorFunc,
		localAnchors: make(map[TxnID][]byte),
		coalescer:    newCommitCoalescer(cfg.DB, mvccStore, w),
		recovering:   make(map[TxnID]*stagingRecoveryCall),
	}, nil
}

func (s *IntentStore) Latches() *LatchManager             { return s.latches }
func (s *IntentStore) WaitQueue() *IntentWaitQueue        { return s.waitQueue }
func (s *IntentStore) MVCC() *mvcc.Store                  { return s.mvcc }
func (s *IntentStore) GroupCommitStats() GroupCommitStats { return s.coalescer.stats() }
func (s *IntentStore) StagingRecoveryStats() StagingRecoveryStats {
	return StagingRecoveryStats{
		GraceResolved:    s.stagingGraceResolved.Load(),
		GraceTimeouts:    s.stagingGraceTimeouts.Load(),
		SingleflightHits: s.stagingSingleflightHits.Load(),
		RecoveriesRun:    s.stagingRecoveriesRun.Load(),
	}
}

// WriteIntentBatch writes provisional intents (and local anchor TxnRecord),
// resolving conflicting intents via Wound-Wait / IntentWaitQueue without holding
// latches across waits or PushTxnRecord calls.
func (s *IntentStore) WriteIntentBatch(ctx context.Context, txn *TxnRecord, intents []WriteIntent) error {
	if txn == nil || txn.ID.IsZero() || len(intents) == 0 {
		return fmt.Errorf("%w: txn, non-zero ID, and >=1 intent required", ErrInvalidRecord)
	}
	if txn.State == TxnAborted {
		return ErrTxnAborted
	}
	if txn.State == TxnStaging || txn.State == TxnCommitted {
		return fmt.Errorf("%w: cannot write intents in state %s", ErrInvalidRecord, txn.State)
	}
	now := s.clock.Now()
	if txn.ReadTS.IsZero() {
		txn.ReadTS = now
	}
	if txn.LastHeartbeat.IsZero() {
		txn.LastHeartbeat = now
	}
	readMVCC, err := txn.ReadTS.ToMVCCUint64()
	if err != nil {
		return err
	}
	norm, err := normalizeIntents(txn, intents)
	if err != nil {
		return err
	}
	ownsAnchor := s.shouldManageAnchor(txn.AnchorKey, norm)
	latchKeys := buildLatchKeys(ownsAnchor, txn.AnchorKey, txn.ID, norm)

	for {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		guard, err := s.latches.AcquirePoints(ctx, latchKeys, true)
		if err != nil {
			return err
		}
		existingOwn, conflict, err := s.checkWritePreconditionsLocked(txn, ownsAnchor, norm)
		if err != nil {
			guard.Release()
			return err
		}
		if conflict != nil {
			wound := ShouldWound(txn.Priority, txn.ID, conflict.Priority, conflict.TxnID)
			var wh *WaitHandle
			if !wound {
				wh = s.waitQueue.RegisterWait(conflict.TxnID)
			}
			guard.Release()
			holderRec, herr := s.resolveConflictUnlocked(ctx, txn, *conflict, wound, wh)
			if herr != nil {
				return herr
			}
			if holderRec.State == TxnCommitted && !holderRec.CommitTS.Less(txn.ReadTS) {
				return ErrWriteTooOld
			}
			continue
		}
		if err := s.checkMVCCWriteConflict(norm, readMVCC); err != nil {
			guard.Release()
			return err
		}
		err = s.persistIntentBatchLocked(txn, ownsAnchor, existingOwn, norm)
		if err == nil && ownsAnchor {
			s.rememberAnchor(txn.ID, txn.AnchorKey)
		}
		guard.Release()
		return err
	}
}

// ReadKey reads key at txn.ReadTS with read-your-own-writes, SI bypass for
// future intents, and Wound-Wait / IntentWaitQueue conflict resolution.
func (s *IntentStore) ReadKey(ctx context.Context, txn *TxnRecord, key []byte) ([]byte, bool, error) {
	if len(key) == 0 {
		return nil, false, fmt.Errorf("%w: empty key", ErrInvalidRecord)
	}
	if txn != nil && txn.State == TxnAborted {
		return nil, false, ErrTxnAborted
	}
	eff := TxnRecord{Isolation: IsolationSerializable}
	if txn != nil {
		eff = *txn
	}
	if eff.ReadTS.IsZero() {
		eff.ReadTS = s.clock.Now()
		if txn != nil {
			txn.ReadTS = eff.ReadTS
		}
	}
	readMVCC, err := eff.ReadTS.ToMVCCUint64()
	if err != nil {
		return nil, false, err
	}
	intentKey := EncodeIntentKey(key)
	for {
		if ctx != nil && ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		guard, err := s.latches.AcquirePoint(ctx, intentKey, false)
		if err != nil {
			return nil, false, err
		}
		intent, found, rerr := s.getIntentRawEncoded(intentKey)
		if rerr != nil {
			guard.Release()
			return nil, false, rerr
		}
		if found {
			if !eff.ID.IsZero() && intent.TxnID == eff.ID {
				guard.Release()
				return bytes.Clone(intent.Value), intent.Op != IntentDelete, nil
			}
			if !(eff.Isolation == IsolationSnapshot && eff.ReadTS.Less(intent.ProvisionalTS)) {
				wound := !eff.ID.IsZero() && ShouldWound(eff.Priority, eff.ID, intent.Priority, intent.TxnID)
				var wh *WaitHandle
				if !wound {
					wh = s.waitQueue.RegisterWait(intent.TxnID)
				}
				guard.Release()
				effCopy := eff
				holderRec, herr := s.resolveConflictUnlocked(ctx, &effCopy, intent, wound, wh)
				if herr != nil {
					return nil, false, herr
				}
				if eff.Isolation == IsolationSerializable && holderRec.State == TxnCommitted && eff.ReadTS.Less(holderRec.CommitTS) {
					return nil, false, ErrReadRestart
				}
				continue
			}
		}
		res, gerr := s.mvcc.GetAt(key, readMVCC)
		guard.Release()
		return res.Value, gerr == nil && res.State == mvcc.Present, gerr
	}
}

// ResolveIntentBatch atomically commits intents into mvcc.Store (TxnCommitted)
// or strips them (TxnAborted), updates any local anchor TxnRecord, and notifies
// IntentWaitQueue waiters. On commit, TxnRecord(COMMITTED) is persisted BEFORE
// mvcc.CommitAt and intent deletion so crashes before the commit point abort
// cleanly and crashes after roll forward idempotently.
func (s *IntentStore) ResolveIntentBatch(ctx context.Context, txnID TxnID, state TxnState, commitTS hlc.Timestamp, keys [][]byte) error {
	if txnID.IsZero() || !state.IsTerminal() {
		return fmt.Errorf("%w: non-zero txnID and terminal state required", ErrInvalidRecord)
	}
	anchorKey := s.discoverLocalAnchor(txnID, keys)
	latchKeys := make([][]byte, 0, len(keys)+1)
	if len(anchorKey) > 0 {
		latchKeys = append(latchKeys, EncodeTxnRecordKey(anchorKey, txnID))
	}
	for _, k := range keys {
		latchKeys = append(latchKeys, EncodeIntentKey(k))
	}
	guard, err := s.latches.AcquirePoints(ctx, latchKeys, true)
	if err != nil {
		return err
	}

	var rec *TxnRecord
	wounded := false
	alreadyCommitted := false
	if len(anchorKey) > 0 {
		existing, found, rerr := s.getTxnRecordRaw(anchorKey, txnID)
		if rerr != nil {
			guard.Release()
			return rerr
		}
		if found {
			switch {
			case state == TxnCommitted && existing.State == TxnAborted:
				state, commitTS, wounded = TxnAborted, hlc.Timestamp{}, true
			case state == TxnCommitted && existing.State == TxnCommitted:
				alreadyCommitted = true
				if !existing.CommitTS.IsZero() {
					commitTS = existing.CommitTS
				}
			case state == TxnAborted && existing.State == TxnCommitted:
				guard.Release()
				return fmt.Errorf("%w: cannot abort committed txn", ErrInvalidRecord)
			}
			rec = &existing
		}
	}

	mutations, deleteKeys, maxProvTS, err := s.collectIntentsToResolve(txnID, state, keys)
	if err != nil {
		guard.Release()
		return err
	}

	if state == TxnCommitted && !alreadyCommitted {
		if commitTS.IsZero() {
			commitTS = s.clock.Now()
		}
		floorTS := maxProvTS
		if rec != nil && floorTS.Less(rec.ReadTS) {
			floorTS = rec.ReadTS
		}
		if !floorTS.IsZero() && !floorTS.Less(commitTS) {
			if updated, uerr := s.clock.Update(floorTS); uerr == nil {
				commitTS = updated
			} else {
				commitTS = nextMVCCSafeTimestamp(floorTS)
			}
		}
	}

	// Fast path: when durable, check if this shard's IntentStore is configured
	// with durable sync; we coalesce raw KV ops + MVCC mutations into a single
	// atomic batch inside commitCoalescer so ResolveIntentBatch pays at most 1
	// fsync instead of 2–3 sequential fsyncs!
	if state == TxnCommitted {
		commitMVCC, cerr := commitTS.ToMVCCUint64()
		if cerr != nil {
			guard.Release()
			return cerr
		}
		var preOps []intentKVOp
		if rec != nil && !alreadyCommitted {
			rec.State = TxnCommitted
			rec.CommitTS = commitTS
			rawRec, merr := rec.MarshalBinary()
			if merr != nil {
				guard.Release()
				return merr
			}
			preOps = append(preOps, intentKVOp{key: EncodeTxnRecordKey(rec.AnchorKey, rec.ID), val: rawRec})
		}
		pendingMuts, perr := s.filterUncommittedMVCC(commitMVCC, mutations)
		if perr != nil {
			guard.Release()
			return perr
		}
		var postOps []intentKVOp
		if len(deleteKeys) > 0 {
			postOps = make([]intentKVOp, len(deleteKeys))
			for i, dk := range deleteKeys {
				postOps[i] = intentKVOp{key: dk, del: true}
			}
		}
		if err := s.commitResolveAtomically(preOps, commitMVCC, pendingMuts, postOps); err != nil {
			guard.Release()
			return err
		}
	} else {
		if err := s.persistAbortLocked(rec, deleteKeys); err != nil {
			guard.Release()
			return err
		}
	}

	if len(anchorKey) > 0 {
		s.forgetAnchor(txnID)
	}
	guard.Release()

	s.waitQueue.NotifyResolved(txnID, TxnResolution{TxnID: txnID, State: state, CommitTS: commitTS})
	if wounded {
		return fmt.Errorf("%w: %w", ErrTxnWounded, ErrTxnAborted)
	}
	return nil
}

// PushTxnRecord evaluates targetID's anchor TxnRecord for terminal state,
// Heartbeat TTL expiry, or Wound-Wait abort. TxnStaging records are never
// aborted or downgraded. Uses a shared read-latch fast path when no mutation
// is required so concurrent waiters never starve the owner.
func (s *IntentStore) PushTxnRecord(ctx context.Context, pusher *TxnRecord, targetAnchor []byte, targetID TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
	if targetID.IsZero() {
		return TxnRecord{}, fmt.Errorf("%w: zero target txnID", ErrInvalidRecord)
	}
	if ttl <= 0 {
		ttl = s.heartbeatTTL
	}
	if now.IsZero() {
		now = s.clock.Now()
	}
	recKey := EncodeTxnRecordKey(targetAnchor, targetID)
	fenceMissing := shouldFenceOnMissing(ctx)
	shouldAbort := func(rec TxnRecord) bool {
		if rec.State != TxnPending {
			return false
		}
		return now.WallTime-rec.LastHeartbeat.WallTime > int64(ttl) ||
			(pusher != nil && !pusher.ID.IsZero() && pusher.ID != rec.ID && ShouldWound(pusher.Priority, pusher.ID, rec.Priority, rec.ID))
	}

	rguard, err := s.latches.AcquirePoint(ctx, recKey, false)
	if err != nil {
		return TxnRecord{}, err
	}
	rec, found, err := s.getTxnRecordRaw(targetAnchor, targetID)
	rguard.Release()
	if err != nil {
		return TxnRecord{}, err
	}
	if !found && !fenceMissing {
		return TxnRecord{}, ErrTxnNotFound
	}
	if found && (rec.State != TxnPending || !shouldAbort(rec)) {
		return rec, nil
	}

	wguard, err := s.latches.AcquirePoint(ctx, recKey, true)
	if err != nil {
		return TxnRecord{}, err
	}
	rec, found, err = s.getTxnRecordRaw(targetAnchor, targetID)
	if err != nil {
		wguard.Release()
		return TxnRecord{}, err
	}
	if !found {
		if !fenceMissing {
			wguard.Release()
			return TxnRecord{}, ErrTxnNotFound
		}
		rec = TxnRecord{
			ID:            targetID,
			AnchorKey:     bytes.Clone(targetAnchor),
			State:         TxnAborted,
			LastHeartbeat: now,
		}
	} else {
		if rec.State != TxnPending || !shouldAbort(rec) {
			wguard.Release()
			return rec, nil
		}
		rec.State = TxnAborted
	}

	raw, merr := rec.MarshalBinary()
	if merr == nil {
		merr = s.setRaw(recKey, raw)
	}
	wguard.Release()
	if merr != nil {
		return TxnRecord{}, merr
	}
	s.waitQueue.NotifyResolved(targetID, TxnResolution{TxnID: targetID, State: TxnAborted})
	return rec, nil
}

// HeartbeatTxn refreshes LastHeartbeat on a live PENDING/STAGING TxnRecord.
func (s *IntentStore) HeartbeatTxn(ctx context.Context, anchorKey []byte, txnID TxnID, now hlc.Timestamp) (TxnRecord, error) {
	if txnID.IsZero() {
		return TxnRecord{}, fmt.Errorf("%w: zero txnID", ErrInvalidRecord)
	}
	if now.IsZero() {
		now = s.clock.Now()
	}
	recKey := EncodeTxnRecordKey(anchorKey, txnID)
	guard, err := s.latches.AcquirePoint(ctx, recKey, true)
	if err != nil {
		return TxnRecord{}, err
	}
	defer guard.Release()
	rec, found, err := s.getTxnRecordRaw(anchorKey, txnID)
	if err != nil || !found {
		return TxnRecord{}, orNotFound(err)
	}
	if rec.State == TxnAborted {
		return rec, ErrTxnAborted
	}
	if rec.State == TxnCommitted || !rec.LastHeartbeat.Less(now) {
		return rec, nil
	}
	rec.LastHeartbeat = now
	raw, merr := rec.MarshalBinary()
	if merr != nil {
		return TxnRecord{}, merr
	}
	return rec, s.setRaw(recKey, raw)
}

// ListIntentsInRange returns all provisional WriteIntents with UserKey in [start, end).
func (s *IntentStore) ListIntentsInRange(start, end []byte) ([]WriteIntent, error) {
	iterStart, iterEnd := []byte(IntentKeyPrefix), prefixUpperBound([]byte(IntentKeyPrefix))
	if len(start) > 0 {
		iterStart = EncodeIntentKey(start)
	}
	if len(end) > 0 {
		iterEnd = EncodeIntentKey(end)
	}
	it, err := s.db.Iterator(iterStart, iterEnd)
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []WriteIntent
	for ; it.Valid(); it.Next() {
		in, derr := DecodeWriteIntent(it.Value())
		if derr != nil {
			return nil, derr
		}
		out = append(out, in)
	}
	return out, it.Error()
}

func (s *IntentStore) resolveConflictUnlocked(ctx context.Context, pusher *TxnRecord, conflict WriteIntent, wound bool, wh *WaitHandle) (TxnRecord, error) {
	if wh != nil && wh.hasRes && wh.res.State.IsTerminal() {
		res := wh.res
		return TxnRecord{ID: res.TxnID, State: res.State, CommitTS: res.CommitTS},
			s.resolveSingleIntent(ctx, conflict.TxnID, res.State, res.CommitTS, conflict.Key)
	}
	now := s.clock.Now()
	holderRec, err := s.pushTxn(ctx, pusher, conflict.AnchorKey, conflict.TxnID, now, s.heartbeatTTL)
	if errors.Is(err, ErrTxnNotFound) {
		if now.WallTime-conflict.ProvisionalTS.WallTime > int64(s.heartbeatTTL) || wound {
			// Fence the missing anchor with an ABORTED tombstone before stripping
			// the participant intent so the holder can never later create & commit it.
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
	if holderRec.State.IsTerminal() {
		wh.Close()
		return holderRec, s.resolveSingleIntent(ctx, conflict.TxnID, holderRec.State, holderRec.CommitTS, conflict.Key)
	}
	if wh == nil {
		wh = s.waitQueue.RegisterWait(conflict.TxnID)
	}
	rem := max(s.heartbeatTTL-time.Duration(now.WallTime-holderRec.LastHeartbeat.WallTime), 10*time.Millisecond)
	waitCtx, cancel := dst.WithTimeout(s.world, ctx, rem+time.Millisecond)
	res, werr := wh.Wait(waitCtx)
	cancel()
	if werr != nil {
		if ctx != nil && ctx.Err() != nil {
			return TxnRecord{}, ctx.Err()
		}
		return holderRec, nil
	}
	if res.State.IsTerminal() {
		return TxnRecord{ID: res.TxnID, State: res.State, CommitTS: res.CommitTS}, nil
	}
	return holderRec, nil
}

func (s *IntentStore) resolveSingleIntent(ctx context.Context, txnID TxnID, state TxnState, commitTS hlc.Timestamp, key []byte) error {
	intentKey := EncodeIntentKey(key)
	rguard, err := s.latches.AcquirePoint(ctx, intentKey, false)
	if err != nil {
		return err
	}
	existing, found, err := s.getIntentRaw(key)
	rguard.Release()
	if err != nil || !found || existing.TxnID != txnID {
		return err
	}
	guard, err := s.latches.AcquirePoint(ctx, intentKey, true)
	if err != nil {
		return err
	}
	existing, found, err = s.getIntentRaw(key)
	if err != nil || !found || existing.TxnID != txnID {
		guard.Release()
		return err
	}
	if state == TxnCommitted {
		commitMVCC, cerr := commitTS.ToMVCCUint64()
		if cerr != nil {
			guard.Release()
			return cerr
		}
		pendingMuts, perr := s.filterUncommittedMVCC(commitMVCC, []mvcc.Mutation{{
			Key: existing.Key, Value: existing.Value, Delete: existing.Op == IntentDelete,
		}})
		if perr != nil {
			guard.Release()
			return perr
		}
		derr := s.commitResolveAtomically(nil, commitMVCC, pendingMuts, []intentKVOp{{key: intentKey, del: true}})
		guard.Release()
		if derr == nil {
			s.waitQueue.NotifyResolved(txnID, TxnResolution{TxnID: txnID, State: state, CommitTS: commitTS})
		}
		return derr
	}
	// Caller already observed authoritative TxnAborted on the anchor record.
	// On ProfileCommandWALRelaxed (ordered Command WAL), stripping the stale
	// intent is idempotent and crash-safe without an extra fsync; on other
	// profiles preserve the explicit durable delete path.
	var derr error
	if s.durable && s.orderedWALRelaxed {
		derr = s.writeRawRelaxed([]intentKVOp{{key: intentKey, del: true}})
	} else {
		derr = s.deleteRaw(intentKey)
	}
	guard.Release()
	if derr == nil {
		s.waitQueue.NotifyResolved(txnID, TxnResolution{TxnID: txnID, State: state, CommitTS: commitTS})
	}
	return derr
}

func (s *IntentStore) filterUncommittedMVCC(commitMVCC uint64, mutations []mvcc.Mutation) ([]mvcc.Mutation, error) {
	if len(mutations) == 0 {
		return nil, nil
	}
	pending := mutations[:0]
	copied := false
	for i := range mutations {
		cur, err := s.mvcc.GetAt(mutations[i].Key, commitMVCC)
		if err != nil {
			return nil, err
		}
		if cur.State != mvcc.Absent && cur.Timestamp == commitMVCC {
			if !copied {
				pending = append([]mvcc.Mutation(nil), mutations[:i]...)
				copied = true
			}
			continue
		}
		if copied {
			pending = append(pending, mutations[i])
		}
	}
	if !copied {
		pending = mutations
	}
	return pending, nil
}

// commitResolveAtomically executes a commit resolution's TxnRecord(COMMITTED),
// MVCC mutations, and intent deletions.
//
// Crash-safety & durability contract:
//  1. When preOps is non-empty (first-time COMMITTED transition of an anchor
//     TxnRecord), the anchor record is ALWAYS persisted durably FIRST via
//     s.coalescer.writeRawDurable(preOps) BEFORE any MVCC mutation or intent
//     deletion is attempted — guaranteeing that an unsynced COMMITTED decision
//     is never exposed to PushTxnRecord, FinalizeStagingTxnRecord, or retries,
//     and that MVCC validation errors never publish a spurious COMMITTED record
//     (mutations are pre-validated before persisting preOps).
//  2. Once the anchor COMMITTED decision is durable (either persisted in step 1
//     or already durably finalized via FinalizeStagingRecord), on a backing DB
//     whose resolved profile is ProfileCommandWALRelaxed (ordered Command WAL),
//     subsequent MVCC mutations and intent deletions append sequentially to the
//     same WAL without redundant fdatasync calls:
//     - Crash before MVCC hits disk: durable intent + COMMITTED anchor remain
//     and roll forward idempotently on restart.
//     - Crash after MVCC hits disk, before intent delete: idempotent retry
//     skips MVCC and deletes the intent.
//     - Because both writes append sequentially to the same Command WAL
//     (L_mvcc < L_del), intent deletion can never survive a crash without
//     the preceding MVCC write.
//  3. On other profiles (e.g., ProfileNoWALFast without an ordered Command WAL,
//     or ProfileCommandWALDurable), explicit durable writes are preserved.
func (s *IntentStore) commitResolveAtomically(preOps []intentKVOp, commitMVCC uint64, muts []mvcc.Mutation, postOps []intentKVOp) error {
	if len(preOps) == 0 && len(muts) == 0 && len(postOps) == 0 {
		return nil
	}
	if len(muts) > 0 {
		if err := validateMVCCMutations(commitMVCC, muts); err != nil {
			return err
		}
	}
	if !s.durable {
		if len(preOps) > 0 {
			if err := s.writeRawOps(preOps); err != nil {
				return err
			}
		}
		if len(muts) > 0 {
			if err := s.mvcc.CommitAt(commitMVCC, muts, mvcc.CommitRelaxed); err != nil {
				return err
			}
		}
		if len(postOps) > 0 {
			return s.writeRawOps(postOps)
		}
		return nil
	}
	// Step 1: Durably persist the authoritative COMMITTED anchor TxnRecord FIRST
	// whenever preOps is non-empty. Never publish an unsynced COMMITTED record.
	if len(preOps) > 0 {
		if err := s.coalescer.writeRawDurable(preOps); err != nil {
			return err
		}
	}
	// Step 2: On ProfileCommandWALRelaxed (ordered Command WAL), the durable
	// anchor COMMITTED decision + durable staged intents already guarantee
	// crash recovery; append MVCC mutations followed by intent deletions
	// sequentially without redundant fdatasync calls.
	if s.orderedWALRelaxed {
		if len(muts) > 0 {
			if err := s.mvcc.CommitAt(commitMVCC, muts, mvcc.CommitRelaxed); err != nil {
				return err
			}
		}
		if len(postOps) > 0 {
			return s.writeRawRelaxed(postOps)
		}
		return nil
	}
	// Non-ordered-WAL profiles: preserve explicit durable MVCC + intent deletion.
	if len(muts) > 0 {
		if err := s.coalescer.commitMVCCDurable(commitMVCC, muts); err != nil {
			return err
		}
	}
	if len(postOps) > 0 {
		return s.coalescer.writeRawDurable(postOps)
	}
	return nil
}

func validateMVCCMutations(commitMVCC uint64, muts []mvcc.Mutation) error {
	if commitMVCC == 0 {
		return mvcc.ErrZeroTimestamp
	}
	if len(muts) == 1 {
		if len(muts[0].Key) == 0 {
			return mvcc.ErrInvalidKey
		}
		return nil
	}
	seen := make(map[string]struct{}, len(muts))
	for i := range muts {
		if len(muts[i].Key) == 0 {
			return mvcc.ErrInvalidKey
		}
		k := string(muts[i].Key)
		if _, dup := seen[k]; dup {
			return mvcc.ErrDuplicateKey
		}
		seen[k] = struct{}{}
	}
	return nil
}

func (s *IntentStore) commitMVCCIdempotent(commitMVCC uint64, mutations []mvcc.Mutation) error {
	pending, err := s.filterUncommittedMVCC(commitMVCC, mutations)
	if err != nil || len(pending) == 0 {
		return err
	}
	return s.commitMVCCAt(commitMVCC, pending)
}

func (s *IntentStore) checkWritePreconditionsLocked(txn *TxnRecord, ownsAnchor bool, norm []WriteIntent) (*TxnRecord, *WriteIntent, error) {
	var existingOwn *TxnRecord
	if ownsAnchor {
		rec, found, err := s.getTxnRecordRaw(txn.AnchorKey, txn.ID)
		if err != nil {
			return nil, nil, err
		}
		if found {
			switch rec.State {
			case TxnAborted:
				return nil, nil, fmt.Errorf("%w: %w", ErrTxnWounded, ErrTxnAborted)
			case TxnStaging:
				return nil, nil, fmt.Errorf("%w: cannot write intents to staging txn", ErrInvalidRecord)
			case TxnCommitted:
				return nil, nil, fmt.Errorf("%w: txn already committed", ErrInvalidRecord)
			}
			existingOwn = &rec
		}
	}
	for i := range norm {
		ex, found, err := s.getIntentRaw(norm[i].Key)
		if err != nil {
			return nil, nil, err
		}
		if found && ex.TxnID != txn.ID {
			return existingOwn, &ex, nil
		}
	}
	return existingOwn, nil, nil
}

func (s *IntentStore) checkMVCCWriteConflict(norm []WriteIntent, readMVCC uint64) error {
	for i := range norm {
		latest, err := s.mvcc.GetAt(norm[i].Key, math.MaxUint64)
		if err != nil {
			return err
		}
		if latest.State != mvcc.Absent && latest.Timestamp >= readMVCC {
			return ErrWriteTooOld
		}
	}
	return nil
}

func (s *IntentStore) persistIntentBatchLocked(txn *TxnRecord, ownsAnchor bool, existingOwn *TxnRecord, norm []WriteIntent) error {
	ops := make([]intentKVOp, 0, len(norm)+1)
	if ownsAnchor {
		rec := txn.Clone()
		rec.State = TxnPending
		if cur := s.clock.Now(); rec.LastHeartbeat.Less(cur) {
			rec.LastHeartbeat = cur
		}
		if existingOwn != nil {
			rec.Participants = mergeParticipants(existingOwn.Participants, rec.Participants)
			if rec.LastHeartbeat.Less(existingOwn.LastHeartbeat) {
				rec.LastHeartbeat = existingOwn.LastHeartbeat
			}
		}
		for i := range norm {
			rec.Participants = mergeParticipants(rec.Participants, [][]byte{norm[i].Key})
		}
		raw, err := rec.MarshalBinary()
		if err != nil {
			return err
		}
		ops = append(ops, intentKVOp{key: EncodeTxnRecordKey(rec.AnchorKey, rec.ID), val: raw})
	}
	for i := range norm {
		raw, err := norm[i].MarshalBinary()
		if err != nil {
			return err
		}
		ops = append(ops, intentKVOp{key: EncodeIntentKey(norm[i].Key), val: raw})
	}
	return s.writeRawOps(ops)
}

func (s *IntentStore) collectIntentsToResolve(txnID TxnID, state TxnState, keys [][]byte) ([]mvcc.Mutation, [][]byte, hlc.Timestamp, error) {
	var mutations []mvcc.Mutation
	var deleteKeys [][]byte
	var maxProvTS hlc.Timestamp
	seen := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		if _, dup := seen[string(k)]; dup {
			continue
		}
		seen[string(k)] = struct{}{}
		in, found, err := s.getIntentRaw(k)
		if err != nil {
			return nil, nil, hlc.Timestamp{}, err
		}
		if !found || in.TxnID != txnID {
			continue
		}
		if maxProvTS.Less(in.ProvisionalTS) {
			maxProvTS = in.ProvisionalTS
		}
		deleteKeys = append(deleteKeys, EncodeIntentKey(k))
		if state == TxnCommitted {
			mutations = append(mutations, mvcc.Mutation{Key: in.Key, Value: in.Value, Delete: in.Op == IntentDelete})
		}
	}
	return mutations, deleteKeys, maxProvTS, nil
}

func (s *IntentStore) deleteIntentKeysLocked(deleteKeys [][]byte) error {
	if len(deleteKeys) == 0 {
		return nil
	}
	ops := make([]intentKVOp, len(deleteKeys))
	for i, dk := range deleteKeys {
		ops[i] = intentKVOp{key: dk, del: true}
	}
	return s.writeRawOps(ops)
}

func (s *IntentStore) persistAbortLocked(rec *TxnRecord, deleteKeys [][]byte) error {
	if len(deleteKeys) == 0 && rec == nil {
		return nil
	}
	ops := make([]intentKVOp, 0, len(deleteKeys)+1)
	if rec != nil {
		rec.State = TxnAborted
		raw, err := rec.MarshalBinary()
		if err != nil {
			return err
		}
		ops = append(ops, intentKVOp{key: EncodeTxnRecordKey(rec.AnchorKey, rec.ID), val: raw})
	}
	for _, dk := range deleteKeys {
		ops = append(ops, intentKVOp{key: dk, del: true})
	}
	// If rec == nil (anchor is already durably ABORTED elsewhere) and the backing
	// DB uses ProfileCommandWALRelaxed (ordered Command WAL), stripping stale
	// participant intents is idempotent and crash-safe without an extra fsync.
	if rec == nil && s.durable && s.orderedWALRelaxed {
		return s.writeRawRelaxed(ops)
	}
	return s.writeRawOps(ops)
}

func (s *IntentStore) pushTxn(ctx context.Context, pusher *TxnRecord, anchor []byte, id TxnID, now hlc.Timestamp, ttl time.Duration) (TxnRecord, error) {
	if s.pushTxnFn != nil {
		return s.pushTxnFn(ctx, pusher, anchor, id, now, ttl)
	}
	return s.PushTxnRecord(ctx, pusher, anchor, id, now, ttl)
}

func (s *IntentStore) shouldManageAnchor(anchorKey []byte, intents []WriteIntent) bool {
	if len(anchorKey) == 0 {
		return false
	}
	if s.pushTxnFn == nil {
		return true
	}
	if s.ownsAnchorFn != nil {
		return s.ownsAnchorFn(anchorKey)
	}
	for i := range intents {
		if bytes.Equal(intents[i].Key, anchorKey) {
			return true
		}
	}
	return false
}

func (s *IntentStore) discoverLocalAnchor(txnID TxnID, keys [][]byte) []byte {
	for _, k := range keys {
		if len(k) > 0 {
			if _, found, err := s.getTxnRecordRaw(k, txnID); err == nil && found {
				return k
			}
		}
	}
	s.anchorMu.Lock()
	cached := s.localAnchors[txnID]
	s.anchorMu.Unlock()
	if len(cached) > 0 {
		return cached
	}
	for _, k := range keys {
		if in, ok, err := s.getIntentRaw(k); err == nil && ok && in.TxnID == txnID && len(in.AnchorKey) > 0 {
			if s.pushTxnFn == nil || (s.ownsAnchorFn != nil && s.ownsAnchorFn(in.AnchorKey)) {
				if _, recFound, rerr := s.getTxnRecordRaw(in.AnchorKey, txnID); rerr == nil && recFound {
					return in.AnchorKey
				}
			}
		}
	}
	return nil
}

func (s *IntentStore) rememberAnchor(id TxnID, anchorKey []byte) {
	s.anchorMu.Lock()
	s.localAnchors[id] = bytes.Clone(anchorKey)
	s.anchorMu.Unlock()
}

func (s *IntentStore) forgetAnchor(id TxnID) {
	s.anchorMu.Lock()
	delete(s.localAnchors, id)
	s.anchorMu.Unlock()
}

func (s *IntentStore) getIntentRaw(userKey []byte) (WriteIntent, bool, error) {
	return s.getIntentRawEncoded(EncodeIntentKey(userKey))
}

func (s *IntentStore) getIntentRawEncoded(intentKey []byte) (WriteIntent, bool, error) {
	raw, err := s.db.Get(intentKey)
	if err != nil || raw == nil {
		return WriteIntent{}, false, err
	}
	in, err := DecodeWriteIntent(raw)
	return in, err == nil, err
}

func (s *IntentStore) getTxnRecordRaw(anchorKey []byte, id TxnID) (TxnRecord, bool, error) {
	return s.getTxnRecordRawEncoded(EncodeTxnRecordKey(anchorKey, id))
}

func (s *IntentStore) getTxnRecordRawEncoded(recKey []byte) (TxnRecord, bool, error) {
	raw, err := s.db.Get(recKey)
	if err != nil || raw == nil {
		return TxnRecord{}, false, err
	}
	rec, err := DecodeTxnRecord(raw)
	return rec, err == nil, err
}

func (s *IntentStore) mvccMode() mvcc.CommitMode {
	if s.durable {
		return mvcc.CommitDurable
	}
	return mvcc.CommitRelaxed
}

func (s *IntentStore) setRaw(key, val []byte) error {
	if s.durable {
		return s.coalescer.writeRawDurable([]intentKVOp{{key: key, val: val}})
	}
	return s.db.Set(key, val)
}

func (s *IntentStore) deleteRaw(key []byte) error {
	if s.durable {
		return s.coalescer.writeRawDurable([]intentKVOp{{key: key, del: true}})
	}
	return s.db.Delete(key)
}

func (s *IntentStore) writeRawOps(ops []intentKVOp) error {
	if len(ops) == 0 {
		return nil
	}
	if s.durable {
		return s.coalescer.writeRawDurable(ops)
	}
	return s.writeRawRelaxed(ops)
}

func (s *IntentStore) writeRawRelaxed(ops []intentKVOp) error {
	if len(ops) == 0 {
		return nil
	}
	if len(ops) == 1 {
		if ops[0].del {
			return s.db.Delete(ops[0].key)
		}
		return s.db.Set(ops[0].key, ops[0].val)
	}
	batch := s.db.NewBatchWithSize(len(ops))
	if batch == nil {
		return treedb.ErrClosed
	}
	for _, op := range ops {
		var err error
		if op.del {
			err = batch.Delete(op.key)
		} else {
			err = batch.Set(op.key, op.val)
		}
		if err != nil {
			_ = batch.Close()
			return err
		}
	}
	err := batch.Write()
	return errors.Join(err, batch.Close())
}

func (s *IntentStore) commitMVCCAt(ts uint64, muts []mvcc.Mutation) error {
	if len(muts) == 0 {
		return nil
	}
	if s.durable {
		return s.coalescer.commitMVCCDurable(ts, muts)
	}
	return s.mvcc.CommitAt(ts, muts, mvcc.CommitRelaxed)
}

// nextMVCCSafeTimestamp returns the smallest quantized HLC timestamp strictly
// greater than ts while keeping Logical in [0, 255] so ToMVCCUint64 never fails.
func nextMVCCSafeTimestamp(ts hlc.Timestamp) hlc.Timestamp {
	const tick = 100
	if ts.WallTime <= 0 {
		return hlc.Timestamp{WallTime: tick, Logical: 0}
	}
	wall := (ts.WallTime / tick) * tick
	if ts.WallTime%tick != 0 {
		return hlc.Timestamp{WallTime: wall + tick, Logical: 0}
	}
	if ts.Logical < 255 {
		return hlc.Timestamp{WallTime: wall, Logical: ts.Logical + 1}
	}
	return hlc.Timestamp{WallTime: wall + tick, Logical: 0}
}

const smallDedupThreshold = 8

func normalizeIntents(txn *TxnRecord, intents []WriteIntent) ([]WriteIntent, error) {
	if len(intents) == 0 {
		return nil, nil
	}
	if len(intents) == 1 {
		in := intents[0]
		if len(in.Key) == 0 {
			return nil, fmt.Errorf("%w: empty intent key", ErrInvalidRecord)
		}
		cp := in.Clone()
		cp.TxnID, cp.Epoch, cp.Priority = txn.ID, txn.Epoch, txn.Priority
		if len(cp.AnchorKey) == 0 {
			cp.AnchorKey = bytes.Clone(txn.AnchorKey)
		}
		// Clamp ProvisionalTS to txn.ReadTS so SI readers cannot skip an intent
		// that later commits <= reader.ReadTS.
		cp.ProvisionalTS = txn.ReadTS
		return []WriteIntent{cp}, nil
	}
	norm := make([]WriteIntent, 0, len(intents))
	var seen map[string]int
	if len(intents) > smallDedupThreshold {
		seen = make(map[string]int, len(intents))
	}
	for _, in := range intents {
		if len(in.Key) == 0 {
			return nil, fmt.Errorf("%w: empty intent key", ErrInvalidRecord)
		}
		cp := in.Clone()
		cp.TxnID, cp.Epoch, cp.Priority = txn.ID, txn.Epoch, txn.Priority
		if len(cp.AnchorKey) == 0 {
			cp.AnchorKey = bytes.Clone(txn.AnchorKey)
		}
		// Clamp ProvisionalTS to txn.ReadTS so SI readers cannot skip an intent
		// that later commits <= reader.ReadTS.
		cp.ProvisionalTS = txn.ReadTS
		if seen == nil {
			dup := false
			for i := range norm {
				if bytes.Equal(norm[i].Key, cp.Key) {
					norm[i] = cp
					dup = true
					break
				}
			}
			if !dup {
				norm = append(norm, cp)
			}
		} else if idx, dup := seen[string(cp.Key)]; dup {
			norm[idx] = cp
		} else {
			seen[string(cp.Key)] = len(norm)
			norm = append(norm, cp)
		}
	}
	return norm, nil
}

func buildLatchKeys(ownsAnchor bool, anchor []byte, id TxnID, norm []WriteIntent) [][]byte {
	keys := make([][]byte, 0, len(norm)+1)
	if ownsAnchor {
		keys = append(keys, EncodeTxnRecordKey(anchor, id))
	}
	for i := range norm {
		keys = append(keys, EncodeIntentKey(norm[i].Key))
	}
	return keys
}

func orNotFound(err error) error {
	if err != nil {
		return err
	}
	return ErrTxnNotFound
}

func mergeParticipants(base, add [][]byte) [][]byte {
	total := len(base) + len(add)
	if total == 0 {
		return nil
	}
	out := make([][]byte, 0, total)
	var seen map[string]struct{}
	if total > smallDedupThreshold {
		seen = make(map[string]struct{}, total)
	}
	for _, list := range [][][]byte{base, add} {
		for _, p := range list {
			if len(p) == 0 {
				continue
			}
			if seen == nil {
				dup := false
				for _, ex := range out {
					if bytes.Equal(ex, p) {
						dup = true
						break
					}
				}
				if !dup {
					out = append(out, bytes.Clone(p))
				}
			} else if _, ok := seen[string(p)]; !ok {
				seen[string(p)] = struct{}{}
				out = append(out, bytes.Clone(p))
			}
		}
	}
	return out
}

func mergeParticipantsWithIntents(existing, txnParticipants [][]byte, norm []WriteIntent) [][]byte {
	total := len(existing) + len(txnParticipants) + len(norm)
	if total == 0 {
		return nil
	}
	out := make([][]byte, 0, total)
	var seen map[string]struct{}
	if total > smallDedupThreshold {
		seen = make(map[string]struct{}, total)
	}
	for _, list := range [2][][]byte{existing, txnParticipants} {
		for _, p := range list {
			if len(p) == 0 {
				continue
			}
			if seen == nil {
				dup := false
				for _, ex := range out {
					if bytes.Equal(ex, p) {
						dup = true
						break
					}
				}
				if !dup {
					out = append(out, bytes.Clone(p))
				}
			} else if _, ok := seen[string(p)]; !ok {
				seen[string(p)] = struct{}{}
				out = append(out, bytes.Clone(p))
			}
		}
	}
	for i := range norm {
		p := norm[i].Key
		if len(p) == 0 {
			continue
		}
		if seen == nil {
			dup := false
			for _, ex := range out {
				if bytes.Equal(ex, p) {
					dup = true
					break
				}
			}
			if !dup {
				out = append(out, bytes.Clone(p))
			}
		} else if _, ok := seen[string(p)]; !ok {
			seen[string(p)] = struct{}{}
			out = append(out, bytes.Clone(p))
		}
	}
	return out
}

func prefixUpperBound(prefix []byte) []byte {
	out := bytes.Clone(prefix)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}
