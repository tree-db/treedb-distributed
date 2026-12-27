package node

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/txn"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	headerRangeAdminHop          = "X-TreeDB-Range-Admin-Hop"
	headerRangeKVHop             = "X-TreeDB-Range-KV-Hop"
	defaultReconcilePassWait     = 2 * time.Second
	mergeSourceDrainProbeTimeout = 500 * time.Millisecond
	errCodeConflict              = "conflict"
	errCodeRangeEpochMismatch    = "range_epoch_mismatch"
	errCodeStaleSessionToken     = "stale_session_token"
	errCodeNotImplemented        = "not_implemented"
)

type rangesListResponse struct {
	CatalogVersion uint64                     `json:"catalog_version"`
	Ranges         []rangedir.RangeDescriptor `json:"ranges"`
}

type rangeSplitRequest struct {
	RangeID     uint64 `json:"range_id"`
	SplitKey    string `json:"split_key,omitempty"`
	SplitKeyHex string `json:"split_key_hex,omitempty"`
}

type rangeMergeRequest struct {
	LeftRangeID  uint64 `json:"left_range_id"`
	RightRangeID uint64 `json:"right_range_id"`
}

type rangeExecSplitBarrierRequest struct {
	Parent         rangedir.RangeDescriptor `json:"parent"`
	NewRangeID     uint64                   `json:"new_range_id"`
	SplitKey       []byte                   `json:"split_key,omitempty"`
	NextRangeEpoch uint64                   `json:"next_range_epoch"`
}

type rangeExecSplitBarrierResponse struct {
	Left          rangedir.RangeDescriptor `json:"left"`
	Right         rangedir.RangeDescriptor `json:"right"`
	SplitKey      []byte                   `json:"split_key"`
	ApplyDuration time.Duration            `json:"apply_duration"`
	Recovered     bool                     `json:"recovered,omitempty"`
}

type rangeExecMergeBarrierRequest struct {
	Left           rangedir.RangeDescriptor `json:"left"`
	Right          rangedir.RangeDescriptor `json:"right"`
	NextRangeEpoch uint64                   `json:"next_range_epoch"`
}

type rangeExecMergeBarrierResponse struct {
	Merged        rangedir.RangeDescriptor `json:"merged"`
	ApplyDuration time.Duration            `json:"apply_duration"`
}

type rangeAdminLeaderError struct {
	Code      string `json:"code"`
	Error     string `json:"error"`
	LeaderID  uint64 `json:"leader_id,omitempty"`
	LeaderURL string `json:"leader_url,omitempty"`
}

func extractMultiRangeRoutingKey(payload []byte) ([]byte, bool) {
	if txn.IsReplicatedTxnPayload(payload) {
		return nil, false
	}
	if gateway.IsGatewayPayload(payload) {
		return gateway.ExtractPayloadRoutingKey(payload)
	}
	op, key, _, err := decodeKVCommand(payload)
	if err != nil || key == "" {
		return nil, false
	}
	switch op {
	case kvOpPut, kvOpDelete, kvOpCAS, kvOpTxnAppend:
		return makeKVDBKey(key), true
	default:
		return nil, false
	}
}

func (n *Node) initMultiRangeMode(ctx context.Context, normCfg NodeConfig) error {
	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:            normCfg.NodeID,
		OwnerID:           normCfg.OwnerID,
		DataDir:           normCfg.DataDir,
		RaftAddr:          normCfg.RaftAddr,
		P2PStreamAddr:     normCfg.P2PStreamAddr,
		Peers:             normCfg.Peers,
		PeerStreamAddrs:   normCfg.PeerStreamAddrs,
		DBOptions:         n.hostDBOptions(),
		DefaultDBProfile:  n.dbProfile(),
		WALOptions:        safekeeper.DiskWALOptions{DisableSync: normCfg.DisableWALSync},
		TickInterval:      normCfg.TickInterval,
		ElectionTick:      normCfg.ElectionTick,
		HeartbeatTick:     normCfg.HeartbeatTick,
		PollInterval:      normCfg.PollInterval,
		ApplyFuncFactory:  n.makeMultiRangeApplyFunc,
		CanBatchApply:     canBatchKVCommand,
		ExtractRoutingKey: extractMultiRangeRoutingKey,
		OnBeforeMergePublish: func(leftPartID, rightPartID string, rightReadFenceWall int64, rightReadFenceLogical uint32) {
			if n.replicatedTxn != nil {
				n.replicatedTxn.InstallMergeReadFence(leftPartID, rightPartID, hlc.Timestamp{
					WallTime: rightReadFenceWall,
					Logical:  rightReadFenceLogical,
				})
			}
		},
		TLS:                normCfg.TLS,
		EnableWANLanes:     normCfg.WANLanes,
		MaxBulkBytesPerSec: normCfg.WANMaxBulkBytesPerSec,
	})
	if err != nil {
		return fmt.Errorf("node: init range manager: %w", err)
	}
	n.rangeMgr = rm

	// Eagerly activate NativeSemanticBackend + CollectionManager + SQL DB on
	// the quiescent SharedDB before any range writes occur.
	if _, err := n.collectionStateForDB(rm.DB()); err != nil {
		return fmt.Errorf("node: init shared collection state: %w", err)
	}

	repTxn, err := txn.NewReplicatedTxnStore(txn.ReplicatedTxnStoreConfig{
		DB:                 rm.DB(),
		Clock:              n.clock,
		BoundsForPartition: n.boundsForRangePartition,
		IsLocalLeader:      n.isLocalRangeLeaderByPartition,
	})
	if err != nil {
		return fmt.Errorf("node: init replicated txn store: %w", err)
	}
	n.replicatedTxn = repTxn

	voterIDs := append([]uint64(nil), normCfg.NodeIDs...)
	slices.Sort(voterIDs)

	metaGroupKey := controlplane.DefaultMetaRaftPartitionID + "/e" + strconv.FormatUint(controlplane.DefaultMetaRaftEpoch, 10)
	metaStore, err := controlplane.NewMetaRaftStore(ctx, controlplane.MetaRaftConfig{
		DataDir:                filepath.Join(normCfg.DataDir, "meta"),
		PartitionID:            controlplane.DefaultMetaRaftPartitionID,
		LocalNodeID:            normCfg.NodeID,
		NodeIDs:                voterIDs,
		Transport:              rm.RaftTransport().ScopedTransport(metaGroupKey),
		PeerAddrs:              filterRemotePeers(normCfg.NodeID, normCfg.Peers),
		PeerHTTPAddrs:          normCfg.PeerHTTPAddrs,
		TickInterval:           normCfg.TickInterval,
		ElectionTick:           normCfg.ElectionTick,
		HeartbeatTick:          normCfg.HeartbeatTick,
		DisableWALSync:         normCfg.DisableWALSync,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		return fmt.Errorf("node: init embedded meta raft store: %w", err)
	}
	n.metaStore = metaStore

	dir, err := rangedir.NewDirectory(metaStore)
	if err != nil {
		return fmt.Errorf("node: init range directory: %w", err)
	}
	n.rangeDir = dir

	cache := rangedir.NewRangeCache(dir)
	n.rangeCache = cache

	splitCoord, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
		Directory: dir,
		Cache:     cache,
		Registry:  rm,
		MergeReadFenceProvider: func(rightPartID string) (int64, uint32) {
			if n.replicatedTxn == nil {
				return 0, 0
			}
			ts := n.replicatedTxn.CaptureMergeReadFence(rightPartID)
			return ts.WallTime, ts.Logical
		},
	})
	if err != nil {
		return fmt.Errorf("node: init split coordinator: %w", err)
	}
	n.splitCoord = splitCoord

	rr, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    cache,
		Provider: (*multiRangeGatewayProvider)(n),
	})
	if err != nil {
		return fmt.Errorf("node: init range router: %w", err)
	}
	n.rangeRouter = rr

	shardRPC := newClusterShardRPC(n)
	n.shardRPC = shardRPC
	n.replicatedTxn.SetClusterRPC(shardRPC)

	txnCoord, err := txn.NewTxnCoordinator(txn.CoordinatorConfig{
		RPC:   shardRPC,
		Clock: n.clock,
	})
	if err != nil {
		return fmt.Errorf("node: init distributed txn coordinator: %w", err)
	}
	n.txnCoord = txnCoord

	recCtx, recCancel := context.WithCancel(context.Background())
	n.reconcileCtx = recCtx
	n.reconcileCancel = recCancel
	n.reconcileWakeCh = make(chan struct{}, 1)
	return nil
}

// RangeManager returns the node's multi-range SharedDB RangeManager when
// MultiRange is enabled, or nil in single-partition mode.
func (n *Node) RangeManager() *RangeManager {
	if n == nil {
		return nil
	}
	return n.rangeMgr
}

// MetaRaftStore returns the embedded MetaRaftStore when MultiRange is enabled,
// or nil in single-partition mode.
func (n *Node) MetaRaftStore() *controlplane.MetaRaftStore {
	if n == nil {
		return nil
	}
	return n.metaStore
}

// RangeCache returns the node's multi-range RangeCache when MultiRange is
// enabled, or nil in single-partition mode.
func (n *Node) RangeCache() *rangedir.RangeCache {
	if n == nil {
		return nil
	}
	return n.rangeCache
}

// TxnCoordinator returns the node's multi-range distributed ACID transaction
// coordinator when MultiRange is enabled, or nil in single-partition mode.
func (n *Node) TxnCoordinator() *txn.TxnCoordinator {
	if n == nil {
		return nil
	}
	return n.txnCoord
}

func (n *Node) makeMultiRangeApplyFunc(db *treedb.DB) replication.ApplyFunc {
	baseApply := n.makeNodeApplyFunc(db)
	return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		if txn.IsReplicatedTxnPayload(env.Payload) {
			if n.replicatedTxn == nil {
				return nil, fmt.Errorf("%w: replicated txn store not initialized", virtuallog.ErrClosed)
			}
			return n.replicatedTxn.Apply(batch, env)
		}
		return baseApply(batch, env)
	}
}

// P2PStreamAddr returns the bound host:port address of the multi-range
// P2PRangeStreamServer, or "" when MultiRange is disabled.
func (n *Node) P2PStreamAddr() string {
	if n == nil || n.rangeMgr == nil {
		return ""
	}
	return n.rangeMgr.StreamAddr()
}

func (n *Node) startRangeReconciler() {
	if !n.cfg.MultiRange || n.rangeMgr == nil || n.metaStore == nil || n.reconcileCtx == nil {
		return
	}
	interval := n.cfg.PollInterval
	if interval <= 0 {
		interval = defaultPollInterval
	}
	n.reconcileWG.Add(1)
	go func() {
		defer n.reconcileWG.Done()
		n.runReconcilePass()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		wasLeader := n.metaStore.IsLeader()
		for {
			select {
			case <-n.reconcileCtx.Done():
				return
			case <-n.reconcileWakeCh:
				wasLeader = n.metaStore.IsLeader()
				n.runReconcilePass()
			case <-ticker.C:
				isLeader := n.metaStore.IsLeader()
				if isLeader && !wasLeader {
					wasLeader = true
				} else {
					wasLeader = isLeader
				}
				n.runReconcilePass()
			}
		}
	}()
}

func (n *Node) stopRangeReconciler() {
	if n.reconcileCancel != nil {
		n.reconcileCancel()
	}
	n.reconcileWG.Wait()
}

func (n *Node) triggerRangeReconcile() {
	if n == nil || n.reconcileWakeCh == nil {
		return
	}
	select {
	case n.reconcileWakeCh <- struct{}{}:
	default:
	}
}

type frozenMergePair struct {
	leftID  rangedir.RangeID
	rightID rangedir.RangeID
}

func (n *Node) runReconcilePass() {
	if n.reconcileCtx == nil || n.reconcileCtx.Err() != nil {
		return
	}
	passTimeout := defaultReconcilePassWait
	if d := n.cfg.PollInterval * 50; d > passTimeout {
		passTimeout = d
	}
	if passTimeout > 5*time.Second {
		passTimeout = 5 * time.Second
	}
	passCtx, cancel := context.WithTimeout(n.reconcileCtx, passTimeout)
	defer cancel()
	frozenPairs, _ := n.reconcileRangesOnceInternal(passCtx)
	if len(frozenPairs) > 0 && n.activeExecMerge.Load() == 0 && passCtx.Err() == nil && !n.isClosed() {
		n.recoverFrozenMergesViaMetaLeader(passCtx, frozenPairs)
	}
}

func (n *Node) isLocalRangeReplica(desc rangedir.RangeDescriptor) bool {
	if len(desc.Voters) == 0 && len(desc.Learners) == 0 {
		return true
	}
	return slices.Contains(desc.Voters, n.cfg.NodeID) || slices.Contains(desc.Learners, n.cfg.NodeID)
}

func (n *Node) rangeMountRole(desc rangedir.RangeDescriptor) virtuallog.Role {
	if n.cfg.Role == virtuallog.RoleFollower || slices.Contains(desc.Learners, n.cfg.NodeID) {
		return virtuallog.RoleFollower
	}
	return virtuallog.RolePrimary
}

func (n *Node) reconcileRangesOnce(ctx context.Context) error {
	_, err := n.reconcileRangesOnceInternal(ctx)
	return err
}

func (n *Node) reconcileRangesOnceInternal(ctx context.Context) ([]frozenMergePair, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n.reconcileMu.Lock()
	defer n.reconcileMu.Unlock()

	if n.isClosed() || n.rangeMgr == nil || n.metaStore == nil || n.rangeDir == nil {
		return nil, nil
	}

	active, _, err := n.rangeDir.Snapshot(ctx)
	if errors.Is(err, rangedir.ErrRangeNotFound) {
		if !n.metaStore.IsLeader() {
			return nil, nil
		}
		voters := append([]uint64(nil), n.cfg.NodeIDs...)
		slices.Sort(voters)
		initDesc := rangedir.RangeDescriptor{
			RangeID:           1,
			StartKey:          nil,
			EndKey:            nil,
			RangeEpoch:        1,
			ConsensusEpoch:    1,
			Voters:            voters,
			LeaseholderNodeID: n.cfg.NodeID,
			Tier:              virtuallog.TierHotSafekeeper,
		}
		if _, _, berr := n.rangeDir.BootstrapInitialRange(ctx, initDesc); berr != nil &&
			!errors.Is(berr, rangedir.ErrInvalidRangeLayout) &&
			!errors.Is(berr, controlplane.ErrConflict) {
			return nil, berr
		}
		active, _, err = n.rangeDir.Snapshot(ctx)
	}
	if err != nil {
		return nil, err
	}
	if len(active) == 0 {
		return nil, nil
	}

	localActive := make(map[rangedir.RangeID]rangedir.RangeDescriptor, len(active))
	for _, d := range active {
		if n.isLocalRangeReplica(d) {
			localActive[d.RangeID] = d
		}
	}

	var firstErr error
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	// Phase A: Retire locally mounted ranges no longer active on this node.
	// For a merged right range (overlapping a surviving local active range),
	// NEVER unmount until the right range has drained AND the surviving left
	// range has verified/applied MergeBarrier (persisting Retired+MergedInto in
	// LocalRangeMeta or widening its PartitionHost bounds past the merge epoch).
	// Keeping the right host mounted on transient lag/sync errors prevents
	// permanent ErrRightRangeNotDrained wedging on lagging replicas.
	mounted := n.rangeMgr.MountedDescriptors()
	for _, m := range mounted {
		if _, keep := localActive[m.RangeID]; keep {
			continue
		}
		var overlapping []rangedir.RangeDescriptor
		for _, d := range localActive {
			if d.OverlapsSpan(m.StartKey, m.EndKey) {
				overlapping = append(overlapping, d)
			}
		}
		if len(overlapping) == 0 {
			if err := n.rangeMgr.RemoveRange(ctx, m.RangeID); err != nil {
				recordErr(err)
			}
			continue
		}

		// Guard against retiring an unpublished split child! SplitCoordinator
		// boots the right child locally (and OnSplitApplied can boot it
		// asynchronously on replicas) BEFORE CommitSplitDescriptors publishes
		// to _meta. A pre-publication snapshot still lists the parent at an
		// older RangeEpoch overlapping the new child.
		isUnpublishedSplitChild := false
		for _, d := range overlapping {
			if m.RangeEpoch > d.RangeEpoch {
				isUnpublishedSplitChild = true
				break
			}
			if lh := n.rangeMgr.Host(d.RangeID); lh != nil {
				if ps, ok := lh.PendingSplitBarrier(); ok && ps.NewRangeID == uint64(m.RangeID) {
					isUnpublishedSplitChild = true
					break
				}
				if lh.RangeEpoch() > d.RangeEpoch {
					isUnpublishedSplitChild = true
					break
				}
			}
		}
		if isUnpublishedSplitChild {
			continue
		}

		isMergeRetiredLocally := func() bool {
			if meta, found, merr := virtuallog.ReadLocalRangeMeta(n.rangeMgr.DB(), m.PartitionID()); merr == nil && found && meta.Retired && meta.MergedInto != nil {
				return true
			}
			for _, d := range overlapping {
				lh := n.rangeMgr.Host(d.RangeID)
				if lh == nil || lh.RangeEpoch() < d.RangeEpoch {
					continue
				}
				lb, ok := lh.RangeBounds()
				if ok && bytes.Compare(lb.StartKey, m.StartKey) <= 0 && rangedir.CompareRangeEnd(lb.EndKey, m.EndKey) >= 0 {
					return true
				}
			}
			return false
		}

		if !isMergeRetiredLocally() {
			if rh := n.rangeMgr.Host(m.RangeID); rh != nil {
				drainCtx, drainCancel := mergeDrainProbeContext(ctx)
				_, syncErr := rh.SyncOnce(drainCtx)
				drainCancel()
				if syncErr != nil {
					recordErr(syncErr)
					continue
				}
			}
			for _, d := range overlapping {
				lh := n.rangeMgr.Host(d.RangeID)
				if lh == nil {
					continue
				}
				if _, syncErr := lh.SyncOnce(ctx); syncErr != nil {
					recordErr(syncErr)
				}
			}
		}

		if !isMergeRetiredLocally() {
			recordErr(fmt.Errorf("node: deferring unmount of merged range %d until surviving range applies MergeBarrier", m.RangeID))
			continue
		}

		// Merged into a surviving local range and verified drained/applied:
		// unmount WITHOUT purging keys!
		if err := n.rangeMgr.UnmountRange(ctx, m.RangeID); err != nil {
			recordErr(err)
		}
	}

	// Phase B: Sync and update bounds/epochs on already-mounted ranges BEFORE
	// mounting newly split children so activeSpans never sees stale overlaps.
	// Never roll back a host whose locally applied barrier epoch is already
	// ahead of this catalog snapshot, and never advance a host's epoch past an
	// unapplied split/merge barrier.
	var (
		hasPendingBarrier bool
		frozenMerges      []frozenMergePair
	)
	for _, desc := range active {
		if _, isRep := localActive[desc.RangeID]; !isRep {
			continue
		}
		host := n.rangeMgr.Host(desc.RangeID)
		if host == nil {
			continue
		}
		if host.RangeEpoch() > desc.RangeEpoch {
			// Local host already applied a newer SplitBarrier/MergeBarrier
			// ahead of this catalog snapshot; never roll it back.
			if _, ok := host.PendingSplitBarrier(); ok {
				hasPendingBarrier = true
			} else if _, ok := host.PendingMergeBarrier(); ok {
				hasPendingBarrier = true
			} else if _, ok := host.FrozenForMergeState(); ok {
				hasPendingBarrier = true
			}
			continue
		}
		curBounds, hasBounds := host.RangeBounds()
		boundsChanged := !hasBounds ||
			!bytes.Equal(curBounds.StartKey, desc.StartKey) ||
			!bytes.Equal(curBounds.EndKey, desc.EndKey)
		epochBehind := host.RangeEpoch() < desc.RangeEpoch
		if boundsChanged || epochBehind {
			if _, syncErr := host.SyncOnce(ctx); syncErr != nil {
				// If a lagging replica hit ErrRightRangeNotDrained because the
				// retired merge source is behind or was not mounted at startup,
				// first try a bounded Raft drain of the merge source; if peers
				// have already retired and unmounted that source, fall back to
				// streaming the surviving merged range snapshot from a live peer.
				if errors.Is(syncErr, virtuallog.ErrRightRangeNotDrained) {
					origDrainErr := syncErr
					drainCtx, drainCancel := mergeDrainProbeContext(ctx)
					reopenErr := n.reopenAndDrainMissingMergeSource(drainCtx, desc, origDrainErr)
					drainCancel()
					if reopenErr == nil {
						_, syncErr = host.SyncOnce(ctx)
					}
					if syncErr != nil && ctx.Err() == nil && (reopenErr != nil || errors.Is(syncErr, virtuallog.ErrRightRangeNotDrained)) {
						if recoveredHost, recErr := n.recoverMergedRangeFromPeerSnapshot(ctx, desc, origDrainErr); recErr == nil && recoveredHost != nil {
							host = recoveredHost
							syncErr = nil
						}
					}
				}
				if syncErr != nil {
					recordErr(syncErr)
					continue
				}
			}
			// Re-check after SyncOnce: if SyncOnce applied a barrier strictly
			// newer than this catalog snapshot, do NOT roll back to desc.
			if host.RangeEpoch() > desc.RangeEpoch {
				if _, ok := host.PendingSplitBarrier(); ok {
					hasPendingBarrier = true
				} else if _, ok := host.PendingMergeBarrier(); ok {
					hasPendingBarrier = true
				}
				continue
			}
			curBounds, hasBounds = host.RangeBounds()
			if (boundsChanged || epochBehind) && (!hasBounds ||
				!bytes.Equal(curBounds.StartKey, desc.StartKey) ||
				!bytes.Equal(curBounds.EndKey, desc.EndKey) ||
				host.RangeEpoch() < desc.RangeEpoch) {
				recordErr(fmt.Errorf("node: range %d barrier not yet applied locally (epoch=%d want=%d)", desc.RangeID, host.RangeEpoch(), desc.RangeEpoch))
				continue
			}
			if ps, ok := host.PendingSplitBarrier(); ok && desc.RangeEpoch >= ps.NextRangeEpoch {
				_ = host.MarkSplitPublished(ctx, desc.RangeEpoch)
			}
			if pm, ok := host.PendingMergeBarrier(); ok && desc.RangeEpoch >= pm.NextRangeEpoch {
				_ = host.MarkMergePublished(ctx, desc.RangeEpoch)
			}
			if err := n.rangeMgr.UpdateRangeBounds(desc.RangeID, desc.StartKey, desc.EndKey, desc.RangeEpoch); err != nil && !errors.Is(err, rangedir.ErrStaleRangeEpoch) {
				recordErr(err)
			}
		} else if host.Role() == virtuallog.RolePrimary {
			// Keep non-leader RolePrimary replicas continuously synced with Raft.
			_, _ = host.SyncOnce(ctx)
		}
		if ps, ok := host.PendingSplitBarrier(); ok && desc.RangeEpoch >= ps.NextRangeEpoch {
			_ = host.MarkSplitPublished(ctx, desc.RangeEpoch)
		}
		if pm, ok := host.PendingMergeBarrier(); ok && desc.RangeEpoch >= pm.NextRangeEpoch {
			_ = host.MarkMergePublished(ctx, desc.RangeEpoch)
		}
		if _, ok := host.PendingSplitBarrier(); ok {
			hasPendingBarrier = true
		} else if _, ok := host.PendingMergeBarrier(); ok {
			hasPendingBarrier = true
		} else if frozen, ok := host.FrozenForMergeState(); ok && frozen != nil {
			hasPendingBarrier = true
			if !n.metaStore.IsLeader() && host.Role() == virtuallog.RolePrimary {
				leftID := rangedir.RangeID(frozen.LeftRangeID)
				if _, leftActive := findRangeDesc(active, leftID); leftID.Valid() && leftActive {
					frozenMerges = append(frozenMerges, frozenMergePair{leftID: leftID, rightID: desc.RangeID})
				}
			}
		}
	}

	// Phase C: Mount any newly appearing active ranges where this node is a replica.
	// If persisted LocalRangeMeta shows this node is behind desc.RangeEpoch
	// (e.g., restarted after a merge or split published to _meta before this
	// replica replayed the barrier), or if LocalRangeMeta is absent for the
	// genesis range (RangeID == 1) at RangeEpoch > 1, mount using the persisted
	// (or genesis) (Bounds, Epoch) FIRST so OpenPartitionHost / SyncOnce replays
	// barriers in exact epoch order before sibling split children mount.
	// If LocalRangeMeta is absent for a non-genesis range at RangeEpoch > 1
	// (even after parent mounts finish), hydrate from a live peer snapshot cut
	// rather than silently mounting empty bounds that missed pre-split keys.
	var olderMetaMounts, freshMounts []rangedir.RangeDescriptor
	for _, desc := range active {
		if _, isRep := localActive[desc.RangeID]; !isRep {
			continue
		}
		if n.rangeMgr.Host(desc.RangeID) != nil {
			continue
		}
		meta, found, rerr := virtuallog.ReadLocalRangeMeta(n.rangeMgr.DB(), desc.PartitionID())
		if rerr == nil && ((found && !meta.Retired && meta.RangeEpoch > 0 && meta.RangeEpoch < desc.RangeEpoch) ||
			(!found && desc.RangeID == 1 && desc.RangeEpoch > 1)) {
			olderMetaMounts = append(olderMetaMounts, desc)
		} else {
			freshMounts = append(freshMounts, desc)
		}
	}
	isWALPrunedErr := func(err error) bool {
		if err == nil {
			return false
		}
		return errors.Is(err, virtuallog.ErrWALPruned) || strings.Contains(err.Error(), "log entries compacted")
	}
	mountOne := func(desc rangedir.RangeDescriptor) error {
		if n.rangeMgr.Host(desc.RangeID) != nil {
			return nil
		}
		mountDesc := desc.Clone()
		restoredOlderMeta := false
		meta, found, rerr := virtuallog.ReadLocalRangeMeta(n.rangeMgr.DB(), desc.PartitionID())
		switch {
		case rerr == nil && found && !meta.Retired && meta.RangeEpoch > 0 && meta.RangeEpoch < desc.RangeEpoch:
			mountDesc.StartKey = append([]byte(nil), meta.Bounds.StartKey...)
			mountDesc.EndKey = append([]byte(nil), meta.Bounds.EndKey...)
			mountDesc.RangeEpoch = meta.RangeEpoch
			restoredOlderMeta = true
		case rerr == nil && !found && desc.RangeID == 1 && desc.RangeEpoch > 1:
			// Initial root range started at full keyspace ["", "") epoch 1; replay
			// its genesis Raft log in order so pre-split keys and SplitBarriers
			// populate SharedDB and LocalRangeMeta for split children.
			mountDesc.StartKey = nil
			mountDesc.EndKey = nil
			mountDesc.RangeEpoch = 1
			restoredOlderMeta = true
		case rerr == nil && !found && desc.RangeEpoch > 1:
			// If a mounted parent range still overlaps desc (e.g. parent hasn't
			// finished applying SplitBarrier yet), defer until parent narrows.
			for _, m := range n.rangeMgr.MountedDescriptors() {
				if m.RangeID != desc.RangeID && m.OverlapsSpan(desc.StartKey, desc.EndKey) {
					return fmt.Errorf("node: deferring mount of range %d while overlapping range %d is still mounted", desc.RangeID, m.RangeID)
				}
			}
			// Non-genesis range at RangeEpoch > 1 with no local metadata (this
			// node never applied the creating SplitBarrier locally): hydrate
			// [StartKey, EndKey) + watermark/LocalRangeMeta from a live peer cut.
			// Never fall through to MountRange at the catalog epoch without
			// inherited pre-split data.
			if len(n.peerStreamAddrsForRange(desc)) == 0 {
				return fmt.Errorf("node: deferring mount of split range %d at epoch %d without local metadata or peer snapshot source", desc.RangeID, desc.RangeEpoch)
			}
			_, recErr := n.recoverMergedRangeFromPeerSnapshot(ctx, desc, fmt.Errorf("missing local range meta for range %d at epoch %d", desc.RangeID, desc.RangeEpoch))
			return recErr
		}

		role := n.rangeMountRole(desc)
		isLearner := slices.Contains(desc.Learners, n.cfg.NodeID)
		mcfg := MountRangeConfig{
			Descriptor:       mountDesc,
			Role:             role,
			AutoStartTailing: role == virtuallog.RoleFollower,
			Join:             isLearner,
		}
		host, merr := n.rangeMgr.MountRange(ctx, mcfg)
		if merr != nil && errors.Is(merr, virtuallog.ErrRightRangeNotDrained) {
			origDrainErr := merr
			drainCtx, drainCancel := mergeDrainProbeContext(ctx)
			drainErr := n.reopenAndDrainMissingMergeSource(drainCtx, desc, origDrainErr)
			drainCancel()
			if drainErr == nil {
				host, merr = n.rangeMgr.MountRange(ctx, mcfg)
			}
			if merr != nil && ctx.Err() == nil && (drainErr != nil || errors.Is(merr, virtuallog.ErrRightRangeNotDrained)) {
				if recoveredHost, recErr := n.recoverMergedRangeFromPeerSnapshot(ctx, desc, origDrainErr); recErr == nil && recoveredHost != nil {
					host = recoveredHost
					merr = nil
				}
			}
		} else if merr != nil && restoredOlderMeta && isWALPrunedErr(merr) && ctx.Err() == nil {
			if recoveredHost, recErr := n.recoverMergedRangeFromPeerSnapshot(ctx, desc, merr); recErr == nil && recoveredHost != nil {
				host = recoveredHost
				merr = nil
			}
		}
		if merr != nil {
			return merr
		}
		if restoredOlderMeta && host != nil {
			curBounds, hasBounds := host.RangeBounds()
			needsSync := host.RangeEpoch() < desc.RangeEpoch || !hasBounds ||
				!bytes.Equal(curBounds.StartKey, desc.StartKey) ||
				!bytes.Equal(curBounds.EndKey, desc.EndKey)
			if needsSync {
				if _, syncErr := host.SyncOnce(ctx); syncErr != nil {
					if errors.Is(syncErr, virtuallog.ErrRightRangeNotDrained) {
						origDrainErr := syncErr
						drainCtx, drainCancel := mergeDrainProbeContext(ctx)
						drainErr := n.reopenAndDrainMissingMergeSource(drainCtx, desc, origDrainErr)
						drainCancel()
						if drainErr == nil {
							_, syncErr = host.SyncOnce(ctx)
						}
						if syncErr != nil && ctx.Err() == nil && (drainErr != nil || errors.Is(syncErr, virtuallog.ErrRightRangeNotDrained)) {
							if recoveredHost, recErr := n.recoverMergedRangeFromPeerSnapshot(ctx, desc, origDrainErr); recErr == nil && recoveredHost != nil {
								host = recoveredHost
								syncErr = nil
							}
						}
					} else if isWALPrunedErr(syncErr) && ctx.Err() == nil {
						if recoveredHost, recErr := n.recoverMergedRangeFromPeerSnapshot(ctx, desc, syncErr); recErr == nil && recoveredHost != nil {
							host = recoveredHost
							syncErr = nil
						}
					}
					if syncErr != nil {
						return syncErr
					}
				}
				curBounds, hasBounds = host.RangeBounds()
			}
			if host.RangeEpoch() > desc.RangeEpoch {
				return nil
			}
			if host.RangeEpoch() >= desc.RangeEpoch && hasBounds &&
				bytes.Equal(curBounds.StartKey, desc.StartKey) &&
				bytes.Equal(curBounds.EndKey, desc.EndKey) {
				if ps, ok := host.PendingSplitBarrier(); ok && desc.RangeEpoch >= ps.NextRangeEpoch {
					_ = host.MarkSplitPublished(ctx, desc.RangeEpoch)
				}
				if pm, ok := host.PendingMergeBarrier(); ok && desc.RangeEpoch >= pm.NextRangeEpoch {
					_ = host.MarkMergePublished(ctx, desc.RangeEpoch)
				}
				if uerr := n.rangeMgr.UpdateRangeBounds(desc.RangeID, desc.StartKey, desc.EndKey, desc.RangeEpoch); uerr != nil && !errors.Is(uerr, rangedir.ErrStaleRangeEpoch) {
					return uerr
				}
			} else {
				return fmt.Errorf("node: restored range %d barrier not yet applied locally (epoch=%d want=%d)", desc.RangeID, host.RangeEpoch(), desc.RangeEpoch)
			}
		}
		return nil
	}
	// Mount older/genesis ranges first so parent SplitBarriers narrow activeSpans
	// and persist split-child LocalRangeMeta before mounting sibling children.
	for _, desc := range olderMetaMounts {
		if merr := mountOne(desc); merr != nil {
			recordErr(merr)
		}
	}
	if len(freshMounts) == 1 {
		if merr := mountOne(freshMounts[0]); merr != nil {
			recordErr(merr)
		}
	} else if len(freshMounts) > 1 {
		var (
			mountWG sync.WaitGroup
			errMu   sync.Mutex
		)
		for _, desc := range freshMounts {
			d := desc
			mountWG.Add(1)
			go func() {
				defer mountWG.Done()
				if merr := mountOne(d); merr != nil {
					errMu.Lock()
					recordErr(merr)
					errMu.Unlock()
				}
			}()
		}
		mountWG.Wait()
	}

	// Phase D: Heal any crash-interrupted pending barriers on the MetaRaft leader
	// and refresh the lock-free RangeCache via version-/epoch-aware merge so
	// concurrent splits/merges are never overwritten by an older snapshot.
	if hasPendingBarrier && n.metaStore.IsLeader() && n.splitCoord != nil {
		_ = n.splitCoord.RecoverAllPending(ctx)
	}
	if n.rangeCache != nil {
		_ = n.rangeCache.Refresh(ctx)
	}
	return frozenMerges, firstErr
}

// recoverFrozenMergesViaMetaLeader resumes interrupted merges on a non-leader
// RolePrimary executor where FreezeForMerge persisted local FrozenForMerge
// state before ProposeMergeBarrier committed (e.g., when a RoleFollower
// MetaRaft leader's exec-merge-barrier RPC was canceled mid-flight). Must be
// called without holding n.reconcileMu.
func (n *Node) recoverFrozenMergesViaMetaLeader(ctx context.Context, pairs []frozenMergePair) {
	if n.metaStore == nil || n.metaStore.IsLeader() || n.forwardClient == nil {
		return
	}
	_, leaderURL := n.metaLeaderInfo()
	selfURL := strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")
	if leaderURL == "" || leaderURL == selfURL {
		return
	}
	for _, pair := range pairs {
		if ctx.Err() != nil || n.isClosed() || n.activeExecMerge.Load() > 0 {
			return
		}
		rh := n.rangeMgr.Host(pair.rightID)
		if rh == nil {
			continue
		}
		if _, frozen := rh.FrozenForMergeState(); !frozen {
			continue
		}
		body, err := json.Marshal(rangeMergeRequest{
			LeftRangeID:  uint64(pair.leftID),
			RightRangeID: uint64(pair.rightID),
		})
		if err != nil {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(leaderURL, "/")+"/v1/ranges/merge", bytes.NewReader(body))
		if err != nil {
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		req.Header.Set(headerRangeAdminHop, "1")
		resp, err := n.forwardClient.Do(req)
		if err != nil {
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}
}

// reopenAndDrainMissingMergeSource handles a lagging replica that restarted
// after CommitMergeDescriptors already removed the right merge source from _meta:
// parses the missing right partition ID from ErrRightRangeNotDrained, checks its
// persisted LocalRangeMeta in SharedDB, temporarily opens its Safekeeper loglet
// & PartitionHost (without conflicting with activeSpans) to drain up to the
// sealed watermark, and closes the temporary host so the surviving left range
// can apply MergeBarrier cleanly.
func (n *Node) reopenAndDrainMissingMergeSource(ctx context.Context, surviving rangedir.RangeDescriptor, drainErr error) error {
	partID, ok := extractMissingMergeRightPartitionID(drainErr)
	if !ok {
		return drainErr
	}
	rightID, ok := parseRangeIDFromPart(partID)
	if !ok {
		return drainErr
	}
	if existing := n.rangeMgr.Host(rightID); existing != nil {
		_, err := existing.SyncOnce(ctx)
		return err
	}
	meta, found, err := virtuallog.ReadLocalRangeMeta(n.rangeMgr.DB(), partID)
	if err != nil {
		return drainErr
	}
	var bounds replication.RangeBounds
	var rangeEpoch uint64
	if found {
		bounds = meta.Bounds.Clone()
		rangeEpoch = meta.RangeEpoch
	} else {
		// Replica may have been offline across both split and merge so no
		// LocalRangeMeta exists yet for the retired right range; its keys are
		// strictly contained within the surviving merged bounds.
		bounds = replication.RangeBounds{
			StartKey: append([]byte(nil), surviving.StartKey...),
			EndKey:   append([]byte(nil), surviving.EndKey...),
		}
	}
	voters := append([]uint64(nil), surviving.Voters...)
	if len(voters) == 0 {
		voters = []uint64{n.cfg.NodeID}
	}
	consensusEpoch := surviving.ConsensusEpoch
	if consensusEpoch == 0 {
		consensusEpoch = 1
	}
	skLoglet, err := n.rangeMgr.Engine().OpenLoglet(ctx, safekeeper.Config{
		PartitionID:   partID,
		Epoch:         consensusEpoch,
		NodeIDs:       voters,
		LocalNodeID:   n.cfg.NodeID,
		TickInterval:  n.cfg.TickInterval,
		ElectionTick:  n.cfg.ElectionTick,
		HeartbeatTick: n.cfg.HeartbeatTick,
		Transport:     n.rangeMgr.RaftTransport(),
		PeerAddrs:     filterRemotePeers(n.cfg.NodeID, n.cfg.Peers),
		Join:          slices.Contains(surviving.Learners, n.cfg.NodeID),
	})
	if err != nil {
		return err
	}
	tmpHost, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                n.cfg.OwnerID,
		SharedDB:               n.rangeMgr.DB(),
		RangeBounds:            &bounds,
		RangeEpoch:             rangeEpoch,
		Loglet:                 &compactionBridgingLoglet{inner: skLoglet},
		ApplyFuncFactory:       n.makeNodeApplyFunc,
		CanBatchApply:          canBatchKVCommand,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{AutoStartTailing: false})
	if err != nil {
		_ = skLoglet.Close()
		return err
	}
	_, syncErr := tmpHost.SyncOnce(ctx)
	_ = tmpHost.Close()
	return syncErr
}

// mergeDrainProbeContext bounds a speculative drain probe of a retired merge
// source when ctx has enough remaining budget for a subsequent surviving-range
// P2P snapshot recovery fallback.
func mergeDrainProbeContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		return context.WithTimeout(context.Background(), mergeSourceDrainProbeTimeout)
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= mergeSourceDrainProbeTimeout+250*time.Millisecond {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, mergeSourceDrainProbeTimeout)
}

func (n *Node) peerStreamAddrsForRange(desc rangedir.RangeDescriptor) []string {
	if len(n.cfg.PeerStreamAddrs) == 0 {
		return nil
	}
	seenNode := make(map[uint64]struct{}, len(desc.Voters)+len(desc.Learners)+2)
	seenAddr := make(map[string]struct{}, len(n.cfg.PeerStreamAddrs))
	out := make([]string, 0, len(desc.Voters))
	addNode := func(id uint64) {
		if id == 0 || id == n.cfg.NodeID {
			return
		}
		if _, dup := seenNode[id]; dup {
			return
		}
		seenNode[id] = struct{}{}
		addr := strings.TrimSpace(n.cfg.PeerStreamAddrs[id])
		if addr == "" {
			return
		}
		if _, dup := seenAddr[addr]; dup {
			return
		}
		seenAddr[addr] = struct{}{}
		out = append(out, addr)
	}
	addNode(desc.LeaseholderNodeID)
	if n.rangeMgr != nil {
		addNode(n.rangeMgr.RangeLeaderID(desc.RangeID))
	}
	for _, id := range desc.Voters {
		addNode(id)
	}
	for _, id := range desc.Learners {
		addNode(id)
	}
	return out
}

func (n *Node) retireLocalRangeMetaAfterSnapshot(rightPartID string, surviving rangedir.RangeDescriptor) {
	if rightPartID == "" || n.rangeMgr == nil || n.rangeMgr.DB() == nil {
		return
	}
	meta, found, err := virtuallog.ReadLocalRangeMeta(n.rangeMgr.DB(), rightPartID)
	if err != nil {
		return
	}
	if !found {
		meta = virtuallog.LocalRangeMeta{PartitionID: rightPartID}
	}
	mergedDesc := virtuallog.RangeBoundsDescriptor{
		PartitionID: surviving.PartitionID(),
		RangeID:     uint64(surviving.RangeID),
		Bounds: replication.RangeBounds{
			StartKey: append([]byte(nil), surviving.StartKey...),
			EndKey:   append([]byte(nil), surviving.EndKey...),
		},
		RangeEpoch: surviving.RangeEpoch,
	}
	meta.RangeEpoch = surviving.RangeEpoch
	meta.Retired = true
	meta.FrozenForMerge = nil
	meta.PendingSplit = nil
	meta.PendingMerge = nil
	meta.MergedInto = &mergedDesc
	raw, err := json.Marshal(meta)
	if err != nil {
		return
	}
	key := []byte(replication.SystemRangePrefix + rightPartID + "/\x00meta")
	_ = n.rangeMgr.DB().Set(key, raw)
}

// recoverMergedRangeFromPeerSnapshot recovers a lagging replica that hit
// ErrRightRangeNotDrained after live peers already unmounted the retired merge
// source. Live peers still serve the surviving merged range [desc.StartKey,
// desc.EndKey) at desc.RangeEpoch over P2PRangeStreamServer, whose snapshot
// cut already contains all committed pre-merge right-range keys, post-merge
// keys, and the surviving range's post-merge watermark and LocalRangeMeta.
func (n *Node) recoverMergedRangeFromPeerSnapshot(
	ctx context.Context,
	desc rangedir.RangeDescriptor,
	drainErr error,
) (*virtuallog.PartitionHost, error) {
	peerAddrs := n.peerStreamAddrsForRange(desc)
	if len(peerAddrs) == 0 {
		return nil, fmt.Errorf("%w: no remote peer stream addresses available for surviving range %d", drainErr, desc.RangeID)
	}
	rightPartID, _ := extractMissingMergeRightPartitionID(drainErr)

	// Unmount the surviving range (and any lingering local right merge source)
	// WITHOUT purging keys so no mounted PartitionHost concurrently mutates
	// [desc.StartKey, desc.EndKey) during atomic range snapshot installation.
	if n.rangeMgr.Host(desc.RangeID) != nil {
		if err := n.rangeMgr.UnmountRange(ctx, desc.RangeID); err != nil {
			return nil, err
		}
	}
	if rightID, ok := parseRangeIDFromPart(rightPartID); ok && n.rangeMgr.Host(rightID) != nil {
		if err := n.rangeMgr.UnmountRange(ctx, rightID); err != nil {
			return nil, err
		}
	}

	var lastErr error
	installed := false
	for _, peerAddr := range peerAddrs {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if _, err := n.rangeMgr.PullRangeSnapshotFromPeer(ctx, peerAddr, desc, nil); err == nil {
			installed = true
			break
		} else {
			lastErr = err
		}
	}
	if !installed {
		if lastErr == nil {
			lastErr = drainErr
		}
		return nil, fmt.Errorf("node: recover merged range %d from peer snapshot: %w", desc.RangeID, lastErr)
	}

	n.retireLocalRangeMetaAfterSnapshot(rightPartID, desc)

	role := n.rangeMountRole(desc)
	isLearner := slices.Contains(desc.Learners, n.cfg.NodeID)
	host, err := n.rangeMgr.MountRange(ctx, MountRangeConfig{
		Descriptor:       desc,
		Role:             role,
		AutoStartTailing: role == virtuallog.RoleFollower,
		Join:             isLearner,
	})
	if err != nil {
		return nil, err
	}
	if host != nil {
		if ps, ok := host.PendingSplitBarrier(); ok && desc.RangeEpoch >= ps.NextRangeEpoch {
			_ = host.MarkSplitPublished(ctx, desc.RangeEpoch)
		}
		if pm, ok := host.PendingMergeBarrier(); ok && desc.RangeEpoch >= pm.NextRangeEpoch {
			_ = host.MarkMergePublished(ctx, desc.RangeEpoch)
		}
	}
	return host, nil
}

func extractMissingMergeRightPartitionID(err error) (string, bool) {
	if err == nil {
		return "", false
	}
	msg := err.Error()
	const marker = `right "`
	idx := strings.Index(msg, marker)
	if idx < 0 {
		return "", false
	}
	rest := msg[idx+len(marker):]
	end := strings.IndexByte(rest, '"')
	if end <= 0 {
		return "", false
	}
	return rest[:end], true
}

func parseRangeIDFromPart(partID string) (rangedir.RangeID, bool) {
	const prefix = "range-"
	if !strings.HasPrefix(partID, prefix) {
		return 0, false
	}
	id, err := strconv.ParseUint(partID[len(prefix):], 10, 64)
	if err != nil || id == 0 {
		return 0, false
	}
	return rangedir.RangeID(id), true
}

// --- multiRangeGatewayProvider (gateway.HostProvider) ---

type multiRangeGatewayProvider Node

var _ gateway.HostProvider = (*multiRangeGatewayProvider)(nil)

func (p *multiRangeGatewayProvider) NodeID() string {
	return (*Node)(p).ControlPlaneNodeID()
}

func (p *multiRangeGatewayProvider) RaftNodeID() uint64 {
	return (*Node)(p).cfg.NodeID
}

func (p *multiRangeGatewayProvider) DefaultPartitionID() string {
	n := (*Node)(p)
	if n.rangeMgr != nil {
		if n.rangeMgr.Host(1) != nil {
			return rangedir.RangeID(1).PartitionID()
		}
		if mounted := n.rangeMgr.MountedDescriptors(); len(mounted) > 0 {
			return mounted[0].PartitionID()
		}
	}
	return rangedir.RangeID(1).PartitionID()
}

func (p *multiRangeGatewayProvider) LocalHost(partitionID string) *virtuallog.PartitionHost {
	n := (*Node)(p)
	if n.rangeMgr == nil {
		return nil
	}
	if partitionID == "" {
		if h := n.rangeMgr.Host(1); h != nil {
			return h
		}
		if mounted := n.rangeMgr.MountedDescriptors(); len(mounted) > 0 {
			return n.rangeMgr.Host(mounted[0].RangeID)
		}
		return nil
	}
	if h := n.rangeMgr.HostByPartitionID(partitionID); h != nil {
		return h
	}
	if id, err := strconv.ParseUint(strings.TrimPrefix(partitionID, "range-"), 10, 64); err == nil && id > 0 {
		return n.rangeMgr.Host(rangedir.RangeID(id))
	}
	return nil
}

func (p *multiRangeGatewayProvider) sharedCollectionState() *dbCollectionState {
	n := (*Node)(p)
	if n.rangeMgr == nil || n.rangeMgr.DB() == nil {
		return nil
	}
	st, err := n.collectionStateForDB(n.rangeMgr.DB())
	if err != nil {
		return nil
	}
	return st
}

func (p *multiRangeGatewayProvider) CollectionManager() *collections.CollectionManager {
	if st := p.sharedCollectionState(); st != nil {
		return st.mgr
	}
	return nil
}

func (p *multiRangeGatewayProvider) CollectionBackend() *backenddb.DB {
	if st := p.sharedCollectionState(); st != nil {
		return st.backend
	}
	return nil
}

func (p *multiRangeGatewayProvider) LocalSQLDB() *stdsql.DB {
	if st := p.sharedCollectionState(); st != nil {
		return st.sqlDB
	}
	return nil
}

func (p *multiRangeGatewayProvider) ResolveLeaderHint(ctx context.Context, partitionID, hint string) (string, bool) {
	return (*nodeGatewayProvider)(p).ResolveLeaderHint(ctx, partitionID, hint)
}

func (p *multiRangeGatewayProvider) PrimaryCandidates(_ context.Context, partitionID string, _ bool) ([]string, error) {
	n := (*Node)(p)
	n.routeMu.RLock()
	peerCopy := make(map[uint64]string, len(n.peerHTTPAddrs))
	for id, u := range n.peerHTTPAddrs {
		peerCopy[id] = u
	}
	n.routeMu.RUnlock()

	if len(peerCopy) == 0 {
		return nil, nil
	}

	selfURL := strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")
	var out []string
	seen := make(map[string]struct{}, len(peerCopy))
	add := func(raw string) {
		u := strings.TrimRight(strings.TrimSpace(raw), "/")
		if u == "" || u == selfURL {
			return
		}
		if _, dup := seen[u]; dup {
			return
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}

	if n.rangeMgr != nil && partitionID != "" {
		if leaderID := n.rangeMgr.RangeLeaderIDByPartitionID(partitionID); leaderID != 0 {
			if u, ok := peerCopy[leaderID]; ok {
				add(u)
			}
		}
	}
	ids := make([]uint64, 0, len(peerCopy))
	for id := range peerCopy {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		add(peerCopy[id])
	}
	return out, nil
}

func (p *multiRangeGatewayProvider) ForwardHTTPClient() *http.Client {
	return (*Node)(p).forwardClient
}

func (p *multiRangeGatewayProvider) SelfHTTPURL() string {
	return (*Node)(p).AdvertiseHTTPURL()
}

func (p *multiRangeGatewayProvider) RecordWrite(_ string) {}

func (p *multiRangeGatewayProvider) IsClosed() bool {
	n := (*Node)(p)
	return n.isClosed() || n.isClockFencedFast()
}

// --- HTTP Admin API: /v1/ranges, /v1/ranges/split, /v1/ranges/merge ---

func (n *Node) wrapRangeAdmin(next http.HandlerFunc) http.HandlerFunc {
	if !n.tls.enabled() {
		return next
	}
	enforceAdmin := n.tls.requireClientCert || n.tls.hasCA()
	mw := tlsconfig.RequireRoleMiddleware(enforceAdmin, tlsconfig.RoleControlPlane, tlsconfig.RoleNode)
	protected := mw(next)
	return protected.ServeHTTP
}

func (n *Node) resolvePeerHTTPURL(nodeID uint64) string {
	if nodeID == 0 {
		return ""
	}
	if nodeID == n.cfg.NodeID {
		return strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")
	}
	n.routeMu.RLock()
	u := n.peerHTTPAddrs[nodeID]
	n.routeMu.RUnlock()
	return strings.TrimRight(strings.TrimSpace(u), "/")
}

func (n *Node) metaLeaderInfo() (uint64, string) {
	if n.metaStore == nil {
		return 0, ""
	}
	leaderID := n.metaStore.LeaderID()
	leaderURL := n.resolvePeerHTTPURL(leaderID)
	if leaderURL == "" {
		leaderURL = strings.TrimRight(strings.TrimSpace(n.metaStore.LeaderURL()), "/")
	}
	return leaderID, leaderURL
}

func (n *Node) writeNotMetaLeaderOrForward(w http.ResponseWriter, r *http.Request, rawBody []byte) bool {
	if n.metaStore != nil && n.metaStore.IsLeader() {
		return false
	}
	leaderID, leaderURL := n.metaLeaderInfo()
	selfURL := strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")
	if leaderURL != "" && leaderURL != selfURL && r.Header.Get(headerRangeAdminHop) == "" {
		n.forwardRangeAdminHTTP(w, r, leaderURL, rawBody)
		return true
	}
	status := http.StatusServiceUnavailable
	msg := "embedded MetaRaftStore has no elected leader yet"
	if leaderID != 0 {
		status = http.StatusConflict
		msg = fmt.Sprintf("node %d is not MetaRaftStore leader (leader=%d)", n.cfg.NodeID, leaderID)
	}
	writeJSON(w, status, rangeAdminLeaderError{
		Code:      errCodeNotLeader,
		Error:     msg,
		LeaderID:  leaderID,
		LeaderURL: leaderURL,
	})
	return true
}

func (n *Node) forwardRangeAdminHTTP(w http.ResponseWriter, r *http.Request, targetBaseURL string, rawBody []byte) {
	targetURL := strings.TrimRight(targetBaseURL, "/") + r.URL.RequestURI()
	var bodyReader io.Reader
	if len(rawBody) > 0 {
		bodyReader = bytes.NewReader(rawBody)
	}
	fwdReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, bodyReader)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, errCodeInternal, fmt.Sprintf("build forward request: %v", err))
		return
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		fwdReq.Header.Set("Content-Type", ct)
	} else if len(rawBody) > 0 {
		fwdReq.Header.Set("Content-Type", "application/json")
	}
	fwdReq.Header.Set("Accept", "application/json")
	fwdReq.Header.Set(headerRangeAdminHop, "1")

	resp, err := n.forwardClient.Do(fwdReq)
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		}
		writeAPIError(w, status, errCodeInternal, fmt.Sprintf("forward range admin request to %s: %v", targetBaseURL, err))
		return
	}
	defer func() { _ = resp.Body.Close() }()

	limit := n.maxForwardRespBytes
	if limit <= 0 {
		limit = maxForwardResponseBytes
	}
	respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if readErr != nil {
		writeAPIError(w, http.StatusBadGateway, errCodeInternal, fmt.Sprintf("read forwarded response: %v", readErr))
		return
	}
	if int64(len(respBody)) > limit {
		writeAPIError(w, http.StatusBadGateway, errCodeInternal, "forwarded range admin response too large")
		return
	}
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
}

func (n *Node) writeRangeAdminError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, rangedir.ErrInvalidRangeLayout), errors.Is(err, virtuallog.ErrInvalidConfig):
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, err.Error())
	case errors.Is(err, rangedir.ErrRangeNotFound), errors.Is(err, tcp.ErrRangeNotFound):
		writeAPIError(w, http.StatusNotFound, errCodeNotFound, err.Error())
	case errors.Is(err, rangedir.ErrStaleRangeEpoch),
		errors.Is(err, rangedir.ErrRangeEpochMismatch),
		errors.Is(err, virtuallog.ErrRangeEpochMismatch),
		errors.Is(err, rangedir.ErrPlacementAffinityMismatch),
		errors.Is(err, controlplane.ErrConflict):
		writeAPIError(w, http.StatusConflict, errCodeConflict, err.Error())
	case errors.Is(err, virtuallog.ErrReadOnlyReplica):
		writeAPIError(w, http.StatusConflict, errCodeReadOnlyReplica, err.Error())
	case errors.Is(err, controlplane.ErrNotLeader), errors.Is(err, virtuallog.ErrNotLeader):
		leaderID, leaderURL := n.metaLeaderInfo()
		status := http.StatusConflict
		if leaderID == 0 {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, rangeAdminLeaderError{
			Code:      errCodeNotLeader,
			Error:     err.Error(),
			LeaderID:  leaderID,
			LeaderURL: leaderURL,
		})
	case errors.Is(err, virtuallog.ErrClosed):
		writeAPIError(w, http.StatusServiceUnavailable, errCodeClosed, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		writeAPIError(w, http.StatusGatewayTimeout, errCodeTimeout, err.Error())
	default:
		writeMappedError(w, err)
	}
}

func (n *Node) readRawAdminBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = defaultAdminMaxBodyBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func decodeSingleJSON(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func (n *Node) handleV1Ranges(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.MultiRange || n.rangeDir == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeNotImplemented, "multi-range mode (-multi-range) is not enabled on this node")
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}

	active, ver, err := n.rangeDir.Snapshot(r.Context())
	if errors.Is(err, rangedir.ErrRangeNotFound) {
		_ = n.reconcileRangesOnce(r.Context())
		active, ver, err = n.rangeDir.Snapshot(r.Context())
		if errors.Is(err, rangedir.ErrRangeNotFound) {
			if !n.metaStore.IsLeader() {
				_, leaderURL := n.metaLeaderInfo()
				selfURL := strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")
				if leaderURL != "" && leaderURL != selfURL && r.Header.Get(headerRangeAdminHop) == "" {
					n.forwardRangeAdminHTTP(w, r, leaderURL, nil)
					return
				}
			}
			writeJSON(w, http.StatusOK, rangesListResponse{
				CatalogVersion: 0,
				Ranges:         []rangedir.RangeDescriptor{},
			})
			return
		}
	}
	if err != nil {
		if !n.metaStore.IsLeader() {
			_, leaderURL := n.metaLeaderInfo()
			selfURL := strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")
			if leaderURL != "" && leaderURL != selfURL && r.Header.Get(headerRangeAdminHop) == "" {
				n.forwardRangeAdminHTTP(w, r, leaderURL, nil)
				return
			}
		}
		n.writeRangeAdminError(w, err)
		return
	}
	if len(active) > 0 && n.rangeCache != nil {
		_ = n.rangeCache.Refresh(r.Context())
	}
	writeJSON(w, http.StatusOK, rangesListResponse{
		CatalogVersion: ver,
		Ranges:         active,
	})
}

func (n *Node) handleV1RangesSplit(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.MultiRange || n.splitCoord == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeNotImplemented, "multi-range mode (-multi-range) is not enabled on this node")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}

	rawBody, err := n.readRawAdminBody(w, r, defaultAdminMaxBodyBytes)
	if err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	var req rangeSplitRequest
	if err := decodeSingleJSON(rawBody, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if req.RangeID == 0 {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "range_id must be >= 1")
		return
	}
	if req.SplitKey != "" && req.SplitKeyHex != "" {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "split_key and split_key_hex are mutually exclusive")
		return
	}

	var splitKey []byte
	if req.SplitKeyHex != "" {
		decoded, derr := hex.DecodeString(strings.TrimSpace(req.SplitKeyHex))
		if derr != nil || len(decoded) == 0 {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid split_key_hex: %v", derr))
			return
		}
		splitKey = decoded
	} else if req.SplitKey != "" {
		splitKey = []byte(req.SplitKey)
	}

	if n.writeNotMetaLeaderOrForward(w, r, rawBody) {
		return
	}

	_ = n.reconcileRangesOnce(r.Context())

	rangeID := rangedir.RangeID(req.RangeID)
	host := n.rangeMgr.Host(rangeID)
	if host != nil && host.Role() == virtuallog.RolePrimary {
		if len(splitKey) == 0 {
			bounds, ok := host.RangeBounds()
			if !ok {
				writeAPIError(w, http.StatusConflict, errCodeConflict, fmt.Sprintf("range %d has no range bounds", rangeID))
				return
			}
			estKey, found, estErr := replication.EstimateRangeSplitKey(n.rangeMgr.DB(), bounds)
			if estErr != nil {
				n.writeRangeAdminError(w, estErr)
				return
			}
			if !found || len(estKey) == 0 {
				writeAPIError(w, http.StatusConflict, errCodeConflict, fmt.Sprintf("range %d does not contain enough keys to estimate a split key", rangeID))
				return
			}
			splitKey = estKey
		}

		outcome, err := n.splitCoord.AdminSplit(r.Context(), rangeID, splitKey)
		if err != nil {
			n.writeRangeAdminError(w, err)
			return
		}
		if n.replicatedTxn != nil {
			n.replicatedTxn.SplitReadTSCache(outcome.Left.PartitionID(), outcome.Right.PartitionID())
		}
		n.triggerRangeReconcile()
		writeJSON(w, http.StatusOK, outcome)
		return
	}

	// MetaRaft leader is not a writable RolePrimary host for rangeID (e.g.,
	// RoleFollower MetaRaft leader in a mixed-role cluster). Keep catalog ID
	// allocation and CAS publication anchored here on the MetaRaft leader, and
	// dispatch ONLY the data-range barrier step to a writable RolePrimary peer.
	parentDesc, err := n.lookupRangeDescriptor(r.Context(), rangeID)
	if err != nil {
		n.writeRangeAdminError(w, err)
		return
	}
	if len(splitKey) > 0 {
		if splitKey[0] == 0x00 ||
			bytes.Compare(splitKey, parentDesc.StartKey) <= 0 ||
			rangedir.CompareKeyToRangeEnd(splitKey, parentDesc.EndKey) >= 0 {
			n.writeRangeAdminError(w, fmt.Errorf("%w: splitKey %x outside interior of range %d [%x, %x)",
				rangedir.ErrInvalidRangeLayout, splitKey, rangeID, parentDesc.StartKey, parentDesc.EndKey))
			return
		}
	}

	newID, err := n.rangeDir.AllocateRangeID(r.Context())
	if err != nil {
		n.writeRangeAdminError(w, err)
		return
	}
	nextEpoch := parentDesc.RangeEpoch + 1

	var barResp rangeExecSplitBarrierResponse
	execReq := rangeExecSplitBarrierRequest{
		Parent:         parentDesc,
		NewRangeID:     uint64(newID),
		SplitKey:       splitKey,
		NextRangeEpoch: nextEpoch,
	}
	if err := n.execRemoteRangeBarrier(r.Context(), "/v1/ranges/exec-split-barrier", execReq, &barResp, n.barrierCandidateURLs(parentDesc)); err != nil {
		n.writeRangeAdminError(w, err)
		return
	}
	if len(barResp.SplitKey) == 0 ||
		!barResp.Right.RangeID.Valid() ||
		barResp.Right.RangeID == rangeID ||
		(barResp.Right.RangeID != newID && !barResp.Recovered) {
		writeAPIError(w, http.StatusBadGateway, errCodeInternal, "remote split barrier returned invalid response")
		return
	}
	childID := barResp.Right.RangeID

	leftPub, rightPub, ver, err := n.commitSplitDescriptorsIdempotent(r.Context(), parentDesc, barResp.SplitKey, childID)
	if err != nil {
		n.writeRangeAdminError(w, err)
		return
	}
	if n.rangeCache != nil {
		n.rangeCache.EvictAndApplyHint(parentDesc, leftPub)
		n.rangeCache.ApplyHint(rightPub)
	}
	n.triggerRangeReconcile()
	writeJSON(w, http.StatusOK, rangedir.SplitOutcome{
		Left:          leftPub,
		Right:         rightPub,
		CatalogVer:    ver,
		ApplyDuration: barResp.ApplyDuration,
	})
}

func (n *Node) handleV1RangesMerge(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.MultiRange || n.splitCoord == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeNotImplemented, "multi-range mode (-multi-range) is not enabled on this node")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}

	rawBody, err := n.readRawAdminBody(w, r, defaultAdminMaxBodyBytes)
	if err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	var req rangeMergeRequest
	if err := decodeSingleJSON(rawBody, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if req.LeftRangeID == 0 || req.RightRangeID == 0 || req.LeftRangeID == req.RightRangeID {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "left_range_id and right_range_id must be distinct non-zero range IDs")
		return
	}

	if n.writeNotMetaLeaderOrForward(w, r, rawBody) {
		return
	}

	_ = n.reconcileRangesOnce(r.Context())

	leftID := rangedir.RangeID(req.LeftRangeID)
	rightID := rangedir.RangeID(req.RightRangeID)
	leftHost := n.rangeMgr.Host(leftID)
	rightHost := n.rangeMgr.Host(rightID)
	if leftHost != nil && rightHost != nil &&
		leftHost.Role() == virtuallog.RolePrimary &&
		rightHost.Role() == virtuallog.RolePrimary {
		outcome, err := n.splitCoord.AdminMerge(r.Context(), leftID, rightID)
		if err != nil {
			n.writeRangeAdminError(w, err)
			return
		}
		n.triggerRangeReconcile()
		writeJSON(w, http.StatusOK, outcome)
		return
	}

	// MetaRaft leader is not a writable RolePrimary host for both ranges: keep
	// catalog validation and CAS publication here on the MetaRaft leader, and
	// execute the freeze/drain + MergeBarrier step on a writable RolePrimary peer.
	snap, _, err := n.rangeDir.Snapshot(r.Context())
	if err != nil {
		n.writeRangeAdminError(w, err)
		return
	}
	leftDesc, ok := findRangeDesc(snap, leftID)
	if !ok {
		n.writeRangeAdminError(w, fmt.Errorf("%w: range %d", rangedir.ErrRangeNotFound, leftID))
		return
	}
	rightDesc, ok := findRangeDesc(snap, rightID)
	if !ok {
		n.writeRangeAdminError(w, fmt.Errorf("%w: range %d", rangedir.ErrRangeNotFound, rightID))
		return
	}
	if len(leftDesc.EndKey) == 0 || !bytes.Equal(leftDesc.EndKey, rightDesc.StartKey) {
		n.writeRangeAdminError(w, fmt.Errorf("%w: ranges %d and %d are not adjacent", rangedir.ErrInvalidRangeLayout, leftID, rightID))
		return
	}
	if !rangedir.CanMergeAdjacentPolicies(leftDesc, rightDesc) {
		n.writeRangeAdminError(w, fmt.Errorf("%w: cannot merge range %d (home=%q) and range %d (home=%q)",
			rangedir.ErrPlacementAffinityMismatch, leftID, leftDesc.HomeRegion, rightID, rightDesc.HomeRegion))
		return
	}
	if !rangeReplicaSetsEqual(leftDesc, rightDesc) {
		n.writeRangeAdminError(w, fmt.Errorf("%w: ranges %d and %d have mismatched replica sets", rangedir.ErrInvalidRangeLayout, leftID, rightID))
		return
	}

	nextEpoch := max(leftDesc.RangeEpoch, rightDesc.RangeEpoch) + 1
	var barResp rangeExecMergeBarrierResponse
	execReq := rangeExecMergeBarrierRequest{
		Left:           leftDesc,
		Right:          rightDesc,
		NextRangeEpoch: nextEpoch,
	}
	if err := n.execRemoteRangeBarrier(r.Context(), "/v1/ranges/exec-merge-barrier", execReq, &barResp, n.barrierCandidateURLs(leftDesc, rightDesc)); err != nil {
		n.writeRangeAdminError(w, err)
		return
	}

	mergedPub, ver, err := n.commitMergeDescriptorsIdempotent(r.Context(), leftDesc, rightDesc)
	if err != nil {
		n.writeRangeAdminError(w, err)
		return
	}
	if n.rangeCache != nil {
		n.rangeCache.EvictAndApplyHint(leftDesc, mergedPub)
		n.rangeCache.EvictAndApplyHint(rightDesc, mergedPub)
	}
	n.triggerRangeReconcile()
	writeJSON(w, http.StatusOK, rangedir.MergeOutcome{
		Merged:        mergedPub,
		RetiredRight:  rightDesc.RangeID,
		CatalogVer:    ver,
		ApplyDuration: barResp.ApplyDuration,
	})
}

func (n *Node) handleV1RangesExecSplitBarrier(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.MultiRange || n.rangeMgr == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeNotImplemented, "multi-range mode (-multi-range) is not enabled on this node")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}

	rawBody, err := n.readRawAdminBody(w, r, defaultAdminMaxBodyBytes)
	if err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	var req rangeExecSplitBarrierRequest
	if err := decodeSingleJSON(rawBody, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if err := req.Parent.Validate(); err != nil {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid parent descriptor: %v", err))
		return
	}
	newID := rangedir.RangeID(req.NewRangeID)
	if !newID.Valid() || newID == req.Parent.RangeID || req.NextRangeEpoch != req.Parent.RangeEpoch+1 {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "invalid new_range_id or next_range_epoch")
		return
	}

	// Never call writeNotMetaLeaderOrForward here: this endpoint executes ONLY
	// the local data-range barrier step on a writable RolePrimary host.
	parentID := req.Parent.RangeID
	host := n.rangeMgr.Host(parentID)
	if host == nil {
		_ = n.reconcileRangesOnce(r.Context())
		host = n.rangeMgr.Host(parentID)
	}
	if host == nil || host.Role() != virtuallog.RolePrimary {
		writeAPIError(w, http.StatusConflict, errCodeReadOnlyReplica, fmt.Sprintf("node %d is not primary for range %d", n.cfg.NodeID, parentID))
		return
	}

	if host.RangeEpoch() < req.Parent.RangeEpoch {
		_, _ = host.SyncOnce(r.Context())
	}

	splitKey := append([]byte(nil), req.SplitKey...)
	if host.RangeEpoch() == req.NextRangeEpoch {
		childID := newID
		if ps, hasPS := host.PendingSplitBarrier(); hasPS && ps.NextRangeEpoch == req.NextRangeEpoch &&
			rangedir.RangeID(ps.NewRangeID).Valid() && ps.NewRangeID != uint64(parentID) &&
			(len(splitKey) == 0 || bytes.Equal(ps.SplitKey, splitKey)) {
			childID = rangedir.RangeID(ps.NewRangeID)
			splitKey = append([]byte(nil), ps.SplitKey...)
		} else if b, hasB := host.RangeBounds(); hasB && n.rangeMgr.Host(newID) != nil &&
			bytes.Equal(b.StartKey, req.Parent.StartKey) &&
			(len(splitKey) == 0 || bytes.Equal(b.EndKey, splitKey)) &&
			len(b.EndKey) > 0 {
			splitKey = append([]byte(nil), b.EndKey...)
		} else {
			writeAPIError(w, http.StatusConflict, errCodeRangeEpochMismatch, fmt.Sprintf("range %d already at epoch %d with different split state", parentID, host.RangeEpoch()))
			return
		}
		leftDesc, rightDesc := buildSplitChildDescriptors(req.Parent, childID, splitKey, req.NextRangeEpoch)
		if _, err := n.rangeMgr.BootSplitRight(r.Context(), leftDesc, rightDesc); err != nil {
			n.writeRangeAdminError(w, err)
			return
		}
		if n.replicatedTxn != nil {
			n.replicatedTxn.SplitReadTSCache(leftDesc.PartitionID(), rightDesc.PartitionID())
		}
		writeJSON(w, http.StatusOK, rangeExecSplitBarrierResponse{
			Left:      leftDesc,
			Right:     rightDesc,
			SplitKey:  splitKey,
			Recovered: childID != newID,
		})
		return
	}
	if host.RangeEpoch() < req.Parent.RangeEpoch {
		writeAPIError(w, http.StatusConflict, errCodeNotLeader, fmt.Sprintf("node %d range %d is behind epoch %d (actual %d)", n.cfg.NodeID, parentID, req.Parent.RangeEpoch, host.RangeEpoch()))
		return
	}
	if host.RangeEpoch() != req.Parent.RangeEpoch {
		writeAPIError(w, http.StatusConflict, errCodeRangeEpochMismatch, fmt.Sprintf("range %d expected epoch %d, actual %d", parentID, req.Parent.RangeEpoch, host.RangeEpoch()))
		return
	}

	bounds, hasBounds := host.RangeBounds()
	if !hasBounds || !bytes.Equal(bounds.StartKey, req.Parent.StartKey) || !bytes.Equal(bounds.EndKey, req.Parent.EndKey) {
		writeAPIError(w, http.StatusConflict, errCodeRangeEpochMismatch, fmt.Sprintf("range %d bounds mismatch", parentID))
		return
	}
	if len(splitKey) == 0 {
		estKey, found, estErr := replication.EstimateRangeSplitKey(n.rangeMgr.DB(), bounds)
		if estErr != nil {
			n.writeRangeAdminError(w, estErr)
			return
		}
		if !found || len(estKey) == 0 {
			writeAPIError(w, http.StatusConflict, errCodeConflict, fmt.Sprintf("range %d does not contain enough keys to estimate a split key", parentID))
			return
		}
		splitKey = estKey
	}
	if splitKey[0] == 0x00 ||
		bytes.Compare(splitKey, req.Parent.StartKey) <= 0 ||
		rangedir.CompareKeyToRangeEnd(splitKey, req.Parent.EndKey) >= 0 {
		n.writeRangeAdminError(w, fmt.Errorf("%w: splitKey %x outside interior of range %d [%x, %x)",
			rangedir.ErrInvalidRangeLayout, splitKey, parentID, req.Parent.StartKey, req.Parent.EndKey))
		return
	}

	payload := virtuallog.SplitBarrierPayload{
		ParentPartitionID: parentID.PartitionID(),
		NewPartitionID:    newID.PartitionID(),
		NewRangeID:        uint64(newID),
		SplitKey:          append([]byte(nil), splitKey...),
		NextRangeEpoch:    req.NextRangeEpoch,
	}
	applyRes, err := host.ProposeSplitBarrier(r.Context(), payload)
	if err != nil {
		n.writeRangeAdminError(w, err)
		return
	}

	leftDesc, rightDesc := buildSplitChildDescriptors(req.Parent, newID, splitKey, req.NextRangeEpoch)
	if _, err := n.rangeMgr.BootSplitRight(r.Context(), leftDesc, rightDesc); err != nil {
		n.writeRangeAdminError(w, fmt.Errorf("boot split right %d: %w", newID, err))
		return
	}
	if n.replicatedTxn != nil {
		n.replicatedTxn.SplitReadTSCache(leftDesc.PartitionID(), rightDesc.PartitionID())
	}
	writeJSON(w, http.StatusOK, rangeExecSplitBarrierResponse{
		Left:          leftDesc,
		Right:         rightDesc,
		SplitKey:      splitKey,
		ApplyDuration: applyRes.ApplyDuration,
	})
}

func (n *Node) handleV1RangesExecMergeBarrier(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.MultiRange || n.rangeMgr == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeNotImplemented, "multi-range mode (-multi-range) is not enabled on this node")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}

	rawBody, err := n.readRawAdminBody(w, r, defaultAdminMaxBodyBytes)
	if err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	var req rangeExecMergeBarrierRequest
	if err := decodeSingleJSON(rawBody, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if err := req.Left.Validate(); err != nil {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid left descriptor: %v", err))
		return
	}
	if err := req.Right.Validate(); err != nil {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid right descriptor: %v", err))
		return
	}
	wantEpoch := max(req.Left.RangeEpoch, req.Right.RangeEpoch) + 1
	if req.Left.RangeID == req.Right.RangeID ||
		len(req.Left.EndKey) == 0 ||
		!bytes.Equal(req.Left.EndKey, req.Right.StartKey) ||
		req.NextRangeEpoch != wantEpoch {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "invalid merge barrier descriptors or next_range_epoch")
		return
	}
	if !rangedir.CanMergeAdjacentPolicies(req.Left, req.Right) {
		n.writeRangeAdminError(w, fmt.Errorf("%w: cannot merge range %d and range %d", rangedir.ErrPlacementAffinityMismatch, req.Left.RangeID, req.Right.RangeID))
		return
	}
	if !rangeReplicaSetsEqual(req.Left, req.Right) {
		n.writeRangeAdminError(w, fmt.Errorf("%w: ranges %d and %d have mismatched replica sets", rangedir.ErrInvalidRangeLayout, req.Left.RangeID, req.Right.RangeID))
		return
	}

	// Never call writeNotMetaLeaderOrForward here: this endpoint executes ONLY
	// the local data-range freeze/drain + MergeBarrier step on a writable RolePrimary host.
	n.activeExecMerge.Add(1)
	defer n.activeExecMerge.Add(-1)
	leftID := req.Left.RangeID
	rightID := req.Right.RangeID
	leftHost := n.rangeMgr.Host(leftID)
	rightHost := n.rangeMgr.Host(rightID)
	if leftHost == nil || rightHost == nil {
		_ = n.reconcileRangesOnce(r.Context())
		leftHost = n.rangeMgr.Host(leftID)
		rightHost = n.rangeMgr.Host(rightID)
	}

	mergedDesc := req.Left.Clone()
	mergedDesc.EndKey = append([]byte(nil), req.Right.EndKey...)
	mergedDesc.RangeEpoch = req.NextRangeEpoch

	// Idempotent replay check: if MergeBarrier already committed on leftHost
	// (even if rightHost has already been unmounted), return 200 OK cleanly.
	if leftHost != nil && leftHost.Role() == virtuallog.RolePrimary && leftHost.RangeEpoch() == req.NextRangeEpoch {
		if b, hasB := leftHost.RangeBounds(); hasB &&
			bytes.Equal(b.StartKey, mergedDesc.StartKey) &&
			bytes.Equal(b.EndKey, mergedDesc.EndKey) {
			writeJSON(w, http.StatusOK, rangeExecMergeBarrierResponse{Merged: mergedDesc})
			return
		}
		writeAPIError(w, http.StatusConflict, errCodeRangeEpochMismatch, fmt.Sprintf("range %d already at epoch %d with different bounds", leftID, leftHost.RangeEpoch()))
		return
	}

	if leftHost == nil || leftHost.Role() != virtuallog.RolePrimary ||
		rightHost == nil || rightHost.Role() != virtuallog.RolePrimary {
		writeAPIError(w, http.StatusConflict, errCodeReadOnlyReplica, fmt.Sprintf("node %d is not primary for both ranges %d and %d", n.cfg.NodeID, leftID, rightID))
		return
	}

	if leftHost.RangeEpoch() < req.Left.RangeEpoch {
		_, _ = leftHost.SyncOnce(r.Context())
	}
	if rightHost.RangeEpoch() < req.Right.RangeEpoch {
		_, _ = rightHost.SyncOnce(r.Context())
	}
	if leftHost.RangeEpoch() == req.NextRangeEpoch {
		if b, hasB := leftHost.RangeBounds(); hasB &&
			bytes.Equal(b.StartKey, mergedDesc.StartKey) &&
			bytes.Equal(b.EndKey, mergedDesc.EndKey) {
			writeJSON(w, http.StatusOK, rangeExecMergeBarrierResponse{Merged: mergedDesc})
			return
		}
		writeAPIError(w, http.StatusConflict, errCodeRangeEpochMismatch, fmt.Sprintf("range %d already at epoch %d with different bounds", leftID, leftHost.RangeEpoch()))
		return
	}
	if leftHost.RangeEpoch() < req.Left.RangeEpoch || rightHost.RangeEpoch() < req.Right.RangeEpoch {
		writeAPIError(w, http.StatusConflict, errCodeNotLeader, fmt.Sprintf("node %d merge ranges are behind requested epochs: left=%d (want %d) right=%d (want %d)", n.cfg.NodeID, leftHost.RangeEpoch(), req.Left.RangeEpoch, rightHost.RangeEpoch(), req.Right.RangeEpoch))
		return
	}
	if leftHost.RangeEpoch() != req.Left.RangeEpoch || rightHost.RangeEpoch() != req.Right.RangeEpoch {
		writeAPIError(w, http.StatusConflict, errCodeRangeEpochMismatch, fmt.Sprintf("merge epoch mismatch: left=%d (want %d) right=%d (want %d)", leftHost.RangeEpoch(), req.Left.RangeEpoch, rightHost.RangeEpoch(), req.Right.RangeEpoch))
		return
	}

	expectedRightBounds := &replication.RangeBounds{
		StartKey: append([]byte(nil), req.Right.StartKey...),
		EndKey:   append([]byte(nil), req.Right.EndKey...),
	}
	rightSealedWM, err := rightHost.FreezeForMergeWithExpectation(r.Context(), leftID.PartitionID(), uint64(leftID), req.Right.RangeEpoch, expectedRightBounds)
	if err != nil {
		if errors.Is(err, virtuallog.ErrRangeEpochMismatch) {
			writeAPIError(w, http.StatusConflict, errCodeRangeEpochMismatch, err.Error())
			return
		}
		n.writeRangeAdminError(w, err)
		return
	}
	var rightFence hlc.Timestamp
	if n.replicatedTxn != nil {
		rightFence = n.replicatedTxn.CaptureMergeReadFence(rightID.PartitionID())
	}
	payload := virtuallog.MergeBarrierPayload{
		LeftPartitionID:       leftID.PartitionID(),
		RightPartitionID:      rightID.PartitionID(),
		RightRangeID:          uint64(rightID),
		RightStartKey:         append([]byte(nil), req.Right.StartKey...),
		RightEndKey:           append([]byte(nil), req.Right.EndKey...),
		RightSealedEpoch:      rightSealedWM.Epoch,
		RightSealedIndex:      rightSealedWM.Index,
		RightReadFenceWall:    rightFence.WallTime,
		RightReadFenceLogical: rightFence.Logical,
		NextRangeEpoch:        req.NextRangeEpoch,
	}
	applyRes, err := leftHost.ProposeMergeBarrier(r.Context(), payload)
	if err != nil {
		n.writeRangeAdminError(w, err)
		return
	}
	rightHost.MarkMergedInto(applyRes.Merged)
	writeJSON(w, http.StatusOK, rangeExecMergeBarrierResponse{
		Merged:        mergedDesc,
		ApplyDuration: applyRes.ApplyDuration,
	})
}

func buildSplitChildDescriptors(parent rangedir.RangeDescriptor, newID rangedir.RangeID, splitKey []byte, nextEpoch uint64) (rangedir.RangeDescriptor, rangedir.RangeDescriptor) {
	leftDesc := parent.Clone()
	leftDesc.EndKey = append([]byte(nil), splitKey...)
	leftDesc.RangeEpoch = nextEpoch

	rightDesc := parent.Clone()
	rightDesc.RangeID = newID
	rightDesc.StartKey = append([]byte(nil), splitKey...)
	rightDesc.EndKey = append([]byte(nil), parent.EndKey...)
	rightDesc.RangeEpoch = nextEpoch
	return leftDesc, rightDesc
}

func findRangeDesc(snap []rangedir.RangeDescriptor, id rangedir.RangeID) (rangedir.RangeDescriptor, bool) {
	for _, d := range snap {
		if d.RangeID == id {
			return d, true
		}
	}
	return rangedir.RangeDescriptor{}, false
}

func (n *Node) lookupRangeDescriptor(ctx context.Context, id rangedir.RangeID) (rangedir.RangeDescriptor, error) {
	snap, _, err := n.rangeDir.Snapshot(ctx)
	if err != nil {
		return rangedir.RangeDescriptor{}, err
	}
	d, ok := findRangeDesc(snap, id)
	if !ok {
		return rangedir.RangeDescriptor{}, fmt.Errorf("%w: range %d", rangedir.ErrRangeNotFound, id)
	}
	return d, nil
}

func rangeReplicaSetsEqual(a, b rangedir.RangeDescriptor) bool {
	av := append([]uint64(nil), a.Voters...)
	bv := append([]uint64(nil), b.Voters...)
	al := append([]uint64(nil), a.Learners...)
	bl := append([]uint64(nil), b.Learners...)
	slices.Sort(av)
	slices.Sort(bv)
	slices.Sort(al)
	slices.Sort(bl)
	return slices.Equal(av, bv) && slices.Equal(al, bl)
}

func (n *Node) barrierCandidateURLs(descs ...rangedir.RangeDescriptor) []string {
	n.routeMu.RLock()
	peerCopy := make(map[uint64]string, len(n.peerHTTPAddrs))
	for id, u := range n.peerHTTPAddrs {
		peerCopy[id] = u
	}
	n.routeMu.RUnlock()

	selfURL := strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")
	var out []string
	seen := make(map[string]struct{}, len(peerCopy))
	addID := func(id uint64) {
		if id == 0 || id == n.cfg.NodeID {
			return
		}
		u := strings.TrimRight(strings.TrimSpace(peerCopy[id]), "/")
		if u == "" || u == selfURL {
			return
		}
		if _, dup := seen[u]; dup {
			return
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}

	if n.rangeMgr != nil {
		for _, d := range descs {
			addID(n.rangeMgr.RangeLeaderID(d.RangeID))
		}
	}
	for _, d := range descs {
		addID(d.LeaseholderNodeID)
	}
	for _, d := range descs {
		for _, id := range d.Voters {
			addID(id)
		}
	}
	ids := make([]uint64, 0, len(peerCopy))
	for id := range peerCopy {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		addID(id)
	}
	return out
}

func (n *Node) execRemoteRangeBarrier(ctx context.Context, path string, payload any, out any, cands []string) error {
	if len(cands) == 0 {
		return fmt.Errorf("%w: no writable primary peers available for %s", virtuallog.ErrNotLeader, path)
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	limit := n.maxForwardRespBytes
	if limit <= 0 {
		limit = maxForwardResponseBytes
	}

	var lastErr error
	sawNotWritable := false
	for _, baseURL := range cands {
		if err := ctx.Err(); err != nil {
			return err
		}
		req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(baseURL, "/")+path, bytes.NewReader(body))
		if rerr != nil {
			lastErr = rerr
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")

		resp, derr := n.forwardClient.Do(req)
		if derr != nil {
			lastErr = derr
			continue
		}
		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		if int64(len(respBody)) > limit {
			lastErr = fmt.Errorf("barrier response from %s too large", baseURL)
			continue
		}
		if resp.StatusCode == http.StatusOK {
			if out == nil {
				return nil
			}
			if uerr := json.Unmarshal(respBody, out); uerr != nil {
				return fmt.Errorf("decode barrier response from %s: %w", baseURL, uerr)
			}
			return nil
		}

		var apiErr apiErrorResponse
		_ = json.Unmarshal(respBody, &apiErr)
		msg := strings.TrimSpace(apiErr.Error)
		if msg == "" {
			msg = strings.TrimSpace(string(respBody))
		}
		switch resp.StatusCode {
		case http.StatusConflict:
			if apiErr.Code == errCodeReadOnlyReplica || apiErr.Code == errCodeNotLeader {
				sawNotWritable = true
				lastErr = fmt.Errorf("exec %s on %s: HTTP %d (%s): %s", path, baseURL, resp.StatusCode, apiErr.Code, msg)
				continue
			}
			if apiErr.Code == errCodeRangeEpochMismatch {
				return fmt.Errorf("%w: %s", virtuallog.ErrRangeEpochMismatch, msg)
			}
			return fmt.Errorf("%w: %s", controlplane.ErrConflict, msg)
		case http.StatusBadRequest:
			return fmt.Errorf("%w: %s", rangedir.ErrInvalidRangeLayout, msg)
		case http.StatusNotFound:
			sawNotWritable = true
			lastErr = fmt.Errorf("exec %s on %s: HTTP %d: %s", path, baseURL, resp.StatusCode, msg)
			continue
		default:
			lastErr = fmt.Errorf("exec %s on %s: HTTP %d: %s", path, baseURL, resp.StatusCode, msg)
			continue
		}
	}
	if lastErr == nil {
		return fmt.Errorf("%w: no writable primary peer available for %s", virtuallog.ErrNotLeader, path)
	}
	if sawNotWritable {
		return fmt.Errorf("%w: %v", virtuallog.ErrNotLeader, lastErr)
	}
	return lastErr
}

func (n *Node) commitSplitDescriptorsIdempotent(
	ctx context.Context,
	parentDesc rangedir.RangeDescriptor,
	splitKey []byte,
	newID rangedir.RangeID,
) (rangedir.RangeDescriptor, rangedir.RangeDescriptor, uint64, error) {
	left, right, ver, err := n.rangeDir.CommitSplitDescriptors(ctx, parentDesc.RangeID, parentDesc.RangeEpoch, splitKey, newID)
	if err == nil {
		return left, right, ver, nil
	}
	if !errors.Is(err, rangedir.ErrStaleRangeEpoch) && !errors.Is(err, rangedir.ErrInvalidRangeLayout) {
		return rangedir.RangeDescriptor{}, rangedir.RangeDescriptor{}, 0, err
	}
	snap, snapVer, serr := n.rangeDir.Snapshot(ctx)
	if serr != nil {
		return rangedir.RangeDescriptor{}, rangedir.RangeDescriptor{}, 0, err
	}
	l, lok := findRangeDesc(snap, parentDesc.RangeID)
	r, rok := findRangeDesc(snap, newID)
	if lok && rok && bytes.Equal(l.EndKey, splitKey) && bytes.Equal(r.StartKey, splitKey) && l.RangeEpoch >= parentDesc.RangeEpoch+1 {
		return l, r, snapVer, nil
	}
	return rangedir.RangeDescriptor{}, rangedir.RangeDescriptor{}, 0, err
}

func (n *Node) commitMergeDescriptorsIdempotent(
	ctx context.Context,
	leftDesc, rightDesc rangedir.RangeDescriptor,
) (rangedir.RangeDescriptor, uint64, error) {
	merged, ver, err := n.rangeDir.CommitMergeDescriptors(ctx, leftDesc.RangeID, rightDesc.RangeID, leftDesc.RangeEpoch, rightDesc.RangeEpoch)
	if err == nil {
		return merged, ver, nil
	}
	if !errors.Is(err, rangedir.ErrStaleRangeEpoch) && !errors.Is(err, rangedir.ErrRangeNotFound) {
		return rangedir.RangeDescriptor{}, 0, err
	}
	snap, snapVer, serr := n.rangeDir.Snapshot(ctx)
	if serr != nil {
		return rangedir.RangeDescriptor{}, 0, err
	}
	l, lok := findRangeDesc(snap, leftDesc.RangeID)
	_, rok := findRangeDesc(snap, rightDesc.RangeID)
	wantEpoch := max(leftDesc.RangeEpoch, rightDesc.RangeEpoch) + 1
	if lok && !rok && l.RangeEpoch >= wantEpoch && rangedir.CompareRangeEnd(l.EndKey, rightDesc.EndKey) == 0 {
		return l, snapVer, nil
	}
	return rangedir.RangeDescriptor{}, 0, err
}

// --- Multi-range HTTP KV routing (/kv/{key} and /v1/kv/{read,write,delete}) ---

func (n *Node) handleMultiRangeKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "kv key is empty")
		return
	}
	switch r.Method {
	case http.MethodGet:
		n.handleMultiRangeKVGet(w, r, key)
	case http.MethodPut:
		n.handleMultiRangeKVPut(w, r, key)
	case http.MethodDelete:
		n.handleMultiRangeKVDelete(w, r, key)
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
	}
}

func (n *Node) handleMultiRangeKVGet(w http.ResponseWriter, r *http.Request, key string) {
	q := r.URL.Query()
	var opts virtuallog.ReadOptions
	switch strings.ToLower(strings.TrimSpace(q.Get("consistency"))) {
	case "", "eventual":
		opts.Consistency = virtuallog.ReadEventual
	case "session":
		opts.Consistency = virtuallog.ReadSession
	case "linearizable":
		opts.Consistency = virtuallog.ReadLinearizable
	default:
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid consistency %q", q.Get("consistency")))
		return
	}
	if raw := strings.TrimSpace(q.Get("min_epoch")); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid min_epoch %q", raw))
			return
		}
		opts.MinEpoch = v
	} else if raw := strings.TrimSpace(r.Header.Get("X-TreeDB-Epoch")); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid X-TreeDB-Epoch %q", raw))
			return
		}
		opts.MinEpoch = v
	}
	if raw := strings.TrimSpace(q.Get("min_index")); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid min_index %q", raw))
			return
		}
		opts.MinIndex = v
	} else if raw := strings.TrimSpace(r.Header.Get("X-TreeDB-Index")); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid X-TreeDB-Index %q", raw))
			return
		}
		opts.MinIndex = v
	}

	var tokenRangeID rangedir.RangeID
	if rawQ := strings.TrimSpace(q.Get("range_id")); rawQ != "" {
		v, err := strconv.ParseUint(rawQ, 10, 64)
		if err != nil || v == 0 {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid range_id %q", rawQ))
			return
		}
		tokenRangeID = rangedir.RangeID(v)
	}
	if rawH := strings.TrimSpace(r.Header.Get("X-TreeDB-Range-ID")); rawH != "" {
		v, err := strconv.ParseUint(rawH, 10, 64)
		if err != nil || v == 0 {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid X-TreeDB-Range-ID %q", rawH))
			return
		}
		if tokenRangeID != 0 && tokenRangeID != rangedir.RangeID(v) {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("conflicting range_id %d and X-TreeDB-Range-ID %d", tokenRangeID, v))
			return
		}
		tokenRangeID = rangedir.RangeID(v)
	}

	dbKey := makeKVDBKey(key)
	var (
		val       []byte
		found     bool
		appliedWM replication.Watermark
	)
	readFn := func(db *treedb.DB, wm replication.Watermark) error {
		appliedWM = wm
		got, gerr := db.GetAppend(dbKey, nil)
		if gerr != nil {
			if errors.Is(gerr, treedb.ErrKeyNotFound) {
				found = false
				return nil
			}
			return gerr
		}
		found = true
		val = got
		return nil
	}

	var (
		desc rangedir.RangeDescriptor
		err  error
	)
	if opts.Consistency == virtuallog.ReadSession && tokenRangeID != 0 {
		desc, err = n.rangeRouter.ReadKeyForRange(r.Context(), dbKey, tokenRangeID, opts, readFn)
		if err != nil && !errors.Is(err, gateway.ErrSessionRangeChanged) {
			_ = n.reconcileRangesOnce(r.Context())
			desc, err = n.rangeRouter.ReadKeyForRange(r.Context(), dbKey, tokenRangeID, opts, readFn)
		}
		if errors.Is(err, gateway.ErrSessionRangeChanged) {
			if !n.sessionTokenSatisfiedByLineage(desc, tokenRangeID, opts.MinEpoch, opts.MinIndex) {
				// Reconcile once in case local metadata is catching up to the split/merge.
				_ = n.reconcileRangesOnce(r.Context())
			}
			if n.sessionTokenSatisfiedByLineage(desc, tokenRangeID, opts.MinEpoch, opts.MinIndex) {
				// Verified split/merge lineage proves desc already inherited the
				// parent/source cut at or beyond (MinEpoch, MinIndex). Satisfy
				// without waiting on desc's unrelated WAL index.
				desc, err = n.rangeRouter.ReadKeyWithWatermark(r.Context(), dbKey, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, readFn)
			} else {
				writeAPIError(w, http.StatusConflict, errCodeStaleSessionToken,
					fmt.Sprintf("stale session token: token range_id=%d (epoch=%d, index=%d) does not match owning range_id=%d; retry with a fresh token or linearizable read",
						tokenRangeID, opts.MinEpoch, opts.MinIndex, desc.RangeID))
				return
			}
		}
	} else {
		desc, err = n.rangeRouter.ReadKeyWithWatermark(r.Context(), dbKey, opts, readFn)
		if err != nil {
			// Reconcile once if a newly-split range has not finished mounting locally yet.
			_ = n.reconcileRangesOnce(r.Context())
			desc, err = n.rangeRouter.ReadKeyWithWatermark(r.Context(), dbKey, opts, readFn)
		}
	}
	if err != nil {
		writeMappedError(w, err)
		return
	}
	w.Header().Set("X-TreeDB-Range-ID", strconv.FormatUint(uint64(desc.RangeID), 10))
	w.Header().Set("X-TreeDB-Epoch", strconv.FormatUint(appliedWM.Epoch, 10))
	w.Header().Set("X-TreeDB-Index", strconv.FormatUint(appliedWM.Index, 10))
	if !found {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(val)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(val)
}

func watermarkAtOrBefore(reqEpoch, reqIndex, cutEpoch, cutIndex uint64) bool {
	if reqEpoch == 0 && reqIndex == 0 {
		return true
	}
	if reqEpoch != 0 && cutEpoch != 0 {
		if reqEpoch < cutEpoch {
			return true
		}
		if reqEpoch > cutEpoch {
			return false
		}
	}
	return reqIndex <= cutIndex
}

// sessionTokenSatisfiedByLineage reports whether verified persisted split/merge
// metadata in SharedDB proves that currentDesc has already inherited all
// committed writes from tokenRangeID up to (reqEpoch, reqIndex).
func (n *Node) sessionTokenSatisfiedByLineage(
	currentDesc rangedir.RangeDescriptor,
	tokenRangeID rangedir.RangeID,
	reqEpoch, reqIndex uint64,
) bool {
	if n == nil || n.rangeMgr == nil || n.rangeMgr.DB() == nil || !currentDesc.RangeID.Valid() || !tokenRangeID.Valid() {
		return false
	}
	db := n.rangeMgr.DB()
	host := n.rangeMgr.Host(currentDesc.RangeID)
	if host == nil || host.IsRetired() || host.RangeEpoch() < currentDesc.RangeEpoch {
		return false
	}

	// 0. Fast self-contained check: InheritedCuts persisted directly in
	// currentDesc's LocalRangeMeta covers any mixed split+merge history AND
	// transitive split-baseline snapshots without requiring ancestor metadata
	// to exist locally on this node.
	if curMeta, found, err := virtuallog.ReadLocalRangeMeta(db, currentDesc.PartitionID()); err == nil && found && !curMeta.Retired {
		for _, cut := range curMeta.InheritedCuts {
			if cut.RangeID == uint64(tokenRangeID) {
				return watermarkAtOrBefore(reqEpoch, reqIndex, cut.Watermark.Epoch, cut.Watermark.Index)
			}
		}
	}

	// 1. Check split lineage chain (currentDesc <- parent <- ... <- tokenRangeID).
	curPartID := currentDesc.PartitionID()
	for hop := 0; hop < 16; hop++ {
		meta, found, err := virtuallog.ReadLocalRangeMeta(db, curPartID)
		if err != nil || !found || meta.SplitOrigin == nil {
			break
		}
		origin := meta.SplitOrigin
		if meta.RangeEpoch < origin.SplitRangeEpoch {
			break
		}
		if origin.ParentRangeID == uint64(tokenRangeID) {
			return watermarkAtOrBefore(reqEpoch, reqIndex, origin.ParentCutWatermark.Epoch, origin.ParentCutWatermark.Index)
		}
		if origin.ParentPartitionID == "" || origin.ParentPartitionID == curPartID {
			break
		}
		curPartID = origin.ParentPartitionID
	}

	// 2. Check merge lineage (direct or chained: tokenRangeID -> ... -> currentDesc).
	if curMeta, found, err := virtuallog.ReadLocalRangeMeta(db, currentDesc.PartitionID()); err == nil && found && !curMeta.Retired {
		if curMeta.LastMerge != nil && curMeta.LastMerge.RightRangeID == uint64(tokenRangeID) {
			if curMeta.RangeEpoch >= curMeta.LastMerge.NextRangeEpoch &&
				watermarkAtOrBefore(reqEpoch, reqIndex, curMeta.LastMerge.RightSealedEpoch, curMeta.LastMerge.RightSealedIndex) {
				return true
			}
		}
	}
	mergePartID := tokenRangeID.PartitionID()
	for hop := 0; hop < 16; hop++ {
		srcMeta, found, err := virtuallog.ReadLocalRangeMeta(db, mergePartID)
		if err != nil || !found || !srcMeta.Retired || srcMeta.MergedInto == nil {
			break
		}
		if hop == 0 {
			if srcMeta.FrozenForMerge == nil ||
				!watermarkAtOrBefore(reqEpoch, reqIndex, srcMeta.FrozenForMerge.RightSealedEpoch, srcMeta.FrozenForMerge.RightSealedIndex) {
				break
			}
		}
		if srcMeta.MergedInto.RangeID == uint64(currentDesc.RangeID) {
			return true
		}
		nextPartID := srcMeta.MergedInto.PartitionID
		if nextPartID == "" || nextPartID == mergePartID {
			break
		}
		mergePartID = nextPartID
	}
	return false
}

type rangeKVForwardRequest struct {
	Key            []byte `json:"key"`
	Op             string `json:"op"`
	Value          []byte `json:"value,omitempty"`
	IdempotencyKey string `json:"idempotency_key"`
	ExpectedEpoch  uint64 `json:"expected_epoch,omitempty"`
}

const maxMultiRangeKVSubmitRetries = 12

func (n *Node) submitMultiRangeKV(
	ctx context.Context,
	op kvOp,
	key string,
	val []byte,
	idemKey string,
	allowForward bool,
) (virtuallog.AppendResult, rangedir.RangeDescriptor, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	payload, err := encodeKVCommand(op, key, val)
	if err != nil {
		return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
	}
	dbKey := makeKVDBKey(key)
	var lastErr error
	for attempt := 0; attempt <= maxMultiRangeKVSubmitRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
		}
		desc, err := n.rangeCache.Resolve(ctx, dbKey)
		if err != nil {
			return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
		}
		host := n.rangeMgr.Host(desc.RangeID)
		if host != nil && host.Role() == virtuallog.RolePrimary {
			res, perr := host.ProposeWithRangeCheck(ctx, desc.RangeEpoch, dbKey, idemKey, payload, nil)
			if perr == nil {
				return res, desc, nil
			}
			lastErr = perr
			if n.rangeRouter != nil && n.rangeRouter.ApplyMismatchError(desc, perr) {
				nextDesc, ok := n.rangeCache.Lookup(dbKey)
				if !ok || (nextDesc.RangeID == desc.RangeID && nextDesc.RangeEpoch == desc.RangeEpoch) {
					_ = n.rangeCache.Refresh(ctx)
				}
				continue
			}
			if errors.Is(perr, virtuallog.ErrRangeEpochMismatch) ||
				errors.Is(perr, virtuallog.ErrRangeRetired) ||
				errors.Is(perr, virtuallog.ErrPendingBarrierUnpublished) {
				_ = n.rangeCache.Refresh(ctx)
				continue
			}
			if !allowForward || (!errors.Is(perr, virtuallog.ErrNotLeader) && !errors.Is(perr, virtuallog.ErrReadOnlyReplica)) {
				return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, perr
			}
		}
		if !allowForward {
			if lastErr != nil {
				return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, lastErr
			}
			return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, virtuallog.ErrReadOnlyReplica
		}

		// Local node is a follower or non-replica for desc: forward using the
		// typed /v1/ranges/kv-submit endpoint rather than gateway's 0x47-only
		// /v1/gateway/submit receiver.
		res, fwdDesc, ferr := n.forwardMultiRangeKV(ctx, desc, op, key, val, idemKey)
		if ferr == nil {
			return res, fwdDesc, nil
		}
		lastErr = ferr
		if errors.Is(ferr, virtuallog.ErrRangeEpochMismatch) || errors.Is(ferr, rangedir.ErrRangeEpochMismatch) {
			_ = n.rangeCache.Refresh(ctx)
			continue
		}
		return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, ferr
	}
	if lastErr == nil {
		lastErr = virtuallog.ErrRangeEpochMismatch
	}
	return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, lastErr
}

func (n *Node) forwardMultiRangeKV(
	ctx context.Context,
	desc rangedir.RangeDescriptor,
	op kvOp,
	key string,
	val []byte,
	idemKey string,
) (virtuallog.AppendResult, rangedir.RangeDescriptor, error) {
	opName := "put"
	if op == kvOpDelete {
		opName = "delete"
	}
	body, err := json.Marshal(rangeKVForwardRequest{
		Key:            []byte(key),
		Op:             opName,
		Value:          val,
		IdempotencyKey: idemKey,
		ExpectedEpoch:  desc.RangeEpoch,
	})
	if err != nil {
		return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
	}

	cands, _ := (*multiRangeGatewayProvider)(n).PrimaryCandidates(ctx, desc.PartitionID(), false)
	if len(cands) == 0 {
		return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, virtuallog.ErrNotLeader
	}

	var (
		lastErr          error
		sawEpochMismatch bool
	)
	for _, baseURL := range cands {
		req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(baseURL, "/")+"/v1/ranges/kv-submit", bytes.NewReader(body))
		if rerr != nil {
			lastErr = rerr
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		req.Header.Set(headerRangeKVHop, "1")

		resp, derr := n.forwardClient.Do(req)
		if derr != nil {
			lastErr = derr
			continue
		}
		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, defaultAdminMaxBodyBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		if resp.StatusCode == http.StatusOK {
			var kvResp KVWriteResponse
			if uerr := json.Unmarshal(respBody, &kvResp); uerr != nil {
				return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, uerr
			}
			outDesc := desc
			if ridStr := resp.Header.Get("X-TreeDB-Range-ID"); ridStr != "" {
				if rid, perr := strconv.ParseUint(ridStr, 10, 64); perr == nil && rid > 0 {
					outDesc.RangeID = rangedir.RangeID(rid)
				}
			}
			return virtuallog.AppendResult{
				Watermark: kvResp.Watermark,
				Duplicate: kvResp.Duplicate,
			}, outDesc, nil
		}
		if resp.StatusCode == http.StatusConflict {
			var apiErr apiErrorResponse
			_ = json.Unmarshal(respBody, &apiErr)
			if apiErr.Code == errCodeRangeEpochMismatch {
				sawEpochMismatch = true
				lastErr = fmt.Errorf("forward range kv submit to %s: HTTP %d (%s): %s", baseURL, resp.StatusCode, apiErr.Code, strings.TrimSpace(string(respBody)))
				continue
			}
			// Read-only / non-primary / not-leader conflict on this peer:
			// try the next candidate rather than aborting as a stale epoch.
			lastErr = fmt.Errorf("forward range kv submit to %s: HTTP %d (%s): %s", baseURL, resp.StatusCode, apiErr.Code, strings.TrimSpace(string(respBody)))
			continue
		}
		lastErr = fmt.Errorf("forward range kv submit to %s: HTTP %d: %s", baseURL, resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	if sawEpochMismatch {
		return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, virtuallog.ErrRangeEpochMismatch
	}
	if lastErr == nil {
		lastErr = virtuallog.ErrNotLeader
	}
	return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, lastErr
}

func (n *Node) handleV1RangesKVSubmit(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.MultiRange || n.rangeMgr == nil || n.rangeCache == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeNotImplemented, "multi-range mode (-multi-range) is not enabled on this node")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	maxValBytes := n.cfg.MaxBodyBytes
	if maxValBytes <= 0 {
		maxValBytes = defaultMaxBodyBytes
	}
	// forwardMultiRangeKV JSON-encodes Value []byte as base64 (~4/3x expansion).
	// Allow base64(maxValBytes) plus JSON envelope overhead on the wire (with
	// int64 overflow protection), then enforce len(req.Value) <= maxValBytes
	// after decoding.
	const kvForwardOverhead = int64(defaultAdminMaxBodyBytes)
	var maxWireBytes int64
	if maxValBytes > ((math.MaxInt64-kvForwardOverhead-4)/4)*3 {
		maxWireBytes = math.MaxInt64
	} else {
		maxWireBytes = ((maxValBytes+2)/3)*4 + kvForwardOverhead
	}
	rawBody, err := n.readRawAdminBody(w, r, maxWireBytes)
	if err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	var req rangeKVForwardRequest
	if err := decodeSingleJSON(rawBody, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if int64(len(req.Value)) > maxValBytes {
		writeAPIError(w, http.StatusRequestEntityTooLarge, errCodeInvalidRequest, "request body too large")
		return
	}
	if len(req.Key) == 0 || strings.TrimSpace(req.IdempotencyKey) == "" {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "key and idempotency_key are required")
		return
	}
	key := string(req.Key)
	var op kvOp
	switch req.Op {
	case "put":
		op = kvOpPut
	case "delete":
		op = kvOpDelete
	default:
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("unsupported op %q", req.Op))
		return
	}

	dbKey := makeKVDBKey(key)
	desc, err := n.rangeCache.Resolve(r.Context(), dbKey)
	if err != nil {
		n.writeRangeAdminError(w, err)
		return
	}
	if req.ExpectedEpoch > 0 && desc.RangeEpoch < req.ExpectedEpoch {
		// Peer RangeCache may lag a freshly published split/merge; refresh once
		// before rejecting with range_epoch_mismatch.
		_ = n.rangeCache.Refresh(r.Context())
		if refreshed, rerr := n.rangeCache.Resolve(r.Context(), dbKey); rerr == nil {
			desc = refreshed
		}
	}
	if req.ExpectedEpoch > 0 && desc.RangeEpoch != req.ExpectedEpoch {
		writeAPIError(w, http.StatusConflict, errCodeRangeEpochMismatch, fmt.Sprintf("expected range epoch %d != actual %d", req.ExpectedEpoch, desc.RangeEpoch))
		return
	}
	host := n.rangeMgr.Host(desc.RangeID)
	if host == nil || host.Role() != virtuallog.RolePrimary {
		writeAPIError(w, http.StatusConflict, errCodeReadOnlyReplica, fmt.Sprintf("node %d is not primary for range %d", n.cfg.NodeID, desc.RangeID))
		return
	}
	payload, err := encodeKVCommand(op, key, req.Value)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	expectedEpoch := req.ExpectedEpoch
	if expectedEpoch == 0 {
		expectedEpoch = desc.RangeEpoch
	}
	res, err := host.ProposeWithRangeCheck(r.Context(), expectedEpoch, dbKey, req.IdempotencyKey, payload, nil)
	if err != nil {
		if n.rangeRouter != nil {
			n.rangeRouter.ApplyMismatchError(desc, err)
		}
		if errors.Is(err, virtuallog.ErrRangeEpochMismatch) ||
			errors.Is(err, rangedir.ErrRangeEpochMismatch) ||
			errors.Is(err, virtuallog.ErrRangeRetired) ||
			errors.Is(err, virtuallog.ErrPendingBarrierUnpublished) {
			writeAPIError(w, http.StatusConflict, errCodeRangeEpochMismatch, err.Error())
			return
		}
		writeMappedError(w, err)
		return
	}
	w.Header().Set("X-TreeDB-Range-ID", strconv.FormatUint(uint64(desc.RangeID), 10))
	w.Header().Set("X-TreeDB-Epoch", strconv.FormatUint(res.Watermark.Epoch, 10))
	w.Header().Set("X-TreeDB-Index", strconv.FormatUint(res.Watermark.Index, 10))
	writeJSON(w, http.StatusOK, KVWriteResponse{
		Watermark: res.Watermark,
		Duplicate: res.Duplicate,
	})
}

func (n *Node) handleMultiRangeKVPut(w http.ResponseWriter, r *http.Request, key string) {
	r.Body = http.MaxBytesReader(w, r.Body, n.cfg.MaxBodyBytes)
	val, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, errCodeInvalidRequest, "request body too large")
			return
		}
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("read body: %v", err))
		return
	}
	n.proposeMultiRangeKV(w, r, kvOpPut, key, val)
}

func (n *Node) handleMultiRangeKVDelete(w http.ResponseWriter, r *http.Request, key string) {
	n.proposeMultiRangeKV(w, r, kvOpDelete, key, nil)
}

func (n *Node) proposeMultiRangeKV(w http.ResponseWriter, r *http.Request, op kvOp, key string, val []byte) {
	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		idemKey = fmt.Sprintf("auto-%s-%s-%d", n.cfg.OwnerID, n.bootNonce, n.reqSeq.Add(1))
	}
	res, desc, err := n.submitMultiRangeKV(r.Context(), op, key, val, idemKey, r.Header.Get(headerRangeKVHop) == "")
	if err != nil {
		writeMappedError(w, err)
		return
	}
	w.Header().Set("X-TreeDB-Range-ID", strconv.FormatUint(uint64(desc.RangeID), 10))
	w.Header().Set("X-TreeDB-Epoch", strconv.FormatUint(res.Watermark.Epoch, 10))
	w.Header().Set("X-TreeDB-Index", strconv.FormatUint(res.Watermark.Index, 10))
	writeJSON(w, http.StatusOK, KVWriteResponse{
		Watermark: res.Watermark,
		Duplicate: res.Duplicate,
	})
}

func (n *Node) handleMultiRangeV1Read(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJepsenError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req JepsenReadRequest
	if _, ok := n.readJepsenBody(w, r, &req); !ok {
		return
	}
	if req.Key == "" {
		writeJepsenError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	var opts virtuallog.ReadOptions
	switch strings.ToLower(strings.TrimSpace(req.Consistency)) {
	case "", "linearizable":
		opts.Consistency = virtuallog.ReadLinearizable
	case "eventual":
		opts.Consistency = virtuallog.ReadEventual
	default:
		writeJepsenError(w, http.StatusBadRequest, "invalid_consistency", fmt.Sprintf("unsupported consistency %q (expected \"linearizable\" or \"eventual\")", req.Consistency), false)
		return
	}
	ctx, cancel, ok := n.jepsenRequestContext(w, r.Context(), req.TimeoutMS)
	if !ok {
		return
	}
	defer cancel()

	dbKey := makeKVDBKey(req.Key)
	var (
		val   []byte
		found bool
	)
	readFn := func(db *treedb.DB) error {
		got, gerr := db.GetAppend(dbKey, nil)
		if gerr != nil {
			if errors.Is(gerr, treedb.ErrKeyNotFound) {
				found = false
				return nil
			}
			return gerr
		}
		found = true
		val = got
		return nil
	}
	_, err := n.rangeRouter.ReadKey(ctx, dbKey, opts, readFn)
	if err != nil {
		_ = n.reconcileRangesOnce(ctx)
		_, err = n.rangeRouter.ReadKey(ctx, dbKey, opts, readFn)
	}
	if err != nil {
		writeJepsenOpError(w, err, false)
		return
	}
	resp := JepsenReadResponse{Found: found}
	if found {
		resp.Value = string(val)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (n *Node) handleMultiRangeV1Write(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJepsenError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req JepsenWriteRequest
	if _, ok := n.readJepsenBody(w, r, &req); !ok {
		return
	}
	if req.Key == "" {
		writeJepsenError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	ctx, cancel, ok := n.jepsenRequestContext(w, r.Context(), req.TimeoutMS)
	if !ok {
		return
	}
	defer cancel()

	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		idemKey = fmt.Sprintf("jepsen-w-%s-%s-%d", n.cfg.OwnerID, n.bootNonce, n.reqSeq.Add(1))
	}
	if _, _, err := n.submitMultiRangeKV(ctx, kvOpPut, req.Key, []byte(req.Value), idemKey, r.Header.Get(headerRangeKVHop) == ""); err != nil {
		writeJepsenOpError(w, err, true)
		return
	}
	writeJSON(w, http.StatusOK, JepsenWriteResponse{OK: true})
}

func (n *Node) handleMultiRangeV1Delete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJepsenError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req JepsenDeleteRequest
	if _, ok := n.readJepsenBody(w, r, &req); !ok {
		return
	}
	if req.Key == "" {
		writeJepsenError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	ctx, cancel, ok := n.jepsenRequestContext(w, r.Context(), req.TimeoutMS)
	if !ok {
		return
	}
	defer cancel()

	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		idemKey = fmt.Sprintf("jepsen-d-%s-%s-%d", n.cfg.OwnerID, n.bootNonce, n.reqSeq.Add(1))
	}
	if _, _, err := n.submitMultiRangeKV(ctx, kvOpDelete, req.Key, nil, idemKey, r.Header.Get(headerRangeKVHop) == ""); err != nil {
		writeJepsenOpError(w, err, true)
		return
	}
	writeJSON(w, http.StatusOK, JepsenWriteResponse{OK: true})
}
