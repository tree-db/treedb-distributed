package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/txn"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	internalTxnPathPrefix      = "/v1/internal/txn/"
	headerInternalTxnHop       = "X-TreeDB-Txn-Hop"
	maxInternalTxnBodyBytes    = 16 << 20 // 16 MiB
	defaultRemoteScanPageBytes = 4 << 20  // 4 MiB per HTTP scan page (headroom under 16 MiB cap)
	defaultTxnRPCMaxRetries    = 32
	defaultTxnRouteTimeout     = 5 * time.Second
	errCodeTxnNotLeader        = "not_leader"
	errCodeTxnRangeMismatch    = "range_mismatch"
	errCodeTxnUnavailable      = "unavailable"
	errCodeTxnInvalidRequest   = "invalid_request"
)

// --- Internal HTTP/mTLS Wire DTOs for /v1/internal/txn/<op> ---

type internalTxnReadKeyReq struct {
	ShardID string         `json:"shard_id"`
	Txn     *txn.TxnRecord `json:"txn,omitempty"`
	Key     []byte         `json:"key"`
}

type internalTxnReadKeyResp struct {
	Value    []byte               `json:"value,omitempty"`
	Found    bool                 `json:"found,omitempty"`
	CommitTS hlc.Timestamp        `json:"commit_ts,omitempty"`
	TxnErr   *txn.EncodedTxnError `json:"txn_err,omitempty"`
}

type internalTxnScanSpanReq struct {
	ShardID    string         `json:"shard_id"`
	Txn        *txn.TxnRecord `json:"txn,omitempty"`
	Start      []byte         `json:"start,omitempty"`
	End        []byte         `json:"end,omitempty"`
	MaxBytes   int            `json:"max_bytes,omitempty"`
	MaxEntries int            `json:"max_entries,omitempty"`
}

type internalTxnScanSpanResp struct {
	Entries   []txn.KVEntry        `json:"entries,omitempty"`
	NextStart []byte               `json:"next_start,omitempty"`
	More      bool                 `json:"more,omitempty"`
	TxnErr    *txn.EncodedTxnError `json:"txn_err,omitempty"`
}

type internalTxnRefreshReadSpansReq struct {
	ShardID  string        `json:"shard_id"`
	TxnID    txn.TxnID     `json:"txn_id"`
	ReadTS   hlc.Timestamp `json:"read_ts"`
	CommitTS hlc.Timestamp `json:"commit_ts"`
	Keys     [][]byte      `json:"keys,omitempty"`
	Spans    []txn.KeySpan `json:"spans,omitempty"`
}

type internalTxnSimpleResp struct {
	TxnErr *txn.EncodedTxnError `json:"txn_err,omitempty"`
}

type internalTxnStageIntentBatchReq struct {
	ShardID     string            `json:"shard_id"`
	Txn         *txn.TxnRecord    `json:"txn"`
	Intents     []txn.WriteIntent `json:"intents"`
	StageAnchor bool              `json:"stage_anchor,omitempty"`
}

type internalTxnCommitTSResp struct {
	CommitTS hlc.Timestamp        `json:"commit_ts,omitempty"`
	TxnErr   *txn.EncodedTxnError `json:"txn_err,omitempty"`
}

type internalTxnCommitSingleRangeReq struct {
	ShardID   string            `json:"shard_id"`
	Txn       *txn.TxnRecord    `json:"txn"`
	Writes    []txn.WriteIntent `json:"writes"`
	ReadKeys  [][]byte          `json:"read_keys,omitempty"`
	ReadSpans []txn.KeySpan     `json:"read_spans,omitempty"`
}

type internalTxnResolveIntentBatchReq struct {
	ShardID  string        `json:"shard_id"`
	TxnID    txn.TxnID     `json:"txn_id"`
	State    txn.TxnState  `json:"state"`
	CommitTS hlc.Timestamp `json:"commit_ts,omitempty"`
	Keys     [][]byte      `json:"keys"`
}

type internalTxnProbeOrPreventReq struct {
	ShardID  string        `json:"shard_id"`
	TxnID    txn.TxnID     `json:"txn_id"`
	Key      []byte        `json:"key"`
	CommitTS hlc.Timestamp `json:"commit_ts"`
}

type internalTxnProbeOrPreventResp struct {
	Status txn.ProbeIntentStatus `json:"status"`
	TxnErr *txn.EncodedTxnError  `json:"txn_err,omitempty"`
}

type internalTxnFinalizeStagingReq struct {
	ShardID       string        `json:"shard_id"`
	AnchorKey     []byte        `json:"anchor_key"`
	TxnID         txn.TxnID     `json:"txn_id"`
	State         txn.TxnState  `json:"state"`
	CommitTS      hlc.Timestamp `json:"commit_ts,omitempty"`
	ExpectedEpoch uint32        `json:"expected_epoch,omitempty"`
}

type internalTxnPushReq struct {
	ShardID      string         `json:"shard_id"`
	Pusher       *txn.TxnRecord `json:"pusher,omitempty"`
	AnchorKey    []byte         `json:"anchor_key"`
	TxnID        txn.TxnID      `json:"txn_id"`
	Now          hlc.Timestamp  `json:"now,omitempty"`
	TTL          time.Duration  `json:"ttl,omitempty"`
	FenceMissing bool           `json:"fence_missing,omitempty"`
}

type internalTxnRecordResp struct {
	Record txn.TxnRecord        `json:"record"`
	TxnErr *txn.EncodedTxnError `json:"txn_err,omitempty"`
}

type internalTxnRoutingError struct {
	Code      string                            `json:"code"`
	Error     string                            `json:"error"`
	LeaderID  uint64                            `json:"leader_id,omitempty"`
	LeaderURL string                            `json:"leader_url,omitempty"`
	Left      *virtuallog.RangeBoundsDescriptor `json:"left,omitempty"`
	Right     *virtuallog.RangeBoundsDescriptor `json:"right,omitempty"`
	Merged    *virtuallog.RangeBoundsDescriptor `json:"merged,omitempty"`
}

// --- Node helpers for multi-range replicated transactions ---

func (n *Node) boundsForRangePartition(partID string) (replication.RangeBounds, bool) {
	if n == nil || n.rangeMgr == nil || partID == "" {
		return replication.RangeBounds{}, false
	}
	if h := n.rangeMgr.HostByPartitionID(partID); h != nil {
		return h.RangeBounds()
	}
	if db := n.rangeMgr.DB(); db != nil {
		if meta, found, err := virtuallog.ReadLocalRangeMeta(db, partID); err == nil && found {
			return meta.Bounds, true
		}
	}
	return replication.RangeBounds{}, false
}

func (n *Node) isLocalRangeLeaderByPartition(partID string) (bool, uint64) {
	if n == nil || n.rangeMgr == nil || partID == "" {
		return false, 0
	}
	h := n.rangeMgr.HostByPartitionID(partID)
	if h == nil || h.Role() != virtuallog.RolePrimary || h.IsRetired() {
		return false, 0
	}
	leadID, term := n.rangeMgr.RangeLeaderAndTermByPartitionID(partID)
	if leadID != n.cfg.NodeID {
		return false, 0
	}
	if wm, err := h.Watermark(); err == nil && wm.Term > term {
		term = wm.Term
	}
	return true, term
}

func (n *Node) localRangeLeaderHost(rangeID rangedir.RangeID) (*virtuallog.PartitionHost, bool) {
	if n == nil || n.rangeMgr == nil || !rangeID.Valid() {
		return nil, false
	}
	h := n.rangeMgr.Host(rangeID)
	if h == nil || h.Role() != virtuallog.RolePrimary || h.IsRetired() {
		return nil, false
	}
	if n.rangeMgr.RangeLeaderID(rangeID) != n.cfg.NodeID {
		return nil, false
	}
	return h, true
}

func parseShardRangeID(shardID string) (rangedir.RangeID, error) {
	s := strings.TrimSpace(shardID)
	if s == "" {
		return 0, fmt.Errorf("%w: empty shard ID", txn.ErrInvalidConfig)
	}
	s = strings.TrimPrefix(s, "range-")
	id, err := strconv.ParseUint(s, 10, 64)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("%w: invalid shard ID %q", txn.ErrInvalidConfig, shardID)
	}
	return rangedir.RangeID(id), nil
}

// wrapInternalTxn enforces mTLS RoleNode authorization on /v1/internal/txn/*
// whenever TLS client-cert auth or a cluster CA is configured.
func (n *Node) wrapInternalTxn(next http.HandlerFunc) http.HandlerFunc {
	if !n.tls.enabled() {
		return next
	}
	enforcePeer := n.tls.requireClientCert || n.tls.hasCA()
	mw := tlsconfig.RequireRoleMiddleware(enforcePeer, tlsconfig.RoleNode)
	protected := mw(next)
	return protected.ServeHTTP
}

func (n *Node) handleInternalTxn(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.MultiRange || n.replicatedTxn == nil || n.shardRPC == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeNotImplemented, "multi-range transactions are not enabled on this node")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeTxnInvalidRequest, "POST required")
		return
	}

	op := strings.TrimPrefix(r.URL.Path, internalTxnPathPrefix)
	maxBytes := max(n.cfg.MaxBodyBytes, int64(maxInternalTxnBodyBytes))
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeBodyDecodeError(w, err)
		return
	}

	switch op {
	case "read-key":
		var req internalTxnReadKeyReq
		if err := decodeSingleJSON(raw, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		host, ok := n.requireLocalTxnLeader(w, req.ShardID)
		if !ok {
			return
		}
		val, found, ts, err := n.replicatedTxn.ExecuteReadKey(r.Context(), host, n.shardRPC, req.Txn, req.Key)
		if n.writeInternalTxnRoutingErr(w, req.ShardID, err) {
			return
		}
		writeJSON(w, http.StatusOK, internalTxnReadKeyResp{
			Value:    val,
			Found:    found,
			CommitTS: ts,
			TxnErr:   txn.EncodeTxnError(err),
		})

	case "scan-span":
		var req internalTxnScanSpanReq
		if err := decodeSingleJSON(raw, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		host, ok := n.requireLocalTxnLeader(w, req.ShardID)
		if !ok {
			return
		}
		pageBytes := req.MaxBytes
		if pageBytes <= 0 || pageBytes > defaultRemoteScanPageBytes {
			pageBytes = defaultRemoteScanPageBytes
		}
		entries, nextStart, more, err := n.replicatedTxn.ExecuteScanSpanPageLimit(r.Context(), host, n.shardRPC, req.Txn, req.Start, req.End, pageBytes, req.MaxEntries)
		if n.writeInternalTxnRoutingErr(w, req.ShardID, err) {
			return
		}
		writeJSON(w, http.StatusOK, internalTxnScanSpanResp{
			Entries:   entries,
			NextStart: nextStart,
			More:      more,
			TxnErr:    txn.EncodeTxnError(err),
		})

	case "refresh-read-spans":
		var req internalTxnRefreshReadSpansReq
		if err := decodeSingleJSON(raw, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		host, ok := n.requireLocalTxnLeader(w, req.ShardID)
		if !ok {
			return
		}
		err := n.replicatedTxn.ExecuteRefreshReadSpans(r.Context(), host, n.shardRPC, req.TxnID, req.ReadTS, req.CommitTS, req.Keys, req.Spans)
		if n.writeInternalTxnRoutingErr(w, req.ShardID, err) {
			return
		}
		writeJSON(w, http.StatusOK, internalTxnSimpleResp{TxnErr: txn.EncodeTxnError(err)})

	case "stage-intent-batch":
		var req internalTxnStageIntentBatchReq
		if err := decodeSingleJSON(raw, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		host, ok := n.requireLocalTxnLeader(w, req.ShardID)
		if !ok {
			return
		}
		ts, err := n.replicatedTxn.ExecuteStageIntentBatch(r.Context(), host, n.shardRPC, req.Txn, req.Intents, req.StageAnchor)
		if n.writeInternalTxnRoutingErr(w, req.ShardID, err) {
			return
		}
		writeJSON(w, http.StatusOK, internalTxnCommitTSResp{
			CommitTS: ts,
			TxnErr:   txn.EncodeTxnError(err),
		})

	case "commit-single-range":
		var req internalTxnCommitSingleRangeReq
		if err := decodeSingleJSON(raw, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		// Outcome-only lookup for retired/unmounted partitions: if a lost-reply
		// 1PC retry arrives after the original right range was retired by a
		// merge, return the durable committed CommitTS immediately without
		// admitting new writes or returning ErrWriteTooOld.
		if req.Txn != nil && !req.Txn.ID.IsZero() {
			if rangeID, perr := parseShardRangeID(req.ShardID); perr == nil {
				if _, isLead := n.localRangeLeaderHost(rangeID); !isLead {
					existing := n.rangeMgr.Host(rangeID)
					retiredOrGone := (existing != nil && existing.IsRetired()) ||
						(existing == nil && n.rangeCache != nil && !n.rangeExistsInCache(rangeID))
					if retiredOrGone {
						if prevTS, found, lerr := n.replicatedTxn.LookupCommitted1PC(rangeID.PartitionID(), req.Txn.ID); lerr == nil && found {
							writeJSON(w, http.StatusOK, internalTxnCommitTSResp{CommitTS: prevTS})
							return
						}
					}
				}
			}
		}
		host, ok := n.requireLocalTxnLeader(w, req.ShardID)
		if !ok {
			return
		}
		hasRemoteReads := req.Txn != nil && len(req.Txn.Participants) > 0
		ts, err := n.replicatedTxn.ExecuteCommitSingleRange(r.Context(), host, n.shardRPC, req.Txn, req.Writes, req.ReadKeys, req.ReadSpans, hasRemoteReads)
		if n.writeInternalTxnRoutingErr(w, req.ShardID, err) {
			return
		}
		writeJSON(w, http.StatusOK, internalTxnCommitTSResp{
			CommitTS: ts,
			TxnErr:   txn.EncodeTxnError(err),
		})

	case "resolve-intent-batch":
		var req internalTxnResolveIntentBatchReq
		if err := decodeSingleJSON(raw, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		host, ok := n.requireLocalTxnLeader(w, req.ShardID)
		if !ok {
			return
		}
		err := n.replicatedTxn.ExecuteResolveIntentBatch(r.Context(), host, req.TxnID, req.State, req.CommitTS, req.Keys)
		if n.writeInternalTxnRoutingErr(w, req.ShardID, err) {
			return
		}
		writeJSON(w, http.StatusOK, internalTxnSimpleResp{TxnErr: txn.EncodeTxnError(err)})

	case "probe-or-prevent-intent":
		var req internalTxnProbeOrPreventReq
		if err := decodeSingleJSON(raw, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		host, ok := n.requireLocalTxnLeader(w, req.ShardID)
		if !ok {
			return
		}
		st, err := n.replicatedTxn.ExecuteProbeOrPreventIntent(r.Context(), host, req.TxnID, req.Key, req.CommitTS)
		if n.writeInternalTxnRoutingErr(w, req.ShardID, err) {
			return
		}
		writeJSON(w, http.StatusOK, internalTxnProbeOrPreventResp{
			Status: st,
			TxnErr: txn.EncodeTxnError(err),
		})

	case "finalize-staging-record":
		var req internalTxnFinalizeStagingReq
		if err := decodeSingleJSON(raw, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		host, ok := n.requireLocalTxnLeader(w, req.ShardID)
		if !ok {
			return
		}
		rec, err := n.replicatedTxn.ExecuteFinalizeStagingRecord(r.Context(), host, req.AnchorKey, req.TxnID, req.State, req.CommitTS, req.ExpectedEpoch)
		if n.writeInternalTxnRoutingErr(w, req.ShardID, err) {
			return
		}
		writeJSON(w, http.StatusOK, internalTxnRecordResp{
			Record: rec,
			TxnErr: txn.EncodeTxnError(err),
		})

	case "push-txn-record":
		var req internalTxnPushReq
		if err := decodeSingleJSON(raw, &req); err != nil {
			writeBodyDecodeError(w, err)
			return
		}
		host, ok := n.requireLocalTxnLeader(w, req.ShardID)
		if !ok {
			return
		}
		execCtx := r.Context()
		if req.FenceMissing {
			execCtx = txn.WithFenceMissing(execCtx)
		}
		rec, err := n.replicatedTxn.ExecutePushTxnRecord(execCtx, host, req.Pusher, req.AnchorKey, req.TxnID, req.Now, req.TTL)
		if n.writeInternalTxnRoutingErr(w, req.ShardID, err) {
			return
		}
		writeJSON(w, http.StatusOK, internalTxnRecordResp{
			Record: rec,
			TxnErr: txn.EncodeTxnError(err),
		})

	default:
		writeAPIError(w, http.StatusNotFound, errCodeNotFound, fmt.Sprintf("unknown internal txn op %q", op))
	}
}

func (n *Node) rangeExistsInCache(rangeID rangedir.RangeID) bool {
	if n == nil || n.rangeCache == nil || !rangeID.Valid() {
		return false
	}
	for _, d := range n.rangeCache.Snapshot() {
		if d.RangeID == rangeID {
			return true
		}
	}
	return false
}

func (n *Node) requireLocalTxnLeader(w http.ResponseWriter, shardID string) (*virtuallog.PartitionHost, bool) {
	rangeID, err := parseShardRangeID(shardID)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, errCodeTxnInvalidRequest, err.Error())
		return nil, false
	}
	host, isLead := n.localRangeLeaderHost(rangeID)
	if isLead {
		return host, true
	}
	if n.replicatedTxn != nil {
		n.replicatedTxn.MarkNotLeader(rangeID.PartitionID())
	}
	// If the range is mounted locally and retired — OR has already been
	// unmounted and removed from the range catalog after a merge retirement —
	// report range_mismatch so callers immediately refresh RangeCache and
	// re-route instead of spinning on an obsolete shard ID.
	existing := n.rangeMgr.Host(rangeID)
	if existing != nil && existing.IsRetired() {
		writeJSON(w, http.StatusConflict, internalTxnRoutingError{
			Code:  errCodeTxnRangeMismatch,
			Error: fmt.Sprintf("range %d is retired on node %d", rangeID, n.cfg.NodeID),
		})
		return nil, false
	}
	if existing == nil && n.rangeCache != nil {
		if !n.rangeExistsInCache(rangeID) {
			rctx, rcancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = n.rangeCache.Refresh(rctx)
			rcancel()
			if n.rangeCache.Len() > 0 && !n.rangeExistsInCache(rangeID) {
				writeJSON(w, http.StatusConflict, internalTxnRoutingError{
					Code:  errCodeTxnRangeMismatch,
					Error: fmt.Sprintf("range %d is no longer present in range catalog on node %d", rangeID, n.cfg.NodeID),
				})
				return nil, false
			}
		}
	}
	leaderID := n.rangeMgr.RangeLeaderID(rangeID)
	leaderURL := n.resolvePeerHTTPURL(leaderID)
	status := http.StatusConflict
	if leaderID == 0 {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, internalTxnRoutingError{
		Code:      errCodeTxnNotLeader,
		Error:     fmt.Sprintf("node %d is not leader for range %d (leader=%d)", n.cfg.NodeID, rangeID, leaderID),
		LeaderID:  leaderID,
		LeaderURL: leaderURL,
	})
	return nil, false
}

func (n *Node) writeInternalTxnRoutingErr(w http.ResponseWriter, shardID string, err error) bool {
	if err == nil {
		return false
	}
	var epochErr *virtuallog.RangeEpochMismatchError
	if errors.As(err, &epochErr) {
		left := epochErr.Left
		writeJSON(w, http.StatusConflict, internalTxnRoutingError{
			Code:   errCodeTxnRangeMismatch,
			Error:  err.Error(),
			Left:   &left,
			Right:  epochErr.Right,
			Merged: epochErr.Merged,
		})
		return true
	}
	if errors.Is(err, txn.ErrOutOfRangeBounds) ||
		errors.Is(err, replication.ErrOutOfRangeBounds) ||
		errors.Is(err, virtuallog.ErrRangeEpochMismatch) ||
		errors.Is(err, virtuallog.ErrRangeRetired) ||
		errors.Is(err, virtuallog.ErrPendingBarrierUnpublished) {
		writeJSON(w, http.StatusConflict, internalTxnRoutingError{
			Code:  errCodeTxnRangeMismatch,
			Error: err.Error(),
		})
		return true
	}
	if errors.Is(err, virtuallog.ErrNotLeader) ||
		errors.Is(err, virtuallog.ErrReadOnlyReplica) ||
		errors.Is(err, virtuallog.ErrFenced) ||
		errors.Is(err, virtuallog.ErrEpochSealed) {
		var leaderID uint64
		var leaderURL string
		if rangeID, perr := parseShardRangeID(shardID); perr == nil {
			leaderID = n.rangeMgr.RangeLeaderID(rangeID)
			leaderURL = n.resolvePeerHTTPURL(leaderID)
		}
		var nlErr *virtuallog.NotLeaderError
		if errors.As(err, &nlErr) && nlErr.LeaderHint != "" && leaderURL == "" {
			if resolved, ok := (*multiRangeGatewayProvider)(n).ResolveLeaderHint(context.Background(), shardID, nlErr.LeaderHint); ok {
				leaderURL = resolved
			}
		}
		writeJSON(w, http.StatusConflict, internalTxnRoutingError{
			Code:      errCodeTxnNotLeader,
			Error:     err.Error(),
			LeaderID:  leaderID,
			LeaderURL: leaderURL,
		})
		return true
	}
	if errors.Is(err, virtuallog.ErrClosed) || errors.Is(err, virtuallog.ErrNoActiveLoglet) {
		writeJSON(w, http.StatusServiceUnavailable, internalTxnRoutingError{
			Code:  errCodeTxnUnavailable,
			Error: err.Error(),
		})
		return true
	}
	return false
}

// --- clusterShardRPC: Inter-Node HTTP/mTLS txn.ShardRPC ---

type clusterShardRPC struct {
	node          *Node
	leaderHints   sync.Map // shardID -> *atomic.Pointer[string]
	scanPageBytes atomic.Int64
}

func (r *clusterShardRPC) remoteScanPageBytes() int {
	if r != nil {
		if v := r.scanPageBytes.Load(); v > 0 {
			return int(v)
		}
	}
	return defaultRemoteScanPageBytes
}

var _ txn.ShardRPC = (*clusterShardRPC)(nil)

func newClusterShardRPC(n *Node) *clusterShardRPC {
	return &clusterShardRPC{node: n}
}

func (r *clusterShardRPC) cachedLeaderURL(shardID string) string {
	if raw, ok := r.leaderHints.Load(shardID); ok {
		if p := raw.(*atomic.Pointer[string]).Load(); p != nil {
			return *p
		}
	}
	return ""
}

func (r *clusterShardRPC) storeLeaderURL(shardID, rawURL string) {
	if shardID == "" {
		return
	}
	u := strings.TrimRight(strings.TrimSpace(rawURL), "/")
	slotAny, _ := r.leaderHints.LoadOrStore(shardID, &atomic.Pointer[string]{})
	slot := slotAny.(*atomic.Pointer[string])
	if u == "" {
		slot.Store(nil)
		return
	}
	slot.Store(&u)
}

func (r *clusterShardRPC) refreshRangeCache(ctx context.Context) error {
	if r.node == nil || r.node.rangeCache == nil {
		return virtuallog.ErrClosed
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), defaultTxnRouteTimeout)
		defer cancel()
	}
	err := r.node.rangeCache.Refresh(ctx)
	if err == nil && r.node.rangeCache.Len() > 0 {
		return nil
	}
	_ = r.node.reconcileRangesOnce(ctx)
	if r.node.rangeCache.Len() > 0 {
		return nil
	}
	return r.node.rangeCache.Refresh(ctx)
}

func (r *clusterShardRPC) RouteKey(key []byte) (string, error) {
	if r == nil || r.node == nil || r.node.rangeCache == nil {
		return "", virtuallog.ErrClosed
	}
	if desc, ok := r.node.rangeCache.Lookup(key); ok {
		return desc.PartitionID(), nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultTxnRouteTimeout)
	defer cancel()
	if err := r.refreshRangeCache(ctx); err != nil {
		return "", err
	}
	if desc, ok := r.node.rangeCache.Lookup(key); ok {
		return desc.PartitionID(), nil
	}
	return "", fmt.Errorf("%w: key %x", rangedir.ErrRangeNotFound, key)
}

func (r *clusterShardRPC) RouteSpan(start, end []byte) ([]txn.ShardRoute, error) {
	if r == nil || r.node == nil || r.node.rangeCache == nil {
		return nil, virtuallog.ErrClosed
	}
	descs, complete := r.node.rangeCache.LookupSpan(start, end)
	if !complete {
		ctx, cancel := context.WithTimeout(context.Background(), defaultTxnRouteTimeout)
		err := r.refreshRangeCache(ctx)
		cancel()
		if err != nil {
			return nil, err
		}
		descs, complete = r.node.rangeCache.LookupSpan(start, end)
		if !complete {
			return nil, fmt.Errorf("%w: incomplete range span [%x, %x)", rangedir.ErrRangeNotFound, start, end)
		}
	}
	routes := make([]txn.ShardRoute, 0, len(descs))
	for _, d := range descs {
		subStart := start
		if len(d.StartKey) > 0 && (len(subStart) == 0 || bytes.Compare(d.StartKey, subStart) > 0) {
			subStart = d.StartKey
		}
		subEnd := end
		if len(d.EndKey) > 0 && (len(subEnd) == 0 || bytes.Compare(d.EndKey, subEnd) < 0) {
			subEnd = d.EndKey
		}
		routes = append(routes, txn.ShardRoute{
			ShardID: d.PartitionID(),
			Start:   bytes.Clone(subStart),
			End:     bytes.Clone(subEnd),
		})
	}
	return routes, nil
}

func (r *clusterShardRPC) peerCandidates(shardID string, rangeID rangedir.RangeID) []string {
	n := r.node
	selfURL := strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")

	n.routeMu.RLock()
	peerCopy := make(map[uint64]string, len(n.peerHTTPAddrs))
	for id, u := range n.peerHTTPAddrs {
		peerCopy[id] = u
	}
	n.routeMu.RUnlock()

	var out []string
	seen := make(map[string]struct{}, len(peerCopy)+2)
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

	if n.rangeMgr != nil && rangeID.Valid() {
		if lid := n.rangeMgr.RangeLeaderID(rangeID); lid != 0 && lid != n.cfg.NodeID {
			if u, ok := peerCopy[lid]; ok {
				add(u)
			}
		}
	}
	if hint := r.cachedLeaderURL(shardID); hint != "" {
		add(hint)
	}
	if n.rangeCache != nil && rangeID.Valid() {
		for _, d := range n.rangeCache.Snapshot() {
			if d.RangeID == rangeID && d.LeaseholderNodeID != 0 && d.LeaseholderNodeID != n.cfg.NodeID {
				if u, ok := peerCopy[d.LeaseholderNodeID]; ok {
					add(u)
				}
				break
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
	return out
}

func (r *clusterShardRPC) applyRangeHints(shardID string, left, right, merged *virtuallog.RangeBoundsDescriptor) {
	if r.node == nil || r.node.rangeCache == nil {
		return
	}
	var stale rangedir.RangeDescriptor
	if rangeID, err := parseShardRangeID(shardID); err == nil {
		for _, d := range r.node.rangeCache.Snapshot() {
			if d.RangeID == rangeID {
				stale = d
				break
			}
		}
	}
	toDesc := func(d *virtuallog.RangeBoundsDescriptor) (rangedir.RangeDescriptor, bool) {
		if d == nil || d.RangeID == 0 || d.RangeEpoch == 0 {
			return rangedir.RangeDescriptor{}, false
		}
		cp := stale.Clone()
		cp.RangeID = rangedir.RangeID(d.RangeID)
		cp.StartKey = bytes.Clone(d.Bounds.StartKey)
		cp.EndKey = bytes.Clone(d.Bounds.EndKey)
		cp.RangeEpoch = d.RangeEpoch
		return cp, true
	}
	if md, ok := toDesc(merged); ok {
		r.node.rangeCache.EvictAndApplyHint(stale, md)
		return
	}
	if ld, ok := toDesc(left); ok {
		r.node.rangeCache.EvictAndApplyHint(stale, ld)
	}
	if rd, ok := toDesc(right); ok {
		r.node.rangeCache.ApplyHint(rd)
	}
}

type txnRouteRetryErr struct {
	notLeader     bool
	rangeMismatch bool
	leaderURL     string
	cause         error
}

func (e *txnRouteRetryErr) Error() string { return e.cause.Error() }
func (e *txnRouteRetryErr) Unwrap() error { return e.cause }

func isLocalNotLeaderErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, virtuallog.ErrNotLeader) ||
		errors.Is(err, virtuallog.ErrReadOnlyReplica) ||
		errors.Is(err, virtuallog.ErrFenced) ||
		errors.Is(err, virtuallog.ErrEpochSealed) ||
		errors.Is(err, virtuallog.ErrNoActiveLoglet)
}

func isLocalRangeMismatchErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, txn.ErrOutOfRangeBounds) ||
		errors.Is(err, replication.ErrOutOfRangeBounds) ||
		errors.Is(err, virtuallog.ErrRangeEpochMismatch) ||
		errors.Is(err, virtuallog.ErrRangeRetired) ||
		errors.Is(err, virtuallog.ErrPendingBarrierUnpublished)
}

func (r *clusterShardRPC) postPeerTxn(ctx context.Context, shardID, peerURL, op string, reqBody any, respOut any) error {
	rawReq, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(peerURL, "/")+internalTxnPathPrefix+op, bytes.NewReader(rawReq))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set(headerInternalTxnHop, "1")

	resp, err := r.node.forwardClient.Do(req)
	if err != nil {
		return &txnRouteRetryErr{notLeader: true, cause: err}
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	limit := int64(maxInternalTxnBodyBytes)
	if r.node.maxForwardRespBytes > limit {
		limit = r.node.maxForwardRespBytes
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if readErr != nil {
		return &txnRouteRetryErr{notLeader: true, cause: readErr}
	}
	if int64(len(body)) > limit {
		return fmt.Errorf("txn rpc %s: response exceeded %d bytes", op, limit)
	}

	if resp.StatusCode == http.StatusOK {
		if respOut != nil {
			if err := json.Unmarshal(body, respOut); err != nil {
				return fmt.Errorf("txn rpc %s decode: %w", op, err)
			}
		}
		return nil
	}

	var routeErr internalTxnRoutingError
	if json.Unmarshal(body, &routeErr) == nil && routeErr.Code != "" {
		switch routeErr.Code {
		case errCodeTxnRangeMismatch:
			r.applyRangeHints(shardID, routeErr.Left, routeErr.Right, routeErr.Merged)
			return &txnRouteRetryErr{
				rangeMismatch: true,
				cause:         fmt.Errorf("%w: %s", txn.ErrOutOfRangeBounds, routeErr.Error),
			}
		case errCodeTxnNotLeader, errCodeTxnUnavailable:
			var leaderURL string
			if routeErr.LeaderURL != "" {
				if resolved, ok := (*multiRangeGatewayProvider)(r.node).ResolveLeaderHint(ctx, shardID, routeErr.LeaderURL); ok {
					leaderURL = resolved
				}
			} else if routeErr.LeaderID != 0 {
				leaderURL = r.node.resolvePeerHTTPURL(routeErr.LeaderID)
			}
			return &txnRouteRetryErr{
				notLeader: true,
				leaderURL: leaderURL,
				cause:     fmt.Errorf("%w: %s", virtuallog.ErrNotLeader, routeErr.Error),
			}
		}
	}

	if resp.StatusCode == http.StatusConflict || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusGatewayTimeout {
		return &txnRouteRetryErr{
			notLeader: true,
			cause:     fmt.Errorf("txn rpc %s http %d: %s", op, resp.StatusCode, strings.TrimSpace(string(body))),
		}
	}
	return fmt.Errorf("txn rpc %s http %d: %s", op, resp.StatusCode, strings.TrimSpace(string(body)))
}

func (r *clusterShardRPC) callShard(
	ctx context.Context,
	shardID string,
	rerouteKey []byte,
	op string,
	localFn func(host *virtuallog.PartitionHost) error,
	buildReq func(curShardID string) any,
	respOut any,
	extractTxnErr func() *txn.EncodedTxnError,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	curShardID := shardID
	var lastErr error

	for attempt := 0; attempt < defaultTxnRPCMaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if r.node.isClosed() {
			return virtuallog.ErrClosed
		}
		if r.node.isClockFencedFast() {
			return fmt.Errorf("%w: node clock fenced", virtuallog.ErrFenced)
		}

		rangeID, err := parseShardRangeID(curShardID)
		if err != nil {
			return err
		}

		// 1. Local leader fast path (in-process, zero HTTP overhead).
		if host, isLead := r.node.localRangeLeaderHost(rangeID); isLead {
			lerr := localFn(host)
			if lerr == nil {
				r.storeLeaderURL(curShardID, r.node.AdvertiseHTTPURL())
				return nil
			}
			if isLocalRangeMismatchErr(lerr) {
				var epochErr *virtuallog.RangeEpochMismatchError
				if errors.As(lerr, &epochErr) {
					left := epochErr.Left
					r.applyRangeHints(curShardID, &left, epochErr.Right, epochErr.Merged)
				}
				_ = r.refreshRangeCache(ctx)
				if len(rerouteKey) > 0 {
					if nextID, rerr := r.RouteKey(rerouteKey); rerr == nil && nextID != "" {
						curShardID = nextID
						lastErr = lerr
						continue
					}
				}
				return txn.ErrRangeSplit
			}
			if !isLocalNotLeaderErr(lerr) {
				return lerr
			}
			r.node.replicatedTxn.MarkNotLeader(curShardID)
			lastErr = lerr
			var nlErr *virtuallog.NotLeaderError
			if errors.As(lerr, &nlErr) && nlErr.LeaderHint != "" {
				if resolved, ok := (*multiRangeGatewayProvider)(r.node).ResolveLeaderHint(ctx, curShardID, nlErr.LeaderHint); ok {
					r.storeLeaderURL(curShardID, resolved)
				}
			}
		} else {
			r.node.replicatedTxn.MarkNotLeader(curShardID)
		}

		// 2. Remote peer leader forwarding over HTTP/mTLS.
		candidates := r.peerCandidates(curShardID, rangeID)
		allRefused := len(candidates) > 0
		var hitRangeMismatch bool

		for _, peerURL := range candidates {
			if err := ctx.Err(); err != nil {
				return err
			}
			perr := r.postPeerTxn(ctx, curShardID, peerURL, op, buildReq(curShardID), respOut)
			if perr == nil {
				r.storeLeaderURL(curShardID, peerURL)
				if extractTxnErr != nil {
					if te := extractTxnErr(); te != nil {
						return txn.DecodeTxnError(te)
					}
				}
				return nil
			}
			lastErr = perr
			if !errors.Is(perr, syscall.ECONNREFUSED) {
				allRefused = false
			}
			var re *txnRouteRetryErr
			if !errors.As(perr, &re) {
				return perr
			}
			if re.rangeMismatch {
				hitRangeMismatch = true
				break
			}
			if re.leaderURL != "" && re.leaderURL != peerURL {
				r.storeLeaderURL(curShardID, re.leaderURL)
				// Immediately try the hinted leader once if it is not self.
				selfURL := strings.TrimRight(strings.TrimSpace(r.node.AdvertiseHTTPURL()), "/")
				if re.leaderURL != selfURL {
					if herr := r.postPeerTxn(ctx, curShardID, re.leaderURL, op, buildReq(curShardID), respOut); herr == nil {
						r.storeLeaderURL(curShardID, re.leaderURL)
						if extractTxnErr != nil {
							if te := extractTxnErr(); te != nil {
								return txn.DecodeTxnError(te)
							}
						}
						return nil
					} else {
						lastErr = herr
						var hre *txnRouteRetryErr
						if errors.As(herr, &hre) && hre.rangeMismatch {
							hitRangeMismatch = true
							break
						}
					}
				}
			}
		}

		if hitRangeMismatch {
			_ = r.refreshRangeCache(ctx)
			if len(rerouteKey) > 0 {
				if nextID, rerr := r.RouteKey(rerouteKey); rerr == nil && nextID != "" {
					curShardID = nextID
					continue
				}
			}
			return txn.ErrRangeSplit
		}

		// If every remote peer actively refused connections and local node is not
		// leader after several retries (e.g., cluster teardown), exit promptly.
		if allRefused && attempt >= 4 {
			if lastErr != nil {
				return lastErr
			}
			return virtuallog.ErrNotLeader
		}

		if attempt == 0 || attempt%3 == 2 {
			_ = r.refreshRangeCache(ctx)
			if r.node.rangeCache != nil && r.node.rangeCache.Len() > 0 && !r.node.rangeExistsInCache(rangeID) {
				if len(rerouteKey) > 0 {
					if nextID, rerr := r.RouteKey(rerouteKey); rerr == nil && nextID != "" && nextID != curShardID {
						curShardID = nextID
						continue
					}
				}
				return txn.ErrRangeSplit
			}
		}
		backoff := min(15*time.Millisecond<<min(attempt, 3), 100*time.Millisecond)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	if lastErr != nil {
		return lastErr
	}
	return virtuallog.ErrNotLeader
}

func (r *clusterShardRPC) ReadKey(ctx context.Context, shardID string, txnRec *txn.TxnRecord, key []byte) ([]byte, bool, hlc.Timestamp, error) {
	var (
		val      []byte
		found    bool
		commitTS hlc.Timestamp
		ranLocal bool
		resp     internalTxnReadKeyResp
	)
	err := r.callShard(
		ctx,
		shardID,
		key,
		"read-key",
		func(host *virtuallog.PartitionHost) error {
			var lerr error
			val, found, commitTS, lerr = r.node.replicatedTxn.ExecuteReadKey(ctx, host, r, txnRec, key)
			if lerr == nil {
				ranLocal = true
			}
			return lerr
		},
		func(curShardID string) any {
			return internalTxnReadKeyReq{ShardID: curShardID, Txn: txnRec, Key: key}
		},
		&resp,
		func() *txn.EncodedTxnError { return resp.TxnErr },
	)
	if err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	if ranLocal {
		return val, found, commitTS, nil
	}
	return resp.Value, resp.Found, resp.CommitTS, nil
}

func (r *clusterShardRPC) ScanSpan(ctx context.Context, shardID string, txnRec *txn.TxnRecord, start, end []byte) ([]txn.KVEntry, error) {
	entries, _, err := r.ScanSpanLimit(ctx, shardID, txnRec, start, end, 0)
	return entries, err
}

func (r *clusterShardRPC) ScanSpanLimit(ctx context.Context, shardID string, txnRec *txn.TxnRecord, start, end []byte, limit int) ([]txn.KVEntry, bool, error) {
	// Pin a stable ReadTS across paginated remote HTTP hops if the caller
	// omitted ReadTS so multi-page scans read a consistent snapshot.
	var effTxn *txn.TxnRecord
	if txnRec != nil {
		cp := txnRec.Clone()
		effTxn = &cp
	} else {
		effTxn = &txn.TxnRecord{Isolation: txn.IsolationSerializable}
	}
	if effTxn.ReadTS.IsZero() && r.node != nil && r.node.clock != nil {
		effTxn.ReadTS = r.node.clock.Now()
	}

	var allEntries []txn.KVEntry
	curStart := start
	pageBytes := r.remoteScanPageBytes()

	for {
		remaining := 0
		if limit > 0 {
			remaining = limit - len(allEntries)
			if remaining <= 0 {
				return allEntries, true, nil
			}
		}
		var (
			localEntries []txn.KVEntry
			localMore    bool
			ranLocal     bool
			resp         internalTxnScanSpanResp
		)
		err := r.callShard(
			ctx,
			shardID,
			nil,
			"scan-span",
			func(host *virtuallog.PartitionHost) error {
				var lerr error
				localEntries, _, localMore, lerr = r.node.replicatedTxn.ExecuteScanSpanPageLimit(ctx, host, r, effTxn, curStart, end, 0, remaining)
				if lerr == nil {
					ranLocal = true
				}
				return lerr
			},
			func(curShardID string) any {
				return internalTxnScanSpanReq{
					ShardID:    curShardID,
					Txn:        effTxn,
					Start:      curStart,
					End:        end,
					MaxBytes:   pageBytes,
					MaxEntries: remaining,
				}
			},
			&resp,
			func() *txn.EncodedTxnError { return resp.TxnErr },
		)
		if err != nil {
			return nil, false, err
		}
		if ranLocal {
			if len(allEntries) == 0 {
				return localEntries, localMore, nil
			}
			return append(allEntries, localEntries...), localMore, nil
		}
		allEntries = append(allEntries, resp.Entries...)
		if !resp.More || len(resp.NextStart) == 0 {
			return allEntries, false, nil
		}
		if limit > 0 && len(allEntries) >= limit {
			return allEntries[:limit], true, nil
		}
		if len(curStart) > 0 && bytes.Compare(resp.NextStart, curStart) <= 0 {
			return nil, false, fmt.Errorf("txn rpc scan-span: non-monotonic pagination cursor %x <= %x", resp.NextStart, curStart)
		}
		curStart = resp.NextStart
	}
}

func (r *clusterShardRPC) RefreshReadSpans(ctx context.Context, shardID string, txnID txn.TxnID, readTS, commitTS hlc.Timestamp, keys [][]byte, spans []txn.KeySpan) error {
	var resp internalTxnSimpleResp
	return r.callShard(
		ctx,
		shardID,
		nil,
		"refresh-read-spans",
		func(host *virtuallog.PartitionHost) error {
			return r.node.replicatedTxn.ExecuteRefreshReadSpans(ctx, host, r, txnID, readTS, commitTS, keys, spans)
		},
		func(curShardID string) any {
			return internalTxnRefreshReadSpansReq{
				ShardID:  curShardID,
				TxnID:    txnID,
				ReadTS:   readTS,
				CommitTS: commitTS,
				Keys:     keys,
				Spans:    spans,
			}
		},
		&resp,
		func() *txn.EncodedTxnError { return resp.TxnErr },
	)
}

func (r *clusterShardRPC) StageIntentBatch(ctx context.Context, shardID string, txnRec *txn.TxnRecord, intents []txn.WriteIntent, stageAnchor bool) (hlc.Timestamp, error) {
	var (
		localTS  hlc.Timestamp
		ranLocal bool
		resp     internalTxnCommitTSResp
	)
	err := r.callShard(
		ctx,
		shardID,
		nil,
		"stage-intent-batch",
		func(host *virtuallog.PartitionHost) error {
			var lerr error
			localTS, lerr = r.node.replicatedTxn.ExecuteStageIntentBatch(ctx, host, r, txnRec, intents, stageAnchor)
			if lerr == nil {
				ranLocal = true
			}
			return lerr
		},
		func(curShardID string) any {
			return internalTxnStageIntentBatchReq{
				ShardID:     curShardID,
				Txn:         txnRec,
				Intents:     intents,
				StageAnchor: stageAnchor,
			}
		},
		&resp,
		func() *txn.EncodedTxnError { return resp.TxnErr },
	)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	if ranLocal {
		return localTS, nil
	}
	return resp.CommitTS, nil
}

func (r *clusterShardRPC) CommitSingleRange(ctx context.Context, shardID string, txnRec *txn.TxnRecord, writes []txn.WriteIntent, readKeys [][]byte, readSpans []txn.KeySpan) (hlc.Timestamp, error) {
	hasRemoteReads := txnRec != nil && len(txnRec.Participants) > 0
	curShardID := shardID
	for mergeFollow := 0; mergeFollow < 3; mergeFollow++ {
		var (
			localTS  hlc.Timestamp
			ranLocal bool
			resp     internalTxnCommitTSResp
		)
		err := r.callShard(
			ctx,
			curShardID,
			nil,
			"commit-single-range",
			func(host *virtuallog.PartitionHost) error {
				var lerr error
				localTS, lerr = r.node.replicatedTxn.ExecuteCommitSingleRange(ctx, host, r, txnRec, writes, readKeys, readSpans, hasRemoteReads)
				if lerr == nil {
					ranLocal = true
				}
				return lerr
			},
			func(sid string) any {
				return internalTxnCommitSingleRangeReq{
					ShardID:   sid,
					Txn:       txnRec,
					Writes:    writes,
					ReadKeys:  readKeys,
					ReadSpans: readSpans,
				}
			},
			&resp,
			func() *txn.EncodedTxnError { return resp.TxnErr },
		)
		if err == nil {
			if ranLocal {
				return localTS, nil
			}
			return resp.CommitTS, nil
		}
		if !errors.Is(err, txn.ErrRangeSplit) || len(writes) == 0 {
			return hlc.Timestamp{}, err
		}
		// After a merge retires the original right range, every write/read key
		// and span still belongs to ONE surviving merged range; follow it so
		// lost-reply 1PC retries recover their exact CommitTS seamlessly while
		// genuine splits (keys spanning >1 shard) still return ErrRangeSplit.
		nextShardID, sameSingle := r.singleShardForCommit(writes, readKeys, readSpans)
		if !sameSingle || nextShardID == "" || nextShardID == curShardID {
			return hlc.Timestamp{}, err
		}
		curShardID = nextShardID
	}
	return hlc.Timestamp{}, txn.ErrRangeSplit
}

func (r *clusterShardRPC) singleShardForCommit(writes []txn.WriteIntent, readKeys [][]byte, readSpans []txn.KeySpan) (string, bool) {
	if len(writes) == 0 {
		return "", false
	}
	target, err := r.RouteKey(writes[0].Key)
	if err != nil || target == "" {
		return "", false
	}
	for i := 1; i < len(writes); i++ {
		sid, err := r.RouteKey(writes[i].Key)
		if err != nil || sid != target {
			return "", false
		}
	}
	for _, rk := range readKeys {
		sid, err := r.RouteKey(rk)
		if err != nil || sid != target {
			return "", false
		}
	}
	for _, sp := range readSpans {
		routes, err := r.RouteSpan(sp.Start, sp.End)
		if err != nil || len(routes) != 1 || routes[0].ShardID != target {
			return "", false
		}
	}
	return target, true
}

func (r *clusterShardRPC) ResolveIntentBatch(ctx context.Context, shardID string, txnID txn.TxnID, state txn.TxnState, commitTS hlc.Timestamp, keys [][]byte) error {
	return r.resolveIntentBatchWithDepth(ctx, shardID, txnID, state, commitTS, keys, 0)
}

func (r *clusterShardRPC) resolveIntentBatchWithDepth(ctx context.Context, shardID string, txnID txn.TxnID, state txn.TxnState, commitTS hlc.Timestamp, keys [][]byte, depth int) error {
	if len(keys) == 0 {
		return nil
	}
	var resp internalTxnSimpleResp
	err := r.callShard(
		ctx,
		shardID,
		nil,
		"resolve-intent-batch",
		func(host *virtuallog.PartitionHost) error {
			return r.node.replicatedTxn.ExecuteResolveIntentBatch(ctx, host, txnID, state, commitTS, keys)
		},
		func(curShardID string) any {
			return internalTxnResolveIntentBatchReq{
				ShardID:  curShardID,
				TxnID:    txnID,
				State:    state,
				CommitTS: commitTS,
				Keys:     keys,
			}
		},
		&resp,
		func() *txn.EncodedTxnError { return resp.TxnErr },
	)
	if !errors.Is(err, txn.ErrRangeSplit) || depth >= 4 {
		return err
	}
	// Split occurred before async/recovery resolution; re-route keys across child shards.
	byChild := make(map[string][][]byte)
	for _, k := range keys {
		csid, rerr := r.RouteKey(k)
		if rerr != nil {
			return rerr
		}
		byChild[csid] = append(byChild[csid], k)
	}
	sids := make([]string, 0, len(byChild))
	for csid := range byChild {
		sids = append(sids, csid)
	}
	sort.Strings(sids)
	for _, csid := range sids {
		if rerr := r.resolveIntentBatchWithDepth(ctx, csid, txnID, state, commitTS, byChild[csid], depth+1); rerr != nil {
			return rerr
		}
	}
	return nil
}

func (r *clusterShardRPC) ProbeOrPreventIntent(ctx context.Context, shardID string, txnID txn.TxnID, key []byte, commitTS hlc.Timestamp) (txn.ProbeIntentStatus, error) {
	var (
		localSt  txn.ProbeIntentStatus
		ranLocal bool
		resp     internalTxnProbeOrPreventResp
	)
	err := r.callShard(
		ctx,
		shardID,
		key,
		"probe-or-prevent-intent",
		func(host *virtuallog.PartitionHost) error {
			var lerr error
			localSt, lerr = r.node.replicatedTxn.ExecuteProbeOrPreventIntent(ctx, host, txnID, key, commitTS)
			if lerr == nil {
				ranLocal = true
			}
			return lerr
		},
		func(curShardID string) any {
			return internalTxnProbeOrPreventReq{
				ShardID:  curShardID,
				TxnID:    txnID,
				Key:      key,
				CommitTS: commitTS,
			}
		},
		&resp,
		func() *txn.EncodedTxnError { return resp.TxnErr },
	)
	if err != nil {
		return 0, err
	}
	if ranLocal {
		return localSt, nil
	}
	return resp.Status, nil
}

func (r *clusterShardRPC) FinalizeStagingRecord(ctx context.Context, shardID string, anchorKey []byte, txnID txn.TxnID, state txn.TxnState, commitTS hlc.Timestamp, expectedEpoch uint32) (txn.TxnRecord, error) {
	var (
		localRec txn.TxnRecord
		ranLocal bool
		resp     internalTxnRecordResp
	)
	err := r.callShard(
		ctx,
		shardID,
		anchorKey,
		"finalize-staging-record",
		func(host *virtuallog.PartitionHost) error {
			var lerr error
			localRec, lerr = r.node.replicatedTxn.ExecuteFinalizeStagingRecord(ctx, host, anchorKey, txnID, state, commitTS, expectedEpoch)
			if lerr == nil {
				ranLocal = true
			}
			return lerr
		},
		func(curShardID string) any {
			return internalTxnFinalizeStagingReq{
				ShardID:       curShardID,
				AnchorKey:     anchorKey,
				TxnID:         txnID,
				State:         state,
				CommitTS:      commitTS,
				ExpectedEpoch: expectedEpoch,
			}
		},
		&resp,
		func() *txn.EncodedTxnError { return resp.TxnErr },
	)
	if err != nil {
		return txn.TxnRecord{}, err
	}
	if ranLocal {
		return localRec, nil
	}
	return resp.Record, nil
}

func (r *clusterShardRPC) PushTxnRecord(ctx context.Context, shardID string, pusher *txn.TxnRecord, anchorKey []byte, txnID txn.TxnID, now hlc.Timestamp, ttl time.Duration) (txn.TxnRecord, error) {
	var (
		localRec txn.TxnRecord
		ranLocal bool
		resp     internalTxnRecordResp
	)
	fenceMissing := txn.FenceMissingFromContext(ctx)
	err := r.callShard(
		ctx,
		shardID,
		anchorKey,
		"push-txn-record",
		func(host *virtuallog.PartitionHost) error {
			var lerr error
			localRec, lerr = r.node.replicatedTxn.ExecutePushTxnRecord(ctx, host, pusher, anchorKey, txnID, now, ttl)
			if lerr == nil {
				ranLocal = true
			}
			return lerr
		},
		func(curShardID string) any {
			return internalTxnPushReq{
				ShardID:      curShardID,
				Pusher:       pusher,
				AnchorKey:    anchorKey,
				TxnID:        txnID,
				Now:          now,
				TTL:          ttl,
				FenceMissing: fenceMissing,
			}
		},
		&resp,
		func() *txn.EncodedTxnError { return resp.TxnErr },
	)
	if err != nil {
		return txn.TxnRecord{}, err
	}
	if ranLocal {
		return localRec, nil
	}
	return resp.Record, nil
}
