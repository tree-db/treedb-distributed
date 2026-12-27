package gateway

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	mongogateway "treedb.dev/protocol/mongo_gateway"
	"treedb.dev/protocol/mongo_gateway/wire"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/protocol/pgwire"
	"treedb.dev/replication"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const defaultMaxRangeEpochRetries = 12

// RangeRouterConfig configures a multi-range RangeRouter integrating
// rangedir.RangeCache with transparent 1-hop retry on RangeEpochMismatchError
// across live splits and merges for KV, nativewire, pgwire, and mongo_gateway.
type RangeRouterConfig struct {
	Cache           *rangedir.RangeCache
	Provider        HostProvider
	BaseRouter      *Router
	RouterConfig    RouterConfig
	MaxEpochRetries int
	KeyExtractor    func(entry []byte, meta nativewire.ClusterRequestMetadata) []byte
	SQLKeyExtractor func(query string, args []driver.NamedValue) []byte
	World           *dst.World
}

// RangeRouter routes single-key and single-range protocol operations through
// rangedir.RangeCache (O(log R) lock-free lookup) with automatic 1-hop healing
// and retry on *virtuallog.RangeEpochMismatchError or
// *rangedir.RangeEpochMismatchError across live splits and merges.
type RangeRouter struct {
	cache           *rangedir.RangeCache
	provider        HostProvider
	base            *Router
	world           *dst.World
	maxEpochRetries int
	keyExtractor    func(entry []byte, meta nativewire.ClusterRequestMetadata) []byte
	sqlKeyExtractor func(query string, args []driver.NamedValue) []byte
	sqlSeq          atomic.Uint64
}

var (
	_ nativewire.ClusterSubmitter                = (*RangeRouter)(nil)
	_ nativewire.ClusterAdmissionProvider        = (*RangeRouter)(nil)
	_ nativewire.ClusterSubmitterWithPreCommitV1 = (*RangeRouter)(nil)
	_ nativewire.ClusterRouteProvider            = (*RangeRouter)(nil)
	_ nativewire.ClusterReadCoordinator          = (*RangeRouter)(nil)
)

// NewRangeRouter constructs a RangeRouter over cfg.
func NewRangeRouter(cfg RangeRouterConfig) (*RangeRouter, error) {
	if cfg.Cache == nil {
		return nil, fmt.Errorf("%w: RangeRouter requires non-nil RangeCache", virtuallog.ErrInvalidConfig)
	}
	if cfg.Provider == nil {
		return nil, fmt.Errorf("%w: RangeRouter requires non-nil HostProvider", virtuallog.ErrInvalidConfig)
	}
	base := cfg.BaseRouter
	if base == nil {
		routerCfg := cfg.RouterConfig
		if routerCfg.World == nil && cfg.World != nil {
			routerCfg.World = cfg.World
		}
		var err error
		base, err = NewRouter(cfg.Provider, routerCfg)
		if err != nil {
			return nil, err
		}
	}
	world := cfg.World
	if world == nil && base != nil {
		world = base.world
	}
	retries := cfg.MaxEpochRetries
	if retries <= 0 {
		retries = defaultMaxRangeEpochRetries
	}
	return &RangeRouter{
		cache:           cfg.Cache,
		provider:        cfg.Provider,
		base:            base,
		world:           dst.Or(world),
		maxEpochRetries: retries,
		keyExtractor:    cfg.KeyExtractor,
		sqlKeyExtractor: cfg.SQLKeyExtractor,
	}, nil
}

// Cache returns the underlying lock-free RangeCache.
func (rr *RangeRouter) Cache() *rangedir.RangeCache { return rr.cache }

// BaseRouter returns the underlying gateway.Router.
func (rr *RangeRouter) BaseRouter() *Router { return rr.base }

// RouteKey resolves the RangeDescriptor covering key via lock-free RangeCache.
func (rr *RangeRouter) RouteKey(ctx context.Context, key []byte) (rangedir.RangeDescriptor, error) {
	return rr.cache.Resolve(ctx, key)
}

// RouteSpan returns the contiguous cached RangeDescriptors covering [start, end),
// refreshing RangeCache on any gap.
func (rr *RangeRouter) RouteSpan(ctx context.Context, start, end []byte) ([]rangedir.RangeDescriptor, error) {
	if descs, complete := rr.cache.LookupSpan(start, end); complete {
		return descs, nil
	}
	if err := rr.cache.Refresh(ctx); err != nil {
		return nil, err
	}
	descs, complete := rr.cache.LookupSpan(start, end)
	if !complete {
		return nil, fmt.Errorf("%w: incomplete range span [%x, %x)", rangedir.ErrRangeNotFound, start, end)
	}
	return descs, nil
}

// ApplyMismatchError heals RangeCache in-memory from either a
// *virtuallog.RangeEpochMismatchError (carrying {Left, Right} or {Merged}) or a
// *rangedir.RangeEpochMismatchError. Returns true if err was a range epoch
// mismatch error.
func (rr *RangeRouter) ApplyMismatchError(stale rangedir.RangeDescriptor, err error) bool {
	var rdErr *rangedir.RangeEpochMismatchError
	if errors.As(err, &rdErr) {
		rr.cache.EvictAndApplyHint(stale, rdErr.Actual)
		return true
	}
	var vlErr *virtuallog.RangeEpochMismatchError
	if !errors.As(err, &vlErr) {
		return false
	}

	toDesc := func(d virtuallog.RangeBoundsDescriptor) (rangedir.RangeDescriptor, bool) {
		if d.RangeID == 0 || d.RangeEpoch == 0 {
			return rangedir.RangeDescriptor{}, false
		}
		cp := stale.Clone()
		cp.RangeID = rangedir.RangeID(d.RangeID)
		cp.StartKey = append([]byte(nil), d.Bounds.StartKey...)
		cp.EndKey = append([]byte(nil), d.Bounds.EndKey...)
		cp.RangeEpoch = d.RangeEpoch
		return cp, true
	}

	if vlErr.Merged != nil {
		if md, ok := toDesc(*vlErr.Merged); ok {
			rr.cache.EvictAndApplyHint(stale, md)
			return true
		}
	}
	if ld, ok := toDesc(vlErr.Left); ok {
		rr.cache.EvictAndApplyHint(stale, ld)
	}
	if vlErr.Right != nil {
		if rd, ok := toDesc(*vlErr.Right); ok {
			rr.cache.ApplyHint(rd)
		}
	}
	return true
}

func (rr *RangeRouter) isLocalPrimaryExpected(desc rangedir.RangeDescriptor) bool {
	localRaftID := rr.provider.RaftNodeID()
	if localRaftID == 0 {
		return false
	}
	return desc.LeaseholderNodeID == localRaftID || slices.Contains(desc.Voters, localRaftID)
}

func (rr *RangeRouter) waitForLocalHost(ctx context.Context, partID string) *virtuallog.PartitionHost {
	for _, d := range localMountBackoffs {
		if rr.provider.IsClosed() {
			return nil
		}
		if err := sleepWithWorld(ctx, rr.world, d); err != nil {
			return nil
		}
		if h := rr.provider.LocalHost(partID); h != nil {
			return h
		}
	}
	return rr.provider.LocalHost(partID)
}

// SubmitKey routes a single-key replicated mutation through RangeCache with
// transparent 1-hop retry on RangeEpochMismatchError across live splits/merges,
// including multi-node forwarding when the target range is not mounted locally.
func (rr *RangeRouter) SubmitKey(
	ctx context.Context,
	key []byte,
	idemKey string,
	payload []byte,
) (virtuallog.AppendResult, rangedir.RangeDescriptor, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		lastErr         error
		sawSplitRefresh bool
	)
	for attempt := 0; attempt <= rr.maxEpochRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
		}
		desc, err := rr.cache.Resolve(ctx, key)
		if err != nil {
			return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
		}
		partID := desc.PartitionID()
		host := rr.provider.LocalHost(partID)
		if host == nil && ((sawSplitRefresh && rr.isLocalPrimaryExpected(desc)) || len(rr.base.collectForwardCandidates(ctx, partID, false)) == 0) {
			host = rr.waitForLocalHost(ctx, partID)
			if err := ctx.Err(); err != nil {
				return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
			}
		}
		if host != nil && host.Role() == virtuallog.RolePrimary {
			res, err := host.ProposeWithRangeCheck(ctx, desc.RangeEpoch, key, idemKey, payload, nil)
			if err == nil {
				rr.provider.RecordWrite(partID)
				return res, desc, nil
			}
			lastErr = err
			if rr.ApplyMismatchError(desc, err) {
				sawSplitRefresh = true
				nextDesc, ok := rr.cache.Lookup(key)
				if !ok || (nextDesc.RangeID == desc.RangeID && nextDesc.RangeEpoch == desc.RangeEpoch) {
					_ = rr.cache.Refresh(ctx)
				}
				continue
			}
			if isRetryableRangeErr(err) {
				if errors.Is(err, virtuallog.ErrNotLeader) || errors.Is(err, virtuallog.ErrReadOnlyReplica) {
					if fwdResp, fwdErr := rr.base.forwardSubmitToPrimaryWithRange(ctx, partID, desc.RangeEpoch, key, idemKey, payload, attempt > 0); fwdErr == nil {
						if fwdResp.Watermark.Index > 0 {
							_ = rr.base.catchUpLocalFollower(ctx, partID, fwdResp.Watermark)
						}
						return virtuallog.AppendResult{Watermark: fwdResp.Watermark, Response: fwdResp.Response}, desc, nil
					} else {
						lastErr = fwdErr
					}
				}
				sawSplitRefresh = true
				_ = rr.cache.Refresh(ctx)
				continue
			}
			return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
		}

		// Non-replica gateway (host == nil) or local follower: forward to the
		// active primary for partID over pooled HTTP client while preserving
		// expected RangeEpoch and routing key for range fencing!
		fwdResp, err := rr.base.forwardSubmitToPrimaryWithRange(ctx, partID, desc.RangeEpoch, key, idemKey, payload, attempt > 0)
		if err == nil {
			if host != nil && fwdResp.Watermark.Index > 0 {
				_ = rr.base.catchUpLocalFollower(ctx, partID, fwdResp.Watermark)
			}
			return virtuallog.AppendResult{Watermark: fwdResp.Watermark, Response: fwdResp.Response}, desc, nil
		}
		lastErr = err
		if rr.ApplyMismatchError(desc, err) {
			sawSplitRefresh = true
			nextDesc, ok := rr.cache.Lookup(key)
			if !ok || (nextDesc.RangeID == desc.RangeID && nextDesc.RangeEpoch == desc.RangeEpoch) {
				_ = rr.cache.Refresh(ctx)
			}
			continue
		}
		if isRetryableRangeErr(err) || isRetryableForwardError(err) {
			sawSplitRefresh = true
			_ = rr.cache.Refresh(ctx)
			nextDesc, ok := rr.cache.Lookup(key)
			sameTarget := ok && nextDesc.RangeID == desc.RangeID && nextDesc.RangeEpoch == desc.RangeEpoch
			if sameTarget || errors.Is(err, errNoPrimaryCandidates) {
				if serr := sleepWithWorld(ctx, rr.world, retryBackoff(attempt)); serr != nil {
					return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, serr
				}
			}
			continue
		}
		return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, err
	}
	if lastErr == nil {
		lastErr = virtuallog.ErrRangeEpochMismatch
	}
	return virtuallog.AppendResult{}, rangedir.RangeDescriptor{}, lastErr
}

// ReadKey routes a single-key read barrier through RangeCache with transparent
// 1-hop retry on RangeEpochMismatchError across live splits/merges. Never
// returns nil without invoking fn.
func (rr *RangeRouter) ReadKey(
	ctx context.Context,
	key []byte,
	opts virtuallog.ReadOptions,
	fn func(*treedb.DB) error,
) (rangedir.RangeDescriptor, error) {
	if fn == nil {
		return rr.ReadKeyWithWatermark(ctx, key, opts, nil)
	}
	return rr.ReadKeyWithWatermark(ctx, key, opts, func(db *treedb.DB, _ replication.Watermark) error {
		return fn(db)
	})
}

// ErrSessionRangeChanged is returned by ReadKeyForRange when the key's current
// owning RangeID differs from the session token's originating RangeID (e.g.
// after a split or merge) so the caller can verify lineage or return a
// retryable stale-token response without waiting on an unrelated range's WAL.
var ErrSessionRangeChanged = errors.New("gateway: key owning range changed from session token range")

// ReadKeyForRange is like ReadKeyWithWatermark, except when expectedRangeID > 0
// it verifies that the resolved owning range matches expectedRangeID before
// executing host.Read. If ownership moved to a different RangeID (split/merge),
// it immediately returns (desc, ErrSessionRangeChanged) without waiting on the
// new range's WAL.
func (rr *RangeRouter) ReadKeyForRange(
	ctx context.Context,
	key []byte,
	expectedRangeID rangedir.RangeID,
	opts virtuallog.ReadOptions,
	fn func(*treedb.DB, replication.Watermark) error,
) (rangedir.RangeDescriptor, error) {
	if expectedRangeID == 0 {
		return rr.ReadKeyWithWatermark(ctx, key, opts, fn)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var lastErr error
	for attempt := 0; attempt <= rr.maxEpochRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return rangedir.RangeDescriptor{}, err
		}
		desc, err := rr.cache.Resolve(ctx, key)
		if err != nil {
			return rangedir.RangeDescriptor{}, err
		}
		if desc.RangeID != expectedRangeID {
			return desc, ErrSessionRangeChanged
		}
		host := rr.provider.LocalHost(desc.PartitionID())
		if host == nil {
			lastErr = fmt.Errorf("%w: range %s not mounted locally", virtuallog.ErrNoActiveLoglet, desc.PartitionID())
			_ = rr.cache.Refresh(ctx)
			continue
		}
		if host.IsRetired() || host.RangeEpoch() != desc.RangeEpoch {
			lastErr = virtuallog.ErrRangeEpochMismatch
			_ = rr.cache.Refresh(ctx)
			continue
		}
		var cbErr error
		err = host.Read(ctx, opts, func(db *treedb.DB) error {
			if host.IsRetired() {
				return virtuallog.ErrRangeRetired
			}
			if host.RangeEpoch() != desc.RangeEpoch {
				return virtuallog.ErrRangeEpochMismatch
			}
			if bounds, hasBounds := host.RangeBounds(); hasBounds && !bounds.ContainsKey(key) {
				return virtuallog.ErrRangeEpochMismatch
			}
			if fn != nil {
				var wm replication.Watermark
				if ap := host.Applier(); ap != nil {
					if gotWM, werr := ap.AppliedWatermark(desc.PartitionID()); werr == nil {
						wm = gotWM
					}
				}
				cbErr = fn(db, wm)
				return cbErr
			}
			return nil
		})
		if err == nil {
			return desc, nil
		}
		if cbErr != nil && errors.Is(err, cbErr) {
			return rangedir.RangeDescriptor{}, err
		}
		lastErr = err
		if rr.ApplyMismatchError(desc, err) {
			nextDesc, ok := rr.cache.Lookup(key)
			if !ok || (nextDesc.RangeID == desc.RangeID && nextDesc.RangeEpoch == desc.RangeEpoch) {
				_ = rr.cache.Refresh(ctx)
			}
			continue
		}
		if isRetryableRangeErr(err) {
			_ = rr.cache.Refresh(ctx)
			continue
		}
		return rangedir.RangeDescriptor{}, err
	}
	if lastErr == nil {
		lastErr = virtuallog.ErrRangeEpochMismatch
	}
	return rangedir.RangeDescriptor{}, lastErr
}

// ReadKeyWithWatermark resolves key, verifies epoch fencing, and invokes fn
// inside host.Read with the range's applied watermark captured under the same
// protected read lock.
func (rr *RangeRouter) ReadKeyWithWatermark(
	ctx context.Context,
	key []byte,
	opts virtuallog.ReadOptions,
	fn func(*treedb.DB, replication.Watermark) error,
) (rangedir.RangeDescriptor, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var lastErr error
	for attempt := 0; attempt <= rr.maxEpochRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return rangedir.RangeDescriptor{}, err
		}
		desc, err := rr.cache.Resolve(ctx, key)
		if err != nil {
			return rangedir.RangeDescriptor{}, err
		}
		host := rr.provider.LocalHost(desc.PartitionID())
		if host == nil {
			lastErr = fmt.Errorf("%w: range %s not mounted locally", virtuallog.ErrNoActiveLoglet, desc.PartitionID())
			_ = rr.cache.Refresh(ctx)
			continue
		}
		if host.IsRetired() || host.RangeEpoch() != desc.RangeEpoch {
			lastErr = virtuallog.ErrRangeEpochMismatch
			_ = rr.cache.Refresh(ctx)
			continue
		}
		var cbErr error
		err = host.Read(ctx, opts, func(db *treedb.DB) error {
			// Revalidate structural ownership inside host.Read (after any
			// session/linearizable barrier wait and while the DB read lock is held).
			if host.IsRetired() {
				return virtuallog.ErrRangeRetired
			}
			if host.RangeEpoch() != desc.RangeEpoch {
				return virtuallog.ErrRangeEpochMismatch
			}
			if bounds, hasBounds := host.RangeBounds(); hasBounds && !bounds.ContainsKey(key) {
				return virtuallog.ErrRangeEpochMismatch
			}
			if fn != nil {
				var wm replication.Watermark
				if ap := host.Applier(); ap != nil {
					if gotWM, werr := ap.AppliedWatermark(desc.PartitionID()); werr == nil {
						wm = gotWM
					}
				}
				cbErr = fn(db, wm)
				return cbErr
			}
			return nil
		})
		if err == nil {
			return desc, nil
		}
		if cbErr != nil && errors.Is(err, cbErr) {
			return rangedir.RangeDescriptor{}, err
		}
		lastErr = err
		if rr.ApplyMismatchError(desc, err) {
			nextDesc, ok := rr.cache.Lookup(key)
			if !ok || (nextDesc.RangeID == desc.RangeID && nextDesc.RangeEpoch == desc.RangeEpoch) {
				_ = rr.cache.Refresh(ctx)
			}
			continue
		}
		if isRetryableRangeErr(err) {
			_ = rr.cache.Refresh(ctx)
			continue
		}
		return rangedir.RangeDescriptor{}, err
	}
	if lastErr == nil {
		lastErr = virtuallog.ErrRangeEpochMismatch
	}
	return rangedir.RangeDescriptor{}, lastErr
}

func isRetryableRangeErr(err error) bool {
	return isRetryableTransitionError(err) ||
		errors.Is(err, virtuallog.ErrRangeEpochMismatch) ||
		errors.Is(err, virtuallog.ErrRangeRetired) ||
		errors.Is(err, virtuallog.ErrPendingBarrierUnpublished) ||
		errors.Is(err, virtuallog.ErrClosed) ||
		errors.Is(err, rangedir.ErrRangeEpochMismatch)
}

func extractNativeRoutingKeyFromEntry(entry []byte) ([]byte, bool) {
	if inspected, err := nativewire.InspectClusterCommandEntryV1(entry); err == nil {
		if inspected.Collection != "" {
			return []byte(inspected.Collection), true
		}
		if inspected.IdempotencyKey != "" {
			return []byte(inspected.IdempotencyKey), true
		}
	}
	return nil, false
}

func (rr *RangeRouter) extractNativeRoutingKey(entry []byte, meta nativewire.ClusterRequestMetadata) []byte {
	if rr.keyExtractor != nil {
		if k := rr.keyExtractor(entry, meta); len(k) > 0 {
			return k
		}
	}
	if k, ok := extractNativeRoutingKeyFromEntry(entry); ok {
		return k
	}
	if meta.ClusterRoutePartitionID != "" {
		return []byte(meta.ClusterRoutePartitionID)
	}
	return []byte("default")
}

// SubmitCommandEntryV1 implements nativewire.ClusterSubmitter over RangeCache.
func (rr *RangeRouter) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	return rr.SubmitCommandEntryWithPreCommitV1(ctx, entry, metadata, nil)
}

// SubmitCommandEntryWithPreCommitV1 implements nativewire.ClusterSubmitterWithPreCommitV1
// with automatic RangeCache resolution and 1-hop RangeEpochMismatchError retry.
func (rr *RangeRouter) SubmitCommandEntryWithPreCommitV1(
	ctx context.Context,
	entry []byte,
	metadata nativewire.ClusterRequestMetadata,
	preCommit func(context.Context) error,
) (nativewire.ClusterSubmitResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	if rr == nil || rr.provider == nil || rr.provider.IsClosed() {
		return nativewire.ClusterSubmitResult{}, virtuallog.ErrClosed
	}

	inspected, err := nativewire.InspectClusterCommandEntryV1(entry)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	if strings.TrimSpace(inspected.IdempotencyKey) == "" {
		return nativewire.ClusterSubmitResult{}, fmt.Errorf("%w: missing idempotency key in CommandEntryV1", replication.ErrInvalidIdempotency)
	}
	routingKey := rr.extractNativeRoutingKey(entry, metadata)
	payload, err := encodeNativeGatewayPayloadWithRoutingKey(entry, metadata, routingKey)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}

	if preCommit != nil {
		if err := preCommit(ctx); err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
	}

	res, _, err := rr.SubmitKey(ctx, routingKey, inspected.IdempotencyKey, payload)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	decoded, err := decodeNativeApplyResponse(res.Response)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	if decoded.HasCatalogVersion && decoded.CatalogVersion > 0 {
		for {
			cur := rr.base.catalogVersion.Load()
			if decoded.CatalogVersion <= cur {
				break
			}
			if rr.base.catalogVersion.CompareAndSwap(cur, decoded.CatalogVersion) {
				break
			}
		}
	}
	return decoded, nil
}

// ClusterAdmissionStatus implements nativewire.ClusterAdmissionProvider.
func (rr *RangeRouter) ClusterAdmissionStatus(ctx context.Context) (nativewire.ClusterAdmissionStatus, error) {
	return rr.base.ClusterAdmissionStatus(ctx)
}

// ClusterRoute implements nativewire.ClusterRouteProvider using RangeCache.
func (rr *RangeRouter) ClusterRoute(ctx context.Context, req nativewire.ClusterRouteRequest) (nativewire.ClusterRouteTarget, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nativewire.ClusterRouteTarget{}, err
		}
	}
	key := []byte(req.Collection)
	if len(key) == 0 {
		key = []byte("default")
	}
	desc, err := rr.cache.Resolve(ctx, key)
	if err != nil {
		return rr.base.ClusterRoute(ctx, req)
	}
	partID := desc.PartitionID()
	leaderHint := rr.base.cachedPrimaryURL(partID)
	if host := rr.provider.LocalHost(partID); host != nil {
		if host.Role() == virtuallog.RolePrimary {
			leaderHint = rr.provider.SelfHTTPURL()
		} else if hint, _ := host.LeaderHint(); hint != "" {
			leaderHint = hint
		}
	}
	return nativewire.ClusterRouteTarget{
		GroupID:       partID,
		PartitionID:   partID,
		PlacementMode: "range",
		Shape:         nativewire.ClusterRouteShapeCollection,
		LeaderHint:    leaderHint,
	}, nil
}

func hasCompleteKeyspaceCoverage(ranges []rangedir.RangeDescriptor) bool {
	if len(ranges) == 0 || len(ranges[0].StartKey) != 0 {
		return false
	}
	for i := 0; i < len(ranges)-1; i++ {
		if len(ranges[i].EndKey) == 0 || !bytes.Equal(ranges[i].EndKey, ranges[i+1].StartKey) {
			return false
		}
	}
	return len(ranges[len(ranges)-1].EndKey) == 0
}

type readRoutingScopeCtxKey struct{}

// WithReadRoutingScope attaches a logical routing key (such as a collection or
// table name) to ctx so RangeRouter.CoordinateRead fences only the owning range
// instead of every active range in the cluster.
func WithReadRoutingScope(ctx context.Context, routingKey []byte) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(routingKey) == 0 {
		return ctx
	}
	cp := append([]byte(nil), routingKey...)
	return context.WithValue(ctx, readRoutingScopeCtxKey{}, cp)
}

// ReadRoutingScopeFromContext returns the routing key attached by
// WithReadRoutingScope, if any.
func ReadRoutingScopeFromContext(ctx context.Context) ([]byte, bool) {
	if ctx == nil {
		return nil, false
	}
	k, ok := ctx.Value(readRoutingScopeCtxKey{}).([]byte)
	if !ok || len(k) == 0 {
		return nil, false
	}
	return k, true
}

// CoordinateScopedRead executes a read barrier scoped to routingKey's owning
// range (falling back to full-coverage fencing when routingKey is empty).
func (rr *RangeRouter) CoordinateScopedRead(ctx context.Context, routingKey []byte, req nativewire.ClusterReadRequest) (nativewire.ClusterReadResult, error) {
	return rr.CoordinateRead(WithReadRoutingScope(ctx, routingKey), req)
}

// CoordinateRead implements nativewire.ClusterReadCoordinator using RangeCache.
func (rr *RangeRouter) CoordinateRead(ctx context.Context, req nativewire.ClusterReadRequest) (nativewire.ClusterReadResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nativewire.ClusterReadResult{}, err
	}
	var (
		readOpts virtuallog.ReadOptions
		actual   nativewire.ConsistencyPolicy
	)
	switch req.Policy {
	case nativewire.ConsistencyLocalStale:
		readOpts = virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}
		actual = nativewire.ConsistencyLocalStale
	case nativewire.ConsistencyLeaseRead:
		readOpts = virtuallog.ReadOptions{
			Consistency:  virtuallog.ReadBoundedStaleness,
			MaxStaleness: rr.base.cfg.DefaultMaxStaleness,
		}
		actual = nativewire.ConsistencyLeaseRead
	case nativewire.ConsistencyLeaderRead, nativewire.ConsistencyLinearizable:
		readOpts = virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}
		actual = nativewire.ConsistencyLinearizable
	default:
		return nativewire.ClusterReadResult{}, fmt.Errorf("%w: unsupported consistency policy %d", virtuallog.ErrInvalidConfig, req.Policy)
	}
	scopeKey, scoped := ReadRoutingScopeFromContext(ctx)
	var lastErr error
	for attempt := 0; attempt <= rr.maxEpochRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nativewire.ClusterReadResult{}, err
		}
		var ranges []rangedir.RangeDescriptor
		if scoped {
			desc, err := rr.cache.Resolve(ctx, scopeKey)
			if err != nil {
				return nativewire.ClusterReadResult{}, err
			}
			ranges = []rangedir.RangeDescriptor{desc}
		} else {
			// Unscoped request carries no collection/routing key, so fence ALL
			// active ranges to ensure no acknowledged write in any range WAL is missed.
			ranges = rr.cache.Snapshot()
			if len(ranges) == 0 {
				if err := rr.cache.Refresh(ctx); err != nil {
					return nativewire.ClusterReadResult{}, err
				}
				ranges = rr.cache.Snapshot()
				if len(ranges) == 0 {
					return nativewire.ClusterReadResult{}, fmt.Errorf("%w: no active ranges in catalog", virtuallog.ErrNoActiveLoglet)
				}
			}
			if !hasCompleteKeyspaceCoverage(ranges) {
				lastErr = virtuallog.ErrRangeEpochMismatch
				if err := rr.cache.Refresh(ctx); err != nil {
					return nativewire.ClusterReadResult{}, err
				}
				continue
			}
		}

		var (
			retry      bool
			minApplied uint64
			hasApplied bool
			leaderNode = rr.provider.NodeID()
		)
		for _, desc := range ranges {
			host := rr.provider.LocalHost(desc.PartitionID())
			if host == nil {
				// Partial placement: this node does not mount the required range,
				// so its local DB/CollectionManager cannot serve linearizable
				// data for desc. Refresh once on attempt 0 in case a recent
				// split/reconcile just moved ownership, then fail closed.
				lastErr = fmt.Errorf("%w: range %s not mounted locally", virtuallog.ErrNoActiveLoglet, desc.PartitionID())
				if attempt == 0 {
					retry = true
					break
				}
				return nativewire.ClusterReadResult{}, lastErr
			}
			if host.IsRetired() || host.RangeEpoch() != desc.RangeEpoch {
				lastErr = virtuallog.ErrRangeEpochMismatch
				retry = true
				break
			}
			var rangeApplied uint64
			err := host.Read(ctx, readOpts, func(_ *treedb.DB) error {
				if host.IsRetired() {
					return virtuallog.ErrRangeRetired
				}
				if host.RangeEpoch() != desc.RangeEpoch {
					return virtuallog.ErrRangeEpochMismatch
				}
				if ap := host.Applier(); ap != nil {
					if wm, werr := ap.AppliedWatermark(desc.PartitionID()); werr == nil {
						rangeApplied = wm.Index
					}
				}
				return nil
			})
			if err != nil {
				lastErr = err
				if rr.ApplyMismatchError(desc, err) || isRetryableRangeErr(err) {
					retry = true
					break
				}
				return nativewire.ClusterReadResult{}, err
			}
			if !hasApplied || rangeApplied < minApplied {
				minApplied = rangeApplied
				hasApplied = true
			}
			if len(ranges) == 1 && host.Role() != virtuallog.RolePrimary {
				if hint, _ := host.LeaderHint(); hint != "" {
					leaderNode = hint
				}
			}
		}
		if retry {
			_ = rr.cache.Refresh(ctx)
			continue
		}
		return nativewire.ClusterReadResult{
			ActualConsistency: actual,
			ServingNode:       rr.provider.NodeID(),
			LeaderNode:        leaderNode,
			AppliedIndex:      minApplied,
			HasAppliedIndex:   hasApplied && len(ranges) == 1,
		}, nil
	}
	if lastErr == nil {
		lastErr = virtuallog.ErrRangeEpochMismatch
	}
	return nativewire.ClusterReadResult{}, lastErr
}

// CatalogVersion returns the router's monotonic catalog version for mongo_gateway.
func (rr *RangeRouter) CatalogVersion(ctx context.Context) (uint64, error) {
	return rr.base.CatalogVersion(ctx)
}

var sqlCreateIndexRe = regexp.MustCompile(`(?i)^\s*create\s+(?:unique\s+)?index\s+(?:if\s+not\s+exists\s+)?(?:["` + "`" + `]?[a-zA-Z0-9_.-]+["` + "`" + `]?\s+)?on\s+["` + "`" + `]?([a-zA-Z0-9_.-]+)["` + "`" + `]?`)
var sqlTableNameRe = regexp.MustCompile(`(?i)\b(?:into|from|update|table)\s+(?:if\s+(?:not\s+)?exists\s+)?["` + "`" + `]?([a-zA-Z0-9_.-]+)["` + "`" + `]?`)
var sqlFirstLitRe = regexp.MustCompile(`'([^']{1,128})'`)

// stripSQLCommentsAndStringLiterals replaces SQL line/block comments and the
// interior of single-quoted string literals with spaces so table-name regexes
// never match fake clauses embedded in comments or string literals.
func stripSQLCommentsAndStringLiterals(query string) string {
	b := []byte(query)
	n := len(b)
	for i := 0; i < n; {
		switch {
		case b[i] == '-' && i+1 < n && b[i+1] == '-':
			b[i], b[i+1] = ' ', ' '
			i += 2
			for i < n && b[i] != '\n' {
				b[i] = ' '
				i++
			}
		case b[i] == '/' && i+1 < n && b[i+1] == '*':
			b[i], b[i+1] = ' ', ' '
			i += 2
			for i < n {
				if b[i] == '*' && i+1 < n && b[i+1] == '/' {
					b[i], b[i+1] = ' ', ' '
					i += 2
					break
				}
				if b[i] != '\n' {
					b[i] = ' '
				}
				i++
			}
		case b[i] == '\'':
			i++
			for i < n {
				if b[i] == '\'' {
					if i+1 < n && b[i+1] == '\'' {
						b[i], b[i+1] = ' ', ' '
						i += 2
						continue
					}
					i++
					break
				}
				b[i] = ' '
				i++
			}
		case b[i] == '"':
			i++
			for i < n {
				if b[i] == '"' {
					if i+1 < n && b[i+1] == '"' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		default:
			i++
		}
	}
	return string(b)
}

func extractSQLRoutingKeyFromQuery(query string) ([]byte, bool) {
	stripped := stripSQLCommentsAndStringLiterals(query)
	if tbl, _, ok := ExtractUniqueIndexFromCreateIndexSQL(stripped); ok && tbl != "" {
		return []byte(canonicalPolicyTarget(tbl)), true
	}
	if m := sqlCreateIndexRe.FindStringSubmatch(stripped); len(m) == 2 && m[1] != "" {
		return []byte(canonicalPolicyTarget(m[1])), true
	}
	if m := sqlTableNameRe.FindStringSubmatch(stripped); len(m) == 2 && m[1] != "" {
		return []byte(canonicalPolicyTarget(m[1])), true
	}
	if m := sqlFirstLitRe.FindStringSubmatch(query); len(m) == 2 && m[1] != "" {
		return []byte(m[1]), true
	}
	return nil, false
}

func (rr *RangeRouter) extractSQLRoutingKey(query string, args []driver.NamedValue) []byte {
	if rr.sqlKeyExtractor != nil {
		if k := rr.sqlKeyExtractor(query, args); len(k) > 0 {
			return k
		}
	}
	if k, ok := extractSQLRoutingKeyFromQuery(query); ok {
		return k
	}
	return []byte("sql")
}

// SubmitSQL routes a deterministic SQL DDL/DML statement through RangeCache
// with automatic 1-hop retry on RangeEpochMismatchError across live splits.
func (rr *RangeRouter) SubmitSQL(
	ctx context.Context,
	routingKey []byte,
	query string,
	args []driver.NamedValue,
	wantRows bool,
	idemKey string,
) (*sqlApplyResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(idemKey) == "" {
		idemKey = fmt.Sprintf("rsql-%s-%s-%d", rr.provider.NodeID(), rr.base.nonce, rr.sqlSeq.Add(1))
	}
	if len(routingKey) == 0 {
		routingKey = rr.extractSQLRoutingKey(query, args)
	}
	encArgs, err := encodeSQLArgs(args)
	if err != nil {
		return nil, err
	}
	payload, err := encodeSQLGatewayPayload(sqlCommandPayload{
		Query:      query,
		Args:       encArgs,
		WantRows:   wantRows,
		RoutingKey: append([]byte(nil), routingKey...),
	})
	if err != nil {
		return nil, err
	}
	res, _, err := rr.SubmitKey(ctx, routingKey, idemKey, payload)
	if err != nil {
		return nil, err
	}
	decoded, err := decodeSQLApplyResponse(res.Response)
	if err != nil {
		return nil, err
	}
	if decoded.Error != "" {
		return nil, errors.New(decoded.Error)
	}
	return decoded, nil
}

// WithSQLReadBarrier executes fn inside a linearizable ReadKey barrier.
func (rr *RangeRouter) WithSQLReadBarrier(ctx context.Context, routingKey []byte, fn func() error) error {
	if len(routingKey) == 0 {
		routingKey = []byte("sql")
	}
	_, err := rr.ReadKey(ctx, routingKey, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
		if fn != nil {
			return fn()
		}
		return nil
	})
	return err
}

// --- Range-aware SQL Connector & ProtocolServers wiring ---

type rangeSubmitterAdapter struct {
	rr *RangeRouter
}

func (a *rangeSubmitterAdapter) ClusterAdmissionStatus(ctx context.Context) (nativewire.ClusterAdmissionStatus, error) {
	return a.rr.ClusterAdmissionStatus(ctx)
}

func (a *rangeSubmitterAdapter) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	return a.rr.SubmitCommandEntryV1(ctx, entry, metadata)
}

func (a *rangeSubmitterAdapter) SubmitCommandEntryWithPreCommitV1(
	ctx context.Context,
	entry []byte,
	metadata nativewire.ClusterRequestMetadata,
	preCommit func(context.Context) error,
) (nativewire.ClusterSubmitResult, error) {
	return a.rr.SubmitCommandEntryWithPreCommitV1(ctx, entry, metadata, preCommit)
}

type rangeSQLConnector struct {
	rr            *RangeRouter
	local         driver.Connector
	branchMgr     *controlplane.PITRBranchManager
	metadataStore controlplane.MetadataStore
	collections   *collections.CollectionManager
	schemaTracker *schemaConstraintTracker
}

func (c *rangeSQLConnector) Connect(ctx context.Context) (driver.Conn, error) {
	localConn, err := c.local.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &rangeSQLConn{
		rr:            c.rr,
		local:         localConn,
		branchMgr:     c.branchMgr,
		metadataStore: c.metadataStore,
		collections:   c.collections,
		schemaTracker: c.schemaTracker,
	}, nil
}

func (c *rangeSQLConnector) Driver() driver.Driver { return c.local.Driver() }

type rangeSQLConn struct {
	rr            *RangeRouter
	local         driver.Conn
	branchMgr     *controlplane.PITRBranchManager
	metadataStore controlplane.MetadataStore
	collections   *collections.CollectionManager
	schemaTracker *schemaConstraintTracker
	inReadOnlyTx  bool
}

type rangeReadOnlySQLTx struct {
	conn  *rangeSQLConn
	inner driver.Tx
}

func (t *rangeReadOnlySQLTx) Commit() error {
	t.conn.inReadOnlyTx = false
	if t.inner != nil {
		return t.inner.Commit()
	}
	return nil
}

func (t *rangeReadOnlySQLTx) Rollback() error {
	t.conn.inReadOnlyTx = false
	if t.inner != nil {
		return t.inner.Rollback()
	}
	return nil
}

var (
	_ driver.Conn               = (*rangeSQLConn)(nil)
	_ driver.ConnBeginTx        = (*rangeSQLConn)(nil)
	_ driver.ExecerContext      = (*rangeSQLConn)(nil)
	_ driver.QueryerContext     = (*rangeSQLConn)(nil)
	_ driver.ConnPrepareContext = (*rangeSQLConn)(nil)
	_ driver.Stmt               = (*rangeSQLStmt)(nil)
	_ driver.StmtExecContext    = (*rangeSQLStmt)(nil)
	_ driver.StmtQueryContext   = (*rangeSQLStmt)(nil)
)

func (c *rangeSQLConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}
func (c *rangeSQLConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	return &rangeSQLStmt{conn: c, query: query}, nil
}
func (c *rangeSQLConn) Close() error {
	c.inReadOnlyTx = false
	if c.local != nil {
		return c.local.Close()
	}
	return nil
}
func (c *rangeSQLConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *rangeSQLConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if opts.ReadOnly {
		if c.rr != nil {
			if err := c.rr.WithSQLReadBarrier(ctx, nil, func() error { return nil }); err != nil {
				return nil, err
			}
		}
		if btx, ok := c.local.(driver.ConnBeginTx); ok {
			tx, err := btx.BeginTx(ctx, opts)
			if err != nil {
				return nil, err
			}
			c.inReadOnlyTx = true
			return &rangeReadOnlySQLTx{conn: c, inner: tx}, nil
		}
		return nil, fmt.Errorf("read-only transaction: %w", tdbsql.ErrTransactionsUnsupported)
	}
	return nil, fmt.Errorf("distributed read-write transactions require autocommit or BEGIN READ ONLY: %w", tdbsql.ErrTransactionsUnsupported)
}

func (c *rangeSQLConn) execCloneDatabaseDDL(ctx context.Context, query string, args []driver.NamedValue) error {
	if c.inReadOnlyTx {
		return tdbsql.ErrReadOnlyTransaction
	}
	if len(args) > 0 {
		return &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: "parameterized CLONE DATABASE DDL is not supported",
		}
	}
	_, err := ExecuteCloneDatabaseDDL(ctx, c.branchMgr, query, time.Now().UTC())
	return err
}

func (c *rangeSQLConn) resolveDurableSchema(ctx context.Context, target, query string) (*TableSchemaConstraints, bool, error) {
	if c.rr != nil {
		var routingKey []byte
		if c.rr.sqlKeyExtractor != nil {
			routingKey = c.rr.extractSQLRoutingKey(query, nil)
		}
		if len(routingKey) == 0 {
			routingKey = []byte(canonicalPolicyTarget(target))
		}
		if len(routingKey) == 0 {
			routingKey = c.rr.extractSQLRoutingKey(query, nil)
		}
		var (
			schema *TableSchemaConstraints
			found  bool
		)
		_, err := c.rr.ReadKey(ctx, routingKey, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
			if db != nil {
				if backend, berr := db.NativeSemanticBackend(); berr == nil && backend != nil {
					if c.collections != nil && c.collections.BackendIdentity() == backend {
						var lerr error
						schema, found, lerr = resolveCollectionManagerSchema(c.collections, target)
						return lerr
					}
					rangeMgr := collections.NewCollectionManager(backend)
					defer func() { _ = rangeMgr.Close() }()
					var lerr error
					schema, found, lerr = resolveCollectionManagerSchema(rangeMgr, target)
					if lerr != nil || found {
						return lerr
					}
				}
			}
			if c.collections != nil {
				var lerr error
				schema, found, lerr = resolveCollectionManagerSchema(c.collections, target)
				return lerr
			}
			return nil
		})
		return schema, found, err
	}
	if c.collections == nil {
		return nil, false, nil
	}
	return resolveCollectionManagerSchema(c.collections, target)
}

func (c *rangeSQLConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if IsCloneDatabaseDDL(query) {
		if err := c.execCloneDatabaseDDL(ctx, query, args); err != nil {
			return nil, err
		}
		return rangeSQLResult{rowsAffected: 0}, nil
	}
	if handled, err := tryExecClusterPolicyDDL(ctx, c.metadataStore, c.schemaTracker, c.resolveDurableSchema, c.inReadOnlyTx, false, query, args); handled {
		if err != nil {
			return nil, err
		}
		return rangeSQLResult{rowsAffected: 0}, nil
	}
	if !IsMutatingSQL(query) {
		if isReadQuerySQL(query) {
			var res driver.Result
			err := c.rr.WithSQLReadBarrier(ctx, c.rr.extractSQLRoutingKey(query, args), func() error {
				execer, ok := c.local.(driver.ExecerContext)
				if !ok {
					return driver.ErrSkip
				}
				var eerr error
				res, eerr = execer.ExecContext(ctx, query, args)
				return eerr
			})
			return res, err
		}
		if execer, ok := c.local.(driver.ExecerContext); ok {
			return execer.ExecContext(ctx, query, args)
		}
		return nil, driver.ErrSkip
	}
	if c.inReadOnlyTx {
		return nil, tdbsql.ErrReadOnlyTransaction
	}
	if tbl, ok := extractConstraintDDLTarget(query); ok {
		unlock := c.schemaTracker.lockTable(tbl)
		defer unlock()
	}
	applyRes, err := c.rr.SubmitSQL(ctx, nil, query, args, false, "")
	if err != nil {
		return nil, err
	}
	c.schemaTracker.RecordDDL(query)
	return rangeSQLResult{rowsAffected: applyRes.RowsAffected, lastInsertID: applyRes.LastInsertID}, nil
}

func (c *rangeSQLConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if IsCloneDatabaseDDL(query) {
		if err := c.execCloneDatabaseDDL(ctx, query, args); err != nil {
			return nil, err
		}
		return &rangeSQLRows{}, nil
	}
	if handled, err := tryExecClusterPolicyDDL(ctx, c.metadataStore, c.schemaTracker, c.resolveDurableSchema, c.inReadOnlyTx, false, query, args); handled {
		if err != nil {
			return nil, err
		}
		return &rangeSQLRows{}, nil
	}
	if !IsMutatingSQL(query) {
		if isReadQuerySQL(query) {
			var mat *rangeSQLRows
			err := c.rr.WithSQLReadBarrier(ctx, c.rr.extractSQLRoutingKey(query, args), func() error {
				querier, ok := c.local.(driver.QueryerContext)
				if !ok {
					return driver.ErrSkip
				}
				rows, qerr := querier.QueryContext(ctx, query, args)
				if qerr != nil {
					return qerr
				}
				defer func() { _ = rows.Close() }()
				cols := append([]string(nil), rows.Columns()...)
				var collected [][]sqlEncodedArg
				dest := make([]driver.Value, len(cols))
				for {
					if nerr := rows.Next(dest); nerr != nil {
						if errors.Is(nerr, io.EOF) {
							break
						}
						return nerr
					}
					encRow := make([]sqlEncodedArg, len(cols))
					for i, v := range dest {
						ea, _ := encodeSQLValue(v)
						encRow[i] = ea
					}
					collected = append(collected, encRow)
				}
				mat = &rangeSQLRows{cols: cols, rows: collected}
				return nil
			})
			if err != nil {
				return nil, err
			}
			return mat, nil
		}
		if querier, ok := c.local.(driver.QueryerContext); ok {
			return querier.QueryContext(ctx, query, args)
		}
		return nil, driver.ErrSkip
	}
	if c.inReadOnlyTx {
		return nil, tdbsql.ErrReadOnlyTransaction
	}
	if tbl, ok := extractConstraintDDLTarget(query); ok {
		unlock := c.schemaTracker.lockTable(tbl)
		defer unlock()
	}
	applyRes, err := c.rr.SubmitSQL(ctx, nil, query, args, true, "")
	if err != nil {
		return nil, err
	}
	c.schemaTracker.RecordDDL(query)
	return &rangeSQLRows{cols: applyRes.Columns, rows: applyRes.Rows}, nil
}

type rangeSQLStmt struct {
	conn  *rangeSQLConn
	query string
}

func (s *rangeSQLStmt) Close() error  { return nil }
func (s *rangeSQLStmt) NumInput() int { return -1 }

func (s *rangeSQLStmt) Exec(args []driver.Value) (driver.Result, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.conn.ExecContext(context.Background(), s.query, named)
}

func (s *rangeSQLStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *rangeSQLStmt) Query(args []driver.Value) (driver.Rows, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.conn.QueryContext(context.Background(), s.query, named)
}

func (s *rangeSQLStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

type rangeSQLResult struct {
	rowsAffected int64
	lastInsertID int64
}

func (r rangeSQLResult) LastInsertId() (int64, error) { return r.lastInsertID, nil }
func (r rangeSQLResult) RowsAffected() (int64, error) { return r.rowsAffected, nil }

type rangeSQLRows struct {
	cols []string
	rows [][]sqlEncodedArg
	idx  int
}

func (r *rangeSQLRows) Columns() []string { return r.cols }
func (r *rangeSQLRows) Close() error      { return nil }
func (r *rangeSQLRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	row := r.rows[r.idx]
	r.idx++
	for i := 0; i < len(dest) && i < len(row); i++ {
		dest[i] = row[i].decode()
	}
	return nil
}

type rangeMongoReadBarrierListener struct {
	net.Listener
	ctx context.Context
	rr  *RangeRouter
}

func (l *rangeMongoReadBarrierListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &rangeMongoReadBarrierConn{
		Conn: conn,
		ctx:  l.ctx,
		rr:   l.rr,
	}, nil
}

type rangeMongoReadBarrierConn struct {
	net.Conn
	ctx context.Context
	rr  *RangeRouter
	buf []byte
}

func extractMongoReadRoutingKey(opCode wire.OpCode, body []byte) []byte {
	if opCode != wire.OpMsg {
		return nil
	}
	msg, err := wire.ParseMsg(body)
	if err != nil || len(msg.Body) < 5 {
		return nil
	}
	doc := bson.Raw(msg.Body)
	elem, err := doc.IndexErr(0)
	if err != nil {
		return nil
	}
	// Do NOT scope "aggregate" since pipeline stages such as $lookup may read
	// foreign collections outside the source collection's range.
	switch strings.ToLower(strings.TrimSpace(elem.Key())) {
	case "find", "count", "distinct", "collstats", "listindexes":
		coll, ok := elem.Value().StringValueOK()
		if !ok || coll == "" {
			return nil
		}
		dbName, ok := doc.Lookup("$db").StringValueOK()
		if !ok || dbName == "" {
			return nil
		}
		return []byte(dbName + "." + coll)
	}
	return nil
}

func buildMongoBarrierErrorReply(opCode wire.OpCode, reqID int32, barrierErr error) ([]byte, bool) {
	errDoc, err := bson.Marshal(bson.D{
		{Key: "ok", Value: 0.0},
		{Key: "errmsg", Value: barrierErr.Error()},
		{Key: "code", Value: int32(10107)},
		{Key: "codeName", Value: "NotWritablePrimary"},
	})
	if err != nil {
		return nil, false
	}
	switch opCode {
	case wire.OpMsg:
		reply, err := wire.AppendMsgMessage(nil, reqID+1, reqID, 0, wire.Document(errDoc))
		return reply, err == nil
	case wire.OpQuery:
		reply, err := wire.AppendReplyMessage(nil, reqID+1, reqID, 0, 0, 0, wire.Document(errDoc))
		return reply, err == nil
	default:
		return nil, false
	}
}

func (c *rangeMongoReadBarrierConn) Read(p []byte) (int, error) {
	if len(c.buf) > 0 {
		n := copy(p, c.buf)
		c.buf = c.buf[n:]
		return n, nil
	}
	for {
		var hdr [wire.HeaderLen]byte
		if _, err := io.ReadFull(c.Conn, hdr[:]); err != nil {
			return 0, err
		}
		msgLen := int(int32(binary.LittleEndian.Uint32(hdr[0:4])))
		reqID := int32(binary.LittleEndian.Uint32(hdr[4:8]))
		opCode := wire.OpCode(int32(binary.LittleEndian.Uint32(hdr[12:16])))
		if msgLen < wire.HeaderLen || msgLen > maxMongoBarrierFrameBytes {
			return 0, fmt.Errorf("gateway: invalid mongo message length %d", msgLen)
		}
		frame := make([]byte, msgLen)
		copy(frame[:wire.HeaderLen], hdr[:])
		if msgLen > wire.HeaderLen {
			if _, err := io.ReadFull(c.Conn, frame[wire.HeaderLen:]); err != nil {
				return 0, err
			}
		}
		body := frame[wire.HeaderLen:]
		if mongoMessageNeedsReadBarrier(opCode, body) {
			readCtx := c.ctx
			// Only scope Mongo read barriers by collection name when no custom
			// KeyExtractor overrides write routing; otherwise retain unscoped
			// all-range fencing so custom-routed writes are always fenced.
			if c.rr.keyExtractor == nil {
				if scopeKey := extractMongoReadRoutingKey(opCode, body); len(scopeKey) > 0 {
					readCtx = WithReadRoutingScope(readCtx, scopeKey)
				}
			}
			if _, err := c.rr.CoordinateRead(readCtx, nativewire.ClusterReadRequest{
				Policy: nativewire.ConsistencyLinearizable,
			}); err != nil {
				if reply, ok := buildMongoBarrierErrorReply(opCode, reqID, err); ok {
					if _, werr := c.Conn.Write(reply); werr != nil {
						return 0, werr
					}
					continue
				}
				return 0, err
			}
		}
		n := copy(p, frame)
		if n < len(frame) {
			c.buf = frame[n:]
		}
		return n, nil
	}
}

// StartRangeProtocolServers mounts nativewire, pgwire, and mongo_gateway over a
// multi-range RangeRouter backed by rangedir.RangeCache so all three wire
// protocols transparently retry across live range splits and merges in 1 hop.
func StartRangeProtocolServers(ctx context.Context, rr *RangeRouter, cfg ProtocolConfig) (*ProtocolServers, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if rr == nil || rr.provider == nil {
		return nil, fmt.Errorf("%w: RangeRouter is nil", virtuallog.ErrInvalidConfig)
	}

	serveCtx, serveCancel := context.WithCancel(context.Background())
	ps := &ProtocolServers{
		router:      rr.base,
		serveCtx:    serveCtx,
		serveCancel: serveCancel,
	}

	cleanup := true
	defer func() {
		if cleanup {
			_ = ps.Close(context.Background())
		}
	}()

	mgr := rr.provider.CollectionManager()
	backend := rr.provider.CollectionBackend()
	if cfg.Enabled() && mgr == nil {
		return nil, fmt.Errorf("%w: protocol servers require non-nil CollectionManager", virtuallog.ErrInvalidConfig)
	}

	if addr := strings.TrimSpace(cfg.NativeAddr); addr != "" {
		ln, err := listenProtocol(addr, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("gateway: listen nativewire %q: %w", addr, err)
		}
		if cfg.TxnCoordinator != nil {
			nativeHandler, herr := NewNativeTxnHandler(cfg.TxnCoordinator, nil)
			if herr != nil {
				_ = ln.Close()
				return nil, fmt.Errorf("gateway: init nativewire multi-shard txn handler: %w", herr)
			}
			mvccSrv, serr := NewNativeMVCCServer(nativeHandler)
			if serr != nil {
				_ = ln.Close()
				return nil, fmt.Errorf("gateway: init nativewire MVCC server: %w", serr)
			}
			ps.nativeMVCCSrv = mvccSrv
			ps.nativeLn = ln
			ps.nativeAddr = ln.Addr().String()
			ps.wg.Add(1)
			go func() {
				defer ps.wg.Done()
				_ = mvccSrv.Serve(serveCtx, ln)
			}()
		} else {
			srv := nativewire.NewServer(nativewire.ServerOptions{
				Collections:            mgr,
				Backend:                backend,
				ClusterSubmitter:       &rangeSubmitterAdapter{rr: rr},
				ClusterReadCoordinator: rr,
			})
			ps.nativeSrv = srv
			ps.nativeLn = ln
			ps.nativeAddr = ln.Addr().String()
			ps.wg.Add(1)
			go func() {
				defer ps.wg.Done()
				_ = srv.Serve(serveCtx, ln)
			}()
		}
	}

	if addr := strings.TrimSpace(cfg.PGAddr); addr != "" {
		rawLn, err := net.Listen("tcp", addr)
		if err != nil {
			return nil, fmt.Errorf("gateway: listen pgwire %q: %w", addr, err)
		}
		var ln net.Listener = rawLn
		if cfg.TLSConfig != nil {
			ln = &pgSSLListener{Listener: rawLn, tlsCfg: cfg.TLSConfig}
		}
		var (
			localConn *tdbsql.Connector
			replDB    *stdsql.DB
		)
		if cfg.TxnCoordinator != nil {
			sqlConn, serr := NewDistributedSQLConnector(cfg.TxnCoordinator)
			if serr != nil {
				_ = ln.Close()
				return nil, fmt.Errorf("gateway: init distributed SQL connector: %w", serr)
			}
			sqlConn.SetMetadataStore(cfg.MetadataStore)
			sqlConn.SetBranchManager(cfg.BranchManager)
			replDB = stdsql.OpenDB(sqlConn)
		} else {
			var sqlOpts []tdbsql.Option
			if cfg.PGDefaultFormat != "" {
				sqlOpts = append(sqlOpts, tdbsql.WithDefaultFormat(cfg.PGDefaultFormat))
			}
			localConn = tdbsql.NewConnector(mgr, sqlOpts...)
			var trackerKey any = rr
			if mgr != nil {
				trackerKey = mgr
			}
			replDB = stdsql.OpenDB(&rangeSQLConnector{
				rr:            rr,
				local:         localConn,
				branchMgr:     cfg.BranchManager,
				metadataStore: cfg.MetadataStore,
				collections:   mgr,
				schemaTracker: sharedSchemaConstraintTracker(trackerKey),
			})
		}
		srv := pgwire.New(nil, pgwire.Config{
			DefaultEngine: cfg.PGDefaultEngine,
			DefaultFormat: cfg.PGDefaultFormat,
			DB:            replDB,
		})
		ps.pgLocalDB = localConn
		ps.pgReplDB = replDB
		ps.pgSrv = srv
		ps.pgLn = ln
		ps.pgAddr = ln.Addr().String()
		ps.wg.Add(1)
		go func() {
			defer ps.wg.Done()
			_ = srv.Serve(ln)
		}()
	}

	if addr := strings.TrimSpace(cfg.MongoAddr); addr != "" {
		ln, err := listenProtocol(addr, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("gateway: listen mongo_gateway %q: %w", addr, err)
		}
		srv := mongogateway.NewServer()
		srv.Collections = mgr
		srv.DefaultCollectionOptions = collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		}
		srv.ClusterCatalogVersion = rr.CatalogVersion

		var serveLn net.Listener = ln
		if cfg.TxnCoordinator != nil {
			mongoAdapter, merr := NewMongoMultiShardTxnAdapter(cfg.TxnCoordinator, nil)
			if merr != nil {
				_ = ln.Close()
				return nil, fmt.Errorf("gateway: init mongo multi-shard txn adapter: %w", merr)
			}
			mongoAdapter.SetFallbackSubmitter(&rangeSubmitterAdapter{rr: rr})
			// MongoMultiShardTxnAdapter implements ClusterSubmitter,
			// ClusterMultiShardTxnProvider, and ClusterMultiShardQueryProvider.
			srv.ClusterSubmitter = mongoAdapter
		} else {
			serveLn = &rangeMongoReadBarrierListener{
				Listener: ln,
				ctx:      serveCtx,
				rr:       rr,
			}
			srv.ClusterSubmitter = &rangeSubmitterAdapter{rr: rr}
		}

		ps.mongoSrv = srv
		ps.mongoLn = serveLn
		ps.mongoAddr = serveLn.Addr().String()
		ps.wg.Add(1)
		go func() {
			defer ps.wg.Done()
			_ = srv.Serve(serveCtx, serveLn)
		}()
	}

	cleanup = false
	return ps, nil
}
