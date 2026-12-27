package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

// RangeManagerConfig configures a unified-keyspace multi-range host managing
// N dynamic [StartKey, EndKey) PartitionHost ranges on ONE node-wide *treedb.DB
// (SharedDB) + ONE safekeeper.Engine + ONE safekeeper.GroupWALStore + ONE
// multiplexed TCPTransport + ONE P2PRangeStreamServer with zero S3 dependency.
type RangeManagerConfig struct {
	NodeID               uint64
	OwnerID              string
	DataDir              string
	SharedDB             *treedb.DB // optional caller-owned SharedDB; if nil, opens <DataDir>/db
	RaftAddr             string
	P2PStreamAddr        string
	Peers                map[uint64]string
	PeerStreamAddrs      map[uint64]string
	DBOptions            *treedb.Options
	DefaultDBProfile     treedb.Profile
	WALOptions           safekeeper.DiskWALOptions
	EngineWorkers        int
	TickInterval         time.Duration
	ElectionTick         int
	HeartbeatTick        int
	PollInterval         time.Duration
	ApplyFuncFactory     func(db *treedb.DB) replication.ApplyFunc
	CanBatchApply        func(env replication.CommandEnvelope) bool
	ExtractRoutingKey    func(payload []byte) ([]byte, bool)
	OnBeforeMergePublish func(leftPartitionID, rightPartitionID string, rightReadFenceWall int64, rightReadFenceLogical uint32)
	TLS                  TLSConfig
	World                *dst.World
	EnableWANLanes       bool
	MaxBulkBytesPerSec   int64
}

// MountRangeConfig configures mounting a single [StartKey, EndKey) range onto a
// RangeManager's SharedDB and shared Safekeeper Engine.
type MountRangeConfig struct {
	Descriptor       rangedir.RangeDescriptor
	Role             virtuallog.Role
	PeerStreamAddrs  []string
	AutoStartTailing bool
	Join             bool
	OnTailError      func(err error)
}

type managedRange struct {
	rangeID      rangedir.RangeID
	partID       string
	bounds       replication.RangeBounds
	desc         rangedir.RangeDescriptor
	skLoglet     *safekeeper.Loglet
	host         *virtuallog.PartitionHost
	streamClient *tcp.P2PRangeStreamClient
	customPeers  bool
}

type rangeSpanState uint8

const (
	rangeSpanMounted rangeSpanState = iota + 1
	rangeSpanMounting
	rangeSpanRemoving
)

type rangeSpanEntry struct {
	startKey []byte
	endKey   []byte
	rangeID  rangedir.RangeID
	state    rangeSpanState
}

func (e rangeSpanEntry) overlaps(start, end []byte) bool {
	if (len(e.endKey) > 0 && bytes.Compare(e.startKey, e.endKey) >= 0) ||
		(len(end) > 0 && bytes.Compare(start, end) >= 0) ||
		(len(end) > 0 && bytes.Compare(e.startKey, end) >= 0) {
		return false
	}
	return len(e.endKey) == 0 || bytes.Compare(start, e.endKey) < 0
}

func (s rangeSpanState) label() string {
	switch s {
	case rangeSpanMounted:
		return "mounted"
	case rangeSpanMounting:
		return "mounting"
	case rangeSpanRemoving:
		return "removing/purging"
	default:
		return "active"
	}
}

// rangeSpanIndex maintains pairwise-disjoint active range spans (mounted,
// mounting, and removing) sorted strictly ascending by StartKey so overlap
// checks run in O(log R) by inspecting only the immediate predecessor and
// successor intervals around sort.Search(StartKey).
type rangeSpanIndex struct {
	spans []rangeSpanEntry
}

func (idx *rangeSpanIndex) searchStart(start []byte) int {
	return sort.Search(len(idx.spans), func(i int) bool {
		return bytes.Compare(idx.spans[i].startKey, start) >= 0
	})
}

func (idx *rangeSpanIndex) findOverlap(start, end []byte) (pos int, conflict rangeSpanEntry, overlaps bool) {
	pos = idx.searchStart(start)
	if pos > 0 && idx.spans[pos-1].overlaps(start, end) {
		return pos, idx.spans[pos-1], true
	}
	if pos < len(idx.spans) && idx.spans[pos].overlaps(start, end) {
		return pos, idx.spans[pos], true
	}
	return pos, rangeSpanEntry{}, false
}

func (idx *rangeSpanIndex) insertAt(pos int, entry rangeSpanEntry) {
	idx.spans = append(idx.spans, rangeSpanEntry{})
	if pos < len(idx.spans)-1 {
		copy(idx.spans[pos+1:], idx.spans[pos:])
	}
	idx.spans[pos] = entry
}

func (idx *rangeSpanIndex) setState(start []byte, rangeID rangedir.RangeID, state rangeSpanState) {
	pos := idx.searchStart(start)
	if pos < len(idx.spans) && idx.spans[pos].rangeID == rangeID {
		idx.spans[pos].state = state
		return
	}
	for i := range idx.spans {
		if idx.spans[i].rangeID == rangeID {
			idx.spans[i].state = state
			return
		}
	}
}

func (idx *rangeSpanIndex) remove(start []byte, rangeID rangedir.RangeID) {
	pos := idx.searchStart(start)
	if pos < len(idx.spans) && idx.spans[pos].rangeID == rangeID {
		copy(idx.spans[pos:], idx.spans[pos+1:])
		idx.spans[len(idx.spans)-1] = rangeSpanEntry{}
		idx.spans = idx.spans[:len(idx.spans)-1]
		return
	}
	for i := range idx.spans {
		if idx.spans[i].rangeID == rangeID {
			copy(idx.spans[i:], idx.spans[i+1:])
			idx.spans[len(idx.spans)-1] = rangeSpanEntry{}
			idx.spans = idx.spans[:len(idx.spans)-1]
			return
		}
	}
}

func (idx *rangeSpanIndex) clear() {
	clear(idx.spans)
	idx.spans = idx.spans[:0]
}

// RangeManager hosts arbitrary numbers of contiguous unified-keyspace ranges on
// one SharedDB + one multiplexed Safekeeper Engine/GroupWALStore and serves
// peer-to-peer framed TCP/mTLS range snapshots with zero S3 dependency.
type RangeManager struct {
	nodeID               uint64
	ownerID              string
	dataDir              string
	ownsDB               bool
	db                   *treedb.DB
	walStore             *safekeeper.GroupWALStore
	raftTransport        *tcp.TCPTransport
	engine               *safekeeper.Engine
	p2pStreamSrv         *tcp.P2PRangeStreamServer
	tlsState             *nodeTLSState
	tickInterval         time.Duration
	electionTick         int
	heartbeatTick        int
	pollInterval         time.Duration
	applyFuncFactory     func(db *treedb.DB) replication.ApplyFunc
	canBatchApply        func(env replication.CommandEnvelope) bool
	extractRoutingKey    func(payload []byte) ([]byte, bool)
	onBeforeMergePublish func(leftPartitionID, rightPartitionID string, rightReadFenceWall int64, rightReadFenceLogical uint32)
	world                *dst.World
	bgCtx                context.Context
	bgCancel             context.CancelFunc
	bgWG                 sync.WaitGroup

	mu              sync.RWMutex
	closed          bool
	peerRaftAddrs   map[uint64]string
	peerStreamAddrs map[uint64]string
	rangesByPartID  map[string]*managedRange
	rangesByID      map[rangedir.RangeID]*managedRange
	mountingSpans   map[rangedir.RangeID]rangedir.RangeDescriptor
	mountingDone    map[rangedir.RangeID]chan struct{}
	removingSpans   map[rangedir.RangeID]rangedir.RangeDescriptor
	removingDone    map[rangedir.RangeID]chan struct{}
	activeSpans     rangeSpanIndex
}

var (
	_ tcp.RangeSnapshotProvider  = (*RangeManager)(nil)
	_ rangedir.RangeHostRegistry = (*RangeManager)(nil)
)

// NewRangeManager initializes the node-wide SharedDB (<DataDir>/db),
// multiplexed GroupWALStore (<DataDir>/wal), shared Safekeeper Engine,
// multiplexed TCP Raft transport, and P2PRangeStreamServer.
func NewRangeManager(ctx context.Context, cfg RangeManagerConfig) (*RangeManager, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.NodeID == 0 {
		return nil, fmt.Errorf("%w: RangeManagerConfig.NodeID must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.DataDir) == "" {
		return nil, fmt.Errorf("%w: RangeManagerConfig.DataDir is empty", virtuallog.ErrInvalidConfig)
	}
	if cfg.MaxBulkBytesPerSec < 0 {
		return nil, fmt.Errorf("%w: RangeManagerConfig.MaxBulkBytesPerSec (%d) must be >= 0", virtuallog.ErrInvalidConfig, cfg.MaxBulkBytesPerSec)
	}
	if cfg.MaxBulkBytesPerSec > 0 && !cfg.EnableWANLanes {
		return nil, fmt.Errorf("%w: RangeManagerConfig.MaxBulkBytesPerSec (%d) requires EnableWANLanes=true", virtuallog.ErrInvalidConfig, cfg.MaxBulkBytesPerSec)
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("range manager: create data dir %q: %w", cfg.DataDir, err)
	}

	ownerID := strings.TrimSpace(cfg.OwnerID)
	if ownerID == "" {
		ownerID = fmt.Sprintf("node-%d", cfg.NodeID)
	}
	tickInterval := cfg.TickInterval
	if tickInterval <= 0 {
		tickInterval = defaultTickInterval
	}
	electionTick := cfg.ElectionTick
	if electionTick <= 0 {
		electionTick = defaultElectionTick
	}
	heartbeatTick := cfg.HeartbeatTick
	if heartbeatTick <= 0 {
		heartbeatTick = defaultHeartbeatTick
	}
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}
	applyFactory := cfg.ApplyFuncFactory
	if applyFactory == nil {
		applyFactory = makeKVApplyFunc
	}
	canBatch := cfg.CanBatchApply
	if canBatch == nil {
		canBatch = canBatchKVCommand
	}

	var tlsState *nodeTLSState
	if cfg.TLS.Enabled() {
		var err error
		tlsState, err = initNodeTLS(NodeConfig{TLS: cfg.TLS})
		if err != nil {
			return nil, fmt.Errorf("range manager: init TLS: %w", err)
		}
	}

	db := cfg.SharedDB
	ownsDB := false
	if db == nil {
		dbDir := filepath.Join(cfg.DataDir, "db")
		if err := os.MkdirAll(dbDir, 0o755); err != nil {
			_ = tlsState.Close()
			return nil, fmt.Errorf("range manager: create db dir %q: %w", dbDir, err)
		}
		var dbOpts treedb.Options
		if cfg.DBOptions != nil {
			dbOpts = *cfg.DBOptions
		}
		dbOpts.Dir = dbDir
		if dbOpts.ResolvedProfile == "" {
			prof := cfg.DefaultDBProfile
			if prof == "" {
				prof = treedb.ProfileCommandWALRelaxed
			}
			if norm, ok := treedb.NormalizePublicProfile(prof); ok {
				entries, _ := os.ReadDir(dbDir)
				if len(entries) == 0 {
					treedb.ApplyProfile(&dbOpts, norm)
				}
			}
		}
		var err error
		db, err = treedb.Open(dbOpts)
		if err != nil {
			_ = tlsState.Close()
			return nil, fmt.Errorf("range manager: open shared treedb %q: %w", dbDir, err)
		}
		ownsDB = true
	}

	walDir := filepath.Join(cfg.DataDir, "wal")
	walOpts := cfg.WALOptions
	if walOpts.World == nil {
		walOpts.World = cfg.World
	}
	walStore, err := safekeeper.OpenGroupWALStore(walDir, walOpts)
	if err != nil {
		if ownsDB {
			_ = db.Close()
		}
		_ = tlsState.Close()
		return nil, fmt.Errorf("range manager: open group WAL %q: %w", walDir, err)
	}

	raftAddr := cfg.RaftAddr
	if raftAddr == "" {
		raftAddr = "127.0.0.1:0"
	}
	remotePeers := filterRemotePeers(cfg.NodeID, cfg.Peers)
	raftTransport, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:         raftAddr,
		Peers:              remotePeers,
		TLSConfig:          tlsState.raftServerTLS(),
		GetClientTLSConfig: tlsState.raftClientTLSFactory(),
		PeerAuthorizer:     tlsState.raftAuthorizer(),
		World:              cfg.World,
		EnableWANLanes:     cfg.EnableWANLanes,
		MaxBulkBytesPerSec: cfg.MaxBulkBytesPerSec,
	})
	if err != nil {
		_ = walStore.Close()
		if ownsDB {
			_ = db.Close()
		}
		_ = tlsState.Close()
		return nil, fmt.Errorf("range manager: start raft transport: %w", err)
	}

	engine, err := safekeeper.NewEngine(safekeeper.EngineConfig{
		LocalNodeID:  cfg.NodeID,
		Workers:      cfg.EngineWorkers,
		TickInterval: tickInterval,
		WALStore:     walStore,
		Transport:    raftTransport,
		World:        cfg.World,
	})
	if err != nil {
		_ = raftTransport.Close()
		_ = walStore.Close()
		if ownsDB {
			_ = db.Close()
		}
		_ = tlsState.Close()
		return nil, fmt.Errorf("range manager: start safekeeper engine: %w", err)
	}

	peerRaftCopy := make(map[uint64]string, len(remotePeers))
	for id, addr := range remotePeers {
		peerRaftCopy[id] = addr
	}
	peerStreamCopy := make(map[uint64]string, len(cfg.PeerStreamAddrs))
	for id, addr := range cfg.PeerStreamAddrs {
		if id != cfg.NodeID && strings.TrimSpace(addr) != "" {
			peerStreamCopy[id] = strings.TrimSpace(addr)
		}
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	rm := &RangeManager{
		nodeID:               cfg.NodeID,
		ownerID:              ownerID,
		dataDir:              cfg.DataDir,
		ownsDB:               ownsDB,
		db:                   db,
		walStore:             walStore,
		raftTransport:        raftTransport,
		engine:               engine,
		tlsState:             tlsState,
		tickInterval:         tickInterval,
		electionTick:         electionTick,
		heartbeatTick:        heartbeatTick,
		pollInterval:         pollInterval,
		applyFuncFactory:     applyFactory,
		canBatchApply:        canBatch,
		extractRoutingKey:    cfg.ExtractRoutingKey,
		onBeforeMergePublish: cfg.OnBeforeMergePublish,
		world:                cfg.World,
		bgCtx:                bgCtx,
		bgCancel:             bgCancel,
		peerRaftAddrs:        peerRaftCopy,
		peerStreamAddrs:      peerStreamCopy,
		rangesByPartID:       make(map[string]*managedRange),
		rangesByID:           make(map[rangedir.RangeID]*managedRange),
		mountingSpans:        make(map[rangedir.RangeID]rangedir.RangeDescriptor),
		mountingDone:         make(map[rangedir.RangeID]chan struct{}),
		removingSpans:        make(map[rangedir.RangeID]rangedir.RangeDescriptor),
		removingDone:         make(map[rangedir.RangeID]chan struct{}),
	}

	p2pAddr := cfg.P2PStreamAddr
	if p2pAddr == "" {
		p2pAddr = "127.0.0.1:0"
	}
	p2pSrv, err := tcp.NewP2PRangeStreamServer(tcp.P2PRangeStreamServerConfig{
		ListenAddr:         p2pAddr,
		Provider:           rm,
		TLSConfig:          tlsState.p2pServerTLS(),
		AllowedClientRoles: tlsState.p2pAllowedRoles(),
		World:              cfg.World,
		BulkPacer:          raftTransport.BulkPacer(),
	})
	if err != nil {
		bgCancel()
		_ = engine.Close()
		_ = raftTransport.Close()
		_ = walStore.Close()
		if ownsDB {
			_ = db.Close()
		}
		_ = tlsState.Close()
		return nil, fmt.Errorf("range manager: start p2p range stream server: %w", err)
	}
	rm.p2pStreamSrv = p2pSrv
	return rm, nil
}

// DB returns the node-wide SharedDB hosted by this RangeManager.
func (rm *RangeManager) DB() *treedb.DB { return rm.db }

// Engine returns the shared multi-partition Safekeeper Engine.
func (rm *RangeManager) Engine() *safekeeper.Engine { return rm.engine }

// WALStore returns the shared multiplexed GroupWALStore.
func (rm *RangeManager) WALStore() *safekeeper.GroupWALStore { return rm.walStore }

// RaftAddr returns the bound host:port address of the multiplexed Raft transport.
func (rm *RangeManager) RaftAddr() string { return rm.raftTransport.Addr() }

// RaftTransport returns the shared multiplexed TCP Raft transport.
func (rm *RangeManager) RaftTransport() *tcp.TCPTransport {
	if rm == nil {
		return nil
	}
	return rm.raftTransport
}

// TransportStats returns a snapshot of the shared Raft TCP transport counters.
func (rm *RangeManager) TransportStats() tcp.TCPTransportStats {
	if rm == nil || rm.raftTransport == nil {
		return tcp.TCPTransportStats{}
	}
	return rm.raftTransport.Stats()
}

// StreamAddr returns the bound host:port address of the P2PRangeStreamServer.
func (rm *RangeManager) StreamAddr() string { return rm.p2pStreamSrv.Addr() }

// StreamsServed returns the number of P2P range snapshot streams successfully
// served by this RangeManager's P2PRangeStreamServer.
func (rm *RangeManager) StreamsServed() uint64 { return rm.p2pStreamSrv.StreamsServed() }

// Host returns the mounted PartitionHost for rangeID, or nil if not mounted.
func (rm *RangeManager) Host(rangeID rangedir.RangeID) *virtuallog.PartitionHost {
	rm.mu.RLock()
	mr := rm.rangesByID[rangeID]
	rm.mu.RUnlock()
	if mr == nil {
		return nil
	}
	return mr.host
}

// HostByPartitionID returns the mounted PartitionHost for canonical partitionID
// (e.g. "range-1"), or nil if not mounted.
func (rm *RangeManager) HostByPartitionID(partitionID string) *virtuallog.PartitionHost {
	if rm == nil || partitionID == "" {
		return nil
	}
	rm.mu.RLock()
	mr := rm.rangesByPartID[partitionID]
	rm.mu.RUnlock()
	if mr == nil {
		return nil
	}
	return mr.host
}

// MountedDescriptors returns a defensive snapshot of all currently mounted
// RangeDescriptors sorted ascending by RangeID.
func (rm *RangeManager) MountedDescriptors() []rangedir.RangeDescriptor {
	if rm == nil {
		return nil
	}
	rm.mu.RLock()
	out := make([]rangedir.RangeDescriptor, 0, len(rm.rangesByID))
	for _, mr := range rm.rangesByID {
		if mr != nil {
			out = append(out, mr.desc.Clone())
		}
	}
	rm.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].RangeID < out[j].RangeID
	})
	return out
}

// RangeLeaderID returns the currently known Raft leader node ID for rangeID,
// or 0 if not mounted or no leader is known.
func (rm *RangeManager) RangeLeaderID(rangeID rangedir.RangeID) uint64 {
	id, _ := rm.RangeLeaderAndTerm(rangeID)
	return id
}

// RangeLeaderAndTerm returns the currently known Raft leader node ID and its
// live consensus term for rangeID, or (0, 0) if not mounted or no leader is
// known.
func (rm *RangeManager) RangeLeaderAndTerm(rangeID rangedir.RangeID) (uint64, uint64) {
	if rm == nil {
		return 0, 0
	}
	rm.mu.RLock()
	mr := rm.rangesByID[rangeID]
	rm.mu.RUnlock()
	if mr == nil || mr.skLoglet == nil {
		return 0, 0
	}
	return mr.skLoglet.LeaderAndTerm()
}

// RangeLeaderIDByPartitionID returns the currently known Raft leader node ID
// for partitionID, or 0 if not mounted or no leader is known.
func (rm *RangeManager) RangeLeaderIDByPartitionID(partitionID string) uint64 {
	id, _ := rm.RangeLeaderAndTermByPartitionID(partitionID)
	return id
}

// RangeLeaderAndTermByPartitionID returns the currently known Raft leader node
// ID and its live consensus term for partitionID, or (0, 0) if not mounted or
// no leader is known.
func (rm *RangeManager) RangeLeaderAndTermByPartitionID(partitionID string) (uint64, uint64) {
	if rm == nil || partitionID == "" {
		return 0, 0
	}
	rm.mu.RLock()
	mr := rm.rangesByPartID[partitionID]
	rm.mu.RUnlock()
	if mr == nil || mr.skLoglet == nil {
		return 0, 0
	}
	return mr.skLoglet.LeaderAndTerm()
}

// RangeCount returns the number of ranges currently mounted on this RangeManager.
func (rm *RangeManager) RangeCount() int {
	rm.mu.RLock()
	n := len(rm.rangesByID)
	rm.mu.RUnlock()
	return n
}

// SetPeerAddr registers or updates a remote peer's Raft TCP address and P2P
// range snapshot stream address across the shared transport and all mounted ranges.
func (rm *RangeManager) SetPeerAddr(peerID uint64, raftAddr, streamAddr string) {
	if peerID == 0 || peerID == rm.nodeID {
		return
	}
	raftAddr = strings.TrimSpace(raftAddr)
	streamAddr = strings.TrimSpace(streamAddr)

	rm.mu.Lock()
	if raftAddr != "" {
		rm.peerRaftAddrs[peerID] = raftAddr
	}
	if streamAddr != "" {
		rm.peerStreamAddrs[peerID] = streamAddr
	}
	addrs := rm.sortedPeerStreamAddrsLocked()
	var clients []*tcp.P2PRangeStreamClient
	for _, mr := range rm.rangesByID {
		if !mr.customPeers && mr.streamClient != nil {
			clients = append(clients, mr.streamClient)
		}
	}
	rm.mu.Unlock()

	if raftAddr != "" {
		rm.raftTransport.AddPeer(peerID, raftAddr)
	}
	for _, c := range clients {
		c.SetPeerAddrs(addrs)
	}
}

func (rm *RangeManager) sortedPeerStreamAddrsLocked() []string {
	if len(rm.peerStreamAddrs) == 0 {
		return nil
	}
	ids := make([]uint64, 0, len(rm.peerStreamAddrs))
	for id := range rm.peerStreamAddrs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		out = append(out, rm.peerStreamAddrs[id])
	}
	return out
}

func (rm *RangeManager) newStreamClient(peerAddrs []string, checkLocalEpoch func() uint64) *tcp.P2PRangeStreamClient {
	cfg := tcp.P2PRangeStreamClientConfig{
		PeerAddrs:       peerAddrs,
		World:           rm.world,
		CheckLocalEpoch: checkLocalEpoch,
	}
	if rm.tlsState.enabled() {
		cfg.CertBundle = rm.tlsState.bundle
		if rm.tlsState.requireClientCert || rm.tlsState.hasCA() {
			cfg.TLSClientOpts = tlsconfig.ClientOptions{
				AllowedServerRoles: rm.tlsState.p2pAllowedRoles(),
			}
		}
	}
	return tcp.NewP2PRangeStreamClient(cfg)
}

// MountRange mounts a dynamic [StartKey, EndKey) range onto this RangeManager's
// SharedDB and shared Safekeeper Engine with zero S3 dependency.
func (rm *RangeManager) MountRange(ctx context.Context, mcfg MountRangeConfig) (*virtuallog.PartitionHost, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	desc := mcfg.Descriptor.Clone()
	if err := desc.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}
	bounds := replication.RangeBounds{
		StartKey: desc.StartKey,
		EndKey:   desc.EndKey,
	}
	if err := bounds.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}
	role := mcfg.Role
	if role == "" {
		role = virtuallog.RolePrimary
	}
	if role != virtuallog.RolePrimary && role != virtuallog.RoleFollower {
		return nil, fmt.Errorf("%w: unsupported role %q", virtuallog.ErrInvalidConfig, role)
	}
	consensusEpoch := desc.ConsensusEpoch
	if consensusEpoch == 0 {
		consensusEpoch = 1
	}
	voters := desc.Voters
	if len(voters) == 0 {
		voters = []uint64{rm.nodeID}
	}
	partID := desc.PartitionID()

	rm.mu.Lock()
	if rm.closed {
		rm.mu.Unlock()
		return nil, virtuallog.ErrClosed
	}
	if _, dup := rm.rangesByID[desc.RangeID]; dup {
		rm.mu.Unlock()
		return nil, fmt.Errorf("%w: range %d already mounted", virtuallog.ErrInvalidConfig, desc.RangeID)
	}
	if _, dup := rm.mountingSpans[desc.RangeID]; dup {
		rm.mu.Unlock()
		return nil, fmt.Errorf("%w: range %d mount already in progress", virtuallog.ErrInvalidConfig, desc.RangeID)
	}
	if _, rem := rm.removingSpans[desc.RangeID]; rem {
		rm.mu.Unlock()
		return nil, fmt.Errorf("%w: range %d removal/purge still in progress", virtuallog.ErrInvalidConfig, desc.RangeID)
	}
	insertPos, conflict, overlaps := rm.activeSpans.findOverlap(desc.StartKey, desc.EndKey)
	if overlaps {
		rm.mu.Unlock()
		return nil, fmt.Errorf("%w: range %d [%x,%x) overlaps %s range %d [%x,%x)",
			virtuallog.ErrInvalidConfig, desc.RangeID, desc.StartKey, desc.EndKey,
			conflict.state.label(), conflict.rangeID, conflict.startKey, conflict.endKey)
	}
	descClone := desc.Clone()
	mountDone := make(chan struct{})
	rm.mountingSpans[desc.RangeID] = descClone
	rm.mountingDone[desc.RangeID] = mountDone
	rm.activeSpans.insertAt(insertPos, rangeSpanEntry{
		startKey: descClone.StartKey,
		endKey:   descClone.EndKey,
		rangeID:  desc.RangeID,
		state:    rangeSpanMounting,
	})
	peerAddrs := append([]string(nil), mcfg.PeerStreamAddrs...)
	customPeers := len(peerAddrs) > 0
	if !customPeers {
		peerAddrs = rm.sortedPeerStreamAddrsLocked()
	}
	peerRaftSnap := make(map[uint64]string, len(rm.peerRaftAddrs))
	for id, addr := range rm.peerRaftAddrs {
		peerRaftSnap[id] = addr
	}
	rm.mu.Unlock()

	committed := false
	defer func() {
		if !committed {
			rm.mu.Lock()
			delete(rm.mountingSpans, desc.RangeID)
			delete(rm.mountingDone, desc.RangeID)
			rm.activeSpans.remove(descClone.StartKey, desc.RangeID)
			rm.mu.Unlock()
			close(mountDone)
		}
	}()

	skLoglet, err := rm.engine.OpenLoglet(ctx, safekeeper.Config{
		PartitionID:   partID,
		Epoch:         consensusEpoch,
		NodeIDs:       voters,
		LocalNodeID:   rm.nodeID,
		TickInterval:  rm.tickInterval,
		ElectionTick:  rm.electionTick,
		HeartbeatTick: rm.heartbeatTick,
		Transport:     rm.raftTransport,
		PeerAddrs:     peerRaftSnap,
		Join:          mcfg.Join,
		World:         rm.world,
	})
	if err != nil {
		return nil, fmt.Errorf("range manager: open safekeeper group %s: %w", partID, err)
	}

	var hostPtr atomic.Pointer[virtuallog.PartitionHost]
	initialEpoch := desc.RangeEpoch
	streamClient := rm.newStreamClient(peerAddrs, func() uint64 {
		if h := hostPtr.Load(); h != nil {
			return h.RangeEpoch()
		}
		return initialEpoch
	})

	wrappedLoglet := &compactionBridgingLoglet{inner: skLoglet}
	parentRangeID := desc.RangeID
	hostCfg := virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                rm.ownerID,
		SharedDB:               rm.db,
		RangeBounds:            &bounds,
		RangeEpoch:             desc.RangeEpoch,
		RangeSnapshotSource:    streamClient,
		Loglet:                 wrappedLoglet,
		ApplyFuncFactory:       rm.applyFuncFactory,
		CanBatchApply:          rm.canBatchApply,
		ExtractRoutingKey:      rm.extractRoutingKey,
		AllowNoSnapshotBackend: true,
		OnSplitApplied: func(left, right virtuallog.RangeBoundsDescriptor) {
			rm.handleSplitApplied(parentRangeID, left, right)
		},
		OnBeforeMergePublish: rm.onBeforeMergePublish,
		World:                rm.world,
	}

	// Persist initial LocalRangeMeta BEFORE opening PartitionHost / starting
	// background tailing so an in-flight SplitBarrier/MergeBarrier replay can
	// never race with and be overwritten by this initial write.
	var (
		wroteInitMeta bool
		initMetaKey   []byte
		initMetaRaw   []byte
	)
	if rm.db != nil {
		if _, found, rerr := virtuallog.ReadLocalRangeMeta(rm.db, partID); rerr == nil && !found {
			initMeta := virtuallog.LocalRangeMeta{
				PartitionID: partID,
				Bounds:      bounds.Clone(),
				RangeEpoch:  desc.RangeEpoch,
			}
			if rawMeta, jerr := json.Marshal(initMeta); jerr == nil {
				initMetaKey = []byte(replication.SystemRangePrefix + partID + "/\x00meta")
				initMetaRaw = rawMeta
				if serr := rm.db.Set(initMetaKey, initMetaRaw); serr == nil {
					wroteInitMeta = true
				}
			}
		}
	}
	rollbackInitMeta := func() {
		if !wroteInitMeta || rm.db == nil {
			return
		}
		if curRaw, gerr := rm.db.Get(initMetaKey); gerr == nil && bytes.Equal(curRaw, initMetaRaw) {
			_ = rm.db.Delete(initMetaKey)
		}
	}

	var host *virtuallog.PartitionHost
	if role == virtuallog.RoleFollower {
		host, err = virtuallog.OpenReplicaHost(ctx, hostCfg, virtuallog.ReplicaOptions{
			PollInterval:     rm.pollInterval,
			AutoStartTailing: mcfg.AutoStartTailing,
			OnTailError:      mcfg.OnTailError,
		})
	} else {
		host, err = virtuallog.OpenPartitionHost(ctx, hostCfg)
	}
	if err != nil {
		_ = skLoglet.Close()
		rollbackInitMeta()
		return nil, fmt.Errorf("range manager: open partition host %s: %w", partID, err)
	}
	hostPtr.Store(host)

	mr := &managedRange{
		rangeID:      desc.RangeID,
		partID:       partID,
		bounds:       bounds.Clone(),
		desc:         desc,
		skLoglet:     skLoglet,
		host:         host,
		streamClient: streamClient,
		customPeers:  customPeers,
	}

	rm.mu.Lock()
	if rm.closed {
		rm.mu.Unlock()
		_ = host.Close()
		rollbackInitMeta()
		return nil, virtuallog.ErrClosed
	}
	delete(rm.mountingSpans, desc.RangeID)
	delete(rm.mountingDone, desc.RangeID)
	rm.rangesByID[desc.RangeID] = mr
	rm.rangesByPartID[partID] = mr
	rm.activeSpans.setState(descClone.StartKey, desc.RangeID, rangeSpanMounted)
	committed = true
	rm.mu.Unlock()
	close(mountDone)

	return host, nil
}

func (rm *RangeManager) handleSplitApplied(parentID rangedir.RangeID, left, right virtuallog.RangeBoundsDescriptor) {
	if right.RangeID == 0 {
		return
	}
	rightID := rangedir.RangeID(right.RangeID)

	rm.mu.RLock()
	if rm.closed {
		rm.mu.RUnlock()
		return
	}
	if _, already := rm.rangesByID[rightID]; already {
		rm.mu.RUnlock()
		return
	}
	if _, mounting := rm.mountingSpans[rightID]; mounting {
		rm.mu.RUnlock()
		return
	}
	parent := rm.rangesByID[parentID]
	if parent == nil {
		rm.mu.RUnlock()
		return
	}
	leftDesc := parent.desc.Clone()
	leftDesc.StartKey = append([]byte(nil), left.Bounds.StartKey...)
	leftDesc.EndKey = append([]byte(nil), left.Bounds.EndKey...)
	if left.RangeEpoch > 0 {
		leftDesc.RangeEpoch = left.RangeEpoch
	}
	rightDesc := parent.desc.Clone()
	rightDesc.RangeID = rightID
	rightDesc.StartKey = append([]byte(nil), right.Bounds.StartKey...)
	rightDesc.EndKey = append([]byte(nil), right.Bounds.EndKey...)
	if right.RangeEpoch > 0 {
		rightDesc.RangeEpoch = right.RangeEpoch
	}
	rm.bgWG.Add(1)
	rm.mu.RUnlock()

	go func() {
		defer rm.bgWG.Done()
		_, _ = rm.BootSplitRight(rm.bgCtx, leftDesc, rightDesc)
	}()
}

// UpdateRangeEpoch updates the structural RangeEpoch on a mounted range host,
// rejecting updates that would roll back either the manager's or the host's
// current epoch.
func (rm *RangeManager) UpdateRangeEpoch(rangeID rangedir.RangeID, newEpoch uint64) error {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	mr, ok := rm.rangesByID[rangeID]
	if !ok {
		return tcp.ErrRangeNotFound
	}
	if newEpoch < mr.desc.RangeEpoch {
		return fmt.Errorf("%w: range %d cannot roll back epoch %d -> %d",
			rangedir.ErrStaleRangeEpoch, rangeID, mr.desc.RangeEpoch, newEpoch)
	}
	if mr.host != nil {
		if curEpoch, ok := mr.host.SetRangeEpochIfAtLeast(newEpoch); !ok {
			return fmt.Errorf("%w: range %d cannot roll back epoch %d -> %d",
				rangedir.ErrStaleRangeEpoch, rangeID, curEpoch, newEpoch)
		}
	}
	mr.desc.RangeEpoch = newEpoch
	return nil
}

// UpdateRangeBounds updates the active [StartKey, EndKey) span and optional
// RangeEpoch for a mounted range (e.g., after an online split or merge),
// maintaining the O(log R) sorted span index without allowing overlaps.
func (rm *RangeManager) UpdateRangeBounds(rangeID rangedir.RangeID, startKey, endKey []byte, newEpoch uint64) error {
	nextBounds := replication.RangeBounds{
		StartKey: append([]byte(nil), startKey...),
		EndKey:   append([]byte(nil), endKey...),
	}
	if err := nextBounds.Validate(); err != nil {
		return fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}

	rm.mu.Lock()
	defer rm.mu.Unlock()
	mr, ok := rm.rangesByID[rangeID]
	if !ok {
		return tcp.ErrRangeNotFound
	}
	if newEpoch > 0 && newEpoch < mr.desc.RangeEpoch {
		return fmt.Errorf("%w: range %d cannot roll back epoch %d -> %d",
			rangedir.ErrStaleRangeEpoch, rangeID, mr.desc.RangeEpoch, newEpoch)
	}
	oldStart := mr.desc.StartKey
	oldEnd := mr.desc.EndKey
	rm.activeSpans.remove(oldStart, rangeID)
	restoreOld := func() {
		restorePos := rm.activeSpans.searchStart(oldStart)
		rm.activeSpans.insertAt(restorePos, rangeSpanEntry{
			startKey: oldStart,
			endKey:   oldEnd,
			rangeID:  rangeID,
			state:    rangeSpanMounted,
		})
	}
	insertPos, conflict, overlaps := rm.activeSpans.findOverlap(nextBounds.StartKey, nextBounds.EndKey)
	if overlaps {
		restoreOld()
		return fmt.Errorf("%w: updated range %d [%x,%x) overlaps %s range %d [%x,%x)",
			virtuallog.ErrInvalidConfig, rangeID, nextBounds.StartKey, nextBounds.EndKey,
			conflict.state.label(), conflict.rangeID, conflict.startKey, conflict.endKey)
	}
	if mr.host != nil && newEpoch > 0 {
		if curEpoch, ok := mr.host.SetRangeEpochIfAtLeast(newEpoch); !ok {
			restoreOld()
			return fmt.Errorf("%w: range %d cannot roll back epoch %d -> %d",
				rangedir.ErrStaleRangeEpoch, rangeID, curEpoch, newEpoch)
		}
	}
	rm.activeSpans.insertAt(insertPos, rangeSpanEntry{
		startKey: nextBounds.StartKey,
		endKey:   nextBounds.EndKey,
		rangeID:  rangeID,
		state:    rangeSpanMounted,
	})
	mr.desc.StartKey = nextBounds.StartKey
	mr.desc.EndKey = nextBounds.EndKey
	if newEpoch > 0 {
		mr.desc.RangeEpoch = newEpoch
	}
	mr.bounds = nextBounds.Clone()
	return nil
}

// CompactRangeWAL compacts the Safekeeper Raft WAL for rangeID up to upToIndex
// on the shared GroupWALStore so lagging replicas must catch up via P2P range
// snapshot streaming.
func (rm *RangeManager) CompactRangeWAL(ctx context.Context, rangeID rangedir.RangeID, upToIndex uint64) error {
	rm.mu.RLock()
	mr := rm.rangesByID[rangeID]
	rm.mu.RUnlock()
	if mr == nil {
		return tcp.ErrRangeNotFound
	}
	return mr.skLoglet.CompactBefore(ctx, upToIndex)
}

// BootSplitRight implements rangedir.RangeHostRegistry by shrinking the mounted
// left range's in-memory bounds to [left.StartKey, left.EndKey) (which equals
// right.StartKey) and mounting right idempotently onto SharedDB and the shared
// Safekeeper Engine.
func (rm *RangeManager) BootSplitRight(ctx context.Context, left, right rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := left.Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid left split descriptor: %v", virtuallog.ErrInvalidConfig, err)
	}
	if err := right.Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid right split descriptor: %v", virtuallog.ErrInvalidConfig, err)
	}

	leftHost := rm.Host(left.RangeID)
	if leftHost != nil {
		endKey := left.EndKey
		if len(endKey) == 0 {
			endKey = right.StartKey
		}
		if err := rm.UpdateRangeBounds(left.RangeID, left.StartKey, endKey, left.RangeEpoch); err != nil && !errors.Is(err, tcp.ErrRangeNotFound) {
			return nil, fmt.Errorf("range manager: update left range %d bounds for split: %w", left.RangeID, err)
		}
	}

	for {
		if existing := rm.Host(right.RangeID); existing != nil {
			_ = rm.UpdateRangeBounds(right.RangeID, right.StartKey, right.EndKey, right.RangeEpoch)
			return existing, nil
		}
		rm.mu.RLock()
		waitCh := rm.mountingDone[right.RangeID]
		closed := rm.closed
		rm.mu.RUnlock()
		if closed {
			return nil, virtuallog.ErrClosed
		}
		if waitCh != nil {
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		isLearner := slices.Contains(right.Learners, rm.nodeID)
		role := virtuallog.RoleFollower
		switch {
		case isLearner:
			role = virtuallog.RoleFollower
		case leftHost != nil:
			role = leftHost.Role()
		case len(right.Voters) == 0 || slices.Contains(right.Voters, rm.nodeID):
			role = virtuallog.RolePrimary
		}

		host, err := rm.MountRange(ctx, MountRangeConfig{
			Descriptor:       right,
			Role:             role,
			AutoStartTailing: role == virtuallog.RoleFollower,
			Join:             isLearner,
		})
		if err != nil {
			if existing := rm.Host(right.RangeID); existing != nil {
				return existing, nil
			}
			rm.mu.RLock()
			stillMounting := rm.mountingDone[right.RangeID]
			rm.mu.RUnlock()
			if stillMounting != nil {
				select {
				case <-stillMounting:
					continue
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return nil, err
		}
		return host, nil
	}
}

// RetireMergedRight implements rangedir.RangeHostRegistry by unmounting rightID's
// PartitionHost and Safekeeper group WITHOUT purging user keys in SharedDB (since
// those keys now belong to merged) and widening mounted merged.RangeID's bounds
// to [merged.StartKey, merged.EndKey).
func (rm *RangeManager) RetireMergedRight(ctx context.Context, rightID rangedir.RangeID, merged rangedir.RangeDescriptor) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rm.UnmountRange(ctx, rightID); err != nil {
		return err
	}
	if merged.RangeID.Valid() && rm.Host(merged.RangeID) != nil {
		if err := rm.UpdateRangeBounds(merged.RangeID, merged.StartKey, merged.EndKey, merged.RangeEpoch); err != nil && !errors.Is(err, tcp.ErrRangeNotFound) {
			return err
		}
	}
	return nil
}

// UnmountRange closes ONLY rangeID's PartitionHost and Raft group (NEVER closing
// SharedDB and NEVER purging user keys in SharedDB) and compacts its GroupWALStore
// group cleanly. Used during merge retirement where user keys remain owned by
// the surviving merged range. Idempotent if rangeID is not mounted.
func (rm *RangeManager) UnmountRange(ctx context.Context, rangeID rangedir.RangeID) error {
	return rm.removeRangeInternal(ctx, rangeID, false)
}

// RemoveRange closes ONLY rangeID's PartitionHost and Raft group (NEVER closing
// SharedDB), purges [StartKey, EndKey) and its "\x00sys/range/<partID>/"
// metadata via replication.PurgeRangeKeys, and compacts its GroupWALStore group
// cleanly. While removal and PurgeRangeKeys are in flight, rangeID and its
// [StartKey, EndKey) span remain fenced against concurrent MountRange calls.
// Idempotent if rangeID is not mounted.
func (rm *RangeManager) RemoveRange(ctx context.Context, rangeID rangedir.RangeID) error {
	return rm.removeRangeInternal(ctx, rangeID, true)
}

func (rm *RangeManager) removeRangeInternal(ctx context.Context, rangeID rangedir.RangeID, purgeKeys bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	rm.mu.Lock()
	if _, mounting := rm.mountingSpans[rangeID]; mounting {
		rm.mu.Unlock()
		return fmt.Errorf("%w: range %d mount is in progress", virtuallog.ErrInvalidConfig, rangeID)
	}
	if waitCh, removing := rm.removingDone[rangeID]; removing {
		rm.mu.Unlock()
		select {
		case <-waitCh:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	mr, ok := rm.rangesByID[rangeID]
	if !ok || mr == nil {
		rm.mu.Unlock()
		return nil
	}
	delete(rm.rangesByID, rangeID)
	delete(rm.rangesByPartID, mr.partID)
	doneCh := make(chan struct{})
	remDesc := mr.desc.Clone()
	rm.removingSpans[rangeID] = remDesc
	rm.removingDone[rangeID] = doneCh
	rm.activeSpans.setState(remDesc.StartKey, rangeID, rangeSpanRemoving)
	rm.mu.Unlock()

	defer func() {
		rm.mu.Lock()
		delete(rm.removingSpans, rangeID)
		delete(rm.removingDone, rangeID)
		rm.activeSpans.remove(remDesc.StartKey, rangeID)
		rm.mu.Unlock()
		close(doneCh)
	}()

	if mr.host != nil {
		mr.host.StopTailing()
	}

	// Compact this range's GroupWALStore entries up to the local persisted
	// applied watermark before detaching the Raft group so old WAL segments can
	// be reclaimed cleanly without blocking on a linearizable quorum ReadIndex /
	// WaitLeader when peers are dead or unreachable.
	if mr.skLoglet != nil && mr.host != nil {
		if wm, err := mr.host.Watermark(); err == nil && wm.Index > 0 {
			_ = mr.skLoglet.CompactBefore(ctx, wm.Index)
		}
	}

	var firstErr error
	if mr.host != nil {
		// Closes only this range's PartitionHost + Loglet (detaching from Engine),
		// NEVER closing SharedDB.
		if err := mr.host.Close(); err != nil && !errors.Is(err, virtuallog.ErrClosed) {
			firstErr = err
		}
	}

	if purgeKeys {
		// Purge ONLY [StartKey, EndKey) + \x00sys/range/<partID>/ metadata from SharedDB.
		if _, err := replication.PurgeRangeKeys(ctx, rm.db, mr.bounds, mr.partID, replication.RangeSnapshotCutOptions{
			Bounds:                  mr.bounds.Clone(),
			UseSystemRangeNamespace: true,
		}); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// PullRangeSnapshotFromPeer streams desc's [StartKey, EndKey) snapshot directly
// from peerAddr over framed TCP/mTLS and atomically installs it into rm.DB().
func (rm *RangeManager) PullRangeSnapshotFromPeer(
	ctx context.Context,
	peerAddr string,
	desc rangedir.RangeDescriptor,
	dstApplier *replication.StateApplier,
) (replication.RangeSnapshotStats, error) {
	bounds := replication.RangeBounds{
		StartKey: desc.StartKey,
		EndKey:   desc.EndKey,
	}
	client := rm.newStreamClient([]string{peerAddr}, nil)
	return client.FetchAndInstall(ctx, peerAddr, tcp.RangeStreamRequest{
		PartitionID: desc.PartitionID(),
		StartKey:    desc.StartKey,
		EndKey:      desc.EndKey,
		RangeEpoch:  desc.RangeEpoch,
	}, rm.db, replication.RangeSnapshotCutOptions{
		Bounds:                  bounds,
		UseSystemRangeNamespace: true,
		Applier:                 dstApplier,
	}, nil)
}

// RangeSnapshotMeta implements tcp.RangeSnapshotProvider without holding any
// range apply lock or blocking sibling ranges.
func (rm *RangeManager) RangeSnapshotMeta(partitionID string) (tcp.RangeSnapshotMeta, error) {
	rm.mu.RLock()
	mr := rm.rangesByPartID[partitionID]
	rm.mu.RUnlock()
	if mr == nil || mr.host == nil {
		return tcp.RangeSnapshotMeta{}, tcp.ErrRangeNotFound
	}
	wm, err := mr.host.Watermark()
	if err != nil {
		return tcp.RangeSnapshotMeta{}, err
	}
	bounds, _ := mr.host.RangeBounds()
	return tcp.RangeSnapshotMeta{
		PartitionID: partitionID,
		Bounds:      bounds,
		RangeEpoch:  mr.host.RangeEpoch(),
		Watermark:   wm,
	}, nil
}

// ExportRangeSnapshot implements tcp.RangeSnapshotProvider by releasing rm.mu
// immediately after map lookup and delegating to PartitionHost.ExportRangeToWriter
// (which never holds applyMu during streaming or blocks sibling ranges).
func (rm *RangeManager) ExportRangeSnapshot(ctx context.Context, partitionID string, w io.Writer) (replication.RangeSnapshotStats, error) {
	rm.mu.RLock()
	mr := rm.rangesByPartID[partitionID]
	rm.mu.RUnlock()
	if mr == nil || mr.host == nil {
		return replication.RangeSnapshotStats{}, tcp.ErrRangeNotFound
	}
	return mr.host.ExportRangeToWriter(ctx, w)
}

// Close shuts down the P2P range stream server, all mounted PartitionHosts, the
// shared Safekeeper Engine, the TCP Raft transport, the GroupWALStore, and (if
// owned) the node-wide SharedDB.
func (rm *RangeManager) Close() error {
	rm.mu.Lock()
	if rm.closed {
		rm.mu.Unlock()
		return nil
	}
	rm.closed = true
	if rm.bgCancel != nil {
		rm.bgCancel()
	}
	mounted := make([]*managedRange, 0, len(rm.rangesByID))
	for id, mr := range rm.rangesByID {
		mounted = append(mounted, mr)
		delete(rm.rangesByID, id)
		delete(rm.rangesByPartID, mr.partID)
		rm.activeSpans.remove(mr.desc.StartKey, id)
	}
	inFlightMounts := make([]chan struct{}, 0, len(rm.mountingDone))
	for _, ch := range rm.mountingDone {
		inFlightMounts = append(inFlightMounts, ch)
	}
	inFlightRemovals := make([]chan struct{}, 0, len(rm.removingDone))
	for _, ch := range rm.removingDone {
		inFlightRemovals = append(inFlightRemovals, ch)
	}
	rm.mu.Unlock()

	var firstErr error
	record := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if rm.p2pStreamSrv != nil {
		record(rm.p2pStreamSrv.Close())
	}
	for _, mr := range mounted {
		if mr.host != nil {
			record(mr.host.Close())
		}
	}
	if rm.engine != nil {
		record(rm.engine.Close())
	}
	if rm.raftTransport != nil {
		record(rm.raftTransport.Close())
	}

	rm.bgWG.Wait()
	for _, ch := range inFlightMounts {
		<-ch
	}
	for _, ch := range inFlightRemovals {
		<-ch
	}

	if rm.walStore != nil {
		record(rm.walStore.Close())
	}
	if rm.ownsDB && rm.db != nil {
		record(rm.db.Close())
	}
	if rm.tlsState != nil {
		record(rm.tlsState.Close())
	}
	return firstErr
}

// compactionBridgingLoglet wraps *safekeeper.Loglet so safekeeper.ErrCompacted
// wraps virtuallog.ErrWALPruned while preserving all optional Loglet interfaces.
type compactionBridgingLoglet struct {
	inner *safekeeper.Loglet
}

var (
	_ virtuallog.Loglet                      = (*compactionBridgingLoglet)(nil)
	_ virtuallog.LinearizableWatermarkReader = (*compactionBridgingLoglet)(nil)
	_ virtuallog.PartitionIDProvider         = (*compactionBridgingLoglet)(nil)
	_ virtuallog.SafeTimeProvider            = (*compactionBridgingLoglet)(nil)
	_ virtuallog.LeaderTransferrer           = (*compactionBridgingLoglet)(nil)
)

func (l *compactionBridgingLoglet) Tier() virtuallog.Tier { return l.inner.Tier() }
func (l *compactionBridgingLoglet) Epoch() uint64         { return l.inner.Epoch() }
func (l *compactionBridgingLoglet) PartitionID() string   { return l.inner.PartitionID() }
func (l *compactionBridgingLoglet) Close() error          { return l.inner.Close() }
func (l *compactionBridgingLoglet) SafeTimeFrontier() virtuallog.SafeTimeFrontier {
	return l.inner.SafeTimeFrontier()
}
func (l *compactionBridgingLoglet) Seal(ctx context.Context) (uint64, error) {
	return l.inner.Seal(ctx)
}
func (l *compactionBridgingLoglet) Watermark(ctx context.Context) (replication.Watermark, error) {
	return l.inner.Watermark(ctx)
}
func (l *compactionBridgingLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	return l.inner.LinearizableWatermark(ctx)
}
func (l *compactionBridgingLoglet) Append(ctx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	return l.inner.Append(ctx, env)
}
func (l *compactionBridgingLoglet) TransferLeader(ctx context.Context, targetNodeID uint64) error {
	return l.inner.TransferLeader(ctx, targetNodeID)
}
func (l *compactionBridgingLoglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	recs, err := l.inner.ReadRange(ctx, fromIndex, limit)
	if err != nil && errors.Is(err, safekeeper.ErrCompacted) {
		return nil, fmt.Errorf("%w: %w", virtuallog.ErrWALPruned, err)
	}
	return recs, err
}

func (n *Node) newNodeP2PRangeStreamClient(peerAddrs []string) *tcp.P2PRangeStreamClient {
	cfg := tcp.P2PRangeStreamClientConfig{
		PeerAddrs: peerAddrs,
	}
	if n.tls.enabled() {
		cfg.CertBundle = n.tls.bundle
		if n.tls.requireClientCert || n.tls.hasCA() {
			cfg.TLSClientOpts = tlsconfig.ClientOptions{
				AllowedServerRoles: n.tls.p2pAllowedRoles(),
			}
		}
	}
	return tcp.NewP2PRangeStreamClient(cfg)
}

func hydrateZeroS3RangeDir(
	ctx context.Context,
	dbDir string,
	dbOpts *treedb.Options,
	defaultProfile treedb.Profile,
	partID string,
	bounds replication.RangeBounds,
	rangeEpoch uint64,
	maxEpoch uint64,
	client *tcp.P2PRangeStreamClient,
) (replication.Watermark, error) {
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		return replication.Watermark{}, fmt.Errorf("create range hydrate dir %q: %w", dbDir, err)
	}
	var opts treedb.Options
	if dbOpts != nil {
		opts = *dbOpts
	}
	opts.Dir = dbDir
	if defaultProfile != "" && opts.ResolvedProfile == "" {
		if norm, ok := treedb.NormalizePublicProfile(defaultProfile); ok {
			treedb.ApplyProfile(&opts, norm)
		}
	}
	db, err := treedb.Open(opts)
	if err != nil {
		return replication.Watermark{}, fmt.Errorf("open range hydrate db %q: %w", dbDir, err)
	}
	defer func() { _ = db.Close() }()

	boundsCopy := bounds.Clone()
	applier, err := replication.NewStateApplier(db, replication.Options{
		UseSystemRangeNamespace: true,
		Bounds:                  &boundsCopy,
	})
	if err != nil {
		return replication.Watermark{}, fmt.Errorf("create range hydrate applier: %w", err)
	}

	var stats replication.RangeSnapshotStats
	err = client.StreamRangeSnapshot(ctx, virtuallog.RangeSnapshotRequest{
		PartitionID: partID,
		Bounds:      bounds.Clone(),
		RangeEpoch:  rangeEpoch,
		MaxEpoch:    maxEpoch,
	}, func(r io.Reader) error {
		st, ierr := replication.InstallRangeSnapshotCutStream(ctx, db, r, replication.RangeSnapshotCutOptions{
			Bounds:                  bounds.Clone(),
			UseSystemRangeNamespace: true,
			Applier:                 applier,
		})
		if ierr != nil {
			return ierr
		}
		stats = st
		return nil
	})
	if err != nil {
		return replication.Watermark{}, err
	}
	if stats.Watermark.PartitionID != partID {
		return replication.Watermark{}, fmt.Errorf("%w: hydrated range partition %q != %q",
			virtuallog.ErrInvalidConfig, stats.Watermark.PartitionID, partID)
	}
	return stats.Watermark, nil
}

// unused guard to keep crypto/tls import clean if TLS hooks evolve.
var _ *tls.Config
