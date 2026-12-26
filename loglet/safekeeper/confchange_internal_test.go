package safekeeper

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/realworld"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/replication"
)

func mustMarshalCCV2Entry(t *testing.T, idx uint64, typ raftpb.ConfChangeType, nodeID uint64, ctxPayload confChangeContext) *raftpb.Entry {
	t.Helper()
	rawCtx, err := encodeConfChangeContext(ctxPayload)
	if err != nil {
		t.Fatalf("encodeConfChangeContext(idx=%d): %v", idx, err)
	}
	cc := &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{
				Type:   typ.Enum(),
				NodeId: proto.Uint64(nodeID),
			},
		},
		Context: rawCtx,
	}
	rawCC, err := proto.Marshal(cc)
	if err != nil {
		t.Fatalf("marshal ConfChangeV2(idx=%d): %v", idx, err)
	}
	return &raftpb.Entry{
		Term:  proto.Uint64(1),
		Index: proto.Uint64(idx),
		Type:  raftpb.EntryConfChangeV2.Enum(),
		Data:  rawCC,
	}
}

func TestSafekeeper_ConfChange_SeenConfOpsDeterministicAcrossCompaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		partID            = "cc-seen-ops-det"
		epoch      uint64 = 1
		oldestHuge uint64 = math.MaxUint64 - 1 // Oldest op with huge numeric ID -> must evict deterministically
		dupOpID    uint64 = 7                  // Small numeric opID within 4096-op window -> must stay & suppress retry
		invOpID    uint64 = 8                  // Intervening RemoveNode(4)
		newestTiny uint64 = 5                  // Newest op with tiny numeric ID -> must stay
		earlyOps          = 100                // Pushes oldestHuge past maxSeenConfOps
		recentOps         = maxSeenConfOps - 10
	)

	bootCC, err := proto.Marshal(&raftpb.ConfChange{
		Type:   raftpb.ConfChangeAddNode.Enum(),
		NodeId: proto.Uint64(1),
	})
	if err != nil {
		t.Fatalf("marshal bootstrap CC: %v", err)
	}

	// Build a deterministic log with > maxSeenConfOps committed conf changes:
	//   1: bootstrap AddNode(1)
	//   2: UpdateNode(1) [opID=oldestHuge] (evicted once len > maxSeenConfOps)
	//   3..(2+earlyOps): UpdateNode(1) [early filler ops]
	//   dupIdx: AddNode(4, "addr4") [opID=dupOpID]
	//   invIdx: RemoveNode(4) [opID=invOpID] (intervening inverse change)
	//   recent filler ops (last has opID=newestTiny, addr="127.0.0.1:49999")
	//   compactIdx: EntryNormal no-op
	//   retryIdx: duplicate retry AddNode(4, "addr4") [opID=dupOpID]
	var entries []*raftpb.Entry
	nextIdx := uint64(1)
	entries = append(entries, &raftpb.Entry{
		Term:  proto.Uint64(1),
		Index: proto.Uint64(nextIdx),
		Type:  raftpb.EntryConfChange.Enum(),
		Data:  bootCC,
	})
	nextIdx++

	entries = append(entries, mustMarshalCCV2Entry(t, nextIdx, raftpb.ConfChangeUpdateNode, 1, confChangeContext{
		OpID:        oldestHuge,
		NodeID:      1,
		Addr:        "127.0.0.1:40001",
		PartitionID: partID,
		Epoch:       epoch,
	}))
	nextIdx++

	for i := 0; i < earlyOps; i++ {
		entries = append(entries, mustMarshalCCV2Entry(t, nextIdx, raftpb.ConfChangeUpdateNode, 1, confChangeContext{
			OpID:        uint64(50_000 + i),
			NodeID:      1,
			Addr:        "127.0.0.1:40001",
			PartitionID: partID,
			Epoch:       epoch,
		}))
		nextIdx++
	}

	dupCommitIdx := nextIdx
	entries = append(entries, mustMarshalCCV2Entry(t, nextIdx, raftpb.ConfChangeAddNode, 4, confChangeContext{
		OpID:        dupOpID,
		NodeID:      4,
		Addr:        "127.0.0.1:40004",
		PartitionID: partID,
		Epoch:       epoch,
	}))
	nextIdx++

	entries = append(entries, mustMarshalCCV2Entry(t, nextIdx, raftpb.ConfChangeRemoveNode, 4, confChangeContext{
		OpID:        invOpID,
		NodeID:      4,
		PartitionID: partID,
		Epoch:       epoch,
	}))
	nextIdx++

	var newestCommitIdx uint64
	for i := 0; i < recentOps; i++ {
		opID := uint64(100_000 + i)
		addr := "127.0.0.1:40001"
		if i == recentOps-1 {
			opID = newestTiny
			addr = "127.0.0.1:49999"
			newestCommitIdx = nextIdx
		}
		entries = append(entries, mustMarshalCCV2Entry(t, nextIdx, raftpb.ConfChangeUpdateNode, 1, confChangeContext{
			OpID:        opID,
			NodeID:      1,
			Addr:        addr,
			PartitionID: partID,
			Epoch:       epoch,
		}))
		nextIdx++
	}

	compactIdx := nextIdx
	entries = append(entries, &raftpb.Entry{
		Term:  proto.Uint64(1),
		Index: proto.Uint64(compactIdx),
		Type:  raftpb.EntryNormal.Enum(),
	})
	nextIdx++

	retryIdx := nextIdx
	entries = append(entries, mustMarshalCCV2Entry(t, retryIdx, raftpb.ConfChangeAddNode, 4, confChangeContext{
		OpID:        dupOpID,
		NodeID:      4,
		Addr:        "127.0.0.1:40004",
		PartitionID: partID,
		Epoch:       epoch,
	}))

	hs := &raftpb.HardState{
		Term:   proto.Uint64(1),
		Vote:   proto.Uint64(1),
		Commit: proto.Uint64(retryIdx),
	}

	seedWAL := func(dir string) {
		t.Helper()
		w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%s): %v", dir, err)
		}
		if err := w.Save(hs, nil, entries); err != nil {
			_ = w.Close()
			t.Fatalf("wal.Save(%s): %v", dir, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("wal.Close(%s): %v", dir, err)
		}
	}

	openLoglet := func(dir string) *Loglet {
		t.Helper()
		w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(reopen %s): %v", dir, err)
		}
		sk, err := NewClusterLoglet(Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       []uint64{1},
			LocalNodeID:   1,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			Transport:     NewMemoryTransport(808),
			WALFactory:    func(uint64) WALStore { return w },
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewClusterLoglet(%s): %v", dir, err)
		}
		return sk
	}

	// Replica A: compacts at compactIdx and restarts from compacted DiskWALStore.
	dirA := filepath.Join(t.TempDir(), "replica-a")
	seedWAL(dirA)
	skA1 := openLoglet(dirA)
	if _, err := skA1.WaitLeader(ctx); err != nil {
		_ = skA1.Close()
		t.Fatalf("skA1.WaitLeader: %v", err)
	}
	if err := skA1.CompactBefore(ctx, compactIdx); err != nil {
		_ = skA1.Close()
		t.Fatalf("skA1.CompactBefore(%d): %v", compactIdx, err)
	}
	if err := skA1.Close(); err != nil {
		t.Fatalf("skA1.Close: %v", err)
	}

	// Inspect Replica A's persisted snapshot metadata directly.
	wCheckA, err := OpenDiskWALStore(dirA, DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("OpenDiskWALStore(check A): %v", err)
	}
	stA, err := wCheckA.Load()
	_ = wCheckA.Close()
	if err != nil {
		t.Fatalf("wCheckA.Load: %v", err)
	}
	metaA, err := decodeSnapshotMeta(stA.Snapshot.GetData())
	if err != nil {
		t.Fatalf("decodeSnapshotMeta(A): %v", err)
	}
	snapOpsA := confOpIndexMap(metaA)
	if len(snapOpsA) != maxSeenConfOps {
		t.Fatalf("snapshot seenConfOps len = %d, want %d", len(snapOpsA), maxSeenConfOps)
	}
	if idx, ok := snapOpsA[dupOpID]; !ok || idx != dupCommitIdx {
		t.Fatalf("expected dupOpID=%d (commitIdx=%d) in snapshot, got ok=%v idx=%d", dupOpID, dupCommitIdx, ok, idx)
	}
	if idx, ok := snapOpsA[newestTiny]; !ok || idx != newestCommitIdx {
		t.Fatalf("expected newestTiny=%d (commitIdx=%d) in snapshot, got ok=%v idx=%d", newestTiny, newestCommitIdx, ok, idx)
	}
	if _, ok := snapOpsA[oldestHuge]; ok {
		t.Fatalf("expected oldestHuge=%d evicted deterministically by commit index", oldestHuge)
	}

	// Reopen Replica A (compacted) and open Replica B (never compacted).
	skA2 := openLoglet(dirA)
	defer func() { _ = skA2.Close() }()
	dirB := filepath.Join(t.TempDir(), "replica-b")
	seedWAL(dirB)
	skB := openLoglet(dirB)
	defer func() { _ = skB.Close() }()

	if _, err := skA2.WaitLeader(ctx); err != nil {
		t.Fatalf("skA2.WaitLeader: %v", err)
	}
	if _, err := skB.WaitLeader(ctx); err != nil {
		t.Fatalf("skB.WaitLeader: %v", err)
	}

	wantMembers := []Member{{ID: 1, Addr: "127.0.0.1:49999"}}
	gotA, err := skA2.Members(ctx)
	if err != nil {
		t.Fatalf("skA2.Members: %v", err)
	}
	gotB, err := skB.Members(ctx)
	if err != nil {
		t.Fatalf("skB.Members: %v", err)
	}
	if !slices.Equal(gotA, wantMembers) || !slices.Equal(gotB, wantMembers) {
		t.Fatalf("Members mismatch: A=%+v B=%+v want=%+v", gotA, gotB, wantMembers)
	}

	// Verify Replica A (compacted + restarted) and Replica B (uncompacted) hold
	// bit-for-bit identical seenConfOps maps by snapshotting both at retryIdx.
	if err := skA2.CompactBefore(ctx, retryIdx); err != nil {
		t.Fatalf("skA2.CompactBefore(retryIdx): %v", err)
	}
	if err := skB.CompactBefore(ctx, retryIdx); err != nil {
		t.Fatalf("skB.CompactBefore(retryIdx): %v", err)
	}
	_ = skA2.Close()
	_ = skB.Close()

	loadSnapOps := func(dir string) map[uint64]uint64 {
		t.Helper()
		w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%s): %v", dir, err)
		}
		st, err := w.Load()
		_ = w.Close()
		if err != nil {
			t.Fatalf("Load(%s): %v", dir, err)
		}
		meta, err := decodeSnapshotMeta(st.Snapshot.GetData())
		if err != nil {
			t.Fatalf("decodeSnapshotMeta(%s): %v", dir, err)
		}
		return confOpIndexMap(meta)
	}
	opsA := loadSnapOps(dirA)
	opsB := loadSnapOps(dirB)
	if !maps.Equal(opsA, opsB) {
		t.Fatalf("compacted vs uncompacted seenConfOps diverged: len(A)=%d len(B)=%d", len(opsA), len(opsB))
	}
}

type mockPeerUpdater struct {
	mu          sync.Mutex
	peers       map[uint64]string
	failNextAdd map[uint64]int
	failNextRem map[uint64]int
	addAttempts int
	remAttempts int
}

func newMockPeerUpdater() *mockPeerUpdater {
	return &mockPeerUpdater{
		peers:       make(map[uint64]string),
		failNextAdd: make(map[uint64]int),
		failNextRem: make(map[uint64]int),
	}
}

func (m *mockPeerUpdater) AddPeer(nodeID uint64, addr string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.addAttempts++
	if rem := m.failNextAdd[nodeID]; rem > 0 {
		m.failNextAdd[nodeID] = rem - 1
		return errors.New("injected AddPeer failure")
	}
	m.peers[nodeID] = addr
	return nil
}

func (m *mockPeerUpdater) RemovePeer(nodeID uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.remAttempts++
	if rem := m.failNextRem[nodeID]; rem > 0 {
		m.failNextRem[nodeID] = rem - 1
		return errors.New("injected RemovePeer failure")
	}
	delete(m.peers, nodeID)
	return nil
}

func (m *mockPeerUpdater) get(nodeID uint64) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	addr, ok := m.peers[nodeID]
	return addr, ok
}

func TestSafekeeper_ConfChange_ProvisionalRollbackPreservesConcurrentlyCommittedRoute(t *testing.T) {
	pu := newMockPeerUpdater()
	l := &Loglet{
		peerUpdater:         pu,
		committedRoutes:     make(map[uint64]string),
		appliedRoutesByNode: make(map[uint64]map[uint64]string),
		provisionalRoutes:   make(map[uint64]provisionalPeerRoute),
	}

	// 1. Concurrent race between rollback of op1 and commit of peer 4:
	// regardless of scheduling order, peer 4's committed route MUST survive!
	for iter := 0; iter < 200; iter++ {
		nodeID := uint64(100 + iter)
		op1 := uint64(1000 + iter)
		added, err := l.beginProvisionalPeerRoute(op1, nodeID, "127.0.0.1:60004")
		if err != nil || !added {
			t.Fatalf("iter %d beginProvisionalPeerRoute: added=%v err=%v", iter, added, err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			l.commitPeerRouteAdd(1, nodeID, "127.0.0.1:60004", pu, false)
		}()
		go func() {
			defer wg.Done()
			l.rollbackProvisionalPeerRoute(op1, nodeID)
		}()
		wg.Wait()

		if addr, ok := pu.get(nodeID); !ok || addr != "127.0.0.1:60004" {
			t.Fatalf("iter %d: committed route lost under concurrent rollback: got (%q, %v)", iter, addr, ok)
		}
	}

	// 2. Stale rollback for op1 MUST NOT clobber a newer provisional route op2.
	const peerID uint64 = 999
	if added, err := l.beginProvisionalPeerRoute(1, peerID, "127.0.0.1:60001"); err != nil || !added {
		t.Fatalf("beginProvisionalPeerRoute(op1): added=%v err=%v", added, err)
	}
	if added, err := l.beginProvisionalPeerRoute(2, peerID, "127.0.0.1:60002"); err != nil || !added {
		t.Fatalf("beginProvisionalPeerRoute(op2): added=%v err=%v", added, err)
	}
	l.rollbackProvisionalPeerRoute(1, peerID)
	if addr, ok := pu.get(peerID); !ok || addr != "127.0.0.1:60002" {
		t.Fatalf("stale op1 rollback clobbered active op2 provisional route: got (%q, %v)", addr, ok)
	}
	l.rollbackProvisionalPeerRoute(2, peerID)
	if _, ok := pu.get(peerID); ok {
		t.Fatalf("active op2 rollback failed to clear uncommitted provisional route")
	}
}

func TestSafekeeper_ConfChange_PerUpdaterRouteRetryConvergence(t *testing.T) {
	u1 := newMockPeerUpdater()
	u2 := newMockPeerUpdater()
	u1.failNextAdd[4] = 1
	u1.failNextRem[4] = 1

	l := &Loglet{
		committedRoutes:      make(map[uint64]string),
		appliedRoutesByNode:  map[uint64]map[uint64]string{1: {}, 2: {}},
		scopedUpdaters:       make(map[uint64]PeerUpdater),
		scopedInstalledPeers: make(map[uint64]map[uint64]struct{}),
		provisionalRoutes:    make(map[uint64]provisionalPeerRoute),
	}

	// Phase 1 (Add): updater 1 fails once while updater 2 succeeds.
	// peerRouteRetryPending MUST stay true until updater 1 also converges!
	l.commitPeerRouteAdd(1, 4, "127.0.0.1:60004", u1, true)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=true after u1 AddPeer failure")
	}
	l.commitPeerRouteAdd(2, 4, "127.0.0.1:60004", u2, true)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending to remain true after u2 succeeded while u1 still lagged")
	}
	if _, ok := u1.get(4); ok {
		t.Fatalf("expected u1 not to have peer 4 before retry")
	}
	if addr, ok := u2.get(4); !ok || addr != "127.0.0.1:60004" {
		t.Fatalf("expected u2 to have peer 4, got (%q, %v)", addr, ok)
	}

	// Reconciling u2 alone must NOT clear peerRouteRetryPending while u1 lags.
	l.reconcileCommittedPeerRoutes(2, u2, true)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("reconciling already-converged u2 prematurely cleared peerRouteRetryPending")
	}

	// Reconciling u1 succeeds and clears peerRouteRetryPending.
	l.reconcileCommittedPeerRoutes(1, u1, true)
	if l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=false after both u1 and u2 converged on add")
	}
	if addr, ok := u1.get(4); !ok || addr != "127.0.0.1:60004" {
		t.Fatalf("expected u1 to converge to peer 4 addr, got (%q, %v)", addr, ok)
	}

	// Phase 2 (Remove): updater 1 fails RemovePeer once while updater 2 succeeds.
	l.commitPeerRouteRemove(1, 4, u1, true)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=true after u1 RemovePeer failure")
	}
	l.commitPeerRouteRemove(2, 4, u2, true)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending to remain true after u2 removed peer 4 while u1 failed")
	}
	if _, ok := u2.get(4); ok {
		t.Fatalf("expected u2 to have removed peer 4")
	}
	if _, ok := u1.get(4); !ok {
		t.Fatalf("expected u1 to still hold peer 4 before removal retry")
	}

	// Reconciling u1 completes removal and clears peerRouteRetryPending.
	l.reconcileCommittedPeerRoutes(1, u1, true)
	if l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=false after both u1 and u2 converged on remove")
	}
	if _, ok := u1.get(4); ok {
		t.Fatalf("expected u1 to have removed peer 4 after reconciliation")
	}

	// Phase 3 (Race check): concurrent add/reconcile across both updaters.
	var wg sync.WaitGroup
	for iter := 0; iter < 50; iter++ {
		id := uint64(500 + iter)
		addr := fmt.Sprintf("127.0.0.1:%d", 61000+iter)
		u1.mu.Lock()
		u1.failNextAdd[id] = 1
		u1.mu.Unlock()
		wg.Add(2)
		go func() {
			defer wg.Done()
			l.commitPeerRouteAdd(1, id, addr, u1, true)
			l.reconcileCommittedPeerRoutes(1, u1, true)
		}()
		go func() {
			defer wg.Done()
			l.commitPeerRouteAdd(2, id, addr, u2, true)
			l.reconcileCommittedPeerRoutes(2, u2, true)
		}()
		wg.Wait()
		if got, ok := u1.get(id); !ok || got != addr {
			t.Fatalf("concurrent iter %d: u1 missing peer %d, got (%q, %v)", iter, id, got, ok)
		}
		if got, ok := u2.get(id); !ok || got != addr {
			t.Fatalf("concurrent iter %d: u2 missing peer %d, got (%q, %v)", iter, id, got, ok)
		}
	}
}

func TestSafekeeper_ConfChange_SubmitHonorsContextCancellation(t *testing.T) {
	// Create a dummy skNode whose single worker inbox is full and never drained
	// to prove submitConfChangeToNode respects ctx.Done() instead of hanging.
	rw := realworld.Default()
	w := &skWorker{
		inbox:  dst.MakeChan[skCmd](rw, 1),
		stopCh: dst.MakeChan[struct{}](rw, 0),
		doneCh: dst.MakeChan[struct{}](rw, 0),
	}
	w.inbox.Send(skCmd{kind: skCmdWake}) // Fill inbox completely.

	node := &skNode{
		id:      1,
		world:   rw,
		workers: []*skWorker{w},
	}
	binding := &skNodeBinding{
		node:     node,
		id:       1,
		groupKey: "p1#1",
		doneCh:   dst.MakeChan[struct{}](rw, 0),
	}
	l := &Loglet{
		groupKey: "p1#1",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := l.submitConfChangeToNode(ctx, binding, noopConfChangeV2())
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("submitConfChangeToNode(full inbox) err=%v, want context.DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("submitConfChangeToNode blocked for %v past 50ms ctx deadline", elapsed)
	}
}

func TestSafekeeper_ConfChange_RetainedRecordPropIDRestoredBeyondSeenOutcomeCap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		partID         = "cc-retained-propid-restore"
		epoch          = uint64(1)
		retainedPropID = uint64(0xdeadbeef12345678)
		retainedIdx    = uint64(15)
		snapIdx        = uint64(20)
	)

	// Build a snapshot meta whose SeenOutcomes is filled to maxCompactedSeenProps
	// with OTHER proposal IDs (simulating retainedPropID being evicted from the
	// bounded SeenOutcomes table), while RetainedRecords carries retainedPropID.
	outcomes := make([]snapshotPropOutcome, maxCompactedSeenProps)
	for i := 0; i < maxCompactedSeenProps; i++ {
		outcomes[i] = snapshotPropOutcome{
			PropID: uint64(i + 1),
			Term:   2,
			Index:  uint64(100 + i),
		}
	}
	meta := safekeeperSnapshotMeta{
		Version:            safekeeperSnapshotMetaVersion,
		PartitionID:        partID,
		Epoch:              epoch,
		CompactedIndex:     10,
		LastMemberAddIndex: snapIdx,
		SeenOutcomes:       outcomes,
		RetainedRecords: []snapshotRetainedRecord{
			{
				PropID:         retainedPropID,
				Term:           2,
				Index:          retainedIdx,
				IdempotencyKey: []byte("retained-k"),
				Payload:        []byte("retained-v"),
			},
		},
		MemberAddrs: map[uint64]string{1: "127.0.0.1:68001"},
	}

	// 1. Direct check: propOutcomeMap restores retainedPropID from RetainedRecords.
	restored := propOutcomeMap(meta, partID, epoch)
	wm, ok := restored[retainedPropID]
	if !ok {
		t.Fatalf("propOutcomeMap did not restore retainedPropID %x from RetainedRecords", retainedPropID)
	}
	if wm.PartitionID != partID || wm.Epoch != epoch || wm.Term != 2 || wm.Index != retainedIdx {
		t.Fatalf("restored watermark = %+v, want (part=%s epoch=%d term=2 idx=%d)", wm, partID, epoch, retainedIdx)
	}

	// 2. End-to-end WAL reload check: seed a DiskWALStore with a snapshot where
	// retainedPropID exists ONLY in RetainedRecords (absent from SeenOutcomes/
	// SeenProps) plus a duplicate retry entry at snapIdx+1 carrying retainedPropID.
	// Reloading the Loglet MUST deduplicate the retry so ReadRange(11) returns
	// only the original retained record at retainedIdx!
	smallMeta := safekeeperSnapshotMeta{
		Version:            safekeeperSnapshotMetaVersion,
		PartitionID:        partID,
		Epoch:              epoch,
		CompactedIndex:     10,
		LastMemberAddIndex: snapIdx,
		LastCmdWM:          wm,
		RetainedRecords:    meta.RetainedRecords,
		MemberAddrs:        map[uint64]string{1: "127.0.0.1:68001"},
	}
	snapBytes, err := encodeSnapshotMeta(smallMeta)
	if err != nil {
		t.Fatalf("encodeSnapshotMeta: %v", err)
	}
	dupFrame, err := encodeCommandFrame(retainedPropID, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
		IdempotencyKey: "retained-k",
		Payload:        []byte("retained-v"),
	})
	if err != nil {
		t.Fatalf("encodeCommandFrame: %v", err)
	}

	dir := t.TempDir()
	w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}
	snap := &raftpb.Snapshot{
		Data: snapBytes,
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(snapIdx),
			Term:      proto.Uint64(2),
			ConfState: &raftpb.ConfState{Voters: []uint64{1}},
		},
	}
	dupEntry := &raftpb.Entry{
		Term:  proto.Uint64(2),
		Index: proto.Uint64(snapIdx + 1),
		Type:  raftpb.EntryNormal.Enum(),
		Data:  dupFrame,
	}
	hs := &raftpb.HardState{
		Term:   proto.Uint64(2),
		Vote:   proto.Uint64(1),
		Commit: proto.Uint64(snapIdx + 1),
	}
	if err := w.Save(hs, snap, []*raftpb.Entry{dupEntry}); err != nil {
		_ = w.Close()
		t.Fatalf("WAL.Save: %v", err)
	}
	_ = w.Close()

	w2, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
	if err != nil {
		t.Fatalf("reopen DiskWALStore: %v", err)
	}
	sk, err := NewClusterLoglet(Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1},
		LocalNodeID:   1,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		Transport:     NewMemoryTransport(812),
		WALFactory:    func(uint64) WALStore { return w2 },
	})
	if err != nil {
		_ = w2.Close()
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
	recs, err := sk.ReadRange(ctx, 11, 0)
	if err != nil {
		t.Fatalf("ReadRange(11): %v", err)
	}
	if len(recs) != 1 || recs[0].Watermark.Index != retainedIdx {
		t.Fatalf("expected duplicate retry to be deduplicated leaving 1 record at index %d; got %d records: %+v",
			retainedIdx, len(recs), recs)
	}
}

func TestSafekeeper_ConfChange_ExactTransferSnapshotBudgetProjection(t *testing.T) {
	const (
		partID = "cc-exact-budget"
		epoch  = uint64(1)
	)

	storage := raft.NewMemoryStorage()
	initSnapMeta := safekeeperSnapshotMeta{
		Version:        safekeeperSnapshotMetaVersion,
		PartitionID:    partID,
		Epoch:          epoch,
		CompactedIndex: 10,
		MemberAddrs:    map[uint64]string{1: "127.0.0.1:70001"},
	}
	initSnapBytes, err := encodeSnapshotMeta(initSnapMeta)
	if err != nil {
		t.Fatalf("encodeSnapshotMeta: %v", err)
	}
	initCS := &raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	if err := storage.ApplySnapshot(&raftpb.Snapshot{
		Data: initSnapBytes,
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(10),
			Term:      proto.Uint64(2),
			ConfState: initCS,
		},
	}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}

	// Add 2 pending UNAPPLIED commands in g.storage at indices 11 and 12 (so
	// SeenOutcomes, LastCmdWM, and RetainedRecords all change when they apply).
	frame11, err := encodeCommandFrame(11001, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
		IdempotencyKey: "k-11",
		Payload:        []byte("payload-eleven-0123456789"),
	})
	if err != nil {
		t.Fatalf("encodeCommandFrame(11): %v", err)
	}
	frame12, err := encodeCommandFrame(12002, replication.CommandEnvelope{
		Watermark:      replication.Watermark{PartitionID: partID, Epoch: epoch},
		IdempotencyKey: "k-12",
		Payload:        []byte("payload-twelve-abcdefghij"),
	})
	if err != nil {
		t.Fatalf("encodeCommandFrame(12): %v", err)
	}
	if err := storage.Append([]*raftpb.Entry{
		{Term: proto.Uint64(2), Index: proto.Uint64(11), Type: raftpb.EntryNormal.Enum(), Data: frame11},
		{Term: proto.Uint64(2), Index: proto.Uint64(12), Type: raftpb.EntryNormal.Enum(), Data: frame12},
	}); err != nil {
		t.Fatalf("storage.Append: %v", err)
	}
	if err := storage.SetHardState(&raftpb.HardState{
		Term:   proto.Uint64(2),
		Vote:   proto.Uint64(1),
		Commit: proto.Uint64(10),
	}); err != nil {
		t.Fatalf("SetHardState: %v", err)
	}

	rn, err := raft.NewRawNode(&raft.Config{
		ID:              1,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         storage,
		Applied:         10,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
		Logger:          discardRaftLogger{},
	})
	if err != nil {
		t.Fatalf("NewRawNode: %v", err)
	}

	l := &Loglet{
		partitionID: partID,
		epoch:       epoch,
		waiters:     make(map[uint64]*propWaiter),
	}
	g := &skGroup{
		nodeID:               1,
		partitionID:          partID,
		epoch:                epoch,
		loglet:               l,
		rn:                   rn,
		storage:              storage,
		confState:            initCS,
		compactedIndex:       10,
		compactedConfState:   initCS,
		appliedIndex:         10,
		commitIndex:          10,
		memberAddrs:          map[uint64]string{1: "127.0.0.1:70001"},
		seenConfOps:          make(map[uint64]uint64),
		compactedSeenConfOps: make(map[uint64]uint64),
		seenProps:            make(map[uint64]replication.Watermark),
		compactedSeenProps:   make(map[uint64]replication.Watermark),
		seenPropFirstIdx:     make(map[uint64]uint64),
		snapMeta:             initSnapMeta,
	}

	// Build a ConfChangeV2 adding voter 4 with a long address (long enough that
	// a hardcoded 128-byte slack would NOT match exact serialized size!).
	longAddr := "safekeeper-node-4-very-long-hostname-for-exact-projection-test.internal.cluster.example:64404"
	ccCtx, err := encodeConfChangeContext(confChangeContext{
		Version:     confChangeContextVersion,
		OpID:        987654321,
		NodeID:      4,
		Addr:        longAddr,
		PartitionID: partID,
		Epoch:       epoch,
	})
	if err != nil {
		t.Fatalf("encodeConfChangeContext: %v", err)
	}
	cc := &raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransitionAuto.Enum(),
		Changes: []*raftpb.ConfChangeSingle{
			{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(4)},
		},
		Context: ccCtx,
	}

	// Compute the exact serialized transfer snapshot produced after entries 11,
	// 12, and cc (at index 13) apply.
	ccRaw, err := proto.Marshal(cc)
	if err != nil {
		t.Fatalf("proto.Marshal(cc): %v", err)
	}
	postStorage := raft.NewMemoryStorage()
	_ = postStorage.ApplySnapshot(&raftpb.Snapshot{
		Data: initSnapBytes,
		Metadata: &raftpb.SnapshotMetadata{
			Index:     proto.Uint64(10),
			Term:      proto.Uint64(2),
			ConfState: initCS,
		},
	})
	_ = postStorage.Append([]*raftpb.Entry{
		{Term: proto.Uint64(2), Index: proto.Uint64(11), Type: raftpb.EntryNormal.Enum(), Data: frame11},
		{Term: proto.Uint64(2), Index: proto.Uint64(12), Type: raftpb.EntryNormal.Enum(), Data: frame12},
		{Term: proto.Uint64(2), Index: proto.Uint64(13), Type: raftpb.EntryConfChangeV2.Enum(), Data: ccRaw},
	})
	gPost := &skGroup{
		nodeID:               1,
		partitionID:          partID,
		epoch:                epoch,
		loglet:               l,
		storage:              postStorage,
		confState:            &raftpb.ConfState{Voters: []uint64{1, 2, 3, 4}},
		compactedIndex:       10,
		compactedConfState:   initCS,
		appliedIndex:         13,
		commitIndex:          13,
		lastMemberAddIndex:   13,
		lastCmdWM:            replication.Watermark{PartitionID: partID, Epoch: epoch, Term: 2, Index: 12},
		memberAddrs:          map[uint64]string{1: "127.0.0.1:70001", 4: longAddr},
		seenConfOps:          map[uint64]uint64{987654321: 13},
		compactedSeenConfOps: make(map[uint64]uint64),
		seenProps: map[uint64]replication.Watermark{
			11001: {PartitionID: partID, Epoch: epoch, Term: 2, Index: 11},
			12002: {PartitionID: partID, Epoch: epoch, Term: 2, Index: 12},
		},
		compactedSeenProps: make(map[uint64]replication.Watermark),
		seenPropFirstIdx:   map[uint64]uint64{11001: 11, 12002: 12},
		snapMeta:           initSnapMeta,
	}
	actualBytes, _, err := l.buildTransferSnapshotPayload(gPost, 13)
	if err != nil {
		t.Fatalf("buildTransferSnapshotPayload(actual): %v", err)
	}
	exactSize := len(actualBytes)

	// Tight budget check: limit == exactSize - 1 MUST fail closed with
	// ErrTransferSnapshotTooLarge, and limit == exactSize MUST pass!
	l.maxTransferSnapshotBytes = exactSize - 1
	if err := l.checkTransferSnapshotBudget(g, cc, nil); !errors.Is(err, ErrTransferSnapshotTooLarge) {
		t.Fatalf("checkTransferSnapshotBudget(limit=%d = exactSize-1) err=%v, want ErrTransferSnapshotTooLarge", exactSize-1, err)
	}
	l.maxTransferSnapshotBytes = exactSize
	if err := l.checkTransferSnapshotBudget(g, cc, nil); err != nil {
		t.Fatalf("checkTransferSnapshotBudget(limit=%d = exactSize) err=%v, want nil", exactSize, err)
	}
}

func TestSafekeeper_ConfChange_ProvisionalRollbackRestoresSeedPeerRoute(t *testing.T) {
	pu := newMockPeerUpdater()
	const (
		peerID   = uint64(4)
		seedAddr = "127.0.0.1:76404"
		provAddr = "127.0.0.1:76999"
	)
	_ = pu.AddPeer(peerID, seedAddr)

	l := &Loglet{
		peerUpdater:         pu,
		seedPeerAddrs:       map[uint64]string{peerID: seedAddr},
		committedRoutes:     make(map[uint64]string),
		appliedRoutesByNode: make(map[uint64]map[uint64]string),
		provisionalRoutes:   make(map[uint64]provisionalPeerRoute),
	}

	added, err := l.beginProvisionalPeerRoute(42, peerID, provAddr)
	if err != nil || !added {
		t.Fatalf("beginProvisionalPeerRoute: added=%v err=%v", added, err)
	}
	if addr, ok := pu.get(peerID); !ok || addr != provAddr {
		t.Fatalf("expected provisional addr %q, got (%q, %v)", provAddr, addr, ok)
	}

	// Rolling back a failed AddVoter MUST restore the preconfigured seed route
	// via AddPeer rather than deleting it via RemovePeer!
	l.rollbackProvisionalPeerRoute(42, peerID)
	if addr, ok := pu.get(peerID); !ok || addr != seedAddr {
		t.Fatalf("rollback did not restore seed route %q: got (%q, %v)", seedAddr, addr, ok)
	}
	pu.mu.Lock()
	remAttempts := pu.remAttempts
	pu.mu.Unlock()
	if remAttempts != 0 {
		t.Fatalf("expected rollback with seedPeerAddrs to call AddPeer (not RemovePeer), got remAttempts=%d", remAttempts)
	}
}

func TestSafekeeper_ConfChange_OutOfOrderReplicaCommitIndexDoesNotClobberRoute(t *testing.T) {
	t.Run("shared_unscoped_updater", func(t *testing.T) {
		pu := newMockPeerUpdater()
		l := &Loglet{
			peerUpdater:         pu,
			committedRoutes:     make(map[uint64]string),
			appliedRoutesByNode: make(map[uint64]map[uint64]string),
			provisionalRoutes:   make(map[uint64]provisionalPeerRoute),
		}

		const (
			peerID = uint64(4)
			addr11 = "127.0.0.1:60004"
			addr14 = "127.0.0.1:60014"
		)

		// Node 1 applies Add@11, then Remove@12.
		l.commitPeerRouteAddAt(1, peerID, addr11, 11, pu, false)
		if got, ok := pu.get(peerID); !ok || got != addr11 {
			t.Fatalf("after Add@11: pu.get(%d) = (%q, %v), want (%q, true)", peerID, got, ok, addr11)
		}
		l.commitPeerRouteRemoveAt(1, peerID, 12, pu, false)
		if got, ok := pu.get(peerID); ok {
			t.Fatalf("after Remove@12: pu.get(%d) = (%q, true), want absent", peerID, got)
		}

		pu.mu.Lock()
		addsBeforeStale := pu.addAttempts
		pu.mu.Unlock()

		// Lagging Node 3 applies stale Add@11: must NOT resurrect committedRoutes[4]
		// or invoke AddPeer on the shared unscoped updater.
		l.commitPeerRouteAddAt(3, peerID, addr11, 11, pu, false)
		if _, ok := l.committedRoutes[peerID]; ok {
			t.Fatalf("stale Add@11 resurrected l.committedRoutes[%d]", peerID)
		}
		if gotIdx := l.committedRouteIndex[peerID]; gotIdx != 12 {
			t.Fatalf("stale Add@11 regressed committedRouteIndex[%d] = %d, want 12", peerID, gotIdx)
		}
		if got, ok := pu.get(peerID); ok {
			t.Fatalf("stale Add@11 resurrected peer %d on shared updater: %q", peerID, got)
		}
		pu.mu.Lock()
		addsAfterStale := pu.addAttempts
		pu.mu.Unlock()
		if addsAfterStale != addsBeforeStale {
			t.Fatalf("stale Add@11 invoked AddPeer on shared updater: before=%d after=%d", addsBeforeStale, addsAfterStale)
		}

		// Symmetric: Node 1 applies Add@14, then lagging Node 3 applies stale Remove@13.
		l.commitPeerRouteAddAt(1, peerID, addr14, 14, pu, false)
		if got, ok := pu.get(peerID); !ok || got != addr14 {
			t.Fatalf("after Add@14: pu.get(%d) = (%q, %v), want (%q, true)", peerID, got, ok, addr14)
		}
		pu.mu.Lock()
		remsBeforeStale := pu.remAttempts
		pu.mu.Unlock()

		l.commitPeerRouteRemoveAt(3, peerID, 13, pu, false)
		if got, ok := l.committedRoutes[peerID]; !ok || got != addr14 {
			t.Fatalf("stale Remove@13 clobbered l.committedRoutes[%d] = (%q, %v), want (%q, true)", peerID, got, ok, addr14)
		}
		if gotIdx := l.committedRouteIndex[peerID]; gotIdx != 14 {
			t.Fatalf("stale Remove@13 regressed committedRouteIndex[%d] = %d, want 14", peerID, gotIdx)
		}
		if got, ok := pu.get(peerID); !ok || got != addr14 {
			t.Fatalf("stale Remove@13 clobbered peer %d on shared updater: got (%q, %v), want (%q, true)", peerID, got, ok, addr14)
		}
		pu.mu.Lock()
		remsAfterStale := pu.remAttempts
		pu.mu.Unlock()
		if remsAfterStale != remsBeforeStale {
			t.Fatalf("stale Remove@13 invoked RemovePeer on shared updater: before=%d after=%d", remsBeforeStale, remsAfterStale)
		}

		// Empty-address update at non-stale index must not advance committedRouteIndex
		// or overwrite committedRoutes.
		l.commitPeerRouteAddAt(1, peerID, "", 15, pu, false)
		if gotIdx := l.committedRouteIndex[peerID]; gotIdx != 14 {
			t.Fatalf("empty addr Add@15 advanced committedRouteIndex[%d] = %d, want 14", peerID, gotIdx)
		}
		if got, ok := l.committedRoutes[peerID]; !ok || got != addr14 {
			t.Fatalf("empty addr Add@15 overwrote committedRoutes[%d] = (%q, %v), want (%q, true)", peerID, got, ok, addr14)
		}
	})

	t.Run("per_node_scoped_updaters_and_provisional_preservation", func(t *testing.T) {
		u1 := newMockPeerUpdater()
		u3 := newMockPeerUpdater()
		l := &Loglet{
			committedRoutes:      make(map[uint64]string),
			appliedRoutesByNode:  map[uint64]map[uint64]string{1: {}, 3: {}},
			scopedUpdaters:       make(map[uint64]PeerUpdater),
			scopedInstalledPeers: make(map[uint64]map[uint64]struct{}),
			cleanedRouteNodes:    make(map[uint64]struct{}),
			provisionalRoutes:    make(map[uint64]provisionalPeerRoute),
		}

		const (
			peerID   = uint64(4)
			addr11   = "127.0.0.1:61004"
			addr14   = "127.0.0.1:61014"
			provAddr = "127.0.0.1:61099"
		)

		// Both nodes add peer 4 at index 11.
		l.commitPeerRouteAddAt(1, peerID, addr11, 11, u1, true)
		l.commitPeerRouteAddAt(3, peerID, addr11, 11, u3, true)

		// Node 1 removes peer 4 at index 12; u3 still has peer 4.
		l.commitPeerRouteRemoveAt(1, peerID, 12, u1, true)
		if _, ok := u1.get(peerID); ok {
			t.Fatalf("expected u1 to have removed peer %d at index 12", peerID)
		}
		if _, ok := u3.get(peerID); !ok {
			t.Fatalf("expected u3 to still have peer %d before lagging apply", peerID)
		}

		// Lagging Node 3 applies stale Add@11: scoped updater u3 must converge
		// directly to removed (the authoritative committed state at index 12).
		l.commitPeerRouteAddAt(3, peerID, addr11, 11, u3, true)
		if _, ok := l.committedRoutes[peerID]; ok {
			t.Fatalf("stale scoped Add@11 resurrected l.committedRoutes[%d]", peerID)
		}
		if got, ok := u3.get(peerID); ok {
			t.Fatalf("stale scoped Add@11 left peer %d on u3 (%q), want removed", peerID, got)
		}
		if _, installed := l.scopedInstalledPeers[3][peerID]; installed {
			t.Fatalf("expected scopedInstalledPeers[3][%d] to be cleared after stale convergence", peerID)
		}

		// Symmetric: Node 1 applies Add@14, lagging Node 3 applies stale Remove@12 ->
		// u3 converges directly to addr14.
		l.commitPeerRouteAddAt(1, peerID, addr14, 14, u1, true)
		l.commitPeerRouteRemoveAt(3, peerID, 12, u3, true)
		if got, ok := u3.get(peerID); !ok || got != addr14 {
			t.Fatalf("stale scoped Remove@12 failed to converge u3 to %q: got (%q, %v)", addr14, got, ok)
		}
		if _, installed := l.scopedInstalledPeers[3][peerID]; !installed {
			t.Fatalf("expected scopedInstalledPeers[3][%d] to be recorded after stale add convergence", peerID)
		}

		// Provisional route preservation: Node 1 removes peer 4 at index 16, then a new
		// in-flight provisional route is installed for peer 4 before lagging Node 3
		// applies stale Add@15 (with non-empty and empty addr).
		l.commitPeerRouteRemoveAt(1, peerID, 16, u1, true)
		l.provisionalRoutes[peerID] = provisionalPeerRoute{opID: 77, addr: provAddr}
		_ = u3.AddPeer(peerID, provAddr)

		l.commitPeerRouteAddAt(3, peerID, addr14, 15, u3, true)
		if prov, ok := l.provisionalRoutes[peerID]; !ok || prov.opID != 77 || prov.addr != provAddr {
			t.Fatalf("stale scoped Add@15 clobbered provisionalRoutes[%d]: got (%+v, %v)", peerID, prov, ok)
		}
		if got, ok := u3.get(peerID); !ok || got != provAddr {
			t.Fatalf("stale scoped Add@15 clobbered provisional route on u3: got (%q, %v), want (%q, true)", got, ok, provAddr)
		}

		l.commitPeerRouteAddAt(3, peerID, "", 15, u3, true)
		if prov, ok := l.provisionalRoutes[peerID]; !ok || prov.opID != 77 || prov.addr != provAddr {
			t.Fatalf("stale scoped empty-addr Add@15 clobbered provisionalRoutes[%d]: got (%+v, %v)", peerID, prov, ok)
		}
		if got, ok := u3.get(peerID); !ok || got != provAddr {
			t.Fatalf("stale scoped empty-addr Add@15 clobbered u3: got (%q, %v), want (%q, true)", got, ok, provAddr)
		}

		// Cleaned local node must return cleanly without invoking u3 or recreating tracking.
		delete(l.provisionalRoutes, peerID)
		l.cleanupNodePeerRoutes(3)
		u3.mu.Lock()
		u3RemsBefore := u3.remAttempts
		u3AddsBefore := u3.addAttempts
		u3.mu.Unlock()
		l.commitPeerRouteAddAt(3, peerID, addr14, 15, u3, true)
		u3.mu.Lock()
		u3RemsAfter := u3.remAttempts
		u3AddsAfter := u3.addAttempts
		u3.mu.Unlock()
		if u3RemsAfter != u3RemsBefore || u3AddsAfter != u3AddsBefore {
			t.Fatalf("stale apply on cleaned node 3 invoked u3: adds %d->%d rems %d->%d",
				u3AddsBefore, u3AddsAfter, u3RemsBefore, u3RemsAfter)
		}
		if _, exists := l.appliedRoutesByNode[3]; exists {
			t.Fatalf("stale apply on cleaned node 3 recreated appliedRoutesByNode[3]")
		}
	})
}

func TestSafekeeper_ConfChange_LaggingRestartPreservesAuthoritativeRoutesAndTombstones(t *testing.T) {
	waitApplied := func(t *testing.T, sk *Loglet, nodeID, wantIdx uint64) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			sk.nodesMu.RLock()
			b := sk.nodes[nodeID]
			sk.nodesMu.RUnlock()
			if b != nil && b.appliedIndex.Load() >= wantIdx {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for node %d appliedIndex >= %d", nodeID, wantIdx)
	}

	t.Run("restart_lagging_wal_old_addr_preserves_newer_route_and_index", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		pu := newMockPeerUpdater()
		tr := NewMemoryTransport(901)
		baseDir := t.TempDir()
		sk, err := NewClusterLoglet(Config{
			PartitionID:   "cc-restart-lag-addr",
			Epoch:         1,
			NodeIDs:       []uint64{1, 2, 3},
			PeerAddrs:     map[uint64]string{1: "127.0.0.1:65001", 2: "127.0.0.1:65002", 3: "127.0.0.1:65003"},
			PeerUpdater:   pu,
			Transport:     tr,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			WALFactory: func(id uint64) WALStore {
				w, err := OpenDiskWALStore(filepath.Join(baseDir, fmt.Sprintf("node-%d", id)), DiskWALOptions{DisableSync: true})
				if err != nil {
					t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
				}
				return w
			},
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet: %v", err)
		}
		defer func() { _ = sk.Close() }()

		leadID, err := sk.WaitLeader(ctx)
		if err != nil {
			t.Fatalf("WaitLeader: %v", err)
		}
		lagID := uint64(1)
		if lagID == leadID {
			lagID = 2
		}

		const (
			peerID = uint64(4)
			addrA  = "127.0.0.1:65104"
			addrB  = "127.0.0.1:65204"
		)

		// Commit AddLearner(4, addrA) and ensure lagID durably applies it to WAL.
		if err := sk.AddLearner(ctx, peerID, addrA); err != nil {
			t.Fatalf("AddLearner(addrA): %v", err)
		}
		sk.peerRouteMu.Lock()
		idxA := sk.committedRouteIndex[peerID]
		sk.peerRouteMu.Unlock()
		if idxA == 0 {
			t.Fatalf("expected non-zero committedRouteIndex[%d] after AddLearner(addrA)", peerID)
		}
		waitApplied(t, sk, lagID, idxA)

		// Freeze lagID's WAL at idxA (containing addrA).
		if err := sk.KillNode(lagID); err != nil {
			t.Fatalf("KillNode(%d): %v", lagID, err)
		}

		// Remaining 2-node quorum updates peer 4 to addrB at idxB > idxA.
		if err := sk.AddLearner(ctx, peerID, addrB); err != nil {
			t.Fatalf("AddLearner(addrB): %v", err)
		}
		sk.peerRouteMu.Lock()
		idxB := sk.committedRouteIndex[peerID]
		gotRouteBefore := sk.committedRoutes[peerID]
		sk.peerRouteMu.Unlock()
		if idxB <= idxA || gotRouteBefore != addrB {
			t.Fatalf("before restart: route=%q idx=%d (idxA=%d), want (%q, >%d)", gotRouteBefore, idxB, idxA, addrB, idxA)
		}

		// Simulate a replica having installed an even higher snapshot (e.g. index idxB+10)
		// carrying addrB: lagging restart MUST keep addrB and idxB+10 intact so
		// live catch-up of idxB never leaves a stale address paired with the newer index.
		snapIdx := idxB + 10
		sk.peerRouteMu.Lock()
		sk.committedRouteIndex[peerID] = snapIdx
		sk.peerRouteMu.Unlock()

		// Restart lagID: its WAL holds stale addrA@idxA < snapIdx.
		if err := sk.RestartNode(lagID); err != nil {
			t.Fatalf("RestartNode(%d): %v", lagID, err)
		}
		sk.peerRouteMu.Lock()
		gotRouteAfter := sk.committedRoutes[peerID]
		gotIdxAfter := sk.committedRouteIndex[peerID]
		sk.peerRouteMu.Unlock()
		if gotRouteAfter != addrB {
			t.Fatalf("lagging RestartNode downgraded committedRoutes[%d] = %q, want %q", peerID, gotRouteAfter, addrB)
		}
		if gotIdxAfter != snapIdx {
			t.Fatalf("lagging RestartNode changed committedRouteIndex[%d] = %d, want %d", peerID, gotIdxAfter, snapIdx)
		}
		if gotPU, ok := pu.get(peerID); !ok || gotPU != addrB {
			t.Fatalf("lagging RestartNode clobbered PeerUpdater route for peer %d: got (%q, %v), want (%q, true)", peerID, gotPU, ok, addrB)
		}

		// Wait for lagID to catch up via live Raft replication and re-verify addrB survives.
		waitApplied(t, sk, lagID, idxB)
		if gotPU, ok := pu.get(peerID); !ok || gotPU != addrB {
			t.Fatalf("after catch-up: PeerUpdater route for peer %d = (%q, %v), want (%q, true)", peerID, gotPU, ok, addrB)
		}
	})

	t.Run("restart_lagging_wal_and_seed_preserve_removal_tombstones", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		pu := newMockPeerUpdater()
		tr := NewMemoryTransport(902)
		baseDir := t.TempDir()
		sk, err := NewClusterLoglet(Config{
			PartitionID: "cc-restart-lag-tombstone",
			Epoch:       1,
			NodeIDs:     []uint64{1, 2, 3, 4},
			PeerAddrs: map[uint64]string{
				1: "127.0.0.1:65301",
				2: "127.0.0.1:65302",
				3: "127.0.0.1:65303",
				4: "127.0.0.1:65304",
			},
			PeerUpdater:   pu,
			Transport:     tr,
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			WALFactory: func(id uint64) WALStore {
				w, err := OpenDiskWALStore(filepath.Join(baseDir, fmt.Sprintf("node-%d", id)), DiskWALOptions{DisableSync: true})
				if err != nil {
					t.Fatalf("OpenDiskWALStore(%d): %v", id, err)
				}
				return w
			},
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet: %v", err)
		}
		defer func() { _ = sk.Close() }()

		leadID, err := sk.WaitLeader(ctx)
		if err != nil {
			t.Fatalf("WaitLeader: %v", err)
		}
		var followers []uint64
		for _, id := range []uint64{1, 2, 3, 4} {
			if id != leadID {
				followers = append(followers, id)
			}
		}
		lagID := followers[0]
		seedRemovedID := followers[1]
		const learnerID = uint64(5)
		const learnerAddr = "127.0.0.1:65305"

		// Add learner 5 and wait for lagID to apply it to WAL.
		if err := sk.AddLearner(ctx, learnerID, learnerAddr); err != nil {
			t.Fatalf("AddLearner(5): %v", err)
		}
		sk.peerRouteMu.Lock()
		idxAdd := sk.committedRouteIndex[learnerID]
		sk.peerRouteMu.Unlock()
		waitApplied(t, sk, lagID, idxAdd)

		// Freeze lagID's WAL while it still has learner 5 (in memberAddrs) and
		// seedRemovedID (in confState + seedPeerAddrs).
		if err := sk.KillNode(lagID); err != nil {
			t.Fatalf("KillNode(%d): %v", lagID, err)
		}

		// Remaining 3-of-4 quorum removes both learner 5 and seed-only voter seedRemovedID.
		if err := sk.RemoveNode(ctx, learnerID); err != nil {
			t.Fatalf("RemoveNode(%d): %v", learnerID, err)
		}
		if err := sk.RemoveNode(ctx, seedRemovedID); err != nil {
			t.Fatalf("RemoveNode(%d): %v", seedRemovedID, err)
		}
		sk.peerRouteMu.Lock()
		remLearnerIdx := sk.committedRouteIndex[learnerID]
		remSeedIdx := sk.committedRouteIndex[seedRemovedID]
		sk.peerRouteMu.Unlock()
		if remLearnerIdx <= idxAdd {
			t.Fatalf("expected committedRouteIndex[%d] (%d) > idxAdd (%d)", learnerID, remLearnerIdx, idxAdd)
		}
		if remSeedIdx == 0 {
			t.Fatalf("expected non-zero committedRouteIndex[%d] after RemoveNode", seedRemovedID)
		}
		if _, ok := pu.get(learnerID); ok {
			t.Fatalf("expected learner %d removed from PeerUpdater before restart", learnerID)
		}
		if _, ok := pu.get(seedRemovedID); ok {
			t.Fatalf("expected seed peer %d removed from PeerUpdater before restart", seedRemovedID)
		}

		// Restart lagID: neither WAL memberAddrs nor seedPeerAddrs may resurrect
		// the removed peers or overwrite their tombstones.
		if err := sk.RestartNode(lagID); err != nil {
			t.Fatalf("RestartNode(%d): %v", lagID, err)
		}
		sk.peerRouteMu.Lock()
		_, hasLearnerRoute := sk.committedRoutes[learnerID]
		_, hasSeedRoute := sk.committedRoutes[seedRemovedID]
		gotLearnerIdx := sk.committedRouteIndex[learnerID]
		gotSeedIdx := sk.committedRouteIndex[seedRemovedID]
		sk.peerRouteMu.Unlock()
		if hasLearnerRoute {
			t.Fatalf("lagging RestartNode resurrected committedRoutes[%d]", learnerID)
		}
		if hasSeedRoute {
			t.Fatalf("lagging RestartNode resurrected committedRoutes[%d] from seedPeerAddrs", seedRemovedID)
		}
		if gotLearnerIdx != remLearnerIdx || gotSeedIdx != remSeedIdx {
			t.Fatalf("tombstone indices regressed: learner %d->%d, seed %d->%d",
				remLearnerIdx, gotLearnerIdx, remSeedIdx, gotSeedIdx)
		}
		if got, ok := pu.get(learnerID); ok {
			t.Fatalf("lagging RestartNode resurrected learner %d on PeerUpdater: %q", learnerID, got)
		}
		if got, ok := pu.get(seedRemovedID); ok {
			t.Fatalf("lagging RestartNode resurrected seed peer %d on PeerUpdater: %q", seedRemovedID, got)
		}

		// Wait for lagID to catch up and re-verify both stay removed.
		waitApplied(t, sk, lagID, remSeedIdx)
		if got, ok := pu.get(learnerID); ok {
			t.Fatalf("after catch-up: learner %d resurrected on PeerUpdater: %q", learnerID, got)
		}
		if got, ok := pu.get(seedRemovedID); ok {
			t.Fatalf("after catch-up: seed peer %d resurrected on PeerUpdater: %q", seedRemovedID, got)
		}
	})

	t.Run("scoped_updater_sync_recovered_and_newer_departed_tombstone", func(t *testing.T) {
		u2 := newMockPeerUpdater()
		const (
			addrA    = "127.0.0.1:65404"
			addrB    = "127.0.0.1:65504"
			provAddr = "127.0.0.1:65605"
		)
		l := &Loglet{
			seedPeerAddrs: map[uint64]string{
				3: "127.0.0.1:65403",
			},
			committedRoutes: map[uint64]string{
				4: addrB, // newer authoritative route at index 20
				6: "127.0.0.1:65406",
			},
			committedRouteIndex: map[uint64]uint64{
				3: 18, // removal tombstone for seed peer 3 at index 18
				4: 20, // newer route for peer 4 at index 20
				5: 19, // removal tombstone for peer 5 (with active provisional route below)
				6: 10, // older route for peer 6 at index 10 (departed in restarted WAL at index 15)
			},
			appliedRoutesByNode:  map[uint64]map[uint64]string{},
			scopedUpdaters:       make(map[uint64]PeerUpdater),
			scopedInstalledPeers: make(map[uint64]map[uint64]struct{}),
			cleanedRouteNodes:    make(map[uint64]struct{}),
			provisionalRoutes: map[uint64]provisionalPeerRoute{
				5: {opID: 99, addr: provAddr},
			},
		}
		_ = u2.AddPeer(3, "127.0.0.1:65403")
		_ = u2.AddPeer(5, provAddr)
		_ = u2.AddPeer(6, "127.0.0.1:65406")

		// Replica 2 restarts with recoveredIdx=15:
		// - peer 4 has stale addrA (15 < 20) -> scoped u2 must converge to addrB
		// - peer 5 has stale addr (15 < 19) -> removal tombstone, but provisionalRoutes[5] must be preserved!
		// - seed peer 3 is in confState, but tombstone at 18 > 0 -> scoped u2 must remove peer 3
		// - peer 6 is NOT in confState at recoveredIdx=15 (> 10) -> must advance tombstone and remove peer 6!
		l.syncRecoveredPeerRoutes(
			2,
			15,
			&raftpb.ConfState{Voters: []uint64{1, 2, 3, 4, 5}},
			map[uint64]string{4: addrA, 5: "127.0.0.1:65405"},
			nil,
			u2,
			true,
		)

		if got, ok := l.committedRoutes[4]; !ok || got != addrB || l.committedRouteIndex[4] != 20 {
			t.Fatalf("peer 4 authoritative state clobbered: route=(%q, %v) idx=%d", got, ok, l.committedRouteIndex[4])
		}
		if got, ok := u2.get(4); !ok || got != addrB {
			t.Fatalf("scoped u2 did not converge peer 4 to authoritative %q: got (%q, %v)", addrB, got, ok)
		}
		if _, ok := l.committedRoutes[3]; ok {
			t.Fatalf("seed peer 3 tombstone was resurrected")
		}
		if got, ok := u2.get(3); ok {
			t.Fatalf("scoped u2 did not remove tombstoned seed peer 3: got %q", got)
		}
		if prov, ok := l.provisionalRoutes[5]; !ok || prov.addr != provAddr {
			t.Fatalf("active provisionalRoutes[5] clobbered: got (%+v, %v)", prov, ok)
		}
		if got, ok := u2.get(5); !ok || got != provAddr {
			t.Fatalf("scoped u2 clobbered provisional route for peer 5: got (%q, %v)", got, ok)
		}
		if _, ok := l.committedRoutes[6]; ok || l.committedRouteIndex[6] != 15 {
			t.Fatalf("departed peer 6 not tombstoned at recoveredIdx 15: hasRoute=%v idx=%d", ok, l.committedRouteIndex[6])
		}
		if got, ok := u2.get(6); ok {
			t.Fatalf("scoped u2 did not remove departed peer 6: got %q", got)
		}
	})
}

// unscopedEngineTransport wraps a shared MemoryTransport while providing a
// distinct per-node unscoped PeerUpdater (implementing neither
// ScopedTransportProvider nor voidScopedPeerUpdater).
type unscopedEngineTransport struct {
	*MemoryTransport
	*mockPeerUpdater
}

func TestSafekeeper_ConfChange_DistinctUnscopedEngineUpdatersConvergeOnStaleRestartAndApply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	baseTr := NewMemoryTransport(905)
	tr1 := &unscopedEngineTransport{MemoryTransport: baseTr, mockPeerUpdater: newMockPeerUpdater()}
	tr2 := &unscopedEngineTransport{MemoryTransport: baseTr, mockPeerUpdater: newMockPeerUpdater()}
	tr3 := &unscopedEngineTransport{MemoryTransport: baseTr, mockPeerUpdater: newMockPeerUpdater()}

	eng1, err := NewEngine(EngineConfig{LocalNodeID: 1, Transport: tr1, TickInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewEngine(1): %v", err)
	}
	defer func() { _ = eng1.Close() }()
	eng2, err := NewEngine(EngineConfig{LocalNodeID: 2, Transport: tr2, TickInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewEngine(2): %v", err)
	}
	defer func() { _ = eng2.Close() }()
	eng3, err := NewEngine(EngineConfig{LocalNodeID: 3, Transport: tr3, TickInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewEngine(3): %v", err)
	}
	defer func() { _ = eng3.Close() }()

	const (
		partID = "cc-distinct-unscoped-engines"
		epoch  = uint64(1)
		addrA  = "127.0.0.1:66104"
		addrB  = "127.0.0.1:66204"
		addr5  = "127.0.0.1:66105"
		addr6  = "127.0.0.1:66106"
	)

	// Build WALs where replicas 1 & 3 are ahead (snapshot at index 20: peer 4 -> addrB,
	// peer 5 removed, peer 6 added -> addr6) while lagging replica 2 is behind
	// (snapshot at index 10: peer 4 -> stale addrA, peer 5 -> addr5, peer 6 absent).
	makeSnapWAL := func(t *testing.T, dir string, snapIdx uint64, voters, learners []uint64, memberAddrs map[uint64]string) WALStore {
		t.Helper()
		meta := safekeeperSnapshotMeta{
			Version:        safekeeperSnapshotMetaVersion,
			PartitionID:    partID,
			Epoch:          epoch,
			CompactedIndex: snapIdx,
			MemberAddrs:    memberAddrs,
		}
		raw, err := encodeSnapshotMeta(meta)
		if err != nil {
			t.Fatalf("encodeSnapshotMeta: %v", err)
		}
		w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%s): %v", dir, err)
		}
		snap := &raftpb.Snapshot{
			Data: raw,
			Metadata: &raftpb.SnapshotMetadata{
				Index: proto.Uint64(snapIdx),
				Term:  proto.Uint64(2),
				ConfState: &raftpb.ConfState{
					Voters:   voters,
					Learners: learners,
				},
			},
		}
		hs := &raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(snapIdx)}
		if err := w.Save(hs, snap, nil); err != nil {
			_ = w.Close()
			t.Fatalf("wal.Save(%s): %v", dir, err)
		}
		return w
	}

	baseDir := t.TempDir()
	newerAddrs := map[uint64]string{
		1: "127.0.0.1:66001",
		2: "127.0.0.1:66002",
		3: "127.0.0.1:66003",
		4: addrB,
		6: addr6,
	}
	staleAddrs := map[uint64]string{
		1: "127.0.0.1:66001",
		2: "127.0.0.1:66002",
		3: "127.0.0.1:66003",
		4: addrA,
		5: addr5,
	}
	wals := map[uint64]WALStore{
		1: makeSnapWAL(t, filepath.Join(baseDir, "n1"), 20, []uint64{1, 2, 3}, []uint64{4, 6}, newerAddrs),
		2: makeSnapWAL(t, filepath.Join(baseDir, "n2"), 10, []uint64{1, 2, 3}, []uint64{4, 5}, staleAddrs),
		3: makeSnapWAL(t, filepath.Join(baseDir, "n3"), 20, []uint64{1, 2, 3}, []uint64{4, 6}, newerAddrs),
	}

	// Pre-populate stale peer 5 on tr2 to verify startup removes it once replica 1
	// has established a removal tombstone (or once replica 2 converges).
	_ = tr2.AddPeer(5, addr5)

	// Start cluster: Node 1 starts first (index 20 -> committedRoutes[4]=addrB@20,
	// committedRoutes[6]=addr6@20), then lagging Node 2 starts (index 10 ->
	// stale addrA for peer 4, stale addr5 for peer 5, missing peer 6).
	sk, err := NewClusterLoglet(Config{
		PartitionID:   partID,
		Epoch:         epoch,
		NodeIDs:       []uint64{1, 2, 3},
		Engines:       map[uint64]*Engine{1: eng1, 2: eng2, 3: eng3},
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		WALFactory:    func(id uint64) WALStore { return wals[id] },
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	// Confirm peerUpdaterForNode classifies tr2 as unscoped (isScoped=false).
	pu2, isScoped2 := sk.peerUpdaterForNode(2, tr2)
	if pu2 != tr2 || isScoped2 {
		t.Fatalf("peerUpdaterForNode(2) = (%T, scoped=%v), want (*unscopedEngineTransport, false)", pu2, isScoped2)
	}

	// Lagging Node 2's distinct unscoped updater tr2 MUST have converged to
	// authoritative addrB for peer 4 and installed peer 6 (never left empty or addrA!).
	if got, ok := tr2.get(4); !ok || got != addrB {
		t.Fatalf("tr2 peer 4 after lagging startup = (%q, %v), want (%q, true)", got, ok, addrB)
	}
	if got, ok := tr2.get(6); !ok || got != addr6 {
		t.Fatalf("tr2 peer 6 after lagging startup = (%q, %v), want (%q, true)", got, ok, addr6)
	}
	// Verify unscoped tr2 was NOT registered in scopedInstalledPeers.
	sk.peerRouteMu.Lock()
	_, trackedScoped := sk.scopedInstalledPeers[2]
	sk.peerRouteMu.Unlock()
	if trackedScoped {
		t.Fatalf("unscoped distinct updater tr2 must not be recorded in scopedInstalledPeers")
	}

	// Verify live stale out-of-order apply and error retry arming on distinct
	// unscoped tr2:
	// 1. Authoritative Remove(5)@25 on tr1; lagging tr2 applies stale Add(5)@11 ->
	//    tr2 must converge to removed!
	sk.commitPeerRouteRemoveAt(1, 5, 25, tr1, false)
	sk.commitPeerRouteAddAt(2, 5, addr5, 11, tr2, false)
	if got, ok := tr2.get(5); ok {
		t.Fatalf("distinct unscoped tr2 did not remove peer 5 on stale Add@11 after Remove@25: got %q", got)
	}

	// 2. Authoritative Add(7, addr7)@30 on tr1; inject failure on tr2's AddPeer(7)
	//    during stale Remove(7)@29 -> must arm peerRouteRetryPending=true and then
	//    converge on reconcileCommittedPeerRoutes!
	const addr7 = "127.0.0.1:66107"
	sk.commitPeerRouteAddAt(1, 7, addr7, 30, tr1, false)
	tr2.mockPeerUpdater.mu.Lock()
	tr2.failNextAdd[7] = 1
	tr2.mockPeerUpdater.mu.Unlock()
	sk.commitPeerRouteRemoveAt(2, 7, 29, tr2, false)
	if !sk.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=true after distinct unscoped tr2 AddPeer failure during stale convergence")
	}
	sk.reconcileCommittedPeerRoutes(2, tr2, false)
	if got, ok := tr2.get(7); !ok || got != addr7 {
		t.Fatalf("distinct unscoped tr2 did not converge peer 7 after retry reconciliation: got (%q, %v), want (%q, true)", got, ok, addr7)
	}

	// 3. Contrast: when two replicas share the EXACT same unscoped updater
	//    pointer and replica 1 already applied Remove@12, replica 2's stale
	//    Add@11 skips redundant RemovePeer/AddPeer calls.
	sharedTr := &unscopedEngineTransport{MemoryTransport: NewMemoryTransport(906), mockPeerUpdater: newMockPeerUpdater()}
	lShared := &Loglet{
		nodeIDs:             []uint64{1, 2},
		engines:             map[uint64]*Engine{1: {transport: sharedTr}, 2: {transport: sharedTr}},
		committedRoutes:     make(map[uint64]string),
		committedRouteIndex: make(map[uint64]uint64),
		appliedRoutesByNode: make(map[uint64]map[uint64]string),
	}
	lShared.commitPeerRouteRemoveAt(1, 9, 12, sharedTr, false)
	sharedTr.mockPeerUpdater.mu.Lock()
	remsBefore := sharedTr.remAttempts
	addsBefore := sharedTr.addAttempts
	sharedTr.mockPeerUpdater.mu.Unlock()
	lShared.commitPeerRouteAddAt(2, 9, "127.0.0.1:66109", 11, sharedTr, false)
	sharedTr.mockPeerUpdater.mu.Lock()
	remsAfter := sharedTr.remAttempts
	addsAfter := sharedTr.addAttempts
	sharedTr.mockPeerUpdater.mu.Unlock()
	if remsAfter != remsBefore || addsAfter != addsBefore {
		t.Fatalf("already-converged shared updater made redundant calls on stale apply: adds %d->%d rems %d->%d",
			addsBefore, addsAfter, remsBefore, remsAfter)
	}

	// 4. Partial-sharing topology: replica 1 uses unscoped transport trB while
	//    lagging replicas 2 and 3 share unscoped transport trA. Authoritative
	//    state installed on trB MUST converge trA on replica 2's startup/apply,
	//    and replica 3 (sharing trA) MUST skip redundant calls once trA converged.
	t.Run("partial_shared_subset_unscoped_updater_converges_once", func(t *testing.T) {
		trB := &unscopedEngineTransport{MemoryTransport: NewMemoryTransport(907), mockPeerUpdater: newMockPeerUpdater()}
		trA := &unscopedEngineTransport{MemoryTransport: NewMemoryTransport(908), mockPeerUpdater: newMockPeerUpdater()}
		_ = trA.AddPeer(5, addr5)

		lPart := &Loglet{
			nodeIDs:             []uint64{1, 2, 3},
			engines:             map[uint64]*Engine{1: {transport: trB}, 2: {transport: trA}, 3: {transport: trA}},
			committedRoutes:     make(map[uint64]string),
			committedRouteIndex: make(map[uint64]uint64),
			appliedRoutesByNode: make(map[uint64]map[uint64]string),
		}

		// Replica 1 recovers newer state at index 20 on trB (peer 4 -> addrB, peer 6 -> addr6).
		lPart.syncRecoveredPeerRoutes(
			1,
			20,
			&raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4, 6}},
			newerAddrs,
			nil,
			trB,
			false,
		)
		// Also establish a removal tombstone for peer 5 at index 20 on trB.
		lPart.commitPeerRouteRemoveAt(1, 5, 20, trB, false)

		// Lagging Replica 2 starts on trA with stale index 10 (peer 4 -> addrA,
		// peer 5 -> addr5, peer 6 absent): trA has NOT received index 20 yet, so
		// it MUST converge to peer 4 -> addrB, peer 5 removed, peer 6 -> addr6!
		lPart.syncRecoveredPeerRoutes(
			2,
			10,
			&raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4, 5}},
			staleAddrs,
			nil,
			trA,
			false,
		)
		if got, ok := trA.get(4); !ok || got != addrB {
			t.Fatalf("partial-shared trA peer 4 after replica 2 recovery = (%q, %v), want (%q, true)", got, ok, addrB)
		}
		if got, ok := trA.get(5); ok {
			t.Fatalf("partial-shared trA peer 5 was not removed on replica 2 recovery: got %q", got)
		}
		if got, ok := trA.get(6); !ok || got != addr6 {
			t.Fatalf("partial-shared trA peer 6 missing after replica 2 recovery: got (%q, %v), want (%q, true)", got, ok, addr6)
		}

		// Lagging Replica 3 also shares trA and starts with stale index 10:
		// trA already converged at index 20 for peers 4, 5, 6, so stale apply for
		// peers 4 & 5 must NOT invoke redundant AddPeer/RemovePeer on trA.
		trA.mockPeerUpdater.mu.Lock()
		trARemsBefore := trA.remAttempts
		trAMapBefore := maps.Clone(trA.peers)
		trA.mockPeerUpdater.mu.Unlock()

		lPart.syncRecoveredPeerRoutes(
			3,
			10,
			&raftpb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4, 5}},
			staleAddrs,
			nil,
			trA,
			false,
		)
		trA.mockPeerUpdater.mu.Lock()
		trARemsAfter := trA.remAttempts
		trA.mockPeerUpdater.mu.Unlock()
		if trARemsAfter != trARemsBefore {
			t.Fatalf("partial-shared trA redundantly called RemovePeer on replica 3 startup: %d -> %d", trARemsBefore, trARemsAfter)
		}
		if got, ok := trA.get(4); !ok || got != trAMapBefore[4] {
			t.Fatalf("partial-shared trA peer 4 changed on replica 3 startup: got (%q, %v), want %q", got, ok, trAMapBefore[4])
		}

		// Live stale apply across partial-shared topology:
		// Replica 1 commits Remove(6)@25 on trB; Replica 2 applies stale Add(6)@21
		// on trA -> trA removes peer 6 once; Replica 3 applies stale Add(6)@21 on
		// trA -> skips redundant RemovePeer(6).
		lPart.commitPeerRouteRemoveAt(1, 6, 25, trB, false)
		lPart.commitPeerRouteAddAt(2, 6, addr6, 21, trA, false)
		if got, ok := trA.get(6); ok {
			t.Fatalf("partial-shared trA did not remove peer 6 on replica 2 stale apply: got %q", got)
		}
		trA.mockPeerUpdater.mu.Lock()
		remsAfterR2 := trA.remAttempts
		trA.mockPeerUpdater.mu.Unlock()
		lPart.commitPeerRouteAddAt(3, 6, addr6, 21, trA, false)
		trA.mockPeerUpdater.mu.Lock()
		remsAfterR3 := trA.remAttempts
		trA.mockPeerUpdater.mu.Unlock()
		if remsAfterR3 != remsAfterR2 {
			t.Fatalf("partial-shared trA redundantly called RemovePeer(6) on replica 3 stale apply: %d -> %d", remsAfterR2, remsAfterR3)
		}
	})

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}
}

func TestSafekeeper_ConfChange_RecoveredRemovalTombstoneBlocksLaggingReplicaResurrection(t *testing.T) {
	const (
		partID = "cc-recover-removal-tombstone"
		epoch  = uint64(1)
		addr4  = "127.0.0.1:67104"
	)

	bootCC, err := proto.Marshal(&raftpb.ConfChange{
		Type:   raftpb.ConfChangeAddNode.Enum(),
		NodeId: proto.Uint64(1),
	})
	if err != nil {
		t.Fatalf("marshal bootCC 1: %v", err)
	}
	bootCC2, err := proto.Marshal(&raftpb.ConfChange{
		Type:   raftpb.ConfChangeAddNode.Enum(),
		NodeId: proto.Uint64(2),
	})
	if err != nil {
		t.Fatalf("marshal bootCC 2: %v", err)
	}
	bootCC3, err := proto.Marshal(&raftpb.ConfChange{
		Type:   raftpb.ConfChangeAddNode.Enum(),
		NodeId: proto.Uint64(3),
	})
	if err != nil {
		t.Fatalf("marshal bootCC 3: %v", err)
	}

	add4 := mustMarshalCCV2Entry(t, 4, raftpb.ConfChangeAddLearnerNode, 4, confChangeContext{
		OpID:        401,
		NodeID:      4,
		Addr:        addr4,
		PartitionID: partID,
		Epoch:       epoch,
	})
	rem4 := mustMarshalCCV2Entry(t, 5, raftpb.ConfChangeRemoveNode, 4, confChangeContext{
		OpID:        402,
		NodeID:      4,
		PartitionID: partID,
		Epoch:       epoch,
	})

	seedWALEntries := func(t *testing.T, dir string, entries []*raftpb.Entry, snap *raftpb.Snapshot, commitIdx uint64) WALStore {
		t.Helper()
		w, err := OpenDiskWALStore(dir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(%s): %v", dir, err)
		}
		hs := &raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(commitIdx)}
		if err := w.Save(hs, snap, entries); err != nil {
			_ = w.Close()
			t.Fatalf("wal.Save(%s): %v", dir, err)
		}
		return w
	}

	t.Run("first_replica_wal_replay_removal_blocks_lagging_replica", func(t *testing.T) {
		pu := newMockPeerUpdater()
		baseDir := t.TempDir()
		bootEntries := []*raftpb.Entry{
			{Term: proto.Uint64(1), Index: proto.Uint64(1), Type: raftpb.EntryConfChange.Enum(), Data: bootCC},
			{Term: proto.Uint64(1), Index: proto.Uint64(2), Type: raftpb.EntryConfChange.Enum(), Data: bootCC2},
			{Term: proto.Uint64(1), Index: proto.Uint64(3), Type: raftpb.EntryConfChange.Enum(), Data: bootCC3},
		}
		// Replica 1 & 3 WALs include Add(4)@4 and Remove(4)@5; lagging Replica 2 WAL
		// stops at Add(4)@4. Node 1 starts first (l.committedRoutes has no entry for 4
		// yet!), then lagging Node 2 starts with stale addr4@4.
		wals := map[uint64]WALStore{
			1: seedWALEntries(t, filepath.Join(baseDir, "n1"), append(slices.Clone(bootEntries), add4, rem4), nil, 5),
			2: seedWALEntries(t, filepath.Join(baseDir, "n2"), append(slices.Clone(bootEntries), add4), nil, 4),
			3: seedWALEntries(t, filepath.Join(baseDir, "n3"), append(slices.Clone(bootEntries), add4, rem4), nil, 5),
		}

		sk, err := NewClusterLoglet(Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       []uint64{1, 2, 3},
			PeerUpdater:   pu,
			Transport:     NewMemoryTransport(911),
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			WALFactory:    func(id uint64) WALStore { return wals[id] },
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet: %v", err)
		}
		defer func() { _ = sk.Close() }()

		sk.peerRouteMu.Lock()
		_, hasRoute := sk.committedRoutes[4]
		tombIdx := sk.committedRouteIndex[4]
		sk.peerRouteMu.Unlock()
		if hasRoute {
			t.Fatalf("lagging replica resurrected committedRoutes[4] despite replica 1 WAL removal@5")
		}
		if tombIdx != 5 {
			t.Fatalf("committedRouteIndex[4] = %d, want 5", tombIdx)
		}
		if got, ok := pu.get(4); ok {
			t.Fatalf("lagging replica resurrected peer 4 on PeerUpdater: %q", got)
		}
	})

	t.Run("first_replica_compacted_snapshot_removal_blocks_lagging_replica", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		// Produce a real compacted snapshot after Add(4) + Remove(4) via CompactBefore,
		// verify RemovedMembers[4] is persisted in snapMeta, and verify a lagging
		// replica starting afterward with stale addr4 cannot resurrect peer 4.
		srcDir := filepath.Join(t.TempDir(), "src")
		srcWAL, err := OpenDiskWALStore(srcDir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(src): %v", err)
		}
		skSrc, err := NewClusterLoglet(Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       []uint64{1},
			LocalNodeID:   1,
			Transport:     NewMemoryTransport(912),
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			WALFactory:    func(uint64) WALStore { return srcWAL },
		})
		if err != nil {
			_ = srcWAL.Close()
			t.Fatalf("NewClusterLoglet(src): %v", err)
		}
		if _, err := skSrc.WaitLeader(ctx); err != nil {
			_ = skSrc.Close()
			t.Fatalf("WaitLeader(src): %v", err)
		}
		if err := skSrc.AddLearner(ctx, 4, addr4); err != nil {
			_ = skSrc.Close()
			t.Fatalf("AddLearner(4): %v", err)
		}
		if err := skSrc.RemoveNode(ctx, 4); err != nil {
			_ = skSrc.Close()
			t.Fatalf("RemoveNode(4): %v", err)
		}
		skSrc.peerRouteMu.Lock()
		remIdx := skSrc.committedRouteIndex[4]
		skSrc.peerRouteMu.Unlock()
		if remIdx == 0 {
			_ = skSrc.Close()
			t.Fatalf("expected non-zero committedRouteIndex[4] after RemoveNode")
		}
		if err := skSrc.CompactBefore(ctx, remIdx); err != nil {
			_ = skSrc.Close()
			t.Fatalf("CompactBefore(%d): %v", remIdx, err)
		}
		if err := skSrc.Close(); err != nil {
			t.Fatalf("Close(src): %v", err)
		}

		// Load the compacted snapshot persisted by skSrc and verify RemovedMembers[4] == remIdx.
		wInspect, err := OpenDiskWALStore(srcDir, DiskWALOptions{DisableSync: true})
		if err != nil {
			t.Fatalf("OpenDiskWALStore(inspect): %v", err)
		}
		st, err := wInspect.Load()
		_ = wInspect.Close()
		if err != nil {
			t.Fatalf("Load(inspect): %v", err)
		}
		meta, err := decodeSnapshotMeta(st.Snapshot.GetData())
		if err != nil {
			t.Fatalf("decodeSnapshotMeta: %v", err)
		}
		if got := meta.RemovedMembers[4]; got != remIdx {
			t.Fatalf("compacted snapshot RemovedMembers[4] = %d, want %d", got, remIdx)
		}

		// Now open a 2-node cluster where Node 1 recovers from that compacted snapshot
		// (having RemovedMembers[4] = remIdx) and lagging Node 2 starts afterward from
		// an older snapshot at index remIdx-1 carrying stale MemberAddrs[4] = addr4.
		pu := newMockPeerUpdater()
		snap1 := proto.Clone(st.Snapshot).(*raftpb.Snapshot)
		snap1.Metadata.ConfState = &raftpb.ConfState{Voters: []uint64{1, 2}}

		staleSnapBytes, err := encodeSnapshotMeta(safekeeperSnapshotMeta{
			Version:        safekeeperSnapshotMetaVersion,
			PartitionID:    partID,
			Epoch:          epoch,
			CompactedIndex: remIdx - 1,
			MemberAddrs:    map[uint64]string{4: addr4},
		})
		if err != nil {
			t.Fatalf("encodeSnapshotMeta(stale): %v", err)
		}
		snap2 := &raftpb.Snapshot{
			Data: staleSnapBytes,
			Metadata: &raftpb.SnapshotMetadata{
				Index:     proto.Uint64(remIdx - 1),
				Term:      proto.Uint64(st.Snapshot.GetMetadata().GetTerm()),
				ConfState: &raftpb.ConfState{Voters: []uint64{1, 2}, Learners: []uint64{4}},
			},
		}

		reopenDir := t.TempDir()
		w1 := seedWALEntries(t, filepath.Join(reopenDir, "n1"), nil, snap1, remIdx)
		w2 := seedWALEntries(t, filepath.Join(reopenDir, "n2"), nil, snap2, remIdx-1)
		sk2, err := NewClusterLoglet(Config{
			PartitionID:   partID,
			Epoch:         epoch,
			NodeIDs:       []uint64{1, 2},
			PeerUpdater:   pu,
			Transport:     NewMemoryTransport(913),
			TickInterval:  10 * time.Millisecond,
			ElectionTick:  8,
			HeartbeatTick: 1,
			WALFactory: func(id uint64) WALStore {
				if id == 1 {
					return w1
				}
				return w2
			},
		})
		if err != nil {
			t.Fatalf("NewClusterLoglet(reopen): %v", err)
		}
		defer func() { _ = sk2.Close() }()

		sk2.peerRouteMu.Lock()
		_, hasRoute := sk2.committedRoutes[4]
		gotIdx := sk2.committedRouteIndex[4]
		sk2.peerRouteMu.Unlock()
		if hasRoute {
			t.Fatalf("lagging replica resurrected committedRoutes[4] despite compacted snapshot RemovedMembers[4]=%d", remIdx)
		}
		if gotIdx != remIdx {
			t.Fatalf("committedRouteIndex[4] = %d, want %d", gotIdx, remIdx)
		}
		if got, ok := pu.get(4); ok {
			t.Fatalf("lagging replica resurrected peer 4 on PeerUpdater: %q", got)
		}
	})
}

func TestSafekeeper_ConfChange_RecoverySchedulesSiblingRouteReconciliation(t *testing.T) {
	u1 := newMockPeerUpdater()
	u2 := newMockPeerUpdater()
	const (
		peerID = uint64(4)
		addrA  = "127.0.0.1:67204"
		addrB  = "127.0.0.1:67304"
	)

	l := &Loglet{
		committedRoutes:      make(map[uint64]string),
		committedRouteIndex:  make(map[uint64]uint64),
		appliedRoutesByNode:  make(map[uint64]map[uint64]string),
		scopedUpdaters:       make(map[uint64]PeerUpdater),
		scopedInstalledPeers: make(map[uint64]map[uint64]struct{}),
		cleanedRouteNodes:    make(map[uint64]struct{}),
		provisionalRoutes:    make(map[uint64]provisionalPeerRoute),
	}

	// Live sibling Replica 2 starts first with older route addrA@10 on distinct updater u2.
	l.syncRecoveredPeerRoutes(
		2,
		10,
		&raftpb.ConfState{Voters: []uint64{1, 2}, Learners: []uint64{peerID}},
		map[uint64]string{peerID: addrA},
		nil,
		u2,
		false,
	)
	if l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=false when only replica 2 is converged")
	}
	if got, ok := u2.get(peerID); !ok || got != addrA {
		t.Fatalf("expected u2 to hold %q, got (%q, %v)", addrA, got, ok)
	}

	// Now Replica 1 recovers newer authoritative route addrB@20 on its own updater u1
	// (u1.AddPeer succeeds!). Because live sibling Replica 2 still holds addrA in
	// appliedRoutesByNode[2], peerRouteRetryPending MUST be armed true!
	l.syncRecoveredPeerRoutes(
		1,
		20,
		&raftpb.ConfState{Voters: []uint64{1, 2}, Learners: []uint64{peerID}},
		map[uint64]string{peerID: addrB},
		nil,
		u1,
		false,
	)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=true after replica 1 advanced authoritative route while sibling replica 2 lagged")
	}

	// Sibling Replica 2's tick reconciliation converges u2 to addrB and clears peerRouteRetryPending.
	l.reconcileCommittedPeerRoutes(2, u2, false)
	if got, ok := u2.get(peerID); !ok || got != addrB {
		t.Fatalf("sibling u2 did not converge to %q via reconcileCommittedPeerRoutes: got (%q, %v)", addrB, got, ok)
	}
	if l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=false after both u1 and u2 converged")
	}
}

func TestSafekeeper_ConfChange_RestartReappliesTombstoneAfterFailedUnscopedRemove(t *testing.T) {
	u1 := newMockPeerUpdater()
	u2 := newMockPeerUpdater()
	const (
		peerID = uint64(4)
		addr4  = "127.0.0.1:67404"
	)

	l := &Loglet{
		committedRoutes:      make(map[uint64]string),
		committedRouteIndex:  make(map[uint64]uint64),
		appliedRoutesByNode:  make(map[uint64]map[uint64]string),
		scopedUpdaters:       make(map[uint64]PeerUpdater),
		scopedInstalledPeers: make(map[uint64]map[uint64]struct{}),
		cleanedRouteNodes:    make(map[uint64]struct{}),
		provisionalRoutes:    make(map[uint64]provisionalPeerRoute),
	}

	// Both replicas install peer 4 at index 11 on their distinct unscoped updaters.
	l.commitPeerRouteAddAt(1, peerID, addr4, 11, u1, false)
	l.commitPeerRouteAddAt(2, peerID, addr4, 11, u2, false)

	// Remove(4)@12 succeeds on u1, but FAILS on u2.
	u2.mu.Lock()
	u2.failNextRem[peerID] = 1
	u2.mu.Unlock()
	l.commitPeerRouteRemoveAt(1, peerID, 12, u1, false)
	l.commitPeerRouteRemoveAt(2, peerID, 12, u2, false)
	if _, ok := u2.get(peerID); !ok {
		t.Fatalf("expected peer %d to remain on u2 after injected RemovePeer failure", peerID)
	}

	// KillNode(2) runs cleanupNodePeerRoutes(2): clears appliedRoutesByNode[2],
	// leaves caller-owned unscoped u2 untouched (so peer 4 is still installed on u2!),
	// and clears peerRouteRetryPending because replica 1 is converged.
	l.cleanupNodePeerRoutes(2)
	if l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=false after cleanup of node 2 while node 1 is converged")
	}
	if _, ok := u2.get(peerID); !ok {
		t.Fatalf("expected unscoped u2 to still retain stale peer %d across KillNode", peerID)
	}

	// Restart Node 2 whose WAL already removed peer 4 (peer 4 absent from memberAddrs,
	// seedPeerAddrs, and committedRoutes). First fail RemovePeer once more to verify
	// retry arming, then reconcile!
	u2.mu.Lock()
	u2.failNextRem[peerID] = 1
	u2.mu.Unlock()
	l.syncRecoveredPeerRoutes(
		2,
		12,
		&raftpb.ConfState{Voters: []uint64{1, 2}},
		map[uint64]string{},
		nil,
		u2,
		false,
	)
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=true when tombstone reapply failed on restart")
	}
	l.reconcileCommittedPeerRoutes(2, u2, false)
	if got, ok := u2.get(peerID); ok {
		t.Fatalf("expected peer %d removed from u2 after restart tombstone reconciliation, got %q", peerID, got)
	}
	if l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=false after u2 cleared tombstoned peer %d", peerID)
	}

	// Also verify clean restart succeeds immediately on the first try without retry.
	_ = u2.AddPeer(peerID, addr4)
	l.peerRouteMu.Lock()
	l.unscopedUpdaterState = nil // simulate u2 never having converged to tombstone 12
	l.peerRouteMu.Unlock()
	l.cleanupNodePeerRoutes(2)
	l.syncRecoveredPeerRoutes(
		2,
		12,
		&raftpb.ConfState{Voters: []uint64{1, 2}},
		map[uint64]string{},
		nil,
		u2,
		false,
	)
	if got, ok := u2.get(peerID); ok {
		t.Fatalf("expected restart syncRecoveredPeerRoutes to immediately remove tombstoned peer %d from u2, got %q", peerID, got)
	}
	if l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=false after immediate tombstone removal on restart")
	}
}

type nonComparablePeerUpdater struct {
	peers map[uint64]string
	tags  []string // makes struct non-comparable
}

func (u nonComparablePeerUpdater) AddPeer(nodeID uint64, addr string) error {
	u.peers[nodeID] = addr
	return nil
}

func (u nonComparablePeerUpdater) RemovePeer(nodeID uint64) error {
	delete(u.peers, nodeID)
	return nil
}

type ifaceWrappingNonComparablePeerUpdater struct {
	inner any // static type comparable, dynamic value non-comparable
	peers map[uint64]string
}

func (u ifaceWrappingNonComparablePeerUpdater) AddPeer(nodeID uint64, addr string) error {
	u.peers[nodeID] = addr
	return nil
}

func (u ifaceWrappingNonComparablePeerUpdater) RemovePeer(nodeID uint64) error {
	delete(u.peers, nodeID)
	return nil
}

func TestSafekeeper_ConfChange_NonComparablePeerUpdaterDoesNotPanicOrLeakState(t *testing.T) {
	l := &Loglet{
		committedRoutes:     make(map[uint64]string),
		committedRouteIndex: make(map[uint64]uint64),
		appliedRoutesByNode: make(map[uint64]map[uint64]string),
		cleanedRouteNodes:   make(map[uint64]struct{}),
		provisionalRoutes:   make(map[uint64]provisionalPeerRoute),
	}

	puDirect := nonComparablePeerUpdater{peers: make(map[uint64]string), tags: []string{"a"}}
	puIface := ifaceWrappingNonComparablePeerUpdater{inner: []int{1, 2}, peers: make(map[uint64]string)}

	if _, ok := peerUpdaterIdentityKey(puDirect); ok {
		t.Fatalf("expected nonComparablePeerUpdater to have no comparable identity key")
	}
	if _, ok := peerUpdaterIdentityKey(puIface); ok {
		t.Fatalf("expected ifaceWrappingNonComparablePeerUpdater (holding slice) to have no comparable identity key")
	}

	// Must not panic and must not accumulate unbounded unscopedUpdaterState entries.
	for idx := uint64(1); idx <= 10; idx++ {
		l.commitPeerRouteAddAt(1, 4, fmt.Sprintf("127.0.0.1:%d", 68000+idx), idx, puDirect, false)
		l.commitPeerRouteAddAt(2, 4, fmt.Sprintf("127.0.0.1:%d", 68000+idx), idx, puIface, false)
	}
	l.peerRouteMu.Lock()
	stateLen := len(l.unscopedUpdaterState)
	l.peerRouteMu.Unlock()
	if stateLen != 0 {
		t.Fatalf("expected 0 cached unscopedUpdaterState entries for non-comparable updaters, got %d", stateLen)
	}
	if got := puDirect.peers[4]; got != "127.0.0.1:68010" {
		t.Fatalf("puDirect peer 4 = %q, want 127.0.0.1:68010", got)
	}
	if got := puIface.peers[4]; got != "127.0.0.1:68010" {
		t.Fatalf("puIface peer 4 = %q, want 127.0.0.1:68010", got)
	}

	// Stale apply on non-comparable updater must still converge without panicking.
	l.commitPeerRouteAddAt(2, 4, "127.0.0.1:68001", 1, puIface, false)
	if got := puIface.peers[4]; got != "127.0.0.1:68010" {
		t.Fatalf("stale apply on puIface clobbered authoritative addr: got %q", got)
	}
}

func TestSafekeeper_ConfChange_NewerRecoveredAddresslessReAddRestoresSeedRoute(t *testing.T) {
	u1 := newMockPeerUpdater()
	u2 := newMockPeerUpdater()
	const (
		seedPeerID = uint64(3)
		seedAddr   = "127.0.0.1:68303"
	)

	l := &Loglet{
		seedPeerAddrs: map[uint64]string{
			seedPeerID: seedAddr,
		},
		committedRoutes:      make(map[uint64]string),
		committedRouteIndex:  make(map[uint64]uint64),
		appliedRoutesByNode:  make(map[uint64]map[uint64]string),
		scopedUpdaters:       make(map[uint64]PeerUpdater),
		scopedInstalledPeers: make(map[uint64]map[uint64]struct{}),
		cleanedRouteNodes:    make(map[uint64]struct{}),
		provisionalRoutes:    make(map[uint64]provisionalPeerRoute),
	}

	// Seed peer 3 is removed at index 12 (tombstone recorded on u1).
	l.commitPeerRouteRemoveAt(1, seedPeerID, 12, u1, false)

	// 1. A lagging replica at recoveredIdx=10 (<= 12) still listing peer 3 in
	//    ConfState MUST preserve the removal tombstone and NOT restore seedAddr.
	l.syncRecoveredPeerRoutes(
		2,
		10,
		&raftpb.ConfState{Voters: []uint64{1, 2, seedPeerID}},
		map[uint64]string{},
		nil,
		u2,
		false,
	)
	if _, ok := l.committedRoutes[seedPeerID]; ok {
		t.Fatalf("lagging replica at recoveredIdx=10 resurrected tombstoned seed peer %d", seedPeerID)
	}
	if _, ok := u2.get(seedPeerID); ok {
		t.Fatalf("lagging replica at recoveredIdx=10 installed seed peer %d on u2", seedPeerID)
	}

	// 2. Peer 3 is re-added with an empty address at index 15 (ConfState has peer 3,
	//    memberAddrs does not, removedMembers cleared). Restarting replica 2 at
	//    recoveredIdx=15 (> 12) MUST restore seedAddr, advance committedRouteIndex
	//    to 15, install seedAddr on u2, and arm reconciliation for sibling u1!
	l.syncRecoveredPeerRoutes(
		2,
		15,
		&raftpb.ConfState{Voters: []uint64{1, 2, seedPeerID}},
		map[uint64]string{},
		nil,
		u2,
		false,
	)
	if got, ok := l.committedRoutes[seedPeerID]; !ok || got != seedAddr {
		t.Fatalf("newer recovered addressless re-add did not restore committedRoutes[%d]: got (%q, %v), want (%q, true)",
			seedPeerID, got, ok, seedAddr)
	}
	if gotIdx := l.committedRouteIndex[seedPeerID]; gotIdx != 15 {
		t.Fatalf("committedRouteIndex[%d] = %d, want 15", seedPeerID, gotIdx)
	}
	if got, ok := u2.get(seedPeerID); !ok || got != seedAddr {
		t.Fatalf("u2 peer %d = (%q, %v), want (%q, true)", seedPeerID, got, ok, seedAddr)
	}
	if !l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=true so sibling u1 reconciles restored seed peer %d", seedPeerID)
	}
	l.reconcileCommittedPeerRoutes(1, u1, false)
	if got, ok := u1.get(seedPeerID); !ok || got != seedAddr {
		t.Fatalf("sibling u1 did not reconcile restored seed peer %d: got (%q, %v), want (%q, true)",
			seedPeerID, got, ok, seedAddr)
	}
	if l.peerRouteRetryPending.Load() {
		t.Fatalf("expected peerRouteRetryPending=false after both u1 and u2 converged")
	}
}

func TestSafekeeper_ConfChange_ProvisionalRollbackRespectsTombstoneAndInvalidatesUnscopedVersion(t *testing.T) {
	const (
		peerID   = uint64(4)
		seedAddr = "127.0.0.1:68404"
		provAddr = "127.0.0.1:68499"
	)

	t.Run("rollback_does_not_resurrect_seed_over_tombstone_and_invalidates_version", func(t *testing.T) {
		pu := newMockPeerUpdater()
		_ = pu.AddPeer(peerID, seedAddr)

		l := &Loglet{
			peerUpdater:         pu,
			seedPeerAddrs:       map[uint64]string{peerID: seedAddr},
			committedRoutes:     make(map[uint64]string),
			committedRouteIndex: make(map[uint64]uint64),
			appliedRoutesByNode: make(map[uint64]map[uint64]string),
			cleanedRouteNodes:   make(map[uint64]struct{}),
			provisionalRoutes:   make(map[uint64]provisionalPeerRoute),
		}

		// Commit removal of seed peer 4 at Raft index 20 on unscoped pu.
		l.commitPeerRouteRemoveAt(1, peerID, 20, pu, false)
		if got, ok := pu.get(peerID); ok {
			t.Fatalf("expected peer %d removed at index 20, got %q", peerID, got)
		}
		l.peerRouteMu.Lock()
		convergedBefore := l.unscopedUpdaterConvergedAtLocked(pu, peerID, 20)
		l.peerRouteMu.Unlock()
		if !convergedBefore {
			t.Fatalf("expected unscopedUpdaterState to record index 20 removal on pu")
		}

		// Begin a provisional re-add of peer 4: must invalidate unscopedUpdaterState!
		added, err := l.beginProvisionalPeerRoute(50, peerID, provAddr)
		if err != nil || !added {
			t.Fatalf("beginProvisionalPeerRoute: added=%v err=%v", added, err)
		}
		if got, ok := pu.get(peerID); !ok || got != provAddr {
			t.Fatalf("expected provisional route %q on pu, got (%q, %v)", provAddr, got, ok)
		}
		l.peerRouteMu.Lock()
		convergedDuringProv := l.unscopedUpdaterConvergedAtLocked(pu, peerID, 20)
		l.peerRouteMu.Unlock()
		if convergedDuringProv {
			t.Fatalf("beginProvisionalPeerRoute did not invalidate unscopedUpdaterState for peer %d", peerID)
		}

		// Roll back provisional re-add: must NOT reinstall seedAddr over the index-20
		// removal tombstone; must remove peer 4 and keep unscopedUpdaterState invalidated!
		l.rollbackProvisionalPeerRoute(50, peerID)
		if got, ok := pu.get(peerID); ok {
			t.Fatalf("rollbackProvisionalPeerRoute resurrected peer %d (%q) over index-20 tombstone", peerID, got)
		}
		l.peerRouteMu.Lock()
		convergedAfterRollback := l.unscopedUpdaterConvergedAtLocked(pu, peerID, 20)
		l.peerRouteMu.Unlock()
		if convergedAfterRollback {
			t.Fatalf("rollbackProvisionalPeerRoute left unscopedUpdaterState marked converged at index 20")
		}

		// Failed rollback RemovePeer leaves provAddr on pu and arms peerRouteRetryPending;
		// because unscopedUpdaterState is invalidated, subsequent stale apply and
		// restart hydration converge pu back to removed!
		added, err = l.beginProvisionalPeerRoute(51, peerID, provAddr)
		if err != nil || !added {
			t.Fatalf("beginProvisionalPeerRoute(51): added=%v err=%v", added, err)
		}
		pu.mu.Lock()
		pu.failNextRem[peerID] = 1
		pu.mu.Unlock()
		l.rollbackProvisionalPeerRoute(51, peerID)
		if got, ok := pu.get(peerID); !ok || got != provAddr {
			t.Fatalf("expected failed rollback RemovePeer to leave %q on pu, got (%q, %v)", provAddr, got, ok)
		}
		if !l.peerRouteRetryPending.Load() {
			t.Fatalf("expected peerRouteRetryPending=true after failed rollback RemovePeer")
		}

		// Stale apply at index 11 (< 20) must see invalidated unscopedUpdaterState
		// and converge pu to the authoritative index-20 removal!
		l.commitPeerRouteAddAt(2, peerID, seedAddr, 11, pu, false)
		if got, ok := pu.get(peerID); ok {
			t.Fatalf("stale apply failed to remove stale provisional route after failed rollback: got %q", got)
		}
		l.peerRouteMu.Lock()
		convergedAfterStale := l.unscopedUpdaterConvergedAtLocked(pu, peerID, 20)
		l.peerRouteMu.Unlock()
		if !convergedAfterStale {
			t.Fatalf("expected stale convergence to re-record index 20 removal on pu")
		}
	})

	t.Run("partial_begin_failure_rollback_respects_tombstone_and_invalidates", func(t *testing.T) {
		tr1 := &unscopedEngineTransport{MemoryTransport: NewMemoryTransport(921), mockPeerUpdater: newMockPeerUpdater()}
		tr2 := &unscopedEngineTransport{MemoryTransport: NewMemoryTransport(922), mockPeerUpdater: newMockPeerUpdater()}
		tr2.failNextAdd[peerID] = 1

		l := &Loglet{
			nodeIDs:             []uint64{1, 2},
			engines:             map[uint64]*Engine{1: {transport: tr1}, 2: {transport: tr2}},
			nodes:               map[uint64]*skNodeBinding{1: {id: 1, transport: tr1}, 2: {id: 2, transport: tr2}},
			seedPeerAddrs:       map[uint64]string{peerID: seedAddr},
			committedRoutes:     make(map[uint64]string),
			committedRouteIndex: make(map[uint64]uint64),
			appliedRoutesByNode: make(map[uint64]map[uint64]string),
			cleanedRouteNodes:   make(map[uint64]struct{}),
			provisionalRoutes:   make(map[uint64]provisionalPeerRoute),
		}

		l.commitPeerRouteRemoveAt(1, peerID, 20, tr1, false)
		l.commitPeerRouteRemoveAt(2, peerID, 20, tr2, false)

		// tr1.AddPeer succeeds, then tr2.AddPeer fails -> partial rollback on tr1
		// must remove peer 4 (not restore seedAddr) and invalidate tr1's version.
		added, err := l.beginProvisionalPeerRoute(60, peerID, provAddr)
		if err == nil || added {
			t.Fatalf("expected beginProvisionalPeerRoute to fail on tr2, got added=%v err=%v", added, err)
		}
		if got, ok := tr1.get(peerID); ok {
			t.Fatalf("partial rollback resurrected peer %d (%q) on tr1 over index-20 tombstone", peerID, got)
		}
		l.peerRouteMu.Lock()
		tr1Converged := l.unscopedUpdaterConvergedAtLocked(tr1, peerID, 20)
		l.peerRouteMu.Unlock()
		if tr1Converged {
			t.Fatalf("partial rollback did not invalidate unscopedUpdaterState on tr1")
		}
	})

	t.Run("failed_seed_restore_during_rollback_retries_via_pending_seed_routes", func(t *testing.T) {
		pu := newMockPeerUpdater()
		_ = pu.AddPeer(peerID, seedAddr)

		l := &Loglet{
			localNodeID:         1,
			peerUpdater:         pu,
			seedPeerAddrs:       map[uint64]string{peerID: seedAddr},
			committedRoutes:     make(map[uint64]string),
			committedRouteIndex: make(map[uint64]uint64),
			appliedRoutesByNode: make(map[uint64]map[uint64]string),
			cleanedRouteNodes:   make(map[uint64]struct{}),
			provisionalRoutes:   make(map[uint64]provisionalPeerRoute),
		}

		added, err := l.beginProvisionalPeerRoute(70, peerID, provAddr)
		if err != nil || !added {
			t.Fatalf("beginProvisionalPeerRoute(70): added=%v err=%v", added, err)
		}
		pu.mu.Lock()
		pu.failNextAdd[peerID] = 1
		pu.mu.Unlock()
		l.rollbackProvisionalPeerRoute(70, peerID)
		if !l.peerRouteRetryPending.Load() {
			t.Fatalf("expected peerRouteRetryPending=true after failed seed restore during rollback")
		}
		if got, ok := pu.get(peerID); !ok || got != provAddr {
			t.Fatalf("expected pu to still hold %q after failed seed restore, got (%q, %v)", provAddr, got, ok)
		}

		l.reconcileCommittedPeerRoutes(1, pu, false)
		if got, ok := pu.get(peerID); !ok || got != seedAddr {
			t.Fatalf("reconcileCommittedPeerRoutes did not retry pending seed restore %q: got (%q, %v)", seedAddr, got, ok)
		}
		if l.peerRouteRetryPending.Load() {
			t.Fatalf("expected peerRouteRetryPending=false after pending seed restore succeeded")
		}
	})
}

func TestSafekeeper_ConfChange_SeedRouteFencedAcrossReverseRecoveryOrderings(t *testing.T) {
	const (
		seedPeerID       = uint64(3)
		seedAddr         = "127.0.0.1:68503"
		oldConsensusAddr = "127.0.0.1:68599"
	)

	t.Run("newer_index_30_starts_first_then_lagging_index_20_tombstone_rejected", func(t *testing.T) {
		u1 := newMockPeerUpdater()
		u2 := newMockPeerUpdater()
		l := &Loglet{
			seedPeerAddrs:        map[uint64]string{seedPeerID: seedAddr},
			committedRoutes:      make(map[uint64]string),
			committedRouteIndex:  make(map[uint64]uint64),
			appliedRoutesByNode:  make(map[uint64]map[uint64]string),
			scopedUpdaters:       make(map[uint64]PeerUpdater),
			scopedInstalledPeers: make(map[uint64]map[uint64]struct{}),
			cleanedRouteNodes:    make(map[uint64]struct{}),
			provisionalRoutes:    make(map[uint64]provisionalPeerRoute),
		}

		// Replica 1 starts FIRST on a fresh Loglet at recoveredIdx=30 after
		// remove@20 -> addressless re-add@30 (committedIdx==0, removedMembers empty,
		// seedPeerID present in ConfState). Must fence committedRouteIndex[3] = 30!
		l.syncRecoveredPeerRoutes(
			1,
			30,
			&raftpb.ConfState{Voters: []uint64{1, 2, seedPeerID}},
			map[uint64]string{},
			nil,
			u1,
			false,
		)
		if gotIdx := l.committedRouteIndex[seedPeerID]; gotIdx != 30 {
			t.Fatalf("committedRouteIndex[%d] after index-30 startup = %d, want 30", seedPeerID, gotIdx)
		}
		if got, ok := u1.get(seedPeerID); !ok || got != seedAddr {
			t.Fatalf("u1 peer %d = (%q, %v), want (%q, true)", seedPeerID, got, ok, seedAddr)
		}

		// Lagging Replica 2 starts SECOND at recoveredIdx=20 carrying the older
		// removal tombstone removedMembers[3]=20 (seedPeerID absent from ConfState):
		// stale tombstone 20 < 30 MUST be rejected and u2 MUST converge to seedAddr!
		l.syncRecoveredPeerRoutes(
			2,
			20,
			&raftpb.ConfState{Voters: []uint64{1, 2}},
			map[uint64]string{},
			map[uint64]uint64{seedPeerID: 20},
			u2,
			false,
		)
		if got, ok := l.committedRoutes[seedPeerID]; !ok || got != seedAddr {
			t.Fatalf("stale index-20 tombstone clobbered committedRoutes[%d]: got (%q, %v), want (%q, true)",
				seedPeerID, got, ok, seedAddr)
		}
		if gotIdx := l.committedRouteIndex[seedPeerID]; gotIdx != 30 {
			t.Fatalf("stale index-20 tombstone changed committedRouteIndex[%d] = %d, want 30", seedPeerID, gotIdx)
		}
		if got, ok := u2.get(seedPeerID); !ok || got != seedAddr {
			t.Fatalf("lagging u2 did not converge to seedAddr %q: got (%q, %v)", seedAddr, got, ok)
		}
		if l.peerRouteRetryPending.Load() {
			t.Fatalf("expected peerRouteRetryPending=false when both u1 and u2 hold seedAddr")
		}
	})

	t.Run("lagging_index_10_consensus_addr_starts_first_then_newer_index_30_seed_replaces_it", func(t *testing.T) {
		u1 := newMockPeerUpdater()
		u2 := newMockPeerUpdater()
		l := &Loglet{
			seedPeerAddrs:        map[uint64]string{seedPeerID: seedAddr},
			committedRoutes:      make(map[uint64]string),
			committedRouteIndex:  make(map[uint64]uint64),
			appliedRoutesByNode:  make(map[uint64]map[uint64]string),
			scopedUpdaters:       make(map[uint64]PeerUpdater),
			scopedInstalledPeers: make(map[uint64]map[uint64]struct{}),
			cleanedRouteNodes:    make(map[uint64]struct{}),
			provisionalRoutes:    make(map[uint64]provisionalPeerRoute),
		}

		// Lagging Replica 2 starts FIRST at recoveredIdx=10 with an old consensus
		// address in memberAddrs (committedRouteIndex[3] = 10).
		l.syncRecoveredPeerRoutes(
			2,
			10,
			&raftpb.ConfState{Voters: []uint64{1, 2, seedPeerID}},
			map[uint64]string{seedPeerID: oldConsensusAddr},
			nil,
			u2,
			false,
		)
		if got, ok := u2.get(seedPeerID); !ok || got != oldConsensusAddr {
			t.Fatalf("u2 initial peer %d = (%q, %v), want (%q, true)", seedPeerID, got, ok, oldConsensusAddr)
		}

		// Newer Replica 1 starts SECOND at recoveredIdx=30 after remove@20 ->
		// addressless re-add@30 (seedPeerID in ConfState, absent from memberAddrs):
		// MUST overwrite stale index-10 consensus route with seedAddr@30 and arm
		// reconciliation for sibling u2!
		l.syncRecoveredPeerRoutes(
			1,
			30,
			&raftpb.ConfState{Voters: []uint64{1, 2, seedPeerID}},
			map[uint64]string{},
			nil,
			u1,
			false,
		)
		if got, ok := l.committedRoutes[seedPeerID]; !ok || got != seedAddr {
			t.Fatalf("newer index-30 seed recovery did not replace stale index-10 route: got (%q, %v), want (%q, true)",
				got, ok, seedAddr)
		}
		if gotIdx := l.committedRouteIndex[seedPeerID]; gotIdx != 30 {
			t.Fatalf("committedRouteIndex[%d] = %d, want 30", seedPeerID, gotIdx)
		}
		if got, ok := u1.get(seedPeerID); !ok || got != seedAddr {
			t.Fatalf("u1 peer %d = (%q, %v), want (%q, true)", seedPeerID, got, ok, seedAddr)
		}
		if !l.peerRouteRetryPending.Load() {
			t.Fatalf("expected peerRouteRetryPending=true so sibling u2 replaces stale %q with %q", oldConsensusAddr, seedAddr)
		}

		l.reconcileCommittedPeerRoutes(2, u2, false)
		if got, ok := u2.get(seedPeerID); !ok || got != seedAddr {
			t.Fatalf("sibling u2 did not reconcile to %q: got (%q, %v)", seedAddr, got, ok)
		}
		if l.peerRouteRetryPending.Load() {
			t.Fatalf("expected peerRouteRetryPending=false after both u1 and u2 converged to %q", seedAddr)
		}
	})
}
