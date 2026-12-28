package txn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type w7RepReadLoglet struct {
	mu          sync.Mutex
	partitionID string
	epoch       uint64
	term        atomic.Uint64
	records     []virtuallog.Record
	sealed      bool
	closed      bool
}

func (m *w7RepReadLoglet) currentTerm() uint64 {
	if t := m.term.Load(); t > 0 {
		return t
	}
	return 1
}

func (m *w7RepReadLoglet) Tier() virtuallog.Tier { return virtuallog.TierHotSafekeeper }
func (m *w7RepReadLoglet) Epoch() uint64         { return m.epoch }

func (m *w7RepReadLoglet) Append(_ context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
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

func (m *w7RepReadLoglet) ReadRange(_ context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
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

func (m *w7RepReadLoglet) Seal(_ context.Context) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sealed = true
	return uint64(len(m.records)), nil
}

func (m *w7RepReadLoglet) Watermark(_ context.Context) (replication.Watermark, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return replication.Watermark{
		PartitionID: m.partitionID,
		Epoch:       m.epoch,
		Index:       uint64(len(m.records)),
		Term:        m.currentTerm(),
	}, nil
}

func (m *w7RepReadLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	return m.Watermark(ctx)
}

func (m *w7RepReadLoglet) Close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	return nil
}

type w7RepReadHarness struct {
	db     *treedb.DB
	rs     *ReplicatedTxnStore
	host   *virtuallog.PartitionHost
	partID string
	base   hlc.Timestamp
}

func w7RepReadSetup(tb testing.TB) *w7RepReadHarness {
	tb.Helper()
	ctx := context.Background()
	db, err := treedb.Open(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })

	const partID = "w7-rep-range-1"
	rs, err := NewReplicatedTxnStore(ReplicatedTxnStoreConfig{
		DB: db,
		IsLocalLeader: func(pid string) (bool, uint64) {
			return pid == partID, 1
		},
	})
	if err != nil {
		tb.Fatalf("NewReplicatedTxnStore: %v", err)
	}
	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: partID,
		OwnerID:     "node-1",
		SharedDB:    db,
		RangeBounds: &replication.RangeBounds{},
		Loglet:      &w7RepReadLoglet{partitionID: partID, epoch: 1},
		ApplyFunc:   rs.Apply,
	})
	if err != nil {
		tb.Fatalf("OpenPartitionHost: %v", err)
	}
	tb.Cleanup(func() { _ = host.Close() })

	return &w7RepReadHarness{
		db:     db,
		rs:     rs,
		host:   host,
		partID: partID,
		base:   rs.Clock().Now(),
	}
}

func w7RepReadTSOffset(base hlc.Timestamp, delta time.Duration) hlc.Timestamp {
	return hlc.Timestamp{WallTime: base.WallTime + int64(delta), Logical: 0}
}

func w7RepReadMVCC(tb testing.TB, ts hlc.Timestamp) uint64 {
	tb.Helper()
	v, err := ts.ToMVCCUint64()
	if err != nil {
		tb.Fatalf("ToMVCCUint64(%v): %v", ts, err)
	}
	return v
}

func w7RepReadTxnID(n byte) TxnID {
	var id TxnID
	id[0] = 0x57 // 'W'
	id[1] = 0x07
	id[15] = n
	return id
}

func TestReplicatedTxnStore_ExecuteReadKey_DiscardFloorGuard(t *testing.T) {
	h := w7RepReadSetup(t)
	ctx := context.Background()

	t1 := w7RepReadTSOffset(h.base, -5*time.Second)
	t2 := w7RepReadTSOffset(h.base, -4*time.Second)
	t3 := w7RepReadTSOffset(h.base, -3*time.Second)
	t4 := w7RepReadTSOffset(h.base, -2*time.Second)

	mvcc1 := w7RepReadMVCC(t, t1)
	mvcc2 := w7RepReadMVCC(t, t2)

	if err := h.rs.store.MVCC().CommitAt(mvcc1, []mvcc.Mutation{
		{Key: []byte("k1"), Value: []byte("v1")},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(t1): %v", err)
	}
	if err := h.rs.store.MVCC().AdvanceDiscardFloor(mvcc2, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("AdvanceDiscardFloor(t2): %v", err)
	}

	// Case 1: Present key with readMVCC == discardFloor < maxUncMVCC must return ErrReadBeforeDiscardFloor.
	recEq := &TxnRecord{ID: w7RepReadTxnID(1), Isolation: IsolationSerializable, ReadTS: t2, LastHeartbeat: t4}
	if _, _, _, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recEq, []byte("k1")); !errors.Is(err, mvcc.ErrReadBeforeDiscardFloor) {
		t.Fatalf("present readMVCC == discardFloor < maxUncMVCC: err = %v, want mvcc.ErrReadBeforeDiscardFloor", err)
	}

	// Case 2: Present key with readMVCC < discardFloor < maxUncMVCC must return ErrReadBeforeDiscardFloor.
	recLt := &TxnRecord{ID: w7RepReadTxnID(2), Isolation: IsolationSerializable, ReadTS: t1, LastHeartbeat: t4}
	if _, _, _, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recLt, []byte("k1")); !errors.Is(err, mvcc.ErrReadBeforeDiscardFloor) {
		t.Fatalf("present readMVCC < discardFloor < maxUncMVCC: err = %v, want mvcc.ErrReadBeforeDiscardFloor", err)
	}

	// Case 3: Absent key with readMVCC == discardFloor < maxUncMVCC must return ErrReadBeforeDiscardFloor.
	if _, _, _, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recEq, []byte("missing")); !errors.Is(err, mvcc.ErrReadBeforeDiscardFloor) {
		t.Fatalf("absent readMVCC == discardFloor < maxUncMVCC: err = %v, want mvcc.ErrReadBeforeDiscardFloor", err)
	}

	// Case 4: Absent key with readMVCC < discardFloor < maxUncMVCC must return ErrReadBeforeDiscardFloor.
	if _, _, _, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recLt, []byte("missing")); !errors.Is(err, mvcc.ErrReadBeforeDiscardFloor) {
		t.Fatalf("absent readMVCC < discardFloor < maxUncMVCC: err = %v, want mvcc.ErrReadBeforeDiscardFloor", err)
	}

	// Case 5: discardFloor < readMVCC < maxUncMVCC succeeds and returns v1.
	recGt := &TxnRecord{ID: w7RepReadTxnID(3), Isolation: IsolationSerializable, ReadTS: t3, LastHeartbeat: t4}
	val, found, commitTS, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recGt, []byte("k1"))
	if err != nil {
		t.Fatalf("discardFloor < readMVCC < maxUncMVCC: unexpected err = %v", err)
	}
	if !found || string(val) != "v1" || commitTS != t1 {
		t.Fatalf("got (%q, %v, %v), want (%q, true, %v)", string(val), found, commitTS, "v1", t1)
	}
}

func TestReplicatedTxnStore_ExecuteReadKey_SSISemantics(t *testing.T) {
	h := w7RepReadSetup(t)
	ctx := context.Background()

	t1 := w7RepReadTSOffset(h.base, -6*time.Second)
	t2 := w7RepReadTSOffset(h.base, -5*time.Second)
	t3 := w7RepReadTSOffset(h.base, -4*time.Second)
	t4 := w7RepReadTSOffset(h.base, -3*time.Second)
	t5 := w7RepReadTSOffset(h.base, -2*time.Second)

	mvcc1 := w7RepReadMVCC(t, t1)
	mvcc2 := w7RepReadMVCC(t, t2)
	mvcc4 := w7RepReadMVCC(t, t4)
	mvcc5 := w7RepReadMVCC(t, t5)

	if err := h.rs.store.MVCC().CommitAt(mvcc1, []mvcc.Mutation{
		{Key: []byte("present"), Value: []byte("v1")},
		{Key: []byte("tombstone"), Value: []byte("old")},
		{Key: []byte("unc-tombstone"), Value: []byte("alive-at-t1")},
		{Key: []byte("after-window"), Value: []byte("v1-after")},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(t1): %v", err)
	}

	if err := h.rs.store.MVCC().CommitAt(mvcc2, []mvcc.Mutation{
		{Key: []byte("tombstone"), Delete: true},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(t2): %v", err)
	}

	if err := h.rs.store.MVCC().CommitAt(mvcc4, []mvcc.Mutation{
		{Key: []byte("unc-present"), Value: []byte("v4")},
		{Key: []byte("unc-tombstone"), Delete: true},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(t4): %v", err)
	}

	if err := h.rs.store.MVCC().CommitAt(mvcc5, []mvcc.Mutation{
		{Key: []byte("after-window"), Value: []byte("v5-after")},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(t5): %v", err)
	}

	cache, _, _, _, err := h.rs.ensureLinearizableLeader(ctx, h.host)
	if err != nil {
		t.Fatalf("ensureLinearizableLeader: %v", err)
	}
	// Reset the initial promotion low-water floor so point reads at past test
	// timestamp t3 exercise and assert exact RecordPoint tracking.
	cache.mu.Lock()
	cache.lowWater = hlc.Timestamp{}
	cache.mu.Unlock()
	readerID := w7RepReadTxnID(10)
	otherID := w7RepReadTxnID(11)
	recSSI := &TxnRecord{ID: readerID, Isolation: IsolationSerializable, ReadTS: t3, LastHeartbeat: t4}

	t.Run("Present", func(t *testing.T) {
		val, found, cts, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recSSI, []byte("present"))
		if err != nil || !found || string(val) != "v1" || cts != t1 {
			t.Fatalf("got (%q, %v, %v, %v), want (\"v1\", true, %v, nil)", string(val), found, cts, err, t1)
		}
		if got := cache.MaxReadExcluding([]byte("present"), otherID); got != t3 {
			t.Fatalf("ReadTSCache = %v, want %v", got, t3)
		}
	})

	t.Run("Tombstone", func(t *testing.T) {
		val, found, cts, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recSSI, []byte("tombstone"))
		if err != nil || found || val != nil || !cts.IsZero() {
			t.Fatalf("got (%q, %v, %v, %v), want (nil, false, zero, nil)", string(val), found, cts, err)
		}
		if got := cache.MaxReadExcluding([]byte("tombstone"), otherID); got != t3 {
			t.Fatalf("ReadTSCache = %v, want %v", got, t3)
		}
	})

	t.Run("Absent", func(t *testing.T) {
		val, found, cts, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recSSI, []byte("never-written"))
		if err != nil || found || val != nil || !cts.IsZero() {
			t.Fatalf("got (%q, %v, %v, %v), want (nil, false, zero, nil)", string(val), found, cts, err)
		}
		if got := cache.MaxReadExcluding([]byte("never-written"), otherID); got != t3 {
			t.Fatalf("ReadTSCache = %v, want %v", got, t3)
		}
	})

	t.Run("VersionAfterMaxUncWindow", func(t *testing.T) {
		val, found, cts, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recSSI, []byte("after-window"))
		if err != nil || !found || string(val) != "v1-after" || cts != t1 {
			t.Fatalf("got (%q, %v, %v, %v), want (\"v1-after\", true, %v, nil)", string(val), found, cts, err, t1)
		}
	})

	t.Run("UncertaintyBump_Present", func(t *testing.T) {
		_, _, _, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recSSI, []byte("unc-present"))
		var bump *UncertaintyBumpError
		if !errors.As(err, &bump) {
			t.Fatalf("err = %v, want *UncertaintyBumpError", err)
		}
		if bump.ObservedTS != t4 {
			t.Fatalf("ObservedTS = %v, want %v", bump.ObservedTS, t4)
		}
		if got := cache.MaxReadExcluding([]byte("unc-present"), otherID); !got.IsZero() {
			t.Fatalf("ReadTSCache polluted on UncertaintyBump_Present: got %v, want zero", got)
		}
	})

	t.Run("UncertaintyBump_Tombstone", func(t *testing.T) {
		_, _, _, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recSSI, []byte("unc-tombstone"))
		var bump *UncertaintyBumpError
		if !errors.As(err, &bump) {
			t.Fatalf("err = %v, want *UncertaintyBumpError", err)
		}
		if bump.ObservedTS != t4 {
			t.Fatalf("ObservedTS = %v, want %v", bump.ObservedTS, t4)
		}
		if got := cache.MaxReadExcluding([]byte("unc-tombstone"), otherID); !got.IsZero() {
			t.Fatalf("ReadTSCache polluted on UncertaintyBump_Tombstone: got %v, want zero", got)
		}
	})

	t.Run("SI_Snapshot", func(t *testing.T) {
		recSI := &TxnRecord{ID: w7RepReadTxnID(12), Isolation: IsolationSnapshot, ReadTS: t3}
		val, found, cts, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recSI, []byte("unc-present"))
		if err != nil || found || val != nil || !cts.IsZero() {
			t.Fatalf("SI unc-present: got (%q, %v, %v, %v), want (nil, false, zero, nil)", string(val), found, cts, err)
		}
		val, found, cts, err = h.rs.ExecuteReadKey(ctx, h.host, nil, recSI, []byte("unc-tombstone"))
		if err != nil || !found || string(val) != "alive-at-t1" || cts != t1 {
			t.Fatalf("SI unc-tombstone: got (%q, %v, %v, %v), want (\"alive-at-t1\", true, %v, nil)", string(val), found, cts, err, t1)
		}
	})
}

func BenchmarkReplicatedTxnStore_ExecuteReadKeySSI(b *testing.B) {
	h := w7RepReadSetup(b)
	ctx := context.Background()

	const numKeys = 1024
	keys := make([][]byte, numKeys)
	muts := make([]mvcc.Mutation, numKeys)
	val := bytes.Repeat([]byte("v"), 64)
	for i := 0; i < numKeys; i++ {
		keys[i] = []byte(fmt.Sprintf("user/key/%06d", i))
		muts[i] = mvcc.Mutation{Key: keys[i], Value: val}
	}

	tCommit := w7RepReadTSOffset(h.base, -10*time.Second)
	if err := h.rs.store.MVCC().CommitAt(w7RepReadMVCC(b, tCommit), muts, mvcc.CommitRelaxed); err != nil {
		b.Fatalf("CommitAt: %v", err)
	}

	readTS := w7RepReadTSOffset(h.base, -5*time.Second)
	maxUncTS := w7RepReadTSOffset(h.base, -4*time.Second)
	recSSI := &TxnRecord{
		ID:            w7RepReadTxnID(99),
		Isolation:     IsolationSerializable,
		ReadTS:        readTS,
		LastHeartbeat: maxUncTS,
	}
	recSI := &TxnRecord{
		ID:        w7RepReadTxnID(100),
		Isolation: IsolationSnapshot,
		ReadTS:    readTS,
	}

	b.Run("SSI_UncertaintyWindow", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			k := keys[i&(numKeys-1)]
			v, found, _, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recSSI, k)
			if err != nil || !found || len(v) != len(val) {
				b.Fatalf("ExecuteReadKey SSI failed: len=%d found=%v err=%v", len(v), found, err)
			}
		}
	})

	b.Run("SI_NoUncertaintyWindow", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			k := keys[i&(numKeys-1)]
			v, found, _, err := h.rs.ExecuteReadKey(ctx, h.host, nil, recSI, k)
			if err != nil || !found || len(v) != len(val) {
				b.Fatalf("ExecuteReadKey SI failed: len=%d found=%v err=%v", len(v), found, err)
			}
		}
	})
}
