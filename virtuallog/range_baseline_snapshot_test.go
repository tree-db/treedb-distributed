package virtuallog_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestPartitionHost_ExportAndInstallIndex0SplitChildBaseline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Source SharedDB: write pre-split keys across ["", ""), then split at "m".
	srcDB, err := treedb.Open(treedb.Options{
		Dir:          filepath.Join(t.TempDir(), "src-db"),
		MemtableMode: "cow_btree",
	})
	if err != nil {
		t.Fatalf("open srcDB: %v", err)
	}
	defer func() { _ = srcDB.Close() }()

	parentBounds := replication.RangeBounds{}
	parentLog := newMemRangeLoglet("range-1", 1)
	parentHost, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:       "range-1",
		OwnerID:           "node-1",
		SharedDB:          srcDB,
		RangeBounds:       &parentBounds,
		RangeEpoch:        1,
		Loglet:            parentLog,
		ApplyFunc:         smKVApplyFunc,
		ExtractRoutingKey: kvExtractRoutingKey,
	})
	if err != nil {
		t.Fatalf("open parentHost: %v", err)
	}
	defer func() { _ = parentHost.Close() }()

	// Empty epoch-1 range at index 0 MUST still reject export.
	var emptyBuf bytes.Buffer
	if _, err := parentHost.ExportRangeToWriter(ctx, &emptyBuf); !errors.Is(err, replication.ErrInvalidWatermark) {
		t.Fatalf("empty epoch-1 export err = %v, want ErrInvalidWatermark", err)
	}

	for _, kv := range [][2]string{
		{"a1", "va1"},
		{"b2", "vb2"},
		{"m0", "vm0"},
		{"x9", "vx9"},
		{"z7", "vz7"},
	} {
		if _, err := parentHost.Propose(ctx, "put-"+kv[0], kvOpEnc([]byte(kv[0]), []byte(kv[1])), nil); err != nil {
			t.Fatalf("Propose(%s): %v", kv[0], err)
		}
	}

	splitRes, err := parentHost.ProposeSplitBarrier(ctx, virtuallog.SplitBarrierPayload{
		ParentPartitionID: "range-1",
		NewPartitionID:    "range-2",
		NewRangeID:        2,
		SplitKey:          []byte("m"),
		NextRangeEpoch:    2,
	})
	if err != nil {
		t.Fatalf("ProposeSplitBarrier: %v", err)
	}
	if err := parentHost.MarkSplitPublished(ctx, 2); err != nil {
		t.Fatalf("MarkSplitPublished: %v", err)
	}

	// Open split child range-2 on srcDB BEFORE any post-split write (index == 0!).
	childBounds := splitRes.Right.Bounds.Clone()
	childLog := newMemRangeLoglet("range-2", 1)
	srcChildHost, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:       "range-2",
		OwnerID:           "node-1",
		SharedDB:          srcDB,
		RangeBounds:       &childBounds,
		RangeEpoch:        2,
		Loglet:            childLog,
		ApplyFunc:         smKVApplyFunc,
		ExtractRoutingKey: kvExtractRoutingKey,
	})
	if err != nil {
		t.Fatalf("open srcChildHost: %v", err)
	}
	defer func() { _ = srcChildHost.Close() }()

	if wm, err := srcChildHost.Watermark(); err != nil || wm.Index != 0 {
		t.Fatalf("srcChildHost watermark = %+v, err=%v, want Index=0", wm, err)
	}

	// 2. Export index-0 split child baseline.
	var snapBuf bytes.Buffer
	exportStats, err := srcChildHost.ExportRangeToWriter(ctx, &snapBuf)
	if err != nil {
		t.Fatalf("ExportRangeToWriter(index-0 split child): %v", err)
	}
	if exportStats.Watermark.Index != 0 {
		t.Fatalf("exportStats.Watermark.Index = %d, want 0", exportStats.Watermark.Index)
	}
	if exportStats.RawKeys != 3 {
		t.Fatalf("exportStats.RawKeys = %d, want 3 (m0, x9, z7)", exportStats.RawKeys)
	}

	// 3. Target SharedDB (lagging replica that missed parent replay): install via
	// PartitionHost.InstallRangeFromReader and verify all inherited keys + meta!
	dstDB, err := treedb.Open(treedb.Options{
		Dir:          filepath.Join(t.TempDir(), "dst-db"),
		MemtableMode: "cow_btree",
	})
	if err != nil {
		t.Fatalf("open dstDB: %v", err)
	}
	defer func() { _ = dstDB.Close() }()

	// Seed an unrelated sibling key on dstDB to prove range-scoped install does
	// not disturb sibling ranges.
	if err := dstDB.Set([]byte("a1"), []byte("sibling-untouched")); err != nil {
		t.Fatalf("seed sibling key: %v", err)
	}

	dstChildHost, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:       "range-2",
		OwnerID:           "node-2",
		SharedDB:          dstDB,
		RangeBounds:       &childBounds,
		RangeEpoch:        2,
		Loglet:            childLog,
		ApplyFunc:         smKVApplyFunc,
		ExtractRoutingKey: kvExtractRoutingKey,
	}, virtuallog.ReplicaOptions{})
	if err != nil {
		t.Fatalf("open dstChildHost: %v", err)
	}
	defer func() { _ = dstChildHost.Close() }()

	// Truncated stream must fail closed with zero partial keys installed.
	if _, err := dstChildHost.InstallRangeFromReader(ctx, bytes.NewReader(snapBuf.Bytes()[:len(snapBuf.Bytes())-5])); !errors.Is(err, replication.ErrCorruptEnvelope) {
		t.Fatalf("truncated baseline install err = %v, want ErrCorruptEnvelope", err)
	}
	if got, err := dstDB.Get([]byte("m0")); err != nil || len(got) != 0 {
		t.Fatalf("truncated install leaked key m0: val=%q err=%v", got, err)
	}

	// Trailing transport error or stray bytes after the inner v2 trailer MUST
	// abort before committing any keys to SharedDB (preserving P2PRangeStreamClient
	// RangeFrameEOF / RangeEpoch fencing).
	errTransportAfterTrailer := errors.New("simulated transport RangeFrameError after trailer")
	errReader := io.MultiReader(bytes.NewReader(snapBuf.Bytes()), &failingEOFReader{err: errTransportAfterTrailer})
	if _, err := virtuallog.InstallRangeSnapshotStream(ctx, dstDB, errReader, replication.RangeSnapshotCutOptions{
		Bounds:                  childBounds,
		UseSystemRangeNamespace: true,
	}); !errors.Is(err, errTransportAfterTrailer) {
		t.Fatalf("trailing transport error install err = %v, want %v", err, errTransportAfterTrailer)
	}
	if got, err := dstDB.Get([]byte("m0")); err != nil || len(got) != 0 {
		t.Fatalf("trailing transport error leaked key m0: val=%q err=%v", got, err)
	}

	withTrailingByte := append(append([]byte(nil), snapBuf.Bytes()...), 0x42)
	if _, err := virtuallog.InstallRangeSnapshotStream(ctx, dstDB, bytes.NewReader(withTrailingByte), replication.RangeSnapshotCutOptions{
		Bounds:                  childBounds,
		UseSystemRangeNamespace: true,
	}); !errors.Is(err, replication.ErrCorruptEnvelope) {
		t.Fatalf("trailing byte install err = %v, want ErrCorruptEnvelope", err)
	}
	if got, err := dstDB.Get([]byte("m0")); err != nil || len(got) != 0 {
		t.Fatalf("trailing byte leaked key m0: val=%q err=%v", got, err)
	}

	// Full stream succeeds and restores all inherited keys + LocalRangeMeta.
	installStats, err := dstChildHost.InstallRangeFromReader(ctx, bytes.NewReader(snapBuf.Bytes()))
	if err != nil {
		t.Fatalf("InstallRangeFromReader(index-0 split child): %v", err)
	}
	if installStats.Watermark.Index != 0 || installStats.RawKeys != 3 {
		t.Fatalf("unexpected installStats: %+v", installStats)
	}
	if installStats.TotalBytes != uint64(snapBuf.Len()) {
		t.Fatalf("installStats.TotalBytes = %d, want %d", installStats.TotalBytes, snapBuf.Len())
	}

	for _, kv := range [][2]string{
		{"m0", "vm0"},
		{"x9", "vx9"},
		{"z7", "vz7"},
	} {
		got, gerr := dstDB.Get([]byte(kv[0]))
		if gerr != nil || string(got) != kv[1] {
			t.Fatalf("dstDB.Get(%q) = %q, %v; want %q", kv[0], got, gerr, kv[1])
		}
	}
	// Sibling range key must remain untouched.
	if got, gerr := dstDB.Get([]byte("a1")); gerr != nil || string(got) != "sibling-untouched" {
		t.Fatalf("sibling key a1 = %q, %v; want sibling-untouched", got, gerr)
	}

	meta, found, err := virtuallog.ReadLocalRangeMeta(dstDB, "range-2")
	if err != nil || !found {
		t.Fatalf("ReadLocalRangeMeta(range-2) found=%v err=%v", found, err)
	}
	if meta.RangeEpoch != 2 || !meta.BaselineInstalled || meta.SplitOrigin == nil || meta.SplitOrigin.ParentRangeID != 1 {
		t.Fatalf("unexpected restored LocalRangeMeta: %+v", meta)
	}

	// Transitive split-baseline snapshot: split range-2 -> range-3 on srcDB,
	// export range-3 at index 0, and install onto a brand-new DB that has ZERO
	// metadata for range-1 or range-2. Range-3's restored LocalRangeMeta MUST
	// carry range-1's transitive InheritedRangeCut self-contained!
	splitRes3, err := srcChildHost.ProposeSplitBarrier(ctx, virtuallog.SplitBarrierPayload{
		ParentPartitionID: "range-2",
		NewPartitionID:    "range-3",
		NewRangeID:        3,
		SplitKey:          []byte("t"),
		NextRangeEpoch:    3,
	})
	if err != nil {
		t.Fatalf("ProposeSplitBarrier(range-2 -> range-3): %v", err)
	}
	if err := srcChildHost.MarkSplitPublished(ctx, 3); err != nil {
		t.Fatalf("MarkSplitPublished(range-2): %v", err)
	}
	grandChildBounds := splitRes3.Right.Bounds.Clone()
	grandChildHost, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:       "range-3",
		OwnerID:           "node-1",
		SharedDB:          srcDB,
		RangeBounds:       &grandChildBounds,
		RangeEpoch:        3,
		Loglet:            newMemRangeLoglet("range-3", 1),
		ApplyFunc:         smKVApplyFunc,
		ExtractRoutingKey: kvExtractRoutingKey,
	})
	if err != nil {
		t.Fatalf("open grandChildHost: %v", err)
	}
	defer func() { _ = grandChildHost.Close() }()

	var grandSnap bytes.Buffer
	if _, err := grandChildHost.ExportRangeToWriter(ctx, &grandSnap); err != nil {
		t.Fatalf("ExportRangeToWriter(range-3 index-0): %v", err)
	}
	freshDB, err := treedb.Open(treedb.Options{
		Dir:          filepath.Join(t.TempDir(), "fresh-r3-db"),
		MemtableMode: "cow_btree",
	})
	if err != nil {
		t.Fatalf("open freshDB: %v", err)
	}
	defer func() { _ = freshDB.Close() }()
	if _, err := virtuallog.InstallRangeSnapshotStream(ctx, freshDB, bytes.NewReader(grandSnap.Bytes()), replication.RangeSnapshotCutOptions{
		Bounds:                  grandChildBounds,
		UseSystemRangeNamespace: true,
	}); err != nil {
		t.Fatalf("InstallRangeSnapshotStream(range-3 onto freshDB): %v", err)
	}
	meta3, found3, err := virtuallog.ReadLocalRangeMeta(freshDB, "range-3")
	if err != nil || !found3 {
		t.Fatalf("ReadLocalRangeMeta(range-3 on freshDB) found=%v err=%v", found3, err)
	}
	var hasRange1Cut, hasRange2Cut bool
	for _, cut := range meta3.InheritedCuts {
		if cut.RangeID == 1 && cut.Watermark.Index >= 5 {
			hasRange1Cut = true
		}
		if cut.RangeID == 2 {
			hasRange2Cut = true
		}
	}
	if !hasRange1Cut || !hasRange2Cut {
		t.Fatalf("freshDB range-3 missing transitive InheritedCuts (r1=%v r2=%v): %+v", hasRange1Cut, hasRange2Cut, meta3.InheritedCuts)
	}

	// Installing an index-0 baseline with Applier: nil onto a destination that
	// already has a persisted watermark at Index > 0 MUST fail closed and
	// preserve the destination's newer keys!
	if _, err := grandChildHost.Propose(ctx, "post-split-r3-1", kvOpEnc([]byte("z9"), []byte("newer-r3-val")), nil); err != nil {
		t.Fatalf("Propose(z9 on range-3): %v", err)
	}
	if _, err := virtuallog.InstallRangeSnapshotStream(ctx, srcDB, bytes.NewReader(grandSnap.Bytes()), replication.RangeSnapshotCutOptions{
		Bounds:                  grandChildBounds,
		UseSystemRangeNamespace: true,
		Applier:                 nil,
	}); !errors.Is(err, virtuallog.ErrStaleEpoch) {
		t.Fatalf("index-0 install over index>0 destination with Applier=nil err = %v, want ErrStaleEpoch", err)
	}
	if got, gerr := srcDB.Get([]byte("z9")); gerr != nil || string(got) != "newer-r3-val" {
		t.Fatalf("rejected index-0 install corrupted newer key z9: val=%q err=%v", got, gerr)
	}

	// Unverified fresh epoch-2 range (SplitOrigin == nil && !BaselineInstalled)
	// MUST NOT be exportable at index 0.
	unverifiedDB, err := treedb.Open(treedb.Options{
		Dir:          filepath.Join(t.TempDir(), "unverified-db"),
		MemtableMode: "cow_btree",
	})
	if err != nil {
		t.Fatalf("open unverifiedDB: %v", err)
	}
	defer func() { _ = unverifiedDB.Close() }()
	unverifiedHost, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:       "range-9",
		OwnerID:           "node-9",
		SharedDB:          unverifiedDB,
		RangeBounds:       &childBounds,
		RangeEpoch:        2,
		Loglet:            newMemRangeLoglet("range-9", 1),
		ApplyFunc:         smKVApplyFunc,
		ExtractRoutingKey: kvExtractRoutingKey,
	})
	if err != nil {
		t.Fatalf("open unverifiedHost: %v", err)
	}
	defer func() { _ = unverifiedHost.Close() }()
	var unverifiedBuf bytes.Buffer
	if _, err := unverifiedHost.ExportRangeToWriter(ctx, &unverifiedBuf); !errors.Is(err, replication.ErrInvalidWatermark) {
		t.Fatalf("unverified epoch-2 index-0 export err = %v, want ErrInvalidWatermark", err)
	}
}

type failingEOFReader struct {
	err error
}

func (f *failingEOFReader) Read([]byte) (int, error) {
	return 0, f.err
}
