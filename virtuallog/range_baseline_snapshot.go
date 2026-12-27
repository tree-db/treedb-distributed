package virtuallog

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"os"
	"sync"

	treedb "treedb.dev"
	"treedb.dev/replication"
)

type baselineHashTeeWriter struct {
	bw *bufio.Writer
	h  hash.Hash32
	n  int64
}

func (t *baselineHashTeeWriter) Write(p []byte) (int, error) {
	n, err := t.bw.Write(p)
	if n > 0 {
		_, _ = t.h.Write(p[:n])
		t.n += int64(n)
	}
	return n, err
}

type baselineHashTeeReader struct {
	br *bufio.Reader
	h  hash.Hash32
	n  int64
}

func (t *baselineHashTeeReader) ReadFull(buf []byte) error {
	if _, err := io.ReadFull(t.br, buf); err != nil {
		return err
	}
	_, _ = t.h.Write(buf)
	t.n += int64(len(buf))
	return nil
}

type baselineInstallLockKey struct {
	db          *treedb.DB
	partitionID string
}

var baselineInstallLocks sync.Map // baselineInstallLockKey -> chan struct{} (cap 1)

func acquireBaselineInstallLock(ctx context.Context, db *treedb.DB, partitionID string) (func(), error) {
	key := baselineInstallLockKey{db: db, partitionID: partitionID}
	ch := make(chan struct{}, 1)
	actual, _ := baselineInstallLocks.LoadOrStore(key, ch)
	sem := actual.(chan struct{})
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func rangePrefixUpperBound(prefix []byte) []byte {
	out := append([]byte(nil), prefix...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

func baselineIntentSubspaceBounds(b replication.RangeBounds) (start, end []byte) {
	pfx := []byte(replication.SystemIntentPrefix)
	start = make([]byte, 0, len(pfx)+len(b.StartKey)+1)
	start = append(start, pfx...)
	if len(b.StartKey) == 0 {
		start = append(start, 0x01)
	} else {
		start = append(start, b.StartKey...)
	}
	if len(b.EndKey) == 0 {
		end = rangePrefixUpperBound(pfx)
	} else {
		end = make([]byte, 0, len(pfx)+len(b.EndKey))
		end = append(end, pfx...)
		end = append(end, b.EndKey...)
	}
	return start, end
}

func baselineTxnSubspaceBounds(b replication.RangeBounds) (start, end []byte) {
	pfx := []byte(replication.SystemTxnPrefix)
	start = make([]byte, 0, len(pfx)+len(b.StartKey)+1)
	start = append(start, pfx...)
	if len(b.StartKey) == 0 {
		start = append(start, 0x01)
	} else {
		start = append(start, b.StartKey...)
	}
	if len(b.EndKey) == 0 {
		return start, rangePrefixUpperBound(pfx)
	}
	for i := 1; i < len(b.EndKey); i++ {
		if b.EndKey[i] <= '/' {
			end = make([]byte, 0, len(pfx)+i+1)
			end = append(end, pfx...)
			end = append(end, b.EndKey[:i]...)
			end = append(end, '/'+1)
			return start, end
		}
	}
	end = make([]byte, 0, len(pfx)+len(b.EndKey))
	end = append(end, pfx...)
	end = append(end, b.EndKey...)
	return start, end
}

func baselineSystemRangeMetaPrefix(partitionID string) []byte {
	k := make([]byte, 0, len(replication.SystemRangePrefix)+len(partitionID)+1)
	k = append(k, replication.SystemRangePrefix...)
	k = append(k, partitionID...)
	k = append(k, '/')
	return k
}

func writeBaselineHeader(w io.Writer, wm replication.Watermark, bounds replication.RangeBounds, useSysNS bool) error {
	var fixedHdr [rangeSnapFixedHeaderBytes]byte
	copy(fixedHdr[0:4], rangeSnapHeaderMagic)
	fixedHdr[4] = rangeSnapHeaderVersionV2
	if useSysNS {
		fixedHdr[5] |= rangeSnapHeaderFlagSysNS
	}
	binary.BigEndian.PutUint64(fixedHdr[6:14], wm.Epoch)
	binary.BigEndian.PutUint64(fixedHdr[14:22], wm.Term)
	binary.BigEndian.PutUint64(fixedHdr[22:30], wm.Index)
	binary.BigEndian.PutUint32(fixedHdr[30:34], uint32(len(wm.PartitionID)))
	binary.BigEndian.PutUint32(fixedHdr[34:38], uint32(len(bounds.StartKey)))
	binary.BigEndian.PutUint32(fixedHdr[38:42], uint32(len(bounds.EndKey)))

	hdrHash := crc32.New(rangeCastagnoliTable)
	_, _ = hdrHash.Write(fixedHdr[:])
	_, _ = hdrHash.Write([]byte(wm.PartitionID))
	_, _ = hdrHash.Write(bounds.StartKey)
	_, _ = hdrHash.Write(bounds.EndKey)
	var crcBuf [4]byte
	binary.BigEndian.PutUint32(crcBuf[:], hdrHash.Sum32())

	if _, err := w.Write(fixedHdr[:]); err != nil {
		return err
	}
	if _, err := w.Write([]byte(wm.PartitionID)); err != nil {
		return err
	}
	if len(bounds.StartKey) > 0 {
		if _, err := w.Write(bounds.StartKey); err != nil {
			return err
		}
	}
	if len(bounds.EndKey) > 0 {
		if _, err := w.Write(bounds.EndKey); err != nil {
			return err
		}
	}
	_, err := w.Write(crcBuf[:])
	return err
}

func writeBaselineRecord(w io.Writer, subspace uint8, k, v []byte) error {
	var recHdr [10]byte
	recHdr[0] = rangeSnapTagRecord
	recHdr[1] = subspace
	binary.BigEndian.PutUint32(recHdr[2:6], uint32(len(k)))
	binary.BigEndian.PutUint32(recHdr[6:10], uint32(len(v)))

	recHash := crc32.New(rangeCastagnoliTable)
	_, _ = recHash.Write(recHdr[:])
	_, _ = recHash.Write(k)
	_, _ = recHash.Write(v)
	var crcBuf [4]byte
	binary.BigEndian.PutUint32(crcBuf[:], recHash.Sum32())

	if _, err := w.Write(recHdr[:]); err != nil {
		return err
	}
	if len(k) > 0 {
		if _, err := w.Write(k); err != nil {
			return err
		}
	}
	if len(v) > 0 {
		if _, err := w.Write(v); err != nil {
			return err
		}
	}
	_, err := w.Write(crcBuf[:])
	return err
}

func writeBaselineTrailer(w io.Writer, recordCount uint64, streamCRC uint32) error {
	var trailer [13]byte
	trailer[0] = rangeSnapTagEOF
	binary.BigEndian.PutUint64(trailer[1:9], recordCount)
	binary.BigEndian.PutUint32(trailer[9:13], streamCRC)
	_, err := w.Write(trailer[:])
	return err
}

// exportIndex0SplitBaselineStream streams a verified split-child range
// baseline at applied index 0 (before the child's first post-split write)
// using an immutable COW db.AcquireSnapshot() without holding applyMu/dbMu.
func (h *PartitionHost) exportIndex0SplitBaselineStream(
	ctx context.Context,
	db *treedb.DB,
	applier *replication.StateApplier,
	w io.Writer,
	wm replication.Watermark,
	opts replication.RangeSnapshotCutOptions,
) (replication.RangeSnapshotStats, error) {
	if err := opts.Bounds.Validate(); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	mvccStart, mvccEnd, err := opts.Bounds.MVCCPhysicalBounds()
	if err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if !opts.UseSystemRangeNamespace {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline export requires system range namespace", ErrInvalidConfig)
	}

	// Capture COW snapshot and immediately re-verify watermark stayed at index 0
	// so any concurrent post-split write causes ExportRangeToWriter's retry loop
	// to switch cleanly to standard replication.ExportRangeSnapshotCutStream.
	snap := db.AcquireSnapshot()
	if snap == nil {
		return replication.RangeSnapshotStats{}, treedb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	if curWM, werr := applier.AppliedWatermark(h.partitionID); werr != nil {
		return replication.RangeSnapshotStats{}, werr
	} else if curWM != wm {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: partition %q watermark advanced (%+v -> %+v)", replication.ErrWatermarkMismatch, h.partitionID, wm, curWM)
	}

	bw := bufio.NewWriterSize(w, 64<<10)
	tee := &baselineHashTeeWriter{bw: bw, h: crc32.New(rangeCastagnoliTable)}
	if err := writeBaselineHeader(tee, wm, opts.Bounds, true); err != nil {
		return replication.RangeSnapshotStats{}, err
	}

	stats := replication.RangeSnapshotStats{
		Watermark: wm,
		Bounds:    opts.Bounds.Clone(),
	}
	var recordCount uint64

	streamRange := func(subspace uint8, start, end []byte, filter func(k []byte) bool) error {
		it, itErr := snap.Iterator(start, end)
		if itErr != nil {
			return itErr
		}
		defer func() { _ = it.Close() }()
		for ; it.Valid(); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			k := it.Key()
			if filter != nil && !filter(k) {
				continue
			}
			v := it.Value()
			if err := writeBaselineRecord(tee, subspace, k, v); err != nil {
				return err
			}
			recordCount++
			switch subspace {
			case rangeSnapSubspaceRaw:
				stats.RawKeys++
			case rangeSnapSubspaceIntent:
				stats.IntentKeys++
			case rangeSnapSubspaceTxn:
				stats.TxnKeys++
			case rangeSnapSubspaceMVCC:
				stats.MVCCKeys++
			case rangeSnapSubspaceMeta:
				stats.MetaKeys++
			}
		}
		return it.Error()
	}

	rawStart, rawEnd := opts.Bounds.RawSubspaceBounds()
	if err := streamRange(rangeSnapSubspaceRaw, rawStart, rawEnd, func(k []byte) bool {
		return len(k) > 0 && k[0] != 0x00
	}); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	intentStart, intentEnd := baselineIntentSubspaceBounds(opts.Bounds)
	if err := streamRange(rangeSnapSubspaceIntent, intentStart, intentEnd, opts.Bounds.AllowsBatchKey); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	txnStart, txnEnd := baselineTxnSubspaceBounds(opts.Bounds)
	if err := streamRange(rangeSnapSubspaceTxn, txnStart, txnEnd, opts.Bounds.AllowsBatchKey); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if err := streamRange(rangeSnapSubspaceMVCC, mvccStart, mvccEnd, nil); err != nil {
		return replication.RangeSnapshotStats{}, err
	}

	metaStart := baselineSystemRangeMetaPrefix(wm.PartitionID)
	metaEnd := rangePrefixUpperBound(metaStart)
	if err := streamRange(rangeSnapSubspaceMeta, metaStart, metaEnd, nil); err != nil {
		return replication.RangeSnapshotStats{}, err
	}

	streamCRC := tee.h.Sum32()
	if err := writeBaselineTrailer(bw, recordCount, streamCRC); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if err := bw.Flush(); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	stats.TotalBytes = uint64(tee.n + 13)
	stats.StreamCRC32C = streamCRC
	return stats, nil
}

// InstallRangeSnapshotStream installs either a standard v1 range snapshot cut
// stream (delegating to replication.InstallRangeSnapshotCutStream) or a v2
// verified index-0 split-child baseline stream produced by ExportRangeToWriter.
func InstallRangeSnapshotStream(
	ctx context.Context,
	db *treedb.DB,
	r io.Reader,
	opts replication.RangeSnapshotCutOptions,
) (replication.RangeSnapshotStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if db == nil {
		return replication.RangeSnapshotStats{}, errors.New("virtuallog: db is nil")
	}
	if r == nil {
		return replication.RangeSnapshotStats{}, errors.New("virtuallog: reader is nil")
	}
	br := bufio.NewReaderSize(r, 64<<10)
	peek, err := br.Peek(5)
	if err != nil {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: truncated range snapshot header: %v", replication.ErrCorruptEnvelope, err)
	}
	if string(peek[0:4]) != rangeSnapHeaderMagic {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: invalid range snapshot magic", replication.ErrCorruptEnvelope)
	}
	switch peek[4] {
	case rangeSnapHeaderVersionV1:
		return replication.InstallRangeSnapshotCutStream(ctx, db, br, opts)
	case rangeSnapHeaderVersionV2:
		return installIndex0SplitBaselineStream(ctx, db, br, opts)
	default:
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: unsupported range snapshot version %d", replication.ErrCorruptEnvelope, peek[4])
	}
}

type baselineStagedKV struct {
	key []byte
	val []byte
}

// baselineStagedRecords buffers verified v2 baseline records in RAM up to
// maxRangeStageInMemBytes (4 MiB) and spills to a temporary file above that so
// multi-GiB baselines never exhaust heap while still guaranteeing zero partial
// DB mutations on corrupt/truncated streams.
type baselineStagedRecords struct {
	memBytes int
	mem      []baselineStagedKV
	file     *os.File
	fileBW   *bufio.Writer
	path     string
}

func (s *baselineStagedRecords) append(k, v []byte) error {
	entrySize := 8 + len(k) + len(v)
	if s.file == nil && s.memBytes+entrySize <= maxRangeStageInMemBytes {
		s.mem = append(s.mem, baselineStagedKV{key: k, val: v})
		s.memBytes += entrySize
		return nil
	}
	if s.file == nil {
		f, err := os.CreateTemp("", "treedb-baseline-stage-*")
		if err != nil {
			return fmt.Errorf("virtuallog: create baseline stage temp file: %w", err)
		}
		s.file = f
		s.path = f.Name()
		s.fileBW = bufio.NewWriterSize(f, 64<<10)
		for _, kv := range s.mem {
			if err := s.writeRecord(kv.key, kv.val); err != nil {
				return err
			}
		}
		s.mem = nil
		s.memBytes = 0
	}
	return s.writeRecord(k, v)
}

func (s *baselineStagedRecords) writeRecord(k, v []byte) error {
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(len(k)))
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(v)))
	if _, err := s.fileBW.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := s.fileBW.Write(k); err != nil {
		return err
	}
	if len(v) > 0 {
		if _, err := s.fileBW.Write(v); err != nil {
			return err
		}
	}
	return nil
}

func (s *baselineStagedRecords) forEach(fn func(k, v []byte) error) error {
	if s.file == nil {
		for _, kv := range s.mem {
			if err := fn(kv.key, kv.val); err != nil {
				return err
			}
		}
		return nil
	}
	if err := s.fileBW.Flush(); err != nil {
		return err
	}
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	br := bufio.NewReaderSize(s.file, 64<<10)
	var hdr [8]byte
	for {
		_, err := io.ReadFull(br, hdr[:])
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		kLen := binary.BigEndian.Uint32(hdr[0:4])
		vLen := binary.BigEndian.Uint32(hdr[4:8])
		k := make([]byte, kLen)
		if _, err := io.ReadFull(br, k); err != nil {
			return err
		}
		var v []byte
		if vLen > 0 {
			v = make([]byte, vLen)
			if _, err := io.ReadFull(br, v); err != nil {
				return err
			}
		}
		if err := fn(k, v); err != nil {
			return err
		}
	}
}

func (s *baselineStagedRecords) close() {
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
	s.fileBW = nil
	if s.path != "" {
		_ = os.Remove(s.path)
		s.path = ""
	}
	s.mem = nil
}

func installIndex0SplitBaselineStream(
	ctx context.Context,
	db *treedb.DB,
	br *bufio.Reader,
	opts replication.RangeSnapshotCutOptions,
) (replication.RangeSnapshotStats, error) {
	if err := opts.Bounds.Validate(); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	mvccStart, mvccEnd, err := opts.Bounds.MVCCPhysicalBounds()
	if err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if !opts.UseSystemRangeNamespace {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline install requires system range namespace", ErrInvalidConfig)
	}

	tee := &baselineHashTeeReader{br: br, h: crc32.New(rangeCastagnoliTable)}

	var fixedHdr [rangeSnapFixedHeaderBytes]byte
	if err := tee.ReadFull(fixedHdr[:]); err != nil {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: truncated split-baseline header: %v", replication.ErrCorruptEnvelope, err)
	}
	if string(fixedHdr[0:4]) != rangeSnapHeaderMagic || fixedHdr[4] != rangeSnapHeaderVersionV2 {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: invalid split-baseline header", replication.ErrCorruptEnvelope)
	}
	if (fixedHdr[5] & rangeSnapHeaderFlagSysNS) == 0 {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline stream must use system range namespace", replication.ErrCorruptEnvelope)
	}

	epoch := binary.BigEndian.Uint64(fixedHdr[6:14])
	term := binary.BigEndian.Uint64(fixedHdr[14:22])
	index := binary.BigEndian.Uint64(fixedHdr[22:30])
	partLen := binary.BigEndian.Uint32(fixedHdr[30:34])
	startLen := binary.BigEndian.Uint32(fixedHdr[34:38])
	endLen := binary.BigEndian.Uint32(fixedHdr[38:42])
	if index != 0 {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline snapshot index must be 0 (got %d)", replication.ErrCorruptEnvelope, index)
	}
	if partLen == 0 || partLen > replication.MaxPartitionIDBytes || startLen > maxRangeSnapKeyBytes || endLen > maxRangeSnapKeyBytes {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: invalid split-baseline header lengths", replication.ErrCorruptEnvelope)
	}

	varBuf := make([]byte, int(partLen)+int(startLen)+int(endLen)+4)
	if err := tee.ReadFull(varBuf); err != nil {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: truncated split-baseline header payload: %v", replication.ErrCorruptEnvelope, err)
	}
	hdrHash := crc32.New(rangeCastagnoliTable)
	_, _ = hdrHash.Write(fixedHdr[:])
	_, _ = hdrHash.Write(varBuf[:len(varBuf)-4])
	if hdrHash.Sum32() != binary.BigEndian.Uint32(varBuf[len(varBuf)-4:]) {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline header crc32c mismatch", replication.ErrCorruptEnvelope)
	}

	off := 0
	partID := string(varBuf[off : off+int(partLen)])
	off += int(partLen)
	streamStart := varBuf[off : off+int(startLen)]
	off += int(startLen)
	streamEnd := varBuf[off : off+int(endLen)]
	if !bytes.Equal(streamStart, opts.Bounds.StartKey) || !bytes.Equal(streamEnd, opts.Bounds.EndKey) {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline bounds [%x,%x) != requested [%x,%x)",
			replication.ErrOutOfRangeBounds, streamStart, streamEnd, opts.Bounds.StartKey, opts.Bounds.EndKey)
	}

	wm := replication.Watermark{
		PartitionID: partID,
		Epoch:       epoch,
		Term:        term,
		Index:       0,
	}
	stats := replication.RangeSnapshotStats{
		Watermark: wm,
		Bounds:    opts.Bounds.Clone(),
	}

	metaPrefix := baselineSystemRangeMetaPrefix(partID)
	metaKey := sysRangeMetaKey(partID)
	wmKey := sysRangeWMKey(partID)
	staged := &baselineStagedRecords{}
	defer staged.close()
	var (
		recordCount      uint64
		hasMeta          bool
		hasBaselineProof bool
		hasWM            bool
		parsedMeta       LocalRangeMeta
	)

	for {
		if err := ctx.Err(); err != nil {
			return replication.RangeSnapshotStats{}, err
		}
		var tag [1]byte
		if _, err := io.ReadFull(br, tag[:]); err != nil {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: truncated split-baseline tag: %v", replication.ErrCorruptEnvelope, err)
		}
		if tag[0] == rangeSnapTagEOF {
			var trailerRest [12]byte
			if _, err := io.ReadFull(br, trailerRest[:]); err != nil {
				return replication.RangeSnapshotStats{}, fmt.Errorf("%w: truncated split-baseline trailer: %v", replication.ErrCorruptEnvelope, err)
			}
			wantCount := binary.BigEndian.Uint64(trailerRest[0:8])
			wantCRC := binary.BigEndian.Uint32(trailerRest[8:12])
			if wantCount != recordCount {
				return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline record count %d != trailer %d", replication.ErrCorruptEnvelope, recordCount, wantCount)
			}
			gotCRC := tee.h.Sum32()
			if wantCRC != gotCRC {
				return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline stream crc32c mismatch", replication.ErrCorruptEnvelope)
			}
			// Drain to transport EOF before touching SharedDB so outer framing
			// readers (e.g. P2PRangeStreamClient) finish RangeFrameEOF /
			// RangeEpoch validation and surface any trailing error or stray bytes.
			var extra [1]byte
			for {
				n, eofErr := br.Read(extra[:])
				if n > 0 {
					return replication.RangeSnapshotStats{}, fmt.Errorf("%w: unexpected trailing bytes after split-baseline EOF trailer", replication.ErrCorruptEnvelope)
				}
				if errors.Is(eofErr, io.EOF) {
					break
				}
				if eofErr != nil {
					return replication.RangeSnapshotStats{}, eofErr
				}
			}
			stats.StreamCRC32C = gotCRC
			stats.TotalBytes = uint64(tee.n + 13)
			break
		}
		if tag[0] != rangeSnapTagRecord {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: unknown split-baseline tag %d", replication.ErrCorruptEnvelope, tag[0])
		}
		_, _ = tee.h.Write(tag[:])
		tee.n++
		var recRest [9]byte
		if err := tee.ReadFull(recRest[:]); err != nil {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: truncated split-baseline record header: %v", replication.ErrCorruptEnvelope, err)
		}
		subspace := recRest[0]
		kLen := binary.BigEndian.Uint32(recRest[1:5])
		vLen := binary.BigEndian.Uint32(recRest[5:9])
		if kLen == 0 || kLen > maxRangeSnapKeyBytes || vLen > maxRangeSnapValBytes {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: invalid split-baseline record lengths (k=%d v=%d)", replication.ErrCorruptEnvelope, kLen, vLen)
		}
		k := make([]byte, kLen)
		if err := tee.ReadFull(k); err != nil {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: truncated split-baseline key: %v", replication.ErrCorruptEnvelope, err)
		}
		v := make([]byte, vLen)
		if vLen > 0 {
			if err := tee.ReadFull(v); err != nil {
				return replication.RangeSnapshotStats{}, fmt.Errorf("%w: truncated split-baseline value: %v", replication.ErrCorruptEnvelope, err)
			}
		}
		var crcBuf [4]byte
		if err := tee.ReadFull(crcBuf[:]); err != nil {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: truncated split-baseline record crc: %v", replication.ErrCorruptEnvelope, err)
		}
		recHash := crc32.New(rangeCastagnoliTable)
		_, _ = recHash.Write(tag[:])
		_, _ = recHash.Write(recRest[:])
		_, _ = recHash.Write(k)
		_, _ = recHash.Write(v)
		if recHash.Sum32() != binary.BigEndian.Uint32(crcBuf[:]) {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline record crc32c mismatch", replication.ErrCorruptEnvelope)
		}

		switch subspace {
		case rangeSnapSubspaceRaw:
			if k[0] == 0x00 || !opts.Bounds.ContainsKey(k) {
				return replication.RangeSnapshotStats{}, fmt.Errorf("%w: raw key outside range bounds", replication.ErrOutOfRangeBounds)
			}
			stats.RawKeys++
		case rangeSnapSubspaceIntent:
			if !bytes.HasPrefix(k, []byte(replication.SystemIntentPrefix)) || !opts.Bounds.AllowsBatchKey(k) {
				return replication.RangeSnapshotStats{}, fmt.Errorf("%w: intent key outside range bounds", replication.ErrOutOfRangeBounds)
			}
			stats.IntentKeys++
		case rangeSnapSubspaceTxn:
			if !bytes.HasPrefix(k, []byte(replication.SystemTxnPrefix)) || !opts.Bounds.AllowsBatchKey(k) {
				return replication.RangeSnapshotStats{}, fmt.Errorf("%w: txn key outside range bounds", replication.ErrOutOfRangeBounds)
			}
			stats.TxnKeys++
		case rangeSnapSubspaceMVCC:
			if bytes.Compare(k, mvccStart) < 0 || (len(mvccEnd) > 0 && bytes.Compare(k, mvccEnd) >= 0) {
				return replication.RangeSnapshotStats{}, fmt.Errorf("%w: mvcc key outside range bounds", replication.ErrOutOfRangeBounds)
			}
			stats.MVCCKeys++
		case rangeSnapSubspaceMeta:
			if !bytes.HasPrefix(k, metaPrefix) {
				return replication.RangeSnapshotStats{}, fmt.Errorf("%w: meta key outside range prefix", replication.ErrOutOfRangeBounds)
			}
			if bytes.Equal(k, wmKey) {
				decodedWM, werr := decodeRawWM(v)
				if werr != nil {
					return replication.RangeSnapshotStats{}, fmt.Errorf("%w: corrupt split-baseline watermark record: %v", replication.ErrCorruptEnvelope, werr)
				}
				if decodedWM.epoch != wm.Epoch || decodedWM.term != wm.Term || decodedWM.index != wm.Index {
					return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline watermark record (%d,%d,%d) != header (%d,%d,%d)",
						replication.ErrCorruptEnvelope, decodedWM.epoch, decodedWM.term, decodedWM.index, wm.Epoch, wm.Term, wm.Index)
				}
				hasWM = true
			}
			if bytes.Equal(k, metaKey) {
				if uerr := json.Unmarshal(v, &parsedMeta); uerr != nil {
					return replication.RangeSnapshotStats{}, fmt.Errorf("%w: corrupt split-baseline LocalRangeMeta: %v", replication.ErrCorruptEnvelope, uerr)
				}
				hasBaselineProof = parsedMeta.SplitOrigin != nil || parsedMeta.BaselineInstalled
				parsedMeta.BaselineInstalled = true
				updatedMeta, merr := json.Marshal(parsedMeta)
				if merr != nil {
					return replication.RangeSnapshotStats{}, merr
				}
				v = updatedMeta
				hasMeta = true
			}
			stats.MetaKeys++
		default:
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: unknown split-baseline subspace %d", replication.ErrCorruptEnvelope, subspace)
		}

		if err := staged.append(k, v); err != nil {
			return replication.RangeSnapshotStats{}, err
		}
		recordCount++
	}

	if !hasWM {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline stream missing persisted watermark record", replication.ErrCorruptEnvelope)
	}
	if !hasMeta || !hasBaselineProof || parsedMeta.Retired || parsedMeta.RangeEpoch <= 1 ||
		!bytes.Equal(parsedMeta.Bounds.StartKey, opts.Bounds.StartKey) ||
		!bytes.Equal(parsedMeta.Bounds.EndKey, opts.Bounds.EndKey) {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline stream missing verified LocalRangeMeta (epoch>1)", replication.ErrCorruptEnvelope)
	}

	unlock, err := acquireBaselineInstallLock(ctx, db, partID)
	if err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	defer unlock()

	if persistedWM, hasPersistedWM, rerr := readRawWM(db, partID); rerr != nil {
		return replication.RangeSnapshotStats{}, fmt.Errorf("virtuallog: read destination range watermark: %w", rerr)
	} else if hasPersistedWM && (persistedWM.index > 0 || (wm.Epoch > 0 && persistedWM.epoch > wm.Epoch)) {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline index 0 cannot overwrite persisted watermark (epoch=%d, index=%d)", ErrStaleEpoch, persistedWM.epoch, persistedWM.index)
	}
	if opts.Applier != nil {
		curWM, werr := opts.Applier.AppliedWatermark(partID)
		if werr != nil {
			return replication.RangeSnapshotStats{}, fmt.Errorf("virtuallog: read destination applier watermark: %w", werr)
		}
		if curWM.Index > 0 || (wm.Epoch > 0 && curWM.Epoch > wm.Epoch) {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: split-baseline index 0 cannot overwrite applied watermark %+v", ErrStaleEpoch, curWM)
		}
	}

	batch := db.NewBatch()
	if batch == nil {
		return replication.RangeSnapshotStats{}, treedb.ErrClosed
	}
	defer func() { _ = batch.Close() }()

	deleteRange := func(start, end []byte, filter func(k []byte) bool) error {
		it, itErr := db.Iterator(start, end)
		if itErr != nil {
			return itErr
		}
		defer func() { _ = it.Close() }()
		for ; it.Valid(); it.Next() {
			k := it.Key()
			if filter != nil && !filter(k) {
				continue
			}
			if err := batch.Delete(append([]byte(nil), k...)); err != nil {
				return err
			}
		}
		return it.Error()
	}

	rawStart, rawEnd := opts.Bounds.RawSubspaceBounds()
	if err := deleteRange(rawStart, rawEnd, func(k []byte) bool { return len(k) > 0 && k[0] != 0x00 }); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	intentStart, intentEnd := baselineIntentSubspaceBounds(opts.Bounds)
	if err := deleteRange(intentStart, intentEnd, opts.Bounds.AllowsBatchKey); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	txnStart, txnEnd := baselineTxnSubspaceBounds(opts.Bounds)
	if err := deleteRange(txnStart, txnEnd, opts.Bounds.AllowsBatchKey); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if err := deleteRange(mvccStart, mvccEnd, nil); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if err := deleteRange(metaPrefix, rangePrefixUpperBound(metaPrefix), nil); err != nil {
		return replication.RangeSnapshotStats{}, err
	}

	if err := staged.forEach(func(k, v []byte) error {
		return batch.Set(k, v)
	}); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if err := batch.WriteSync(); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	return stats, nil
}
