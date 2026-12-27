package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"sort"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/protocol/nativewire"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

// NativeWire v1 binary protocol constants matching treedb.dev/internal/nativewire.
const (
	nwFrameMagic          = "TDB1"
	nwProtocolMajorV1     = uint16(1)
	nwProtocolMinorV1     = uint16(1)
	nwFrameHeaderLenV1    = 40
	nwFrameFlagCompressed = uint32(1 << 0)

	nwFrameHello    uint16 = 1
	nwFrameHelloOK  uint16 = 2
	nwFrameRequest  uint16 = 3
	nwFrameResponse uint16 = 4
	nwFrameError    uint16 = 6
	nwFrameCancel   uint16 = 7
	nwFramePing     uint16 = 8
	nwFramePong     uint16 = 9
	nwFrameGoaway   uint16 = 10

	nwSecCommandHeader          uint64 = 1
	nwSecError                  uint64 = 2
	nwSecConsistencyPolicy      uint64 = 7
	nwSecIdempotencyKey         uint64 = 8
	nwSecCompression            uint64 = 10
	nwSecResponseMeta           uint64 = 11
	nwSecCursorMeta             uint64 = 12
	nwSecCollectionRef          uint64 = 100
	nwSecDocumentFormat         uint64 = 101
	nwSecDocumentIDs            uint64 = 102
	nwSecDocuments              uint64 = 103
	nwSecTemplateRecords        uint64 = 104
	nwSecExpectedCatalogVersion uint64 = 105
	nwSecReplacementMode        uint64 = 106
	nwSecCollectionMeta         uint64 = 107
	nwSecCollectionHandle       uint64 = 110
	nwSecCursorRef              uint64 = 114
	nwSecCursorLimits           uint64 = 115
	nwSecPresenceBitmap         uint64 = 116
	nwSecTruncated              uint64 = 117
	nwSecUpdateFieldNames       uint64 = 121
	nwSecUpdateFieldValues      uint64 = 122
	nwSecTier1Payload           uint64 = 155

	nwCmdCreateCollection   uint64 = 10
	nwCmdListCollections    uint64 = 11
	nwCmdListIndexes        uint64 = 13
	nwCmdOpenCollection     uint64 = 15
	nwCmdCloseCollection    uint64 = 16
	nwCmdInsertBatch        uint64 = 30
	nwCmdReplaceBatch       uint64 = 31
	nwCmdDeleteBatch        uint64 = 32
	nwCmdUpdateBSONSet      uint64 = 36
	nwCmdGetMany            uint64 = 50
	nwCmdIndexLookup        uint64 = 51
	nwCmdIndexRange         uint64 = 52
	nwCmdOpenScan           uint64 = 53
	nwCmdCursorNext         uint64 = 54
	nwCmdCursorClose        uint64 = 55
	nwCmdStats              uint64 = 57
	nwCmdVectorStatus       uint64 = 58
	nwCmdVectorSearchStrict uint64 = 59
	nwCmdVectorSearchFast   uint64 = 60
	nwCmdVectorPinSnapshot  uint64 = 61
	nwCmdVectorSearchPin    uint64 = 62
	nwCmdVectorClosePin     uint64 = 63
	nwCmdDenseVectorSearch  uint64 = 64
	nwCmdVectorInsert       uint64 = 66
	nwCmdVectorReplace      uint64 = 71
	nwCmdVectorDelete       uint64 = 72

	nwErrMalformedFrame         uint64 = 1
	nwErrUnsupportedVersion     uint64 = 2
	nwErrUnsupportedFeature     uint64 = 3
	nwErrInvalidCommand         uint64 = 6
	nwErrCollectionNotFound     uint64 = 7
	nwErrDuplicateDocumentID    uint64 = 9
	nwErrDocumentExists         uint64 = 10
	nwErrTimeout                uint64 = 14
	nwErrCanceled               uint64 = 15
	nwErrResourceExhausted      uint64 = 16
	nwErrInternal               uint64 = 17
	nwErrDurabilityUnavailable  uint64 = 18
	nwErrConsistencyUnavailable uint64 = 19
	nwErrCursorNotFound         uint64 = 20
	nwErrCatalogChanged         uint64 = 21

	nwCollectionRefTagName   byte = 1
	nwCollectionRefTagHandle byte = 2

	nwDocFormatDefault uint64 = 0
	nwDocFormatJSON    uint64 = 1
	nwDocFormatBSON    uint64 = 2

	nwDeterministicMagic   = "TDC1"
	nwDeterministicVersion = uint64(1)

	nwClusterResultFlagCommittedRecoverable byte = 1 << 0
	nwClusterResultFlagCommittedApplied     byte = 1 << 1
	nwClusterResultFlagHasCatalogVersion    byte = 1 << 2

	nwMaxFrameBytes      = 64 << 20
	nwMaxSectionBytes    = 16 << 20
	nwMaxSections        = 64
	nwMaxByteVectorItems = 1 << 20
	nwDefaultMaxScanDocs = 10000

	nativeMetaKeyPrefix    = "native_meta/"
	nativeIdemKeyPrefix    = "native_idem/"
	nativeCatalogVerKeyStr = "native_sys/catalog_version"
)

type nwSection struct {
	ID    uint64
	Flags uint64
	Bytes []byte
}

type nwDeterministicEntry struct {
	Version        uint64
	CommandID      uint64
	CommandVersion uint64
	CommandFlags   uint64
	Sections       []nwSection
}

func nwReadUvarint(src []byte) (uint64, int, error) {
	v, n := binary.Uvarint(src)
	if n <= 0 {
		return 0, 0, errors.New("gateway: invalid nativewire uvarint")
	}
	expected := 1
	if v > 0 {
		expected = (bits.Len64(v) + 6) / 7
	}
	if n != expected {
		return 0, 0, errors.New("gateway: non-minimal nativewire uvarint")
	}
	return v, n, nil
}

func nwReadString(src []byte, off *int) (string, error) {
	if off == nil || *off > len(src) {
		return "", errors.New("gateway: invalid string offset")
	}
	n, read, err := nwReadUvarint(src[*off:])
	if err != nil {
		return "", err
	}
	*off += read
	if n > uint64(len(src)-*off) {
		return "", errors.New("gateway: string length exceeds payload")
	}
	out := string(src[*off : *off+int(n)])
	*off += int(n)
	return out, nil
}

func nwAppendString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func nwAppendSection(dst []byte, id, flags uint64, payload []byte) []byte {
	dst = binary.AppendUvarint(dst, id)
	dst = binary.AppendUvarint(dst, flags)
	dst = binary.AppendUvarint(dst, uint64(len(payload)))
	return append(dst, payload...)
}

func nwDecodeSections(src []byte) ([]nwSection, error) {
	var out []nwSection
	for off := 0; off < len(src); {
		if len(out) >= nwMaxSections {
			return nil, errors.New("gateway: nativewire section count exceeds limit")
		}
		id, n, err := nwReadUvarint(src[off:])
		if err != nil {
			return nil, err
		}
		off += n
		flags, n, err := nwReadUvarint(src[off:])
		if err != nil {
			return nil, err
		}
		off += n
		secLen, n, err := nwReadUvarint(src[off:])
		if err != nil {
			return nil, err
		}
		off += n
		if secLen > uint64(len(src)-off) {
			return nil, fmt.Errorf("gateway: nativewire section %d length %d exceeds remaining %d", id, secLen, len(src)-off)
		}
		next := off + int(secLen)
		out = append(out, nwSection{ID: id, Flags: flags, Bytes: src[off:next]})
		off = next
	}
	return out, nil
}

func nwSingletonSection(sections []nwSection, id uint64) ([]byte, bool, error) {
	var out []byte
	found := false
	for _, s := range sections {
		if s.ID != id {
			continue
		}
		if found {
			return nil, false, fmt.Errorf("gateway: duplicate nativewire section %d", id)
		}
		out = s.Bytes
		found = true
	}
	return out, found, nil
}

func nwDecodeCommandHeader(src []byte) (id, version, flags uint64, err error) {
	id, off, err := nwReadUvarint(src)
	if err != nil {
		return 0, 0, 0, err
	}
	version, n, err := nwReadUvarint(src[off:])
	if err != nil {
		return 0, 0, 0, err
	}
	off += n
	flags, n, err = nwReadUvarint(src[off:])
	if err != nil {
		return 0, 0, 0, err
	}
	off += n
	if off != len(src) {
		return 0, 0, 0, errors.New("gateway: trailing bytes in command header")
	}
	return id, version, flags, nil
}

func nwAppendByteVector(dst []byte, items ...[]byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(items)))
	for _, item := range items {
		dst = binary.AppendUvarint(dst, uint64(len(item)))
	}
	for _, item := range items {
		dst = append(dst, item...)
	}
	return dst
}

func nwDecodeByteVector(src []byte) ([][]byte, error) {
	count64, off, err := nwReadUvarint(src)
	if err != nil {
		return nil, err
	}
	if count64 > nwMaxByteVectorItems {
		return nil, fmt.Errorf("gateway: byte vector count %d exceeds limit", count64)
	}
	count := int(count64)
	lengths := make([]int, count)
	var total uint64
	for i := 0; i < count; i++ {
		l, n, err := nwReadUvarint(src[off:])
		if err != nil {
			return nil, err
		}
		off += n
		if l > uint64(len(src)-off) || total+l < total || total+l > uint64(len(src)-off) {
			return nil, errors.New("gateway: byte vector payload length exceeds bounds")
		}
		lengths[i] = int(l)
		total += l
	}
	if total != uint64(len(src)-off) {
		return nil, errors.New("gateway: byte vector payload size mismatch")
	}
	items := make([][]byte, count)
	for i, l := range lengths {
		items[i] = src[off : off+l]
		off += l
	}
	return items, nil
}

func nwAppendStringMap(dst []byte, values map[string]string) []byte {
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	dst = binary.AppendUvarint(dst, uint64(len(keys)))
	for _, k := range keys {
		dst = nwAppendString(dst, k)
		dst = nwAppendString(dst, values[k])
	}
	return dst
}

func nwDecodeDeterministicEntry(entry []byte) (nwDeterministicEntry, error) {
	if len(entry) < len(nwDeterministicMagic) || string(entry[:4]) != nwDeterministicMagic {
		return nwDeterministicEntry{}, errors.New("gateway: invalid deterministic entry magic")
	}
	off := 4
	ver, n, err := nwReadUvarint(entry[off:])
	if err != nil {
		return nwDeterministicEntry{}, err
	}
	off += n
	if ver != nwDeterministicVersion {
		return nwDeterministicEntry{}, fmt.Errorf("gateway: unsupported deterministic entry version %d", ver)
	}
	cmdID, n, err := nwReadUvarint(entry[off:])
	if err != nil {
		return nwDeterministicEntry{}, err
	}
	off += n
	cmdVer, n, err := nwReadUvarint(entry[off:])
	if err != nil {
		return nwDeterministicEntry{}, err
	}
	off += n
	cmdFlags, n, err := nwReadUvarint(entry[off:])
	if err != nil {
		return nwDeterministicEntry{}, err
	}
	off += n
	secCount, n, err := nwReadUvarint(entry[off:])
	if err != nil {
		return nwDeterministicEntry{}, err
	}
	off += n
	if secCount > nwMaxSections {
		return nwDeterministicEntry{}, fmt.Errorf("gateway: deterministic entry section count %d exceeds limit", secCount)
	}
	sections := make([]nwSection, 0, int(secCount))
	for i := uint64(0); i < secCount; i++ {
		secID, n, err := nwReadUvarint(entry[off:])
		if err != nil {
			return nwDeterministicEntry{}, err
		}
		off += n
		secLen, n, err := nwReadUvarint(entry[off:])
		if err != nil {
			return nwDeterministicEntry{}, err
		}
		off += n
		if secLen > uint64(len(entry)-off) {
			return nwDeterministicEntry{}, fmt.Errorf("gateway: deterministic section %d truncated", secID)
		}
		sections = append(sections, nwSection{
			ID:    secID,
			Bytes: entry[off : off+int(secLen)],
		})
		off += int(secLen)
	}
	if off != len(entry) {
		return nwDeterministicEntry{}, errors.New("gateway: trailing bytes in deterministic entry")
	}
	return nwDeterministicEntry{
		Version:        ver,
		CommandID:      cmdID,
		CommandVersion: cmdVer,
		CommandFlags:   cmdFlags,
		Sections:       sections,
	}, nil
}

func nwEncodeClusterSubmitResultBytes(
	actualAck nativewire.AckPolicy,
	committedRecoverable, committedApplied bool,
	hasCatalogVersion bool,
	catalogVersion uint64,
	sections []nwSection,
) []byte {
	var flags byte
	if committedRecoverable {
		flags |= nwClusterResultFlagCommittedRecoverable
	}
	if committedApplied {
		flags |= nwClusterResultFlagCommittedApplied
	}
	if hasCatalogVersion {
		flags |= nwClusterResultFlagHasCatalogVersion
	}
	raw := make([]byte, 0, 64)
	raw = append(raw, 'T', 'C', 'R', '1', flags, byte(actualAck))
	raw = binary.AppendUvarint(raw, catalogVersion)
	raw = binary.AppendUvarint(raw, uint64(len(sections)))
	for _, sec := range sections {
		raw = nwAppendSection(raw, sec.ID, sec.Flags, sec.Bytes)
	}
	return raw
}

func nwBuildClusterSubmitResult(
	actualAck nativewire.AckPolicy,
	committedRecoverable, committedApplied bool,
	hasCatalogVersion bool,
	catalogVersion uint64,
	sections []nwSection,
) (nativewire.ClusterSubmitResult, error) {
	raw := nwEncodeClusterSubmitResultBytes(actualAck, committedRecoverable, committedApplied, hasCatalogVersion, catalogVersion, sections)
	return nativewire.DecodeClusterSubmitResultV1(raw)
}

func nwDecodeStringMap(src []byte) (map[string]string, error) {
	count, off, err := nwReadUvarint(src)
	if err != nil {
		return nil, err
	}
	if count > 4096 {
		return nil, fmt.Errorf("gateway: string map count %d exceeds limit", count)
	}
	out := make(map[string]string, int(count))
	for i := uint64(0); i < count; i++ {
		k, err := nwReadString(src, &off)
		if err != nil {
			return nil, err
		}
		v, err := nwReadString(src, &off)
		if err != nil {
			return nil, err
		}
		out[k] = v
	}
	if off != len(src) {
		return nil, errors.New("gateway: trailing bytes in string map")
	}
	return out, nil
}

func nwAckMetaSection(policy nativewire.AckPolicy, catalogVersion uint64, counts map[string]int) nwSection {
	fields := make(map[string]string, 2+len(counts))
	fields["actual_ack_policy"] = strconv.FormatUint(uint64(policy), 10)
	fields["catalog_version"] = strconv.FormatUint(catalogVersion, 10)
	for k, v := range counts {
		fields[k] = strconv.Itoa(v)
	}
	return nwSection{
		ID:    nwSecResponseMeta,
		Bytes: nwAppendStringMap(nil, fields),
	}
}

// CatalogVersion returns the handler's cached monotonic catalog version.
func (h *NativeTxnHandler) CatalogVersion() uint64 {
	return h.catalogVersion.Load()
}

// ReadCatalogVersion reads the durable shared catalog version from MVCC
// (`native_sys/catalog_version`) and updates the local cache.
func (h *NativeTxnHandler) ReadCatalogVersion(ctx context.Context) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tx := h.coord.BeginReadOnly(txn.IsolationSerializable)
	defer func() { _ = tx.Abort(ctx) }()
	ver, err := readNativeCatalogVersionInTx(ctx, tx)
	if err != nil {
		return 0, mapMongoTxnErr(err)
	}
	h.advanceCatalogVersionCache(ver)
	return ver, nil
}

func (h *NativeTxnHandler) advanceCatalogVersionCache(ver uint64) {
	for {
		cur := h.catalogVersion.Load()
		if ver <= cur {
			return
		}
		if h.catalogVersion.CompareAndSwap(cur, ver) {
			return
		}
	}
}

func readNativeCatalogVersionInTx(ctx context.Context, tx *txn.CoordinatorTx) (uint64, error) {
	raw, found, err := tx.Get(ctx, []byte(nativeCatalogVerKeyStr))
	if err != nil {
		return 0, err
	}
	if !found || len(raw) < 8 {
		return 0, nil
	}
	return binary.BigEndian.Uint64(raw[:8]), nil
}

func encodeNativeCatalogVersionBE(ver uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], ver)
	return buf[:]
}

func writeNativeCatalogVersionInTx(tx *txn.CoordinatorTx, ver uint64) error {
	return tx.Put([]byte(nativeCatalogVerKeyStr), encodeNativeCatalogVersionBE(ver))
}

func (h *NativeTxnHandler) bumpDurableCatalogVersion(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for attempt := 0; attempt < 8; attempt++ {
		tx := h.coord.Begin(txn.IsolationSerializable)
		cur, err := readNativeCatalogVersionInTx(ctx, tx)
		if err != nil {
			_ = tx.Abort(ctx)
			if txn.IsRetryableConflict(err) {
				continue
			}
			return err
		}
		next := cur + 1
		if err := writeNativeCatalogVersionInTx(tx, next); err != nil {
			_ = tx.Abort(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			_ = tx.Abort(ctx)
			if txn.IsRetryableConflict(err) {
				continue
			}
			return err
		}
		h.advanceCatalogVersionCache(next)
		return nil
	}
	return collections.ErrTxnConflict
}

func nwNormalizeDocFormat(docFormat uint64) uint64 {
	if docFormat == nwDocFormatBSON {
		return nwDocFormatBSON
	}
	return nwDocFormatJSON
}

func nwCheckDocumentFormat(collName string, storedFormat, reqFormat uint64) error {
	stored := nwNormalizeDocFormat(storedFormat)
	req := nwNormalizeDocFormat(reqFormat)
	if stored != req {
		return fmt.Errorf("gateway: collection %q document format mismatch (stored=%d, request=%d)", collName, stored, req)
	}
	return nil
}

func ensureNativeCollectionMetaInTx(ctx context.Context, tx *txn.CoordinatorTx, collName string, docFormat uint64) (bool, uint64, error) {
	metaKey := []byte(nativeMetaKeyPrefix + collName)
	existing, exists, err := tx.Get(ctx, metaKey)
	if err != nil {
		return false, 0, mapMongoTxnErr(err)
	}
	if !exists {
		stored := nwNormalizeDocFormat(docFormat)
		if err := tx.Put(metaKey, nwEncodeMinimalCollectionMetaV5(collName, stored)); err != nil {
			return false, 0, err
		}
		return true, stored, nil
	}
	_, stored, err := nwInspectCollectionMeta(existing)
	if err != nil {
		return false, 0, err
	}
	return false, stored, nil
}

func nwValidateCollectionName(name string) error {
	if strings.TrimSpace(name) == "" {
		return errors.New("gateway: empty collection name")
	}
	if strings.ContainsRune(name, '/') || strings.ContainsRune(name, 0) {
		return fmt.Errorf("gateway: invalid collection name %q", name)
	}
	if err := collections.ValidateCollectionName(name); err != nil {
		return fmt.Errorf("gateway: invalid collection name %q: %w", name, err)
	}
	return nil
}

func nwDecodeCollectionNameRef(raw []byte) (string, error) {
	if len(raw) < 2 || raw[0] != nwCollectionRefTagName {
		return "", errors.New("gateway: expected collection name ref")
	}
	name := string(raw[1:])
	if err := nwValidateCollectionName(name); err != nil {
		return "", err
	}
	return name, nil
}

// nwInspectCollectionMeta parses a nativewire CollectionMeta section (v1..v7)
// to extract the collection name and normalized document format, and verifies
// that no unsupported secondary, vector, text, or column-store indexes are
// requested on the distributed MVCC store.
func nwInspectCollectionMeta(raw []byte) (name string, docFormat uint64, err error) {
	ver, off, err := nwReadUvarint(raw)
	if err != nil {
		return "", 0, err
	}
	if ver < 1 || ver > 7 {
		return "", 0, fmt.Errorf("gateway: unsupported collection_meta version %d", ver)
	}
	if ver == 7 {
		meta, derr := collections.DecodeCatalogCreateCollectionCommandWALPayload(raw[off:], true)
		if derr != nil {
			return "", 0, derr
		}
		if len(meta.Indexes) > 0 || len(meta.VectorIndexes) > 0 || len(meta.TextIndexes) > 0 || meta.Options.ColumnStore != nil {
			return "", 0, fmt.Errorf("%w: distributed MVCC nativewire does not support secondary/vector/text/column indexes on collection %q",
				backenddb.ErrNativeSemanticUnsupported, meta.Name)
		}
		df := nwDocFormatJSON
		if meta.Options.DocumentFormat == collections.DocumentFormatBSON {
			df = nwDocFormatBSON
		}
		return meta.Name, df, nil
	}
	name, err = nwReadString(raw, &off)
	if err != nil {
		return "", 0, err
	}
	if strings.TrimSpace(name) == "" {
		return "", 0, errors.New("gateway: empty collection name in collection_meta")
	}
	// Read docFormat, then skip dataPolicy and indexStatePolicy (2 uvarints).
	rawDocFmt, n, err := nwReadUvarint(raw[off:])
	if err != nil {
		return "", 0, err
	}
	off += n
	docFormat = nwNormalizeDocFormat(rawDocFmt)
	for i := 0; i < 2; i++ {
		_, n, err := nwReadUvarint(raw[off:])
		if err != nil {
			return "", 0, err
		}
		off += n
	}
	// Skip 3 bools (allowArray, disableMemtables, bufferedWrites).
	if off+3 > len(raw) {
		return "", 0, errors.New("gateway: truncated collection_meta bools")
	}
	off += 3
	// Skip 3 varints (maxDocs, maxBytes, maxRootRuns).
	for i := 0; i < 3; i++ {
		_, n := binary.Varint(raw[off:])
		if n <= 0 {
			return "", 0, errors.New("gateway: invalid collection_meta varint")
		}
		off += n
	}
	// Skip 2 bools (asyncFlush, overlayRoots).
	if off+2 > len(raw) {
		return "", 0, errors.New("gateway: truncated collection_meta flush bools")
	}
	off += 2
	// Skip 1 varint (maxQueued).
	if _, n := binary.Varint(raw[off:]); n <= 0 {
		return "", 0, errors.New("gateway: invalid collection_meta maxQueued varint")
	} else {
		off += n
	}
	indexCount, n, err := nwReadUvarint(raw[off:])
	if err != nil {
		return "", 0, err
	}
	off += n
	if indexCount > 0 {
		return "", 0, fmt.Errorf("%w: distributed MVCC nativewire does not support secondary indexes on collection %q",
			backenddb.ErrNativeSemanticUnsupported, name)
	}
	if ver >= 2 {
		vecCount, n, err := nwReadUvarint(raw[off:])
		if err != nil {
			return "", 0, err
		}
		off += n
		if vecCount > 0 {
			return "", 0, fmt.Errorf("%w: distributed MVCC nativewire does not support vector indexes on collection %q",
				backenddb.ErrNativeSemanticUnsupported, name)
		}
	}
	if ver >= 6 {
		colSchema, err := nwReadString(raw, &off)
		if err != nil {
			return "", 0, err
		}
		if colSchema != "" {
			return "", 0, fmt.Errorf("%w: distributed MVCC nativewire does not support column store on collection %q",
				backenddb.ErrNativeSemanticUnsupported, name)
		}
	}
	if off != len(raw) {
		return "", 0, errors.New("gateway: trailing bytes in collection_meta")
	}
	return name, docFormat, nil
}

// nwEncodeMinimalCollectionMetaV5 encodes a valid v5 nativewire CollectionMeta
// for a collection that was implicitly created via direct or transactional
// writes without an explicit CreateCollection call.
func nwEncodeMinimalCollectionMetaV5(name string, docFormat uint64) []byte {
	if docFormat != nwDocFormatBSON {
		docFormat = nwDocFormatJSON
	}
	dst := binary.AppendUvarint(nil, 5) // version 5
	dst = nwAppendString(dst, name)
	dst = binary.AppendUvarint(dst, docFormat) // JSON or BSON
	dst = binary.AppendUvarint(dst, 1)         // RootStorageFast
	dst = binary.AppendUvarint(dst, 1)         // RootStorageFast
	dst = append(dst, 0, 0, 0)                 // 3 bools
	dst = binary.AppendVarint(dst, 0)          // maxDocs
	dst = binary.AppendVarint(dst, 0)          // maxBytes
	dst = binary.AppendVarint(dst, 0)          // maxRootRuns
	dst = append(dst, 0, 0)                    // 2 bools
	dst = binary.AppendVarint(dst, 0)          // maxQueued
	dst = binary.AppendUvarint(dst, 0)         // 0 indexes
	dst = binary.AppendUvarint(dst, 0)         // 0 vector indexes
	return dst
}

func nwRejectDuplicateIDs(ids [][]byte) error {
	if len(ids) <= 1 {
		for _, id := range ids {
			if len(id) == 0 {
				return errors.New("gateway: empty document id")
			}
		}
		return nil
	}
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if len(id) == 0 {
			return errors.New("gateway: empty document id")
		}
		k := string(id)
		if _, dup := seen[k]; dup {
			return collections.ErrDuplicateDocumentID
		}
		seen[k] = struct{}{}
	}
	return nil
}

func nwDecodeDocFormat(sections []nwSection) (uint64, error) {
	raw, ok, err := nwSingletonSection(sections, nwSecDocumentFormat)
	if err != nil {
		return 0, err
	}
	if !ok {
		return nwDocFormatDefault, nil
	}
	v, n, err := nwReadUvarint(raw)
	if err != nil || n != len(raw) {
		return 0, errors.New("gateway: invalid document_format section")
	}
	switch v {
	case nwDocFormatDefault, nwDocFormatJSON, nwDocFormatBSON:
		return v, nil
	default:
		return 0, fmt.Errorf("%w: unsupported document format %d", backenddb.ErrNativeSemanticUnsupported, v)
	}
}

func nwValidateBSONDocs(docs [][]byte) error {
	for i, doc := range docs {
		if err := bson.Raw(doc).Validate(); err != nil {
			return fmt.Errorf("gateway: invalid BSON document at index %d: %w", i, err)
		}
	}
	return nil
}

func nwApplyBSONSet(cur []byte, names [][]byte, rawValues [][]byte) ([]byte, bool, error) {
	if err := bson.Raw(cur).Validate(); err != nil {
		return nil, false, fmt.Errorf("gateway: existing document is not valid BSON: %w", err)
	}
	if len(names) == 0 || len(names) != len(rawValues) {
		return nil, false, errors.New("gateway: invalid update_bson_set field sections")
	}
	type fieldUpdate struct {
		key string
		val bson.RawValue
	}
	updates := make([]fieldUpdate, len(names))
	updateByKey := make(map[string]bson.RawValue, len(names))
	for i := range names {
		k := string(names[i])
		if k == "" || k == "_id" || strings.ContainsRune(k, 0) {
			return nil, false, fmt.Errorf("gateway: invalid update_bson_set field %q", k)
		}
		if strings.ContainsRune(k, '.') {
			return nil, false, fmt.Errorf("%w: nested update_bson_set path %q is not supported on distributed MVCC store",
				backenddb.ErrNativeSemanticUnsupported, k)
		}
		if _, dup := updateByKey[k]; dup {
			return nil, false, fmt.Errorf("gateway: duplicate update_bson_set field %q", k)
		}
		rv := rawValues[i]
		if len(rv) == 0 {
			return nil, false, fmt.Errorf("gateway: missing BSON type for field %q", k)
		}
		val := bson.RawValue{Type: bson.Type(rv[0]), Value: rv[1:]}
		if err := val.Validate(); err != nil {
			return nil, false, fmt.Errorf("gateway: invalid BSON value for field %q: %w", k, err)
		}
		updates[i] = fieldUpdate{key: k, val: val}
		updateByKey[k] = val
	}

	elems, err := bson.Raw(cur).Elements()
	if err != nil {
		return nil, false, err
	}
	var body []byte
	replaced := make(map[string]bool, len(updates))
	appendElem := func(key string, val bson.RawValue) {
		body = append(body, byte(val.Type))
		body = append(body, key...)
		body = append(body, 0)
		body = append(body, val.Value...)
	}
	for _, elem := range elems {
		k, err := elem.KeyErr()
		if err != nil {
			return nil, false, err
		}
		if newVal, ok := updateByKey[k]; ok {
			appendElem(k, newVal)
			replaced[k] = true
			continue
		}
		val, err := elem.ValueErr()
		if err != nil {
			return nil, false, err
		}
		appendElem(k, val)
	}
	for _, u := range updates {
		if !replaced[u.key] {
			appendElem(u.key, u.val)
		}
	}
	totalLen := 4 + len(body) + 1
	out := make([]byte, totalLen)
	binary.LittleEndian.PutUint32(out[:4], uint32(totalLen))
	copy(out[4:], body)
	out[totalLen-1] = 0
	if err := bson.Raw(out).Validate(); err != nil {
		return nil, false, err
	}
	return out, !bytes.Equal(cur, out), nil
}

func (h *NativeTxnHandler) checkSingleDocumentWireLimit(id, doc []byte) error {
	maxSec := nwMaxSectionBytes
	if h != nil && h.maxSectionBytes > 0 {
		maxSec = h.maxSectionBytes
	}
	maxFrame := nwMaxFrameBytes
	if h != nil && h.maxFrameBytes > 0 {
		maxFrame = h.maxFrameBytes
	}
	idsSecLen := 1 + nwUvarintLen(uint64(len(id))) + len(id)
	docsSecLen := 1 + nwUvarintLen(uint64(len(doc))) + len(doc)
	metaLen := len(nwReadMetaLinearizableSection())
	frameLen := nwFrameHeaderLenV1 +
		nwSectionEnvelopeLen(nwSecCursorMeta, 32) +
		nwSectionEnvelopeLen(nwSecResponseMeta, metaLen) +
		nwSectionEnvelopeLen(nwSecDocumentIDs, idsSecLen) +
		nwSectionEnvelopeLen(nwSecDocuments, docsSecLen)
	if idsSecLen > maxSec || docsSecLen > maxSec || frameLen > maxFrame {
		return fmt.Errorf("%w: document exceeds nativewire max section/frame size (%d/%d)",
			collections.ErrResponseTooLarge, maxSec, maxFrame)
	}
	return nil
}

func nwEffectiveAck(requested nativewire.AckPolicy) (nativewire.AckPolicy, error) {
	if requested == 0 {
		return nativewire.AckVisible, nil
	}
	switch requested {
	case nativewire.AckVisible, nativewire.AckFlushed, nativewire.AckRaftCommitted:
		return requested, nil
	case nativewire.AckSynced:
		return 0, collections.ErrDurabilityUnavailable
	default:
		return 0, fmt.Errorf("gateway: unsupported ack policy %d", requested)
	}
}

// SubmitCommandEntryV1 implements nativewire.ClusterSubmitter by decoding
// deterministic v1 mutation entries and applying them directly against the
// handler's authoritative TxnCoordinator MVCC document store
// (`native/<collection>/<id>` + `native_meta/<collection>`), unifying direct
// and transactional nativewire operations onto one store.
//
// Supported commands: CreateCollection, InsertBatch, ReplaceBatch, DeleteBatch,
// UpdateBSONSet (top-level fields). Unsupported commands or index definitions
// fail closed with ErrNativeSemanticUnsupported rather than splitting writes
// onto a disjoint store.
func (h *NativeTxnHandler) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	decoded, err := nwDecodeDeterministicEntry(entry)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	actualAck, err := nwEffectiveAck(metadata.AckPolicy)
	if err != nil {
		return nativewire.ClusterSubmitResult{}, err
	}
	recoverable := actualAck == nativewire.AckRaftCommitted

	var idemKey []byte
	if rawIdem, hasIdem, ierr := nwSingletonSection(decoded.Sections, nwSecIdempotencyKey); ierr != nil {
		return nativewire.ClusterSubmitResult{}, ierr
	} else if hasIdem && len(rawIdem) > 0 {
		idemKey = make([]byte, len(nativeIdemKeyPrefix)+len(rawIdem))
		copy(idemKey, nativeIdemKeyPrefix)
		copy(idemKey[len(nativeIdemKeyPrefix):], rawIdem)
	}

	var (
		expectedCatVer    uint64
		hasExpectedCatVer bool
	)
	if rawExp, hasExp, eerr := nwSingletonSection(decoded.Sections, nwSecExpectedCatalogVersion); eerr != nil {
		return nativewire.ClusterSubmitResult{}, eerr
	} else if hasExp {
		v, n, uerr := nwReadUvarint(rawExp)
		if uerr != nil || n != len(rawExp) {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: invalid expected_catalog_version")
		}
		expectedCatVer = v
		hasExpectedCatVer = true
	} else if metadata.HasExpectedCatalogVersion {
		expectedCatVer = metadata.ExpectedCatalogVersion
		hasExpectedCatVer = true
	}

	checkIdemAndCatalog := func(tx *txn.CoordinatorTx) (replayed nativewire.ClusterSubmitResult, isReplay bool, curCatVer uint64, err error) {
		if len(idemKey) > 0 {
			prevRaw, found, gerr := tx.Get(ctx, idemKey)
			if gerr != nil {
				return nativewire.ClusterSubmitResult{}, false, 0, mapMongoTxnErr(gerr)
			}
			if found {
				dec, derr := nativewire.DecodeClusterSubmitResultV1(prevRaw)
				if derr != nil {
					return nativewire.ClusterSubmitResult{}, false, 0, derr
				}
				if dec.HasCatalogVersion {
					h.advanceCatalogVersionCache(dec.CatalogVersion)
				}
				return dec, true, dec.CatalogVersion, nil
			}
		}
		curCatVer, cerr := readNativeCatalogVersionInTx(ctx, tx)
		if cerr != nil {
			return nativewire.ClusterSubmitResult{}, false, 0, mapMongoTxnErr(cerr)
		}
		if hasExpectedCatVer && expectedCatVer > 0 && curCatVer != expectedCatVer {
			return nativewire.ClusterSubmitResult{}, false, 0, fmt.Errorf("%w: catalog version %d does not match expected %d",
				collections.ErrConcurrentMutation, curCatVer, expectedCatVer)
		}
		return nativewire.ClusterSubmitResult{}, false, curCatVer, nil
	}

	commitWithIdem := func(tx *txn.CoordinatorTx, catVer uint64, sections []nwSection, mustCommit bool) (nativewire.ClusterSubmitResult, error) {
		rawRes := nwEncodeClusterSubmitResultBytes(actualAck, recoverable, true, true, catVer, sections)
		if len(idemKey) > 0 {
			if err := tx.Put(idemKey, rawRes); err != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, err
			}
			mustCommit = true
		}
		if mustCommit {
			if err := tx.Commit(ctx); err != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, mapMongoTxnErr(err)
			}
		} else {
			_ = tx.Abort(ctx)
		}
		h.advanceCatalogVersionCache(catVer)
		return nativewire.DecodeClusterSubmitResultV1(rawRes)
	}

	switch decoded.CommandID {
	case nwCmdCreateCollection:
		rawMeta, ok, err := nwSingletonSection(decoded.Sections, nwSecCollectionMeta)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: create_collection missing collection_meta")
		}
		collName, reqDocFmt, err := nwInspectCollectionMeta(rawMeta)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		if err := nwValidateCollectionName(collName); err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		metaKey := []byte(nativeMetaKeyPrefix + collName)
		tx := h.coord.Begin(txn.IsolationSerializable)
		replayed, isReplay, curCatVer, err := checkIdemAndCatalog(tx)
		if err != nil {
			_ = tx.Abort(ctx)
			return nativewire.ClusterSubmitResult{}, err
		}
		if isReplay {
			_ = tx.Abort(ctx)
			return replayed, nil
		}
		existingMeta, exists, gerr := tx.Get(ctx, metaKey)
		if gerr != nil {
			_ = tx.Abort(ctx)
			return nativewire.ClusterSubmitResult{}, mapMongoTxnErr(gerr)
		}
		respMeta := bytes.Clone(rawMeta)
		storedDocFmt := reqDocFmt
		wrote := false
		if !exists {
			if err := tx.Put(metaKey, bytes.Clone(rawMeta)); err != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, err
			}
			curCatVer++
			if err := writeNativeCatalogVersionInTx(tx, curCatVer); err != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, err
			}
			wrote = true
		} else {
			respMeta = bytes.Clone(existingMeta)
			if _, existingFmt, perr := nwInspectCollectionMeta(existingMeta); perr == nil {
				storedDocFmt = existingFmt
			}
		}
		res, err := commitWithIdem(tx, curCatVer, []nwSection{
			{ID: nwSecCollectionMeta, Bytes: respMeta},
		}, wrote)
		if err == nil {
			h.knownColls.Store(collName, storedDocFmt)
		}
		return res, err

	case nwCmdInsertBatch:
		if _, hasTpl, err := nwSingletonSection(decoded.Sections, nwSecTemplateRecords); err != nil {
			return nativewire.ClusterSubmitResult{}, err
		} else if hasTpl {
			return nativewire.ClusterSubmitResult{}, fmt.Errorf("%w: template_records are not supported on distributed MVCC nativewire",
				backenddb.ErrNativeSemanticUnsupported)
		}
		rawRef, ok, err := nwSingletonSection(decoded.Sections, nwSecCollectionRef)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: insert_batch missing collection_ref")
		}
		collName, err := nwDecodeCollectionNameRef(rawRef)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		docFormat, err := nwDecodeDocFormat(decoded.Sections)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		rawIDs, ok, err := nwSingletonSection(decoded.Sections, nwSecDocumentIDs)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: insert_batch missing document_ids")
		}
		rawDocs, ok, err := nwSingletonSection(decoded.Sections, nwSecDocuments)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: insert_batch missing documents")
		}
		ids, err := nwDecodeByteVector(rawIDs)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		docs, err := nwDecodeByteVector(rawDocs)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		if len(ids) != len(docs) {
			return nativewire.ClusterSubmitResult{}, fmt.Errorf("gateway: insert_batch ids (%d) != docs (%d)", len(ids), len(docs))
		}
		if err := nwRejectDuplicateIDs(ids); err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		if docFormat == nwDocFormatBSON {
			if err := nwValidateBSONDocs(docs); err != nil {
				return nativewire.ClusterSubmitResult{}, err
			}
		}

		tx := h.coord.Begin(txn.IsolationSerializable)
		replayed, isReplay, curCatVer, err := checkIdemAndCatalog(tx)
		if err != nil {
			_ = tx.Abort(ctx)
			return nativewire.ClusterSubmitResult{}, err
		}
		if isReplay {
			_ = tx.Abort(ctx)
			return replayed, nil
		}
		wrote := false
		var storedDocFmt uint64
		if len(ids) > 0 {
			if cached, already := h.knownColls.Load(collName); already {
				storedDocFmt = cached.(uint64)
			} else {
				var created bool
				created, storedDocFmt, err = ensureNativeCollectionMetaInTx(ctx, tx, collName, docFormat)
				if err != nil {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, err
				}
				if created {
					curCatVer++
					if err := writeNativeCatalogVersionInTx(tx, curCatVer); err != nil {
						_ = tx.Abort(ctx)
						return nativewire.ClusterSubmitResult{}, err
					}
				}
			}
			if err := nwCheckDocumentFormat(collName, storedDocFmt, docFormat); err != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, err
			}
			for i := range ids {
				if err := h.checkSingleDocumentWireLimit(ids[i], docs[i]); err != nil {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, err
				}
				key, kerr := h.docKeyForCollection(collName, ids[i])
				if kerr != nil {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, kerr
				}
				_, found, gerr := tx.Get(ctx, key)
				if gerr != nil {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, mapMongoTxnErr(gerr)
				}
				if found {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, collections.ErrDocumentExists
				}
				if err := tx.Put(key, bytes.Clone(docs[i])); err != nil {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, err
				}
			}
			wrote = true
		}

		var respSections []nwSection
		if !metadata.OmitResultIDs {
			respSections = append(respSections, nwSection{
				ID:    nwSecDocumentIDs,
				Bytes: nwAppendByteVector(nil, ids...),
			})
		}
		if !metadata.OmitResponseMeta {
			respSections = append(respSections, nwAckMetaSection(actualAck, curCatVer, map[string]int{
				"inserted_count": len(ids),
			}))
		}
		res, err := commitWithIdem(tx, curCatVer, respSections, wrote)
		if err == nil && len(ids) > 0 {
			h.knownColls.Store(collName, storedDocFmt)
		}
		return res, err

	case nwCmdReplaceBatch:
		if _, hasTpl, err := nwSingletonSection(decoded.Sections, nwSecTemplateRecords); err != nil {
			return nativewire.ClusterSubmitResult{}, err
		} else if hasTpl {
			return nativewire.ClusterSubmitResult{}, fmt.Errorf("%w: template_records are not supported on distributed MVCC nativewire",
				backenddb.ErrNativeSemanticUnsupported)
		}
		if rawMode, hasMode, err := nwSingletonSection(decoded.Sections, nwSecReplacementMode); err != nil {
			return nativewire.ClusterSubmitResult{}, err
		} else if hasMode {
			mode, n, uerr := nwReadUvarint(rawMode)
			if uerr != nil || n != len(rawMode) || mode != 1 {
				return nativewire.ClusterSubmitResult{}, errors.New("gateway: unsupported replacement_mode")
			}
		}
		rawRef, ok, err := nwSingletonSection(decoded.Sections, nwSecCollectionRef)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: replace_batch missing collection_ref")
		}
		collName, err := nwDecodeCollectionNameRef(rawRef)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		docFormat, err := nwDecodeDocFormat(decoded.Sections)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		rawIDs, ok, err := nwSingletonSection(decoded.Sections, nwSecDocumentIDs)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: replace_batch missing document_ids")
		}
		rawDocs, ok, err := nwSingletonSection(decoded.Sections, nwSecDocuments)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: replace_batch missing documents")
		}
		ids, err := nwDecodeByteVector(rawIDs)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		docs, err := nwDecodeByteVector(rawDocs)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		if len(ids) != len(docs) {
			return nativewire.ClusterSubmitResult{}, fmt.Errorf("gateway: replace_batch ids (%d) != docs (%d)", len(ids), len(docs))
		}
		if err := nwRejectDuplicateIDs(ids); err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		if docFormat == nwDocFormatBSON {
			if err := nwValidateBSONDocs(docs); err != nil {
				return nativewire.ClusterSubmitResult{}, err
			}
		}

		tx := h.coord.Begin(txn.IsolationSerializable)
		replayed, isReplay, curCatVer, err := checkIdemAndCatalog(tx)
		if err != nil {
			_ = tx.Abort(ctx)
			return nativewire.ClusterSubmitResult{}, err
		}
		if isReplay {
			_ = tx.Abort(ctx)
			return replayed, nil
		}
		var storedDocFmt uint64
		hasStoredFmt := false
		if len(ids) > 0 {
			if cached, already := h.knownColls.Load(collName); already {
				storedDocFmt = cached.(uint64)
				hasStoredFmt = true
			} else {
				metaRaw, metaExists, merr := tx.Get(ctx, []byte(nativeMetaKeyPrefix+collName))
				if merr != nil {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, mapMongoTxnErr(merr)
				}
				if metaExists {
					_, storedDocFmt, merr = nwInspectCollectionMeta(metaRaw)
					if merr != nil {
						_ = tx.Abort(ctx)
						return nativewire.ClusterSubmitResult{}, merr
					}
					hasStoredFmt = true
				}
			}
			if hasStoredFmt {
				if err := nwCheckDocumentFormat(collName, storedDocFmt, docFormat); err != nil {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, err
				}
			}
		}
		matched, modified := 0, 0
		for i := range ids {
			if err := h.checkSingleDocumentWireLimit(ids[i], docs[i]); err != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, err
			}
			key, kerr := h.docKeyForCollection(collName, ids[i])
			if kerr != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, kerr
			}
			cur, found, gerr := tx.Get(ctx, key)
			if gerr != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, mapMongoTxnErr(gerr)
			}
			if !found {
				continue
			}
			matched++
			if !bytes.Equal(cur, docs[i]) {
				if err := tx.Put(key, bytes.Clone(docs[i])); err != nil {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, err
				}
				modified++
			}
		}

		var respSections []nwSection
		if !metadata.OmitResponseMeta {
			respSections = append(respSections, nwAckMetaSection(actualAck, curCatVer, map[string]int{
				"matched_count":  matched,
				"modified_count": modified,
			}))
		}
		return commitWithIdem(tx, curCatVer, respSections, modified > 0)

	case nwCmdDeleteBatch:
		rawRef, ok, err := nwSingletonSection(decoded.Sections, nwSecCollectionRef)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: delete_batch missing collection_ref")
		}
		collName, err := nwDecodeCollectionNameRef(rawRef)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		rawIDs, ok, err := nwSingletonSection(decoded.Sections, nwSecDocumentIDs)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: delete_batch missing document_ids")
		}
		ids, err := nwDecodeByteVector(rawIDs)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		if err := nwRejectDuplicateIDs(ids); err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}

		tx := h.coord.Begin(txn.IsolationSerializable)
		replayed, isReplay, curCatVer, err := checkIdemAndCatalog(tx)
		if err != nil {
			_ = tx.Abort(ctx)
			return nativewire.ClusterSubmitResult{}, err
		}
		if isReplay {
			_ = tx.Abort(ctx)
			return replayed, nil
		}
		deleted := 0
		for i := range ids {
			key, kerr := h.docKeyForCollection(collName, ids[i])
			if kerr != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, kerr
			}
			_, found, gerr := tx.Get(ctx, key)
			if gerr != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, mapMongoTxnErr(gerr)
			}
			if !found {
				continue
			}
			if err := tx.Delete(key); err != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, err
			}
			deleted++
		}

		var respSections []nwSection
		if !metadata.OmitResponseMeta {
			respSections = append(respSections, nwAckMetaSection(actualAck, curCatVer, map[string]int{
				"deleted_count": deleted,
			}))
		}
		return commitWithIdem(tx, curCatVer, respSections, deleted > 0)

	case nwCmdUpdateBSONSet:
		rawRef, ok, err := nwSingletonSection(decoded.Sections, nwSecCollectionRef)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: update_bson_set missing collection_ref")
		}
		collName, err := nwDecodeCollectionNameRef(rawRef)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		rawIDs, ok, err := nwSingletonSection(decoded.Sections, nwSecDocumentIDs)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: update_bson_set missing document_ids")
		}
		ids, err := nwDecodeByteVector(rawIDs)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		if len(ids) != 1 || len(ids[0]) == 0 {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: update_bson_set requires exactly one document id")
		}
		rawNames, ok, err := nwSingletonSection(decoded.Sections, nwSecUpdateFieldNames)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: update_bson_set missing update_field_names")
		}
		rawValues, ok, err := nwSingletonSection(decoded.Sections, nwSecUpdateFieldValues)
		if err != nil || !ok {
			return nativewire.ClusterSubmitResult{}, errors.New("gateway: update_bson_set missing update_field_values")
		}
		names, err := nwDecodeByteVector(rawNames)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}
		values, err := nwDecodeByteVector(rawValues)
		if err != nil {
			return nativewire.ClusterSubmitResult{}, err
		}

		matched, modified := 0, 0
		tx := h.coord.Begin(txn.IsolationSerializable)
		replayed, isReplay, curCatVer, err := checkIdemAndCatalog(tx)
		if err != nil {
			_ = tx.Abort(ctx)
			return nativewire.ClusterSubmitResult{}, err
		}
		if isReplay {
			_ = tx.Abort(ctx)
			return replayed, nil
		}
		key, kerr := h.docKeyForCollection(collName, ids[0])
		if kerr != nil {
			_ = tx.Abort(ctx)
			return nativewire.ClusterSubmitResult{}, kerr
		}
		cur, found, gerr := tx.Get(ctx, key)
		if gerr != nil {
			_ = tx.Abort(ctx)
			return nativewire.ClusterSubmitResult{}, mapMongoTxnErr(gerr)
		}
		if found {
			matched = 1
			updated, changed, uerr := nwApplyBSONSet(cur, names, values)
			if uerr != nil {
				_ = tx.Abort(ctx)
				return nativewire.ClusterSubmitResult{}, uerr
			}
			if changed {
				if err := h.checkSingleDocumentWireLimit(ids[0], updated); err != nil {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, err
				}
				if err := tx.Put(key, updated); err != nil {
					_ = tx.Abort(ctx)
					return nativewire.ClusterSubmitResult{}, err
				}
				modified = 1
			}
		}

		var respSections []nwSection
		if !metadata.OmitResponseMeta {
			respSections = append(respSections, nwAckMetaSection(actualAck, curCatVer, map[string]int{
				"matched_count":  matched,
				"modified_count": modified,
			}))
		}
		return commitWithIdem(tx, curCatVer, respSections, modified > 0)

	default:
		return nativewire.ClusterSubmitResult{}, fmt.Errorf("%w: nativewire command %d is not supported on distributed MVCC store",
			backenddb.ErrNativeSemanticUnsupported, decoded.CommandID)
	}
}

// GetDocuments reads documents by ID from the authoritative TxnCoordinator MVCC
// store at a single linearizable SERIALIZABLE snapshot.
func (h *NativeTxnHandler) GetDocuments(ctx context.Context, collection string, ids [][]byte) ([][]byte, []bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	docs := make([][]byte, len(ids))
	present := make([]bool, len(ids))
	if len(ids) == 0 {
		return docs, present, nil
	}
	tx := h.coord.BeginReadOnly(txn.IsolationSerializable)
	defer func() { _ = tx.Abort(ctx) }()
	for i, id := range ids {
		key, err := h.docKeyForCollection(collection, id)
		if err != nil {
			return nil, nil, err
		}
		val, found, err := tx.Get(ctx, key)
		if err != nil {
			return nil, nil, mapMongoTxnErr(err)
		}
		if found {
			docs[i] = val
			present[i] = true
		} else {
			docs[i] = []byte{}
		}
	}
	return docs, present, nil
}

// ScanDocuments scans all committed documents in collection from the
// authoritative TxnCoordinator MVCC store at a single linearizable SERIALIZABLE
// snapshot.
func (h *NativeTxnHandler) ScanDocuments(ctx context.Context, collection string, maxDocs int) ([]collections.DocumentRecord, bool, error) {
	records, hasMore, _, err := h.ScanDocumentsFrom(ctx, collection, nil, hlc.Timestamp{}, maxDocs)
	return records, hasMore, err
}

// ScanDocumentsFrom scans up to maxDocs committed documents in collection
// strictly after afterID (or from the start of the collection when afterID is
// empty) at snapTS (or at a fresh linearizable SERIALIZABLE snapshot when
// snapTS is zero). It returns the fetched records, whether additional documents
// exist beyond this page at the same snapshot, and the snapshot ReadTS to reuse
// for subsequent CursorNext continuation calls.
func (h *NativeTxnHandler) ScanDocumentsFrom(
	ctx context.Context,
	collection string,
	afterID []byte,
	snapTS hlc.Timestamp,
	maxDocs int,
) ([]collections.DocumentRecord, bool, hlc.Timestamp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	prefix, err := h.collPrefixForCollection(collection)
	if err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	upper := sqlPrefixUpper(prefix)
	start := prefix
	if len(afterID) > 0 {
		start = make([]byte, len(prefix)+len(afterID)+1)
		copy(start, prefix)
		copy(start[len(prefix):], afterID)
		start[len(start)-1] = 0x00
	}
	if len(upper) > 0 && bytes.Compare(start, upper) >= 0 {
		return nil, false, snapTS, nil
	}

	var tx *txn.CoordinatorTx
	if snapTS.IsZero() {
		tx = h.coord.BeginReadOnly(txn.IsolationSerializable)
	} else {
		tx = h.coord.BeginReadOnlyAt(snapTS)
	}
	defer func() { _ = tx.Abort(ctx) }()

	entries, hasMore, err := tx.ScanLimit(ctx, start, upper, maxDocs)
	if err != nil {
		return nil, false, hlc.Timestamp{}, mapMongoTxnErr(err)
	}
	readTS := tx.ReadTS()
	records := make([]collections.DocumentRecord, 0, len(entries))
	for _, e := range entries {
		if !bytes.HasPrefix(e.Key, prefix) {
			continue
		}
		id := bytes.Clone(e.Key[len(prefix):])
		records = append(records, collections.DocumentRecord{
			ID:       id,
			Document: e.Value,
		})
	}
	return records, hasMore, readTS, nil
}

// ListCollections returns encoded nativewire CollectionMeta blobs for all
// collections registered in `native_meta/` in the authoritative TxnCoordinator
// MVCC store without scanning the document keyspace.
func (h *NativeTxnHandler) ListCollections(ctx context.Context) ([][]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tx := h.coord.BeginReadOnly(txn.IsolationSerializable)
	defer func() { _ = tx.Abort(ctx) }()

	metaPrefix := []byte(nativeMetaKeyPrefix)
	metaEntries, err := tx.Scan(ctx, metaPrefix, sqlPrefixUpper(metaPrefix))
	if err != nil {
		return nil, mapMongoTxnErr(err)
	}
	byName := make(map[string][]byte, len(metaEntries))
	for _, e := range metaEntries {
		if !bytes.HasPrefix(e.Key, metaPrefix) {
			continue
		}
		name := string(e.Key[len(metaPrefix):])
		if name != "" {
			byName[name] = e.Value
		}
	}

	names := make([]string, 0, len(byName))
	for name := range byName {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([][]byte, len(names))
	for i, name := range names {
		out[i] = byName[name]
	}
	return out, nil
}
