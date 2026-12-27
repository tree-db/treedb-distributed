package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/protocol/nativewire"
)

// NativeMVCCServer serves the nativewire v1 protocol over a single authoritative
// TxnCoordinator MVCC document store (`native/<collection>/<id>`).
//
// Transactional RPCs (`BeginTxn`, `TxnGet`, `TxnInsert`/`TxnPut`, `TxnDelete`,
// `CommitTxn`, `AbortTxn`) and direct mutations (`CreateCollection`,
// `InsertBatch`, `ReplaceBatch`, `DeleteBatch`, `UpdateBSONSet`) execute through
// an embedded `nativewire.Server` configured solely with `ClusterSubmitter: handler`
// (no `CollectionManager` or `RangeRouter` fallback). Direct reads and scans
// (`GetMany`, `OpenScan`, `CursorNext`, `CursorClose`, `ListCollections`,
// `OpenCollection`, `CloseCollection`) execute directly against `handler`'s
// linearizable MVCC read snapshot, while unsupported secondary-index/vector
// commands fail closed with `ErrUnsupportedFeature`.
type NativeMVCCServer struct {
	handler *NativeTxnHandler
	inner   *nativewire.Server
	pipeLn  *nativePipeListener

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool

	closeOnce sync.Once
	closeErr  error
}

// NewNativeMVCCServer constructs a unified nativewire server backed exclusively
// by handler's TxnCoordinator MVCC store.
func NewNativeMVCCServer(handler *NativeTxnHandler) (*NativeMVCCServer, error) {
	if handler == nil {
		return nil, errors.New("gateway: NativeMVCCServer requires non-nil NativeTxnHandler")
	}
	return &NativeMVCCServer{
		handler: handler,
		inner: nativewire.NewServer(nativewire.ServerOptions{
			ClusterSubmitter: handler,
		}),
		pipeLn: newNativePipeListener(),
		conns:  make(map[net.Conn]struct{}),
	}, nil
}

// Serve accepts nativewire connections on ln until ctx is canceled or Close is called.
func (s *NativeMVCCServer) Serve(ctx context.Context, ln net.Listener) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = s.inner.Serve(ctx, s.pipeLn)
	}()

	go func() {
		<-ctx.Done()
		_ = ln.Close()
		_ = s.Close()
	}()

	var acceptErr error
	for {
		conn, err := ln.Accept()
		if err != nil {
			acceptErr = err
			break
		}
		if !s.registerConn(conn) {
			_ = conn.Close()
			continue
		}
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			defer s.unregisterConn(c)
			s.serveConn(ctx, c)
		}(conn)
	}

	_ = s.pipeLn.Close()
	_ = s.inner.Close()
	wg.Wait()
	if errors.Is(acceptErr, net.ErrClosed) || ctx.Err() != nil {
		return nil
	}
	return acceptErr
}

// Close stops the server and closes all active client connections.
func (s *NativeMVCCServer) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		conns := make([]net.Conn, 0, len(s.conns))
		for c := range s.conns {
			conns = append(conns, c)
		}
		s.mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
		_ = s.pipeLn.Close()
		s.closeErr = s.inner.Close()
	})
	return s.closeErr
}

func (s *NativeMVCCServer) registerConn(c net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.conns[c] = struct{}{}
	return true
}

func (s *NativeMVCCServer) unregisterConn(c net.Conn) {
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
	_ = c.Close()
}

type nwFrameHeader struct {
	Major     uint16
	Minor     uint16
	Type      uint16
	Flags     uint32
	StreamID  uint64
	RequestID uint64
	BodyLen   uint64
}

func nwReadFrame(r io.Reader) (nwFrameHeader, []byte, error) {
	var hdrBuf [nwFrameHeaderLenV1]byte
	if _, err := io.ReadFull(r, hdrBuf[:]); err != nil {
		return nwFrameHeader{}, nil, err
	}
	if string(hdrBuf[0:4]) != nwFrameMagic {
		return nwFrameHeader{}, nil, errors.New("gateway: bad nativewire frame magic")
	}
	headerLen := binary.LittleEndian.Uint16(hdrBuf[4:6])
	if headerLen != nwFrameHeaderLenV1 {
		return nwFrameHeader{}, nil, fmt.Errorf("gateway: unsupported nativewire header length %d", headerLen)
	}
	hdr := nwFrameHeader{
		Major:     binary.LittleEndian.Uint16(hdrBuf[6:8]),
		Minor:     binary.LittleEndian.Uint16(hdrBuf[8:10]),
		Type:      binary.LittleEndian.Uint16(hdrBuf[10:12]),
		Flags:     binary.LittleEndian.Uint32(hdrBuf[12:16]),
		StreamID:  binary.LittleEndian.Uint64(hdrBuf[16:24]),
		RequestID: binary.LittleEndian.Uint64(hdrBuf[24:32]),
		BodyLen:   binary.LittleEndian.Uint64(hdrBuf[32:40]),
	}
	if hdr.BodyLen > nwMaxFrameBytes {
		return nwFrameHeader{}, nil, fmt.Errorf("gateway: nativewire frame body %d exceeds limit", hdr.BodyLen)
	}
	var body []byte
	if hdr.BodyLen > 0 {
		body = make([]byte, int(hdr.BodyLen))
		if _, err := io.ReadFull(r, body); err != nil {
			return nwFrameHeader{}, nil, err
		}
	}
	return hdr, body, nil
}

func nwWriteFrame(w io.Writer, hdr nwFrameHeader, body []byte) error {
	if hdr.Major == 0 {
		hdr.Major = nwProtocolMajorV1
	}
	if hdr.Minor == 0 {
		hdr.Minor = nwProtocolMinorV1
	}
	var hdrBuf [nwFrameHeaderLenV1]byte
	copy(hdrBuf[0:4], nwFrameMagic)
	binary.LittleEndian.PutUint16(hdrBuf[4:6], nwFrameHeaderLenV1)
	binary.LittleEndian.PutUint16(hdrBuf[6:8], hdr.Major)
	binary.LittleEndian.PutUint16(hdrBuf[8:10], hdr.Minor)
	binary.LittleEndian.PutUint16(hdrBuf[10:12], hdr.Type)
	binary.LittleEndian.PutUint32(hdrBuf[12:16], hdr.Flags)
	binary.LittleEndian.PutUint64(hdrBuf[16:24], hdr.StreamID)
	binary.LittleEndian.PutUint64(hdrBuf[24:32], hdr.RequestID)
	binary.LittleEndian.PutUint64(hdrBuf[32:40], uint64(len(body)))
	if err := writeAllBytes(w, hdrBuf[:]); err != nil {
		return err
	}
	if len(body) > 0 {
		return writeAllBytes(w, body)
	}
	return nil
}

func writeAllBytes(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}

func nwWriteErrorFrame(w io.Writer, req nwFrameHeader, code uint64, retryable bool, msg string) error {
	var payload []byte
	payload = binary.AppendUvarint(payload, code)
	if retryable {
		payload = append(payload, 1)
	} else {
		payload = append(payload, 0)
	}
	payload = nwAppendString(payload, msg)
	body := nwAppendSection(nil, nwSecError, 0, payload)
	return nwWriteFrame(w, nwFrameHeader{
		Type:      nwFrameError,
		StreamID:  req.StreamID,
		RequestID: req.RequestID,
	}, body)
}

func nwErrorCodeFor(err error) (uint64, bool) {
	switch {
	case errors.Is(err, context.Canceled):
		return nwErrCanceled, true
	case errors.Is(err, context.DeadlineExceeded):
		return nwErrTimeout, true
	case errors.Is(err, collections.ErrCollectionNotFound):
		return nwErrCollectionNotFound, false
	case errors.Is(err, collections.ErrDuplicateDocumentID):
		return nwErrDuplicateDocumentID, false
	case errors.Is(err, collections.ErrDocumentExists):
		return nwErrDocumentExists, false
	case errors.Is(err, collections.ErrDurabilityUnavailable):
		return nwErrDurabilityUnavailable, true
	case errors.Is(err, backenddb.ErrNativeSemanticUnsupported):
		return nwErrUnsupportedFeature, false
	default:
		return nwErrInternal, false
	}
}

type nwMVCCCursor struct {
	records   []collections.DocumentRecord
	pos       int
	truncated bool
}

type nwMVCCConnState struct {
	nextHandle uint64
	handles    map[uint64]string
	nextCursor uint64
	cursors    map[uint64]*nwMVCCCursor
}

func (st *nwMVCCConnState) resolveCollectionRef(raw []byte) (string, error) {
	if len(raw) < 2 {
		return "", errors.New("gateway: malformed collection_ref")
	}
	switch raw[0] {
	case nwCollectionRefTagName:
		name := string(raw[1:])
		if name == "" {
			return "", errors.New("gateway: empty collection name")
		}
		return name, nil
	case nwCollectionRefTagHandle:
		handle, n, err := nwReadUvarint(raw[1:])
		if err != nil || n != len(raw[1:]) {
			return "", errors.New("gateway: malformed collection handle ref")
		}
		name, ok := st.handles[handle]
		if !ok {
			return "", collections.ErrCollectionNotFound
		}
		return name, nil
	default:
		return "", fmt.Errorf("gateway: unknown collection_ref tag %d", raw[0])
	}
}

// rewriteCollectionHandleToName rewrites any handle-based SectionCollectionRef
// into a name-based SectionCollectionRef so the embedded nativewire.Server
// (which has Collections: nil) can route direct mutations via ClusterSubmitter.
func (st *nwMVCCConnState) rewriteCollectionHandleToName(sections []nwSection) ([]byte, bool, error) {
	changed := false
	for i := range sections {
		if sections[i].ID != nwSecCollectionRef {
			continue
		}
		raw := sections[i].Bytes
		if len(raw) >= 2 && raw[0] == nwCollectionRefTagHandle {
			name, err := st.resolveCollectionRef(raw)
			if err != nil {
				return nil, false, err
			}
			rewritten := make([]byte, 1+len(name))
			rewritten[0] = nwCollectionRefTagName
			copy(rewritten[1:], name)
			sections[i].Bytes = rewritten
			changed = true
		}
	}
	if !changed {
		return nil, false, nil
	}
	var body []byte
	for _, sec := range sections {
		body = nwAppendSection(body, sec.ID, sec.Flags, sec.Bytes)
	}
	return body, true, nil
}

func (s *NativeMVCCServer) serveConn(ctx context.Context, clientConn net.Conn) {
	pipeClient, pipeServer := net.Pipe()
	defer func() {
		_ = pipeClient.Close()
		_ = pipeServer.Close()
	}()
	if !s.pipeLn.Enqueue(pipeServer) {
		return
	}

	st := &nwMVCCConnState{
		handles: make(map[uint64]string),
		cursors: make(map[uint64]*nwMVCCCursor),
	}

	forwardAndRelay := func(hdr nwFrameHeader, body []byte) error {
		if err := nwWriteFrame(pipeClient, hdr, body); err != nil {
			return err
		}
		respHdr, respBody, err := nwReadFrame(pipeClient)
		if err != nil {
			return err
		}
		return nwWriteFrame(clientConn, respHdr, respBody)
	}

	for {
		hdr, body, err := nwReadFrame(clientConn)
		if err != nil {
			return
		}
		if hdr.Flags&nwFrameFlagCompressed != 0 {
			if werr := nwWriteErrorFrame(clientConn, hdr, nwErrUnsupportedFeature, false, "compressed frames are not negotiated on distributed MVCC nativewire"); werr != nil {
				return
			}
			continue
		}

		switch hdr.Type {
		case nwFrameHello:
			// Strip optional SectionCompression so client and inner server stay uncompressed.
			secs, serr := nwDecodeSections(body)
			if serr == nil {
				var filtered []byte
				for _, sec := range secs {
					if sec.ID == nwSecCompression {
						continue
					}
					filtered = nwAppendSection(filtered, sec.ID, sec.Flags, sec.Bytes)
				}
				body = filtered
			}
			if err := forwardAndRelay(hdr, body); err != nil {
				return
			}
		case nwFramePing, nwFrameGoaway:
			if err := forwardAndRelay(hdr, body); err != nil {
				return
			}
			if hdr.Type == nwFrameGoaway {
				return
			}
		case nwFrameCancel:
			if err := nwWriteFrame(pipeClient, hdr, body); err != nil {
				return
			}
		case nwFrameRequest:
			sections, derr := nwDecodeSections(body)
			if derr != nil {
				if err := nwWriteErrorFrame(clientConn, hdr, nwErrMalformedFrame, false, derr.Error()); err != nil {
					return
				}
				continue
			}
			rawCmdHdr, ok, herr := nwSingletonSection(sections, nwSecCommandHeader)
			if herr != nil || !ok {
				if err := nwWriteErrorFrame(clientConn, hdr, nwErrInvalidCommand, false, "missing command header"); err != nil {
					return
				}
				continue
			}
			cmdID, cmdVer, _, cerr := nwDecodeCommandHeader(rawCmdHdr)
			if cerr != nil {
				if err := nwWriteErrorFrame(clientConn, hdr, nwErrInvalidCommand, false, cerr.Error()); err != nil {
					return
				}
				continue
			}

			switch cmdID {
			case nwCmdGetMany:
				if cmdVer != 1 {
					if err := nwWriteErrorFrame(clientConn, hdr, nwErrUnsupportedFeature, false, "typed get_many v2 is not supported on distributed MVCC nativewire"); err != nil {
						return
					}
					continue
				}
				if err := s.handleGetMany(ctx, clientConn, hdr, st, sections); err != nil {
					return
				}
			case nwCmdOpenScan:
				if err := s.handleOpenScan(ctx, clientConn, hdr, st, sections); err != nil {
					return
				}
			case nwCmdCursorNext:
				if err := s.handleCursorNext(clientConn, hdr, st, sections); err != nil {
					return
				}
			case nwCmdCursorClose:
				if err := s.handleCursorClose(clientConn, hdr, st, sections); err != nil {
					return
				}
			case nwCmdOpenCollection:
				if err := s.handleOpenCollection(clientConn, hdr, st, sections); err != nil {
					return
				}
			case nwCmdCloseCollection:
				if err := s.handleCloseCollection(clientConn, hdr, st, sections); err != nil {
					return
				}
			case nwCmdListCollections:
				if err := s.handleListCollections(ctx, clientConn, hdr); err != nil {
					return
				}
			case nwCmdStats:
				if err := nwWriteFrame(pipeClient, hdr, body); err != nil {
					return
				}
				respHdr, respBody, rerr := nwReadFrame(pipeClient)
				if rerr != nil {
					return
				}
				if respHdr.Type == nwFrameResponse {
					if rsecs, serr := nwDecodeSections(respBody); serr == nil {
						if rawMeta, ok, merr := nwSingletonSection(rsecs, nwSecResponseMeta); merr == nil && ok {
							if statsMap, derr := nwDecodeStringMap(rawMeta); derr == nil {
								if _, hasVer := statsMap["treedb.native_wire.catalog.version"]; !hasVer {
									statsMap["treedb.native_wire.catalog.version"] = strconv.FormatUint(s.handler.CatalogVersion(), 10)
									respBody = nwAppendSection(nil, nwSecResponseMeta, 0, nwAppendStringMap(nil, statsMap))
								}
							}
						}
					}
				}
				if err := nwWriteFrame(clientConn, respHdr, respBody); err != nil {
					return
				}
			case nwCmdIndexLookup, nwCmdIndexRange, nwCmdListIndexes,
				nwCmdDenseVectorSearch, nwCmdVectorStatus, nwCmdVectorSearchStrict,
				nwCmdVectorSearchFast, nwCmdVectorPinSnapshot, nwCmdVectorSearchPin,
				nwCmdVectorClosePin, nwCmdVectorInsert, nwCmdVectorReplace, nwCmdVectorDelete:
				if err := nwWriteErrorFrame(clientConn, hdr, nwErrUnsupportedFeature, false,
					fmt.Sprintf("nativewire command %d is not supported on distributed MVCC store", cmdID)); err != nil {
					return
				}
			default:
				if rewritten, changed, rerr := st.rewriteCollectionHandleToName(sections); rerr != nil {
					code, retry := nwErrorCodeFor(rerr)
					if err := nwWriteErrorFrame(clientConn, hdr, code, retry, rerr.Error()); err != nil {
						return
					}
					continue
				} else if changed {
					body = rewritten
				}
				if err := forwardAndRelay(hdr, body); err != nil {
					return
				}
			}
		default:
			if err := nwWriteErrorFrame(clientConn, hdr, nwErrInvalidCommand, false, fmt.Sprintf("unexpected frame type %d", hdr.Type)); err != nil {
				return
			}
		}
	}
}

func nwReadMetaLinearizableSection() []byte {
	return nwAppendStringMap(nil, map[string]string{
		"actual_consistency":        "linearizable",
		"actual_consistency_policy": "linearizable",
	})
}

func (s *NativeMVCCServer) handleGetMany(ctx context.Context, w io.Writer, hdr nwFrameHeader, st *nwMVCCConnState, sections []nwSection) error {
	rawRef, ok, err := nwSingletonSection(sections, nwSecCollectionRef)
	if err != nil || !ok {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "get_many missing collection_ref")
	}
	collName, err := st.resolveCollectionRef(rawRef)
	if err != nil {
		code, retry := nwErrorCodeFor(err)
		return nwWriteErrorFrame(w, hdr, code, retry, err.Error())
	}
	rawIDs, ok, err := nwSingletonSection(sections, nwSecDocumentIDs)
	if err != nil || !ok {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "get_many missing document_ids")
	}
	ids, err := nwDecodeByteVector(rawIDs)
	if err != nil {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, err.Error())
	}
	if rawPolicy, hasPolicy, perr := nwSingletonSection(sections, nwSecConsistencyPolicy); perr != nil {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, perr.Error())
	} else if hasPolicy {
		pol, n, uerr := nwReadUvarint(rawPolicy)
		if uerr != nil || n != len(rawPolicy) || pol < 1 || pol > 4 {
			return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "invalid consistency_policy")
		}
	}

	docs, present, err := s.handler.GetDocuments(ctx, collName, ids)
	if err != nil {
		code, retry := nwErrorCodeFor(err)
		return nwWriteErrorFrame(w, hdr, code, retry, err.Error())
	}

	presence := make([]byte, (len(present)+7)/8)
	for i, p := range present {
		if p {
			presence[i/8] |= 1 << uint(i%8)
		}
	}
	var body []byte
	body = nwAppendSection(body, nwSecPresenceBitmap, 0, presence)
	body = nwAppendSection(body, nwSecDocuments, 0, nwAppendByteVector(nil, docs...))
	body = nwAppendSection(body, nwSecResponseMeta, 0, nwReadMetaLinearizableSection())
	return nwWriteFrame(w, nwFrameHeader{
		Type:      nwFrameResponse,
		StreamID:  hdr.StreamID,
		RequestID: hdr.RequestID,
	}, body)
}

func nwDecodeCursorLimits(sections []nwSection) (maxItems, maxBytes int, err error) {
	raw, ok, err := nwSingletonSection(sections, nwSecCursorLimits)
	if err != nil || !ok {
		return 0, 0, err
	}
	items, off, err := nwReadUvarint(raw)
	if err != nil {
		return 0, 0, err
	}
	b, n, err := nwReadUvarint(raw[off:])
	if err != nil {
		return 0, 0, err
	}
	if off+n != len(raw) {
		return 0, 0, errors.New("gateway: trailing bytes in cursor_limits")
	}
	return int(items), int(b), nil
}

func nwSplitScanBatch(records []collections.DocumentRecord, start, maxItems, maxBytes int) (end, totalBytes int) {
	if maxItems <= 0 {
		maxItems = 101
	}
	end = start
	for end < len(records) && (end-start) < maxItems {
		recBytes := len(records[end].ID) + len(records[end].Document)
		if maxBytes > 0 && end > start && totalBytes+recBytes > maxBytes {
			break
		}
		totalBytes += recBytes
		end++
	}
	return end, totalBytes
}

func nwEncodeCursorMeta(cursorID uint64, items, totalBytes int, hasMore bool) []byte {
	dst := binary.AppendUvarint(nil, cursorID)
	dst = binary.AppendUvarint(dst, uint64(max(0, items)))
	dst = binary.AppendUvarint(dst, uint64(max(0, totalBytes)))
	if hasMore {
		dst = append(dst, 1)
	} else {
		dst = append(dst, 0)
	}
	return dst
}

func nwWriteScanBatchResponse(w io.Writer, hdr nwFrameHeader, batch []collections.DocumentRecord, cursorID uint64, totalBytes int, hasMore, truncated bool) error {
	ids := make([][]byte, len(batch))
	docs := make([][]byte, len(batch))
	for i := range batch {
		ids[i] = batch[i].ID
		docs[i] = batch[i].Document
	}
	var body []byte
	body = nwAppendSection(body, nwSecDocumentIDs, 0, nwAppendByteVector(nil, ids...))
	body = nwAppendSection(body, nwSecDocuments, 0, nwAppendByteVector(nil, docs...))
	body = nwAppendSection(body, nwSecCursorMeta, 0, nwEncodeCursorMeta(cursorID, len(batch), totalBytes, hasMore))
	if truncated {
		body = nwAppendSection(body, nwSecTruncated, 0, []byte{1})
	}
	body = nwAppendSection(body, nwSecResponseMeta, 0, nwReadMetaLinearizableSection())
	return nwWriteFrame(w, nwFrameHeader{
		Type:      nwFrameResponse,
		StreamID:  hdr.StreamID,
		RequestID: hdr.RequestID,
	}, body)
}

func (s *NativeMVCCServer) handleOpenScan(ctx context.Context, w io.Writer, hdr nwFrameHeader, st *nwMVCCConnState, sections []nwSection) error {
	if _, hasFilter, err := nwSingletonSection(sections, nwSecTier1Payload); err != nil {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, err.Error())
	} else if hasFilter {
		return nwWriteErrorFrame(w, hdr, nwErrUnsupportedFeature, false, "filtered open_scan is not supported on distributed MVCC nativewire")
	}
	rawRef, ok, err := nwSingletonSection(sections, nwSecCollectionRef)
	if err != nil || !ok {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "open_scan missing collection_ref")
	}
	collName, err := st.resolveCollectionRef(rawRef)
	if err != nil {
		code, retry := nwErrorCodeFor(err)
		return nwWriteErrorFrame(w, hdr, code, retry, err.Error())
	}
	maxItems, maxBytes, err := nwDecodeCursorLimits(sections)
	if err != nil {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, err.Error())
	}
	records, truncated, err := s.handler.ScanDocuments(ctx, collName, nwDefaultMaxScanDocs)
	if err != nil {
		code, retry := nwErrorCodeFor(err)
		return nwWriteErrorFrame(w, hdr, code, retry, err.Error())
	}
	end, totalBytes := nwSplitScanBatch(records, 0, maxItems, maxBytes)
	var cursorID uint64
	hasMore := end < len(records)
	if hasMore {
		st.nextCursor++
		cursorID = st.nextCursor
		st.cursors[cursorID] = &nwMVCCCursor{
			records:   records,
			pos:       end,
			truncated: truncated,
		}
	}
	return nwWriteScanBatchResponse(w, hdr, records[:end], cursorID, totalBytes, hasMore, truncated)
}

func (s *NativeMVCCServer) handleCursorNext(w io.Writer, hdr nwFrameHeader, st *nwMVCCConnState, sections []nwSection) error {
	rawRef, ok, err := nwSingletonSection(sections, nwSecCursorRef)
	if err != nil || !ok {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "cursor_next missing cursor_ref")
	}
	cursorID, n, err := nwReadUvarint(rawRef)
	if err != nil || n != len(rawRef) || cursorID == 0 {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "invalid cursor_ref")
	}
	maxItems, maxBytes, err := nwDecodeCursorLimits(sections)
	if err != nil {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, err.Error())
	}
	cur, ok := st.cursors[cursorID]
	if !ok {
		return nwWriteErrorFrame(w, hdr, nwErrCursorNotFound, false, fmt.Sprintf("cursor %d not found", cursorID))
	}
	end, totalBytes := nwSplitScanBatch(cur.records, cur.pos, maxItems, maxBytes)
	batch := cur.records[cur.pos:end]
	cur.pos = end
	hasMore := cur.pos < len(cur.records)
	outCursorID := cursorID
	if !hasMore {
		delete(st.cursors, cursorID)
		outCursorID = 0
	}
	return nwWriteScanBatchResponse(w, hdr, batch, outCursorID, totalBytes, hasMore, cur.truncated)
}

func (s *NativeMVCCServer) handleCursorClose(w io.Writer, hdr nwFrameHeader, st *nwMVCCConnState, sections []nwSection) error {
	rawRef, ok, err := nwSingletonSection(sections, nwSecCursorRef)
	if err != nil || !ok {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "cursor_close missing cursor_ref")
	}
	cursorID, n, err := nwReadUvarint(rawRef)
	if err != nil || n != len(rawRef) || cursorID == 0 {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "invalid cursor_ref")
	}
	if _, ok := st.cursors[cursorID]; !ok {
		return nwWriteErrorFrame(w, hdr, nwErrCursorNotFound, false, fmt.Sprintf("cursor %d not found", cursorID))
	}
	delete(st.cursors, cursorID)
	return nwWriteFrame(w, nwFrameHeader{
		Type:      nwFrameResponse,
		StreamID:  hdr.StreamID,
		RequestID: hdr.RequestID,
	}, nil)
}

func (s *NativeMVCCServer) handleOpenCollection(w io.Writer, hdr nwFrameHeader, st *nwMVCCConnState, sections []nwSection) error {
	rawRef, ok, err := nwSingletonSection(sections, nwSecCollectionRef)
	if err != nil || !ok {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "open_collection missing collection_ref")
	}
	name, err := nwDecodeCollectionNameRef(rawRef)
	if err != nil {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, err.Error())
	}
	st.nextHandle++
	handle := st.nextHandle
	st.handles[handle] = name
	body := nwAppendSection(nil, nwSecCollectionHandle, 0, binary.AppendUvarint(nil, handle))
	return nwWriteFrame(w, nwFrameHeader{
		Type:      nwFrameResponse,
		StreamID:  hdr.StreamID,
		RequestID: hdr.RequestID,
	}, body)
}

func (s *NativeMVCCServer) handleCloseCollection(w io.Writer, hdr nwFrameHeader, st *nwMVCCConnState, sections []nwSection) error {
	var handle uint64
	if rawRef, ok, err := nwSingletonSection(sections, nwSecCollectionRef); err == nil && ok {
		if len(rawRef) < 2 || rawRef[0] != nwCollectionRefTagHandle {
			return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "close_collection requires collection handle ref")
		}
		h, n, uerr := nwReadUvarint(rawRef[1:])
		if uerr != nil || n != len(rawRef[1:]) {
			return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "invalid collection handle ref")
		}
		handle = h
	} else if rawHandle, ok, err := nwSingletonSection(sections, nwSecCollectionHandle); err == nil && ok {
		h, n, uerr := nwReadUvarint(rawHandle)
		if uerr != nil || n != len(rawHandle) {
			return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "invalid collection_handle")
		}
		handle = h
	} else {
		return nwWriteErrorFrame(w, hdr, nwErrInvalidCommand, false, "close_collection missing collection handle")
	}
	if _, ok := st.handles[handle]; !ok {
		return nwWriteErrorFrame(w, hdr, nwErrCollectionNotFound, false, fmt.Sprintf("collection handle %d not found", handle))
	}
	delete(st.handles, handle)
	return nwWriteFrame(w, nwFrameHeader{
		Type:      nwFrameResponse,
		StreamID:  hdr.StreamID,
		RequestID: hdr.RequestID,
	}, nil)
}

func (s *NativeMVCCServer) handleListCollections(ctx context.Context, w io.Writer, hdr nwFrameHeader) error {
	metas, err := s.handler.ListCollections(ctx)
	if err != nil {
		code, retry := nwErrorCodeFor(err)
		return nwWriteErrorFrame(w, hdr, code, retry, err.Error())
	}
	body := nwAppendSection(nil, nwSecCollectionMeta, 0, nwAppendByteVector(nil, metas...))
	return nwWriteFrame(w, nwFrameHeader{
		Type:      nwFrameResponse,
		StreamID:  hdr.StreamID,
		RequestID: hdr.RequestID,
	}, body)
}

// nativePipeListener is an in-memory net.Listener that feeds accepted net.Pipe
// server halves directly into the embedded nativewire.Server.
type nativePipeListener struct {
	ch     chan net.Conn
	closed atomic.Bool
	done   chan struct{}
}

func newNativePipeListener() *nativePipeListener {
	return &nativePipeListener{
		ch:   make(chan net.Conn, 64),
		done: make(chan struct{}),
	}
}

func (l *nativePipeListener) Enqueue(c net.Conn) bool {
	if l.closed.Load() {
		return false
	}
	select {
	case l.ch <- c:
		return true
	case <-l.done:
		return false
	}
}

func (l *nativePipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *nativePipeListener) Close() error {
	if l.closed.CompareAndSwap(false, true) {
		close(l.done)
	}
	return nil
}

func (l *nativePipeListener) Addr() net.Addr { return nativePipeAddr{} }

type nativePipeAddr struct{}

func (nativePipeAddr) Network() string { return "pipe" }
func (nativePipeAddr) String() string  { return "nativewire-mvcc-pipe" }
