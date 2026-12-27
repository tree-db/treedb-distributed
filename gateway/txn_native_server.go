package gateway

import (
	"bytes"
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

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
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
	handler         *NativeTxnHandler
	inner           *nativewire.Server
	pipeLn          *nativePipeListener
	scanPageSize    int
	maxFrameBytes   int
	maxSectionBytes int

	// Optional test hook invoked at the start of direct MVCC read handlers.
	testBeforeReadHook func(context.Context) error

	mu        sync.Mutex
	listeners map[net.Listener]struct{}
	conns     map[net.Conn]struct{}
	closed    bool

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
		pipeLn:          newNativePipeListener(),
		scanPageSize:    nwDefaultMaxScanDocs,
		maxFrameBytes:   nwMaxFrameBytes,
		maxSectionBytes: nwMaxSectionBytes,
		listeners:       make(map[net.Listener]struct{}),
		conns:           make(map[net.Conn]struct{}),
	}, nil
}

func (s *NativeMVCCServer) effectiveScanPageSize() int {
	if s != nil && s.scanPageSize > 0 {
		return s.scanPageSize
	}
	return nwDefaultMaxScanDocs
}

func (s *NativeMVCCServer) effectiveMaxFrameBytes() int {
	if s != nil && s.maxFrameBytes > 0 {
		return s.maxFrameBytes
	}
	return nwMaxFrameBytes
}

func (s *NativeMVCCServer) effectiveMaxSectionBytes() int {
	if s != nil && s.maxSectionBytes > 0 {
		return s.maxSectionBytes
	}
	return nwMaxSectionBytes
}

func (s *NativeMVCCServer) registerListener(ln net.Listener) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.listeners[ln] = struct{}{}
	return true
}

func (s *NativeMVCCServer) unregisterListener(ln net.Listener) {
	s.mu.Lock()
	delete(s.listeners, ln)
	s.mu.Unlock()
}

// Serve accepts nativewire connections on ln until ctx is canceled or Close is called.
func (s *NativeMVCCServer) Serve(ctx context.Context, ln net.Listener) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !s.registerListener(ln) {
		_ = ln.Close()
		return nil
	}
	defer s.unregisterListener(ln)

	serveDone := make(chan struct{})
	defer close(serveDone)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = s.inner.Serve(ctx, s.pipeLn)
	}()

	go func() {
		select {
		case <-ctx.Done():
			_ = ln.Close()
			_ = s.Close()
		case <-serveDone:
		}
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

// Close stops the server and closes all registered listeners and active client connections.
func (s *NativeMVCCServer) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		listeners := make([]net.Listener, 0, len(s.listeners))
		for ln := range s.listeners {
			listeners = append(listeners, ln)
		}
		conns := make([]net.Conn, 0, len(s.conns))
		for c := range s.conns {
			conns = append(conns, c)
		}
		s.mu.Unlock()
		for _, ln := range listeners {
			_ = ln.Close()
		}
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

type nwFrame struct {
	hdr  nwFrameHeader
	body []byte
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

func nwBuildErrorBody(code uint64, retryable bool, msg string) []byte {
	var payload []byte
	payload = binary.AppendUvarint(payload, code)
	if retryable {
		payload = append(payload, 1)
	} else {
		payload = append(payload, 0)
	}
	payload = nwAppendString(payload, msg)
	return nwAppendSection(nil, nwSecError, 0, payload)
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
	case errors.Is(err, collections.ErrTxnConflict), txn.IsRetryableConflict(err):
		return nwErrCatalogChanged, true
	case errors.Is(err, backenddb.ErrNativeSemanticUnsupported):
		return nwErrUnsupportedFeature, false
	default:
		return nwErrInternal, false
	}
}

type nwMVCCCursor struct {
	collection string
	snapTS     hlc.Timestamp
	records    []collections.DocumentRecord
	pos        int
	hasMoreDB  bool
	lastID     []byte
}

type nwMVCCConnState struct {
	mu         sync.Mutex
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
		if err := nwValidateCollectionName(name); err != nil {
			return "", err
		}
		return name, nil
	case nwCollectionRefTagHandle:
		handle, n, err := nwReadUvarint(raw[1:])
		if err != nil || n != len(raw[1:]) {
			return "", errors.New("gateway: malformed collection handle ref")
		}
		st.mu.Lock()
		name, ok := st.handles[handle]
		st.mu.Unlock()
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

func (s *NativeMVCCServer) injectCatalogVersionStats(ctx context.Context, respBody []byte) []byte {
	rsecs, serr := nwDecodeSections(respBody)
	if serr != nil {
		return respBody
	}
	rawMeta, ok, merr := nwSingletonSection(rsecs, nwSecResponseMeta)
	if merr != nil || !ok {
		return respBody
	}
	statsMap, derr := nwDecodeStringMap(rawMeta)
	if derr != nil {
		return respBody
	}
	if _, hasVer := statsMap["treedb.native_wire.catalog.version"]; hasVer {
		return respBody
	}
	ver, verr := s.handler.ReadCatalogVersion(ctx)
	if verr != nil {
		ver = s.handler.CatalogVersion()
	}
	statsMap["treedb.native_wire.catalog.version"] = strconv.FormatUint(ver, 10)
	return nwAppendSection(nil, nwSecResponseMeta, 0, nwAppendStringMap(nil, statsMap))
}

func (s *NativeMVCCServer) serveConn(ctx context.Context, clientConn net.Conn) {
	connCtx, connCancel := context.WithCancel(ctx)
	pipeClient, pipeServer := net.Pipe()

	if !s.pipeLn.Enqueue(pipeServer) {
		connCancel()
		_ = pipeClient.Close()
		_ = pipeServer.Close()
		return
	}

	st := &nwMVCCConnState{
		handles: make(map[uint64]string),
		cursors: make(map[uint64]*nwMVCCCursor),
	}

	var (
		helloDone atomic.Bool

		writeMu sync.Mutex
		statsMu sync.Mutex
		statsID = make(map[uint64]struct{})

		inFlightMu sync.Mutex
		inFlight   = make(map[uint64]context.CancelFunc)

		pipeWriteCh = make(chan nwFrame, 64)
		writerWG    sync.WaitGroup
		relayWG     sync.WaitGroup
		reqWG       sync.WaitGroup
	)

	writeClient := func(hdr nwFrameHeader, body []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return nwWriteFrame(clientConn, hdr, body)
	}
	writeClientError := func(req nwFrameHeader, code uint64, retryable bool, msg string) error {
		return writeClient(nwFrameHeader{
			Type:      nwFrameError,
			StreamID:  req.StreamID,
			RequestID: req.RequestID,
		}, nwBuildErrorBody(code, retryable, msg))
	}

	// Dedicated pipe writer goroutine so the client-read loop can enqueue
	// forwarded requests and nwFrameCancel frames without blocking on inner
	// server execution.
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for f := range pipeWriteCh {
			if err := nwWriteFrame(pipeClient, f.hdr, f.body); err != nil {
				return
			}
		}
	}()

	// Dedicated response-relay goroutine streaming frames from the embedded
	// nativewire.Server back to clientConn without blocking the read loop.
	relayWG.Add(1)
	go func() {
		defer relayWG.Done()
		for {
			respHdr, respBody, err := nwReadFrame(pipeClient)
			if err != nil {
				return
			}
			if respHdr.Type == nwFrameHelloOK {
				helloDone.Store(true)
			}
			if respHdr.Type == nwFrameResponse {
				statsMu.Lock()
				_, isStats := statsID[respHdr.RequestID]
				if isStats {
					delete(statsID, respHdr.RequestID)
				}
				statsMu.Unlock()
				if isStats {
					respBody = s.injectCatalogVersionStats(connCtx, respBody)
				}
			}
			if err := writeClient(respHdr, respBody); err != nil {
				_ = pipeClient.Close()
				return
			}
		}
	}()

	enqueuePipe := func(hdr nwFrameHeader, body []byte) bool {
		select {
		case pipeWriteCh <- nwFrame{hdr: hdr, body: body}:
			return true
		case <-connCtx.Done():
			return false
		}
	}

	dispatchDirect := func(hdr nwFrameHeader, fn func(context.Context) error) {
		reqCtx, reqCancel := context.WithCancel(connCtx)
		inFlightMu.Lock()
		inFlight[hdr.RequestID] = reqCancel
		inFlightMu.Unlock()

		reqWG.Add(1)
		go func() {
			defer reqWG.Done()
			defer func() {
				inFlightMu.Lock()
				delete(inFlight, hdr.RequestID)
				inFlightMu.Unlock()
				reqCancel()
			}()
			_ = fn(reqCtx)
		}()
	}

	goaway := false
	for {
		hdr, body, err := nwReadFrame(clientConn)
		if err != nil {
			break
		}
		if hdr.Major != nwProtocolMajorV1 || hdr.Minor != nwProtocolMinorV1 {
			_ = writeClientError(hdr, nwErrUnsupportedVersion, false,
				fmt.Sprintf("unsupported protocol version %d.%d", hdr.Major, hdr.Minor))
			break
		}
		if hdr.Flags&nwFrameFlagCompressed != 0 {
			if werr := writeClientError(hdr, nwErrUnsupportedFeature, false, "compressed frames are not negotiated on distributed MVCC nativewire"); werr != nil {
				break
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
			if !enqueuePipe(hdr, body) {
				goto cleanup
			}
		case nwFramePing:
			if !enqueuePipe(hdr, body) {
				goto cleanup
			}
		case nwFrameGoaway:
			goaway = true
			_ = enqueuePipe(hdr, body)
			goto cleanup
		case nwFrameCancel:
			inFlightMu.Lock()
			cancelFn := inFlight[hdr.RequestID]
			inFlightMu.Unlock()
			if cancelFn != nil {
				cancelFn()
			}
			_ = enqueuePipe(hdr, body)
		case nwFrameRequest:
			if !helloDone.Load() {
				if err := writeClientError(hdr, nwErrInvalidCommand, false, "hello required before request"); err != nil {
					goto cleanup
				}
				continue
			}
			sections, derr := nwDecodeSections(body)
			if derr != nil {
				if err := writeClientError(hdr, nwErrMalformedFrame, false, derr.Error()); err != nil {
					goto cleanup
				}
				continue
			}
			rawCmdHdr, ok, herr := nwSingletonSection(sections, nwSecCommandHeader)
			if herr != nil || !ok {
				if err := writeClientError(hdr, nwErrInvalidCommand, false, "missing command header"); err != nil {
					goto cleanup
				}
				continue
			}
			cmdID, cmdVer, _, cerr := nwDecodeCommandHeader(rawCmdHdr)
			if cerr != nil {
				if err := writeClientError(hdr, nwErrInvalidCommand, false, cerr.Error()); err != nil {
					goto cleanup
				}
				continue
			}

			switch cmdID {
			case nwCmdGetMany:
				if cmdVer != 1 {
					if err := writeClientError(hdr, nwErrUnsupportedFeature, false, "typed get_many v2 is not supported on distributed MVCC nativewire"); err != nil {
						goto cleanup
					}
					continue
				}
				dispatchDirect(hdr, func(reqCtx context.Context) error {
					return s.handleGetMany(reqCtx, writeClient, writeClientError, hdr, st, sections)
				})
			case nwCmdOpenScan:
				dispatchDirect(hdr, func(reqCtx context.Context) error {
					return s.handleOpenScan(reqCtx, writeClient, writeClientError, hdr, st, sections)
				})
			case nwCmdCursorNext:
				dispatchDirect(hdr, func(reqCtx context.Context) error {
					return s.handleCursorNext(reqCtx, writeClient, writeClientError, hdr, st, sections)
				})
			case nwCmdCursorClose:
				if err := s.handleCursorClose(writeClient, writeClientError, hdr, st, sections); err != nil {
					goto cleanup
				}
			case nwCmdOpenCollection:
				if err := s.handleOpenCollection(writeClient, writeClientError, hdr, st, sections); err != nil {
					goto cleanup
				}
			case nwCmdCloseCollection:
				if err := s.handleCloseCollection(writeClient, writeClientError, hdr, st, sections); err != nil {
					goto cleanup
				}
			case nwCmdListCollections:
				dispatchDirect(hdr, func(reqCtx context.Context) error {
					return s.handleListCollections(reqCtx, writeClient, writeClientError, hdr)
				})
			case nwCmdStats:
				statsMu.Lock()
				statsID[hdr.RequestID] = struct{}{}
				statsMu.Unlock()
				if !enqueuePipe(hdr, body) {
					goto cleanup
				}
			case nwCmdIndexLookup, nwCmdIndexRange, nwCmdListIndexes,
				nwCmdDenseVectorSearch, nwCmdVectorStatus, nwCmdVectorSearchStrict,
				nwCmdVectorSearchFast, nwCmdVectorPinSnapshot, nwCmdVectorSearchPin,
				nwCmdVectorClosePin, nwCmdVectorInsert, nwCmdVectorReplace, nwCmdVectorDelete:
				if err := writeClientError(hdr, nwErrUnsupportedFeature, false,
					fmt.Sprintf("nativewire command %d is not supported on distributed MVCC store", cmdID)); err != nil {
					goto cleanup
				}
			default:
				if rewritten, changed, rerr := st.rewriteCollectionHandleToName(sections); rerr != nil {
					code, retry := nwErrorCodeFor(rerr)
					if err := writeClientError(hdr, code, retry, rerr.Error()); err != nil {
						goto cleanup
					}
					continue
				} else if changed {
					body = rewritten
				}
				if !enqueuePipe(hdr, body) {
					goto cleanup
				}
			}
		default:
			if err := writeClientError(hdr, nwErrInvalidCommand, false, fmt.Sprintf("unexpected frame type %d", hdr.Type)); err != nil {
				goto cleanup
			}
		}
	}

cleanup:
	close(pipeWriteCh)
	if !goaway {
		connCancel()
		_ = pipeClient.Close()
		_ = pipeServer.Close()
	}
	writerWG.Wait()
	relayWG.Wait()
	connCancel()
	_ = pipeClient.Close()
	_ = pipeServer.Close()
	reqWG.Wait()
}

func nwReadMetaLinearizableSection() []byte {
	return nwAppendStringMap(nil, map[string]string{
		"actual_consistency":        "linearizable",
		"actual_consistency_policy": "linearizable",
	})
}

type nwWriteFrameFn func(hdr nwFrameHeader, body []byte) error
type nwWriteErrFn func(req nwFrameHeader, code uint64, retryable bool, msg string) error

func (s *NativeMVCCServer) handleGetMany(
	ctx context.Context,
	writeClient nwWriteFrameFn,
	writeErr nwWriteErrFn,
	hdr nwFrameHeader,
	st *nwMVCCConnState,
	sections []nwSection,
) error {
	if s.testBeforeReadHook != nil {
		if err := s.testBeforeReadHook(ctx); err != nil {
			code, retry := nwErrorCodeFor(err)
			return writeErr(hdr, code, retry, err.Error())
		}
	}
	rawRef, ok, err := nwSingletonSection(sections, nwSecCollectionRef)
	if err != nil || !ok {
		return writeErr(hdr, nwErrInvalidCommand, false, "get_many missing collection_ref")
	}
	collName, err := st.resolveCollectionRef(rawRef)
	if err != nil {
		code, retry := nwErrorCodeFor(err)
		return writeErr(hdr, code, retry, err.Error())
	}
	rawIDs, ok, err := nwSingletonSection(sections, nwSecDocumentIDs)
	if err != nil || !ok {
		return writeErr(hdr, nwErrInvalidCommand, false, "get_many missing document_ids")
	}
	ids, err := nwDecodeByteVector(rawIDs)
	if err != nil {
		return writeErr(hdr, nwErrInvalidCommand, false, err.Error())
	}
	if rawPolicy, hasPolicy, perr := nwSingletonSection(sections, nwSecConsistencyPolicy); perr != nil {
		return writeErr(hdr, nwErrInvalidCommand, false, perr.Error())
	} else if hasPolicy {
		pol, n, uerr := nwReadUvarint(rawPolicy)
		if uerr != nil || n != len(rawPolicy) || pol < 1 || pol > 4 {
			return writeErr(hdr, nwErrInvalidCommand, false, "invalid consistency_policy")
		}
	}

	docs, present, err := s.handler.GetDocuments(ctx, collName, ids)
	if err != nil {
		code, retry := nwErrorCodeFor(err)
		return writeErr(hdr, code, retry, err.Error())
	}

	presence := make([]byte, (len(present)+7)/8)
	for i, p := range present {
		if p {
			presence[i/8] |= 1 << uint(i%8)
		}
	}
	docsPayload := nwAppendByteVector(nil, docs...)
	metaPayload := nwReadMetaLinearizableSection()
	totalFrameLen := nwFrameHeaderLenV1 +
		nwSectionEnvelopeLen(nwSecPresenceBitmap, len(presence)) +
		nwSectionEnvelopeLen(nwSecDocuments, len(docsPayload)) +
		nwSectionEnvelopeLen(nwSecResponseMeta, len(metaPayload))
	if len(docsPayload) > s.effectiveMaxSectionBytes() || totalFrameLen > s.effectiveMaxFrameBytes() {
		return writeErr(hdr, nwErrResourceExhausted, false,
			fmt.Sprintf("get_many response exceeds max frame/section size (%d > %d)", totalFrameLen, s.effectiveMaxFrameBytes()))
	}
	var body []byte
	body = nwAppendSection(body, nwSecPresenceBitmap, 0, presence)
	body = nwAppendSection(body, nwSecDocuments, 0, docsPayload)
	body = nwAppendSection(body, nwSecResponseMeta, 0, metaPayload)
	return writeClient(nwFrameHeader{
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

func nwUvarintLen(v uint64) int {
	var buf [binary.MaxVarintLen64]byte
	return binary.PutUvarint(buf[:], v)
}

func nwSectionEnvelopeLen(id uint64, payloadLen int) int {
	return nwUvarintLen(id) + 1 + nwUvarintLen(uint64(payloadLen)) + payloadLen
}

func nwSplitScanBatch(
	records []collections.DocumentRecord,
	start, maxItems, maxBytes, maxFrameBytes, maxSectionBytes int,
) (end, totalBytes int, err error) {
	if maxItems <= 0 {
		maxItems = 101
	}
	if maxFrameBytes <= 0 {
		maxFrameBytes = nwMaxFrameBytes
	}
	if maxSectionBytes <= 0 {
		maxSectionBytes = nwMaxSectionBytes
	}
	// Fixed overhead: frame header + cursor_meta (worst-case 32B) + response_meta (~96B).
	metaLen := len(nwReadMetaLinearizableSection())
	fixedFrameOverhead := nwFrameHeaderLenV1 +
		nwSectionEnvelopeLen(nwSecCursorMeta, 32) +
		nwSectionEnvelopeLen(nwSecResponseMeta, metaLen)

	end = start
	idsPayload := 0
	docsPayload := 0
	idsLenTable := 0
	docsLenTable := 0

	for end < len(records) && (end-start) < maxItems {
		rec := records[end]
		recBytes := len(rec.ID) + len(rec.Document)
		nextIDsPayload := idsPayload + len(rec.ID)
		nextDocsPayload := docsPayload + len(rec.Document)
		nextIDsLenTable := idsLenTable + nwUvarintLen(uint64(len(rec.ID)))
		nextDocsLenTable := docsLenTable + nwUvarintLen(uint64(len(rec.Document)))
		count := end - start + 1
		countVarint := nwUvarintLen(uint64(count))

		idsSecLen := countVarint + nextIDsLenTable + nextIDsPayload
		docsSecLen := countVarint + nextDocsLenTable + nextDocsPayload
		frameLen := fixedFrameOverhead +
			nwSectionEnvelopeLen(nwSecDocumentIDs, idsSecLen) +
			nwSectionEnvelopeLen(nwSecDocuments, docsSecLen)

		exceedsFrame := idsSecLen > maxSectionBytes || docsSecLen > maxSectionBytes || frameLen > maxFrameBytes
		exceedsMaxBytes := maxBytes > 0 && end > start && totalBytes+recBytes > maxBytes
		if exceedsFrame || exceedsMaxBytes {
			if end == start && exceedsFrame {
				return start, 0, fmt.Errorf("gateway: scan document exceeds max frame size (%d > %d)", frameLen, maxFrameBytes)
			}
			break
		}
		idsPayload = nextIDsPayload
		docsPayload = nextDocsPayload
		idsLenTable = nextIDsLenTable
		docsLenTable = nextDocsLenTable
		totalBytes += recBytes
		end++
	}
	return end, totalBytes, nil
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

func nwWriteScanBatchResponse(
	writeClient nwWriteFrameFn,
	hdr nwFrameHeader,
	batch []collections.DocumentRecord,
	cursorID uint64,
	totalBytes int,
	hasMore, truncated bool,
) error {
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
	return writeClient(nwFrameHeader{
		Type:      nwFrameResponse,
		StreamID:  hdr.StreamID,
		RequestID: hdr.RequestID,
	}, body)
}

func (s *NativeMVCCServer) handleOpenScan(
	ctx context.Context,
	writeClient nwWriteFrameFn,
	writeErr nwWriteErrFn,
	hdr nwFrameHeader,
	st *nwMVCCConnState,
	sections []nwSection,
) error {
	if s.testBeforeReadHook != nil {
		if err := s.testBeforeReadHook(ctx); err != nil {
			code, retry := nwErrorCodeFor(err)
			return writeErr(hdr, code, retry, err.Error())
		}
	}
	if _, hasFilter, err := nwSingletonSection(sections, nwSecTier1Payload); err != nil {
		return writeErr(hdr, nwErrInvalidCommand, false, err.Error())
	} else if hasFilter {
		return writeErr(hdr, nwErrUnsupportedFeature, false, "filtered open_scan is not supported on distributed MVCC nativewire")
	}
	rawRef, ok, err := nwSingletonSection(sections, nwSecCollectionRef)
	if err != nil || !ok {
		return writeErr(hdr, nwErrInvalidCommand, false, "open_scan missing collection_ref")
	}
	collName, err := st.resolveCollectionRef(rawRef)
	if err != nil {
		code, retry := nwErrorCodeFor(err)
		return writeErr(hdr, code, retry, err.Error())
	}
	maxItems, maxBytes, err := nwDecodeCursorLimits(sections)
	if err != nil {
		return writeErr(hdr, nwErrInvalidCommand, false, err.Error())
	}
	records, hasMoreDB, snapTS, err := s.handler.ScanDocumentsFrom(ctx, collName, nil, hlc.Timestamp{}, s.effectiveScanPageSize())
	if err != nil {
		code, retry := nwErrorCodeFor(err)
		return writeErr(hdr, code, retry, err.Error())
	}
	end, totalBytes, berr := nwSplitScanBatch(records, 0, maxItems, maxBytes, s.effectiveMaxFrameBytes(), s.effectiveMaxSectionBytes())
	if berr != nil {
		return writeErr(hdr, nwErrResourceExhausted, false, berr.Error())
	}
	var cursorID uint64
	hasMore := end < len(records) || hasMoreDB
	if hasMore {
		var lastID []byte
		if len(records) > 0 {
			lastID = bytes.Clone(records[len(records)-1].ID)
		}
		st.mu.Lock()
		st.nextCursor++
		cursorID = st.nextCursor
		st.cursors[cursorID] = &nwMVCCCursor{
			collection: collName,
			snapTS:     snapTS,
			records:    records,
			pos:        end,
			hasMoreDB:  hasMoreDB,
			lastID:     lastID,
		}
		st.mu.Unlock()
	}
	return nwWriteScanBatchResponse(writeClient, hdr, records[:end], cursorID, totalBytes, hasMore, false)
}

func (s *NativeMVCCServer) handleCursorNext(
	ctx context.Context,
	writeClient nwWriteFrameFn,
	writeErr nwWriteErrFn,
	hdr nwFrameHeader,
	st *nwMVCCConnState,
	sections []nwSection,
) error {
	if s.testBeforeReadHook != nil {
		if err := s.testBeforeReadHook(ctx); err != nil {
			code, retry := nwErrorCodeFor(err)
			return writeErr(hdr, code, retry, err.Error())
		}
	}
	rawRef, ok, err := nwSingletonSection(sections, nwSecCursorRef)
	if err != nil || !ok {
		return writeErr(hdr, nwErrInvalidCommand, false, "cursor_next missing cursor_ref")
	}
	cursorID, n, err := nwReadUvarint(rawRef)
	if err != nil || n != len(rawRef) || cursorID == 0 {
		return writeErr(hdr, nwErrInvalidCommand, false, "invalid cursor_ref")
	}
	maxItems, maxBytes, err := nwDecodeCursorLimits(sections)
	if err != nil {
		return writeErr(hdr, nwErrInvalidCommand, false, err.Error())
	}

	st.mu.Lock()
	cur, ok := st.cursors[cursorID]
	if !ok {
		st.mu.Unlock()
		return writeErr(hdr, nwErrCursorNotFound, false, fmt.Sprintf("cursor %d not found", cursorID))
	}
	// Detach cursor while serving this batch so concurrent calls cannot race on cur.
	delete(st.cursors, cursorID)
	st.mu.Unlock()

	if cur.pos >= len(cur.records) && cur.hasMoreDB {
		nextRecs, moreDB, _, ferr := s.handler.ScanDocumentsFrom(ctx, cur.collection, cur.lastID, cur.snapTS, s.effectiveScanPageSize())
		if ferr != nil {
			// Restore cursor on transient error so caller can retry or close.
			st.mu.Lock()
			st.cursors[cursorID] = cur
			st.mu.Unlock()
			code, retry := nwErrorCodeFor(ferr)
			return writeErr(hdr, code, retry, ferr.Error())
		}
		cur.records = nextRecs
		cur.pos = 0
		cur.hasMoreDB = moreDB
		if len(nextRecs) > 0 {
			cur.lastID = bytes.Clone(nextRecs[len(nextRecs)-1].ID)
		}
	}

	end, totalBytes, berr := nwSplitScanBatch(cur.records, cur.pos, maxItems, maxBytes, s.effectiveMaxFrameBytes(), s.effectiveMaxSectionBytes())
	if berr != nil {
		st.mu.Lock()
		st.cursors[cursorID] = cur
		st.mu.Unlock()
		return writeErr(hdr, nwErrResourceExhausted, false, berr.Error())
	}
	batch := cur.records[cur.pos:end]
	cur.pos = end
	hasMore := cur.pos < len(cur.records) || cur.hasMoreDB
	outCursorID := cursorID
	if hasMore {
		st.mu.Lock()
		st.cursors[cursorID] = cur
		st.mu.Unlock()
	} else {
		outCursorID = 0
	}
	return nwWriteScanBatchResponse(writeClient, hdr, batch, outCursorID, totalBytes, hasMore, false)
}

func (s *NativeMVCCServer) handleCursorClose(
	writeClient nwWriteFrameFn,
	writeErr nwWriteErrFn,
	hdr nwFrameHeader,
	st *nwMVCCConnState,
	sections []nwSection,
) error {
	rawRef, ok, err := nwSingletonSection(sections, nwSecCursorRef)
	if err != nil || !ok {
		return writeErr(hdr, nwErrInvalidCommand, false, "cursor_close missing cursor_ref")
	}
	cursorID, n, err := nwReadUvarint(rawRef)
	if err != nil || n != len(rawRef) || cursorID == 0 {
		return writeErr(hdr, nwErrInvalidCommand, false, "invalid cursor_ref")
	}
	st.mu.Lock()
	_, ok = st.cursors[cursorID]
	if ok {
		delete(st.cursors, cursorID)
	}
	st.mu.Unlock()
	if !ok {
		return writeErr(hdr, nwErrCursorNotFound, false, fmt.Sprintf("cursor %d not found", cursorID))
	}
	return writeClient(nwFrameHeader{
		Type:      nwFrameResponse,
		StreamID:  hdr.StreamID,
		RequestID: hdr.RequestID,
	}, nil)
}

func (s *NativeMVCCServer) handleOpenCollection(
	writeClient nwWriteFrameFn,
	writeErr nwWriteErrFn,
	hdr nwFrameHeader,
	st *nwMVCCConnState,
	sections []nwSection,
) error {
	rawRef, ok, err := nwSingletonSection(sections, nwSecCollectionRef)
	if err != nil || !ok {
		return writeErr(hdr, nwErrInvalidCommand, false, "open_collection missing collection_ref")
	}
	name, err := nwDecodeCollectionNameRef(rawRef)
	if err != nil {
		return writeErr(hdr, nwErrInvalidCommand, false, err.Error())
	}
	st.mu.Lock()
	st.nextHandle++
	handle := st.nextHandle
	st.handles[handle] = name
	st.mu.Unlock()
	body := nwAppendSection(nil, nwSecCollectionHandle, 0, binary.AppendUvarint(nil, handle))
	return writeClient(nwFrameHeader{
		Type:      nwFrameResponse,
		StreamID:  hdr.StreamID,
		RequestID: hdr.RequestID,
	}, body)
}

func (s *NativeMVCCServer) handleCloseCollection(
	writeClient nwWriteFrameFn,
	writeErr nwWriteErrFn,
	hdr nwFrameHeader,
	st *nwMVCCConnState,
	sections []nwSection,
) error {
	var handle uint64
	if rawRef, ok, err := nwSingletonSection(sections, nwSecCollectionRef); err == nil && ok {
		if len(rawRef) < 2 || rawRef[0] != nwCollectionRefTagHandle {
			return writeErr(hdr, nwErrInvalidCommand, false, "close_collection requires collection handle ref")
		}
		h, n, uerr := nwReadUvarint(rawRef[1:])
		if uerr != nil || n != len(rawRef[1:]) {
			return writeErr(hdr, nwErrInvalidCommand, false, "invalid collection handle ref")
		}
		handle = h
	} else if rawHandle, ok, err := nwSingletonSection(sections, nwSecCollectionHandle); err == nil && ok {
		h, n, uerr := nwReadUvarint(rawHandle)
		if uerr != nil || n != len(rawHandle) {
			return writeErr(hdr, nwErrInvalidCommand, false, "invalid collection_handle")
		}
		handle = h
	} else {
		return writeErr(hdr, nwErrInvalidCommand, false, "close_collection missing collection handle")
	}
	st.mu.Lock()
	_, ok := st.handles[handle]
	if ok {
		delete(st.handles, handle)
	}
	st.mu.Unlock()
	if !ok {
		return writeErr(hdr, nwErrCollectionNotFound, false, fmt.Sprintf("collection handle %d not found", handle))
	}
	return writeClient(nwFrameHeader{
		Type:      nwFrameResponse,
		StreamID:  hdr.StreamID,
		RequestID: hdr.RequestID,
	}, nil)
}

func (s *NativeMVCCServer) handleListCollections(
	ctx context.Context,
	writeClient nwWriteFrameFn,
	writeErr nwWriteErrFn,
	hdr nwFrameHeader,
) error {
	if s.testBeforeReadHook != nil {
		if err := s.testBeforeReadHook(ctx); err != nil {
			code, retry := nwErrorCodeFor(err)
			return writeErr(hdr, code, retry, err.Error())
		}
	}
	metas, err := s.handler.ListCollections(ctx)
	if err != nil {
		code, retry := nwErrorCodeFor(err)
		return writeErr(hdr, code, retry, err.Error())
	}
	payload := nwAppendByteVector(nil, metas...)
	totalFrameLen := nwFrameHeaderLenV1 + nwSectionEnvelopeLen(nwSecCollectionMeta, len(payload))
	if len(payload) > s.effectiveMaxSectionBytes() || totalFrameLen > s.effectiveMaxFrameBytes() {
		return writeErr(hdr, nwErrResourceExhausted, false,
			fmt.Sprintf("list_collections response exceeds max frame/section size (%d > %d)", totalFrameLen, s.effectiveMaxFrameBytes()))
	}
	body := nwAppendSection(nil, nwSecCollectionMeta, 0, payload)
	return writeClient(nwFrameHeader{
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
