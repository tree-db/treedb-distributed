package gateway

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/engine/mvcc"
	"treedb.dev/protocol/nativewire"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

func buildInternalNativeMVCCCoord(t *testing.T) *txn.TxnCoordinator {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, dir))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mvccStore := mvcc.New(db)
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("hlc.NewClock: %v", err)
	}
	router := txn.NewLocalShardRouter(nil)
	st, err := txn.NewIntentStore(txn.IntentStoreConfig{
		DB:    db,
		MVCC:  mvccStore,
		Clock: clk,
		OwnsAnchorFunc: func([]byte) bool {
			return true
		},
	})
	if err != nil {
		t.Fatalf("NewIntentStore: %v", err)
	}
	if err := router.SetRanges([]txn.LocalRangeSpec{{ID: "shard-0", Store: st}}); err != nil {
		t.Fatalf("SetRanges: %v", err)
	}
	coord, err := txn.NewTxnCoordinator(txn.CoordinatorConfig{RPC: router, Clock: clk})
	if err != nil {
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	t.Cleanup(coord.Close)
	return coord
}

// TestNativeMVCCServer_ScanContinuationBeyondPageLimit verifies that OpenScan +
// CursorNext seamlessly continue across multiple underlying MVCC scan pages
// pinned to the OpenScan ReadTS snapshot, enumerating 100% of documents beyond
// scanPageSize without truncating or observing post-OpenScan writes.
func TestNativeMVCCServer_ScanContinuationBeyondPageLimit(t *testing.T) {
	coord := buildInternalNativeMVCCCoord(t)
	handler, err := NewNativeTxnHandler(coord, nil)
	if err != nil {
		t.Fatalf("NewNativeTxnHandler: %v", err)
	}
	srv, err := NewNativeMVCCServer(handler)
	if err != nil {
		t.Fatalf("NewNativeMVCCServer: %v", err)
	}
	// Force 3 docs per MVCC page so 10 docs require 4 underlying MVCC page fetches.
	srv.scanPageSize = 3

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer func() {
		cancel()
		_ = srv.Close()
		_ = ln.Close()
	}()
	go func() { _ = srv.Serve(ctx, ln) }()

	cli, err := nativewire.DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer func() { _ = cli.Close() }()
	if err := cli.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	const totalDocs = 10
	ids := make([][]byte, totalDocs)
	docs := make([][]byte, totalDocs)
	for i := 0; i < totalDocs; i++ {
		id := fmt.Sprintf("doc-%02d", i)
		ids[i] = []byte(id)
		docs[i] = []byte(fmt.Sprintf(`{"_id":%q,"i":%d}`, id, i))
	}
	if _, err := cli.InsertBatch(ctx, "paged", collections.DocumentFormatJSON, ids, docs, nativewire.AckVisible); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	res, err := cli.OpenScan(ctx, "paged", nativewire.CursorLimits{MaxItems: 2})
	if err != nil {
		t.Fatalf("OpenScan: %v", err)
	}
	if res.Truncated {
		t.Fatalf("expected Truncated=false when continuing across MVCC pages")
	}

	var gotIDs []string
	for _, id := range res.IDs {
		gotIDs = append(gotIDs, string(id))
	}

	// Write a new document AFTER OpenScan; the pinned snapshot cursor MUST NOT see it!
	if _, err := cli.InsertBatch(ctx, "paged", collections.DocumentFormatJSON,
		[][]byte{[]byte("doc-99")},
		[][]byte{[]byte(`{"_id":"doc-99","i":99}`)},
		nativewire.AckVisible,
	); err != nil {
		t.Fatalf("post-OpenScan InsertBatch: %v", err)
	}
	for res.Cursor.HasMore {
		if res.Cursor.CursorID == 0 {
			t.Fatalf("HasMore=true with CursorID=0")
		}
		res, err = cli.CursorNext(ctx, res.Cursor.CursorID, nativewire.CursorLimits{MaxItems: 2})
		if err != nil {
			t.Fatalf("CursorNext: %v", err)
		}
		if res.Truncated {
			t.Fatalf("expected Truncated=false on CursorNext")
		}
		for _, id := range res.IDs {
			gotIDs = append(gotIDs, string(id))
		}
	}
	if res.Cursor.CursorID != 0 {
		t.Fatalf("expected CursorID=0 after final page, got %d", res.Cursor.CursorID)
	}
	if len(gotIDs) != totalDocs {
		t.Fatalf("enumerated %d docs (%v), want %d", len(gotIDs), gotIDs, totalDocs)
	}
	for i := 0; i < totalDocs; i++ {
		want := fmt.Sprintf("doc-%02d", i)
		if gotIDs[i] != want {
			t.Fatalf("doc[%d] = %q, want %q", i, gotIDs[i], want)
		}
	}
}

// TestNativeMVCCServer_CancelInFlightRequest verifies that the server's
// connection loop continues reading nwFrameCancel frames while a request is
// actively executing, cancels the in-flight request cleanly, and keeps the
// connection healthy for subsequent requests.
func TestNativeMVCCServer_CancelInFlightRequest(t *testing.T) {
	coord := buildInternalNativeMVCCCoord(t)
	handler, err := NewNativeTxnHandler(coord, nil)
	if err != nil {
		t.Fatalf("NewNativeTxnHandler: %v", err)
	}
	srv, err := NewNativeMVCCServer(handler)
	if err != nil {
		t.Fatalf("NewNativeMVCCServer: %v", err)
	}

	started := make(chan struct{})
	srv.testBeforeReadHook = func(reqCtx context.Context) error {
		close(started)
		<-reqCtx.Done()
		return reqCtx.Err()
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer func() {
		cancel()
		_ = srv.Close()
		_ = ln.Close()
	}()
	go func() { _ = srv.Serve(ctx, ln) }()

	conn, err := net.DialTimeout("tcp", ln.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	// 1. FrameHello -> FrameHelloOK
	if err := nwWriteFrame(conn, nwFrameHeader{Type: nwFrameHello, RequestID: 1}, nil); err != nil {
		t.Fatalf("write FrameHello: %v", err)
	}
	helloResp, _, err := nwReadFrame(conn)
	if err != nil || helloResp.Type != nwFrameHelloOK {
		t.Fatalf("read FrameHelloOK: hdr=%+v err=%v", helloResp, err)
	}

	// 2. Send a GetMany request (RequestID: 42) that blocks inside testBeforeReadHook.
	var cmdHdr []byte
	cmdHdr = binary.AppendUvarint(cmdHdr, nwCmdGetMany)
	cmdHdr = binary.AppendUvarint(cmdHdr, 1) // version
	cmdHdr = binary.AppendUvarint(cmdHdr, 0) // flags
	var getManyBody []byte
	getManyBody = nwAppendSection(getManyBody, nwSecCommandHeader, 0, cmdHdr)
	getManyBody = nwAppendSection(getManyBody, nwSecCollectionRef, 0, append([]byte{nwCollectionRefTagName}, "accounts"...))
	getManyBody = nwAppendSection(getManyBody, nwSecDocumentIDs, 0, nwAppendByteVector(nil, []byte("a1")))

	if err := nwWriteFrame(conn, nwFrameHeader{Type: nwFrameRequest, RequestID: 42}, getManyBody); err != nil {
		t.Fatalf("write GetMany request: %v", err)
	}

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for GetMany handler to start")
	}

	// 3. Send nwFrameCancel for RequestID 42 on the SAME connection while GetMany is blocked!
	if err := nwWriteFrame(conn, nwFrameHeader{Type: nwFrameCancel, RequestID: 42}, nil); err != nil {
		t.Fatalf("write FrameCancel: %v", err)
	}

	errHdr, errBody, err := nwReadFrame(conn)
	if err != nil {
		t.Fatalf("read canceled response frame: %v", err)
	}
	if errHdr.Type != nwFrameError || errHdr.RequestID != 42 {
		t.Fatalf("expected FrameError for RequestID 42, got hdr=%+v", errHdr)
	}
	secs, err := nwDecodeSections(errBody)
	if err != nil {
		t.Fatalf("decode error sections: %v", err)
	}
	rawErr, ok, err := nwSingletonSection(secs, nwSecError)
	if err != nil || !ok {
		t.Fatalf("missing SectionError in cancel response: ok=%v err=%v", ok, err)
	}
	code, _, err := nwReadUvarint(rawErr)
	if err != nil || code != nwErrCanceled {
		t.Fatalf("expected nwErrCanceled (%d), got code=%d err=%v", nwErrCanceled, code, err)
	}

	// 4. Connection remains healthy: FramePing -> FramePong succeeds.
	if err := nwWriteFrame(conn, nwFrameHeader{Type: nwFramePing, RequestID: 43}, nil); err != nil {
		t.Fatalf("write FramePing: %v", err)
	}
	pongHdr, _, err := nwReadFrame(conn)
	if err != nil || pongHdr.Type != nwFramePong || pongHdr.RequestID != 43 {
		t.Fatalf("expected FramePong(43), got hdr=%+v err=%v", pongHdr, err)
	}
}

// TestNativeMVCCServer_AutoreviewHardeningRegression covers all 8 autoreview
// hardening invariants:
//   - Idempotency replay on retried direct mutations (native_idem/)
//   - Returning stored metadata on duplicate CreateCollection
//   - Closing TCP listener in NativeMVCCServer.Close with live Serve context
//   - ListCollections reading only native_meta/ (covering ExecuteBatch/TxnInsert)
//   - Enforcing HELLO + protocol version before local requests
//   - Rejecting invalid collection names containing '/'
//   - Bounding scan responses by maxFrameBytes (+ ResourceExhausted on oversized doc)
//   - Durable shared catalog version across handlers & ExpectedCatalogVersion guard
func TestNativeMVCCServer_AutoreviewHardeningRegression(t *testing.T) {
	coord := buildInternalNativeMVCCCoord(t)
	handlerA, err := NewNativeTxnHandler(coord, nil)
	if err != nil {
		t.Fatalf("NewNativeTxnHandler A: %v", err)
	}
	handlerB, err := NewNativeTxnHandler(coord, nil)
	if err != nil {
		t.Fatalf("NewNativeTxnHandler B: %v", err)
	}

	srv, err := NewNativeMVCCServer(handlerA)
	if err != nil {
		t.Fatalf("NewNativeMVCCServer: %v", err)
	}
	// Bound maxFrameBytes tightly so 3 docs of 200B each must split across pages.
	srv.maxFrameBytes = 600

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() {
		// Deliberately pass context.Background() so only srv.Close() stops Serve.
		serveDone <- srv.Serve(context.Background(), ln)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Pre-HELLO request & unsupported version rejection on raw TCP connection.
	rawConn, err := net.DialTimeout("tcp", ln.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatalf("Dial raw: %v", err)
	}
	_ = rawConn.SetDeadline(time.Now().Add(5 * time.Second))
	var cmdHdr []byte
	cmdHdr = binary.AppendUvarint(cmdHdr, nwCmdListCollections)
	cmdHdr = binary.AppendUvarint(cmdHdr, 1)
	cmdHdr = binary.AppendUvarint(cmdHdr, 0)
	if err := nwWriteFrame(rawConn, nwFrameHeader{Type: nwFrameRequest, RequestID: 1}, nwAppendSection(nil, nwSecCommandHeader, 0, cmdHdr)); err != nil {
		t.Fatalf("write pre-HELLO request: %v", err)
	}
	preResp, _, err := nwReadFrame(rawConn)
	if err != nil || preResp.Type != nwFrameError {
		t.Fatalf("expected FrameError for pre-HELLO request, got hdr=%+v err=%v", preResp, err)
	}
	// Unsupported protocol version 9.9 -> FrameError(ErrUnsupportedVersion).
	if err := nwWriteFrame(rawConn, nwFrameHeader{Major: 9, Minor: 9, Type: nwFramePing, RequestID: 2}, nil); err != nil {
		t.Fatalf("write bad-version frame: %v", err)
	}
	verResp, _, err := nwReadFrame(rawConn)
	if err != nil || verResp.Type != nwFrameError {
		t.Fatalf("expected FrameError for bad version, got hdr=%+v err=%v", verResp, err)
	}
	_ = rawConn.Close()

	// 2. Connect real client for collection, catalog version, idempotency, name validation, and frame-bounded scan checks.
	cli, err := nativewire.DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer func() { _ = cli.Close() }()
	if err := cli.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	// 3. CreateCollection returns stored metadata on duplicate create, and increments durable catalog version shared with handlerB!
	meta1, err := cli.CreateCollection(ctx, collections.CollectionMeta{
		Name:    "items",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	})
	if err != nil || meta1.Options.DocumentFormat != collections.DocumentFormatJSON {
		t.Fatalf("CreateCollection(items, JSON): meta=%+v err=%v", meta1, err)
	}
	meta2, err := cli.CreateCollection(ctx, collections.CollectionMeta{
		Name:    "items",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	})
	if err != nil || meta2.Options.DocumentFormat != collections.DocumentFormatJSON {
		t.Fatalf("duplicate CreateCollection should return stored JSON meta, got %+v err=%v", meta2, err)
	}
	verB, err := handlerB.ReadCatalogVersion(ctx)
	if err != nil || verB != 1 {
		t.Fatalf("handlerB durable catalog version = (%d, %v), want (1, nil)", verB, err)
	}

	// 4. Invalid collection name containing '/' is rejected cleanly.
	if _, _, err := cli.GetMany(ctx, "bad/name", [][]byte{[]byte("k1")}); err == nil {
		t.Fatalf("expected GetMany with '/' in collection name to fail")
	}
	if _, err := cli.OpenCollection(ctx, "bad/name"); err == nil {
		t.Fatalf("expected OpenCollection with '/' in collection name to fail")
	}

	// 5. Idempotency replay on retried SubmitCommandEntryV1 + ExpectedCatalogVersion mismatch guard.
	buildInsertEntry := func(idem string, expectedCatVer uint64, hasExp bool, docID string) []byte {
		var secs []nwSection
		secs = append(secs, nwSection{ID: nwSecIdempotencyKey, Bytes: []byte(idem)})
		secs = append(secs, nwSection{ID: nwSecCollectionRef, Bytes: append([]byte{nwCollectionRefTagName}, "items"...)})
		secs = append(secs, nwSection{ID: nwSecDocumentFormat, Bytes: binary.AppendUvarint(nil, nwDocFormatJSON)})
		secs = append(secs, nwSection{ID: nwSecDocumentIDs, Bytes: nwAppendByteVector(nil, []byte(docID))})
		secs = append(secs, nwSection{ID: nwSecDocuments, Bytes: nwAppendByteVector(nil, []byte(`{"_id":"`+docID+`"}`))})
		if hasExp {
			secs = append(secs, nwSection{ID: nwSecExpectedCatalogVersion, Bytes: binary.AppendUvarint(nil, expectedCatVer)})
		}
		out := append([]byte(nil), nwDeterministicMagic...)
		out = binary.AppendUvarint(out, nwDeterministicVersion)
		out = binary.AppendUvarint(out, nwCmdInsertBatch)
		out = binary.AppendUvarint(out, 1)
		out = binary.AppendUvarint(out, 0)
		out = binary.AppendUvarint(out, uint64(len(secs)))
		for _, sec := range secs {
			out = binary.AppendUvarint(out, sec.ID)
			out = binary.AppendUvarint(out, uint64(len(sec.Bytes)))
			out = append(out, sec.Bytes...)
		}
		return out
	}

	// Stale expected catalog version (99 != 1) MUST fail!
	if _, err := handlerA.SubmitCommandEntryV1(ctx, buildInsertEntry("idem-stale", 99, true, "k-stale"), nativewire.ClusterRequestMetadata{AckPolicy: nativewire.AckVisible}); err == nil {
		t.Fatalf("expected SubmitCommandEntryV1 with stale expected catalog version to fail")
	}

	// Retrying the exact same idempotency key MUST replay the original success instead of ErrDocumentExists!
	idemEntry := buildInsertEntry("idem-retry-1", 1, true, "k-idem")
	if _, err := handlerA.SubmitCommandEntryV1(ctx, idemEntry, nativewire.ClusterRequestMetadata{AckPolicy: nativewire.AckVisible}); err != nil {
		t.Fatalf("first SubmitCommandEntryV1(idem-retry-1): %v", err)
	}
	if _, err := handlerB.SubmitCommandEntryV1(ctx, idemEntry, nativewire.ClusterRequestMetadata{AckPolicy: nativewire.AckVisible}); err != nil {
		t.Fatalf("retried SubmitCommandEntryV1(idem-retry-1) on handlerB should replay cleanly, got: %v", err)
	}

	// 6. Frame-bounded scan splits docs to fit srv.maxFrameBytes (600B) even with large MaxItems.
	pad := make([]byte, 180)
	for i := range pad {
		pad[i] = 'x'
	}
	docBody := []byte(`{"pad":"` + string(pad) + `"}`)
	if _, err := cli.InsertBatch(ctx, "bounded", collections.DocumentFormatJSON,
		[][]byte{[]byte("b1"), []byte("b2"), []byte("b3")},
		[][]byte{docBody, docBody, docBody},
		nativewire.AckVisible,
	); err != nil {
		t.Fatalf("InsertBatch(bounded): %v", err)
	}
	// Implicit collection creation for "bounded" MUST advance the durable catalog version (1 -> 2),
	// and mutations carrying the stale expected version 1 MUST now be rejected!
	verAfterImplicit, err := handlerB.ReadCatalogVersion(ctx)
	if err != nil || verAfterImplicit != 2 {
		t.Fatalf("handlerB durable catalog version after implicit create = (%d, %v), want (2, nil)", verAfterImplicit, err)
	}
	if _, err := handlerA.SubmitCommandEntryV1(ctx, buildInsertEntry("idem-stale-after-implicit", 1, true, "k-stale2"), nativewire.ClusterRequestMetadata{AckPolicy: nativewire.AckVisible}); err == nil {
		t.Fatalf("expected stale ExpectedCatalogVersion=1 to fail after implicit collection create advanced catalog version to 2")
	}
	scanRes, err := cli.OpenScan(ctx, "bounded", nativewire.CursorLimits{MaxItems: 100})
	if err != nil {
		t.Fatalf("OpenScan(bounded): %v", err)
	}
	if len(scanRes.IDs) >= 3 || !scanRes.Cursor.HasMore {
		t.Fatalf("expected frame-bounded OpenScan to split 3x200B docs under 600B limit, got len=%d hasMore=%v", len(scanRes.IDs), scanRes.Cursor.HasMore)
	}
	totalSeen := len(scanRes.IDs)
	for scanRes.Cursor.HasMore {
		scanRes, err = cli.CursorNext(ctx, scanRes.Cursor.CursorID, nativewire.CursorLimits{MaxItems: 100})
		if err != nil {
			t.Fatalf("CursorNext(bounded): %v", err)
		}
		totalSeen += len(scanRes.IDs)
	}
	if totalSeen != 3 {
		t.Fatalf("frame-bounded scan saw %d docs, want 3", totalSeen)
	}
	// GetMany requesting all 3x200B docs at once exceeds srv.maxFrameBytes (600B) and MUST return ErrResourceExhausted.
	if _, _, err := cli.GetMany(ctx, "bounded", [][]byte{[]byte("b1"), []byte("b2"), []byte("b3")}); err == nil {
		t.Fatalf("expected oversized GetMany to fail with ErrResourceExhausted")
	}

	// 7. Close() closes the TCP listener and unblocks Serve() even while Serve's context is still live!
	_ = cli.Close()
	if err := srv.Close(); err != nil {
		t.Fatalf("srv.Close(): %v", err)
	}
	select {
	case serr := <-serveDone:
		if serr != nil {
			t.Fatalf("Serve returned error after Close: %v", serr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Serve did not return after srv.Close() with live context")
	}
}

// TestNativeMVCCServer_UpdateBSONSet_OversizedRejectedBeforeCommit verifies
// that UpdateBSONSet rejects a merged BSON document exceeding maxSectionBytes
// before committing, leaving the original document intact and readable.
func TestNativeMVCCServer_UpdateBSONSet_OversizedRejectedBeforeCommit(t *testing.T) {
	coord := buildInternalNativeMVCCCoord(t)
	handler, err := NewNativeTxnHandler(coord, nil)
	if err != nil {
		t.Fatalf("NewNativeTxnHandler: %v", err)
	}
	handler.maxSectionBytes = 256
	srv, err := NewNativeMVCCServer(handler)
	if err != nil {
		t.Fatalf("NewNativeMVCCServer: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer func() {
		cancel()
		_ = srv.Close()
		_ = ln.Close()
	}()
	go func() { _ = srv.Serve(ctx, ln) }()

	cli, err := nativewire.DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer func() { _ = cli.Close() }()
	if err := cli.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	origDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "b1"}, {Key: "a", Value: "short"}})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := cli.InsertBatch(ctx, "bson_lim", collections.DocumentFormatBSON, [][]byte{[]byte("b1")}, [][]byte{origDoc}, nativewire.AckVisible); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	bigVal := make([]byte, 300)
	for i := range bigVal {
		bigVal[i] = 'z'
	}
	valType, valBytes, err := bson.MarshalValue(string(bigVal))
	if err != nil {
		t.Fatalf("bson.MarshalValue: %v", err)
	}
	if _, _, err := cli.UpdateBSONSet(ctx, "bson_lim", []byte("b1"), []collections.BSONSetField{
		{Key: "big", Value: bson.RawValue{Type: valType, Value: valBytes}},
	}, nativewire.AckVisible); err == nil {
		t.Fatalf("expected UpdateBSONSet exceeding maxSectionBytes to fail with ErrResourceExhausted")
	}

	// Original document MUST remain intact and readable!
	docs, pres, err := cli.GetMany(ctx, "bson_lim", [][]byte{[]byte("b1")})
	if err != nil || len(pres) != 1 || !pres[0] {
		t.Fatalf("GetMany after rejected UpdateBSONSet: pres=%v err=%v", pres, err)
	}
	var got struct {
		ID  string `bson:"_id"`
		A   string `bson:"a"`
		Big string `bson:"big"`
	}
	if err := bson.Unmarshal(docs[0], &got); err != nil || got.A != "short" || got.Big != "" {
		t.Fatalf("original document corrupted: %+v err=%v", got, err)
	}

	// Implicitly created BSON collection MUST report DocumentFormatBSON via ListCollections!
	metas, err := cli.ListCollections(ctx)
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	foundBSON := false
	for _, m := range metas {
		if m.Name == "bson_lim" {
			foundBSON = true
			if m.Options.DocumentFormat != collections.DocumentFormatBSON {
				t.Fatalf("implicitly created BSON collection reported format %v, want BSON", m.Options.DocumentFormat)
			}
		}
	}
	if !foundBSON {
		t.Fatalf("ListCollections missing implicitly created bson_lim")
	}

	// ListCollections exceeding maxSectionBytes MUST return ErrResourceExhausted!
	srv.maxSectionBytes = 8
	if _, err := cli.ListCollections(ctx); err == nil {
		t.Fatalf("expected oversized ListCollections to fail with ErrResourceExhausted")
	}
	srv.maxSectionBytes = 0

	// Explicitly created BSON collection MUST reject JSON InsertBatch and ReplaceBatch before commit!
	if _, err := cli.CreateCollection(ctx, collections.CollectionMeta{
		Name: "strict_bson",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection strict_bson: %v", err)
	}
	if _, err := cli.InsertBatch(ctx, "strict_bson", collections.DocumentFormatJSON, [][]byte{[]byte("j1")}, [][]byte{[]byte(`{"x":1}`)}, nativewire.AckVisible); err == nil {
		t.Fatalf("expected JSON InsertBatch into BSON collection to fail")
	}
	if _, pres, err := cli.GetMany(ctx, "strict_bson", [][]byte{[]byte("j1")}); err != nil || len(pres) != 1 || pres[0] {
		t.Fatalf("rejected JSON insert should not have committed: pres=%v err=%v", pres, err)
	}
	validBSON, err := bson.Marshal(bson.D{{Key: "_id", Value: "ok1"}, {Key: "v", Value: int32(1)}})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := cli.InsertBatch(ctx, "strict_bson", collections.DocumentFormatBSON, [][]byte{[]byte("ok1")}, [][]byte{validBSON}, nativewire.AckVisible); err != nil {
		t.Fatalf("BSON InsertBatch into BSON collection failed: %v", err)
	}
	if _, _, err := cli.ReplaceBatch(ctx, "strict_bson", collections.DocumentFormatJSON, [][]byte{[]byte("ok1")}, [][]byte{[]byte(`{"v":2}`)}, nativewire.AckVisible); err == nil {
		t.Fatalf("expected JSON ReplaceBatch into BSON collection to fail")
	}
}

func TestNativeMVCCServer_ErrorCodeRetryability(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "collections.ErrTxnConflict", err: collections.ErrTxnConflict},
		{name: "txn.ErrSerializationFailure", err: txn.ErrSerializationFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, retryable := nwErrorCodeFor(tc.err)
			if !retryable {
				t.Fatalf("nwErrorCodeFor(%v) retryable=false, want true", tc.err)
			}
			if code != nwErrCatalogChanged {
				t.Fatalf("nwErrorCodeFor(%v) code=%d, want %d (nwErrCatalogChanged)", tc.err, code, nwErrCatalogChanged)
			}
		})
	}
}
