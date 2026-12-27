package gateway

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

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
