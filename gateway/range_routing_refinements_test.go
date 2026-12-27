package gateway_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/protocol/mongo_gateway/wire"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type partialPlacementHostProvider struct {
	*rangeGatewayHostProvider
	nodeID        string
	raftID        uint64
	selfURL       string
	peerURLs      map[string][]string
	forwardClient *http.Client
}

func (p *partialPlacementHostProvider) NodeID() string      { return p.nodeID }
func (p *partialPlacementHostProvider) RaftNodeID() uint64  { return p.raftID }
func (p *partialPlacementHostProvider) SelfHTTPURL() string { return p.selfURL }
func (p *partialPlacementHostProvider) ForwardHTTPClient() *http.Client {
	if p.forwardClient != nil {
		return p.forwardClient
	}
	return http.DefaultClient
}
func (p *partialPlacementHostProvider) PrimaryCandidates(_ context.Context, partitionID string, _ bool) ([]string, error) {
	return append([]string(nil), p.peerURLs[partitionID]...), nil
}

func TestRangeRouter_CustomNativeKeyExtractorEmbeddedInEnvelopeAndForwardFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Two-range layout split at "m":
	//   range-1: ["", "m") -> covers collection name "alpha"
	//   range-2: ["m", "") -> covers custom routing key "z/override"
	store := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(store)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	initDesc, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	})
	if err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}

	// Node B owns range-2 (right), Node A owns range-1 (left).
	nodeA := &partialPlacementHostProvider{
		rangeGatewayHostProvider: newRangeGatewayHostProvider(t),
		nodeID:                   "node-a",
		raftID:                   1,
		peerURLs:                 make(map[string][]string),
	}
	t.Cleanup(nodeA.CloseAll)

	nodeB := &partialPlacementHostProvider{
		rangeGatewayHostProvider: newRangeGatewayHostProvider(t),
		nodeID:                   "node-b",
		raftID:                   2,
		peerURLs:                 make(map[string][]string),
	}
	t.Cleanup(nodeB.CloseAll)

	// Split in directory: range-1 = ["", "m") epoch 2, range-2 = ["m", "") epoch 2.
	leftDesc, rightDesc, _, err := dir.CommitSplitDescriptors(ctx, initDesc.RangeID, initDesc.RangeEpoch, []byte("m"), 2)
	if err != nil {
		t.Fatalf("CommitSplitDescriptors: %v", err)
	}

	if _, err := nodeA.mountRange(ctx, leftDesc); err != nil {
		t.Fatalf("nodeA mount range-1: %v", err)
	}
	if _, err := nodeB.mountRange(ctx, rightDesc); err != nil {
		t.Fatalf("nodeB mount range-2: %v", err)
	}

	// Expose Node A and Node B HTTP forwarding endpoints.
	cacheA := rangedir.NewRangeCache(dir)
	rrA, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    cacheA,
		Provider: nodeA,
		// Custom KeyExtractor places collection "alpha" onto range-2 ("z/override")!
		KeyExtractor: func(_ []byte, _ nativewire.ClusterRequestMetadata) []byte {
			return []byte("z/override")
		},
	})
	if err != nil {
		t.Fatalf("NewRangeRouter A: %v", err)
	}

	cacheB := rangedir.NewRangeCache(dir)
	rrB, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    cacheB,
		Provider: nodeB,
	})
	if err != nil {
		t.Fatalf("NewRangeRouter B: %v", err)
	}

	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == gateway.ForwardHTTPPath {
			rrA.BaseRouter().HandleGatewayForwardHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	}))
	defer srvA.Close()

	var capturedPayload []byte
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == gateway.ForwardHTTPPath {
			raw, _ := io.ReadAll(r.Body)
			var req struct {
				PayloadB64 string `json:"payload_b64"`
			}
			if json.Unmarshal(raw, &req) == nil {
				capturedPayload, _ = base64.StdEncoding.DecodeString(req.PayloadB64)
			}
			r.Body = io.NopCloser(bytes.NewReader(raw))
			rrB.BaseRouter().HandleGatewayForwardHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	}))
	defer srvB.Close()

	nodeA.selfURL = srvA.URL
	nodeB.selfURL = srvB.URL
	nodeA.peerURLs[rightDesc.PartitionID()] = []string{srvB.URL}

	// Capture a real nativewire CreateCollection("alpha") CommandEntryV1 and
	// submit it via rrA (whose KeyExtractor routes "alpha" -> "z/override" on range-2)!
	capSub := &capturingNativeSubmitter{mgr: nodeA.CollectionManager()}
	nativeSrvA := nativewire.NewServer(nativewire.ServerOptions{
		Collections:      nodeA.CollectionManager(),
		Backend:          nodeA.CollectionBackend(),
		ClusterSubmitter: capSub,
	})
	defer func() { _ = nativeSrvA.Close() }()

	nativeClient, cleanupClient, err := nativewire.NewInProcessClient(ctx, nativeSrvA)
	if err != nil {
		t.Fatalf("NewInProcessClient: %v", err)
	}
	defer cleanupClient()
	if err := nativeClient.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	createCtx := nativewire.WithIdempotencyKey(ctx, []byte("idem-alpha-1"))
	if _, err := nativeClient.CreateCollection(createCtx, collections.CollectionMeta{
		Name:    "alpha",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection(alpha) capture: %v", err)
	}
	if len(capSub.entries) == 0 {
		t.Fatal("expected captured CommandEntryV1")
	}

	if _, err := rrA.SubmitCommandEntryV1(ctx, capSub.entries[0], nativewire.ClusterRequestMetadata{}); err != nil {
		t.Fatalf("SubmitCommandEntryV1 with custom KeyExtractor: %v", err)
	}

	// Verify the replicated envelope embedded "z/override" and ExtractPayloadRoutingKey returns it.
	if len(capturedPayload) == 0 {
		t.Fatal("expected forwarded payload to be captured on Node B")
	}
	gotKey, ok := gateway.ExtractPayloadRoutingKey(capturedPayload)
	if !ok || string(gotKey) != "z/override" {
		t.Fatalf("ExtractPayloadRoutingKey = (%q, %v), want (\"z/override\", true)", gotKey, ok)
	}

	// Verify that sending the SAME payload to Node A (range-1, ["", "m")) is REJECTED
	// with 409 range_epoch_mismatch even when caller spoofs fwd.RoutingKey = "alpha"!
	spoofBody, _ := json.Marshal(map[string]any{
		"partition_id":   leftDesc.PartitionID(),
		"idem_key":       "idem-spoof-1",
		"payload_b64":    base64.StdEncoding.EncodeToString(capturedPayload),
		"expected_epoch": leftDesc.RangeEpoch,
		"routing_key":    []byte("alpha"), // spoofed to match range-1!
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srvA.URL+gateway.ForwardHTTPPath, bytes.NewReader(spoofBody))
	if err != nil {
		t.Fatalf("build spoof req: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-TreeDB-Gateway-Hop", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do spoof req: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("spoofed wrong-range forward status = %d, want 409 Conflict", resp.StatusCode)
	}
}

func TestRangeRouter_PartialPlacementScopedAndUnscopedReadBarriers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(store)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	initDesc, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	})
	if err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}
	leftDesc, rightDesc, _, err := dir.CommitSplitDescriptors(ctx, initDesc.RangeID, initDesc.RangeEpoch, []byte("m"), 2)
	if err != nil {
		t.Fatalf("CommitSplitDescriptors: %v", err)
	}

	nodeA := &partialPlacementHostProvider{
		rangeGatewayHostProvider: newRangeGatewayHostProvider(t),
		nodeID:                   "node-a",
		raftID:                   1,
		peerURLs:                 make(map[string][]string),
	}
	t.Cleanup(nodeA.CloseAll)

	nodeB := &partialPlacementHostProvider{
		rangeGatewayHostProvider: newRangeGatewayHostProvider(t),
		nodeID:                   "node-b",
		raftID:                   2,
		peerURLs:                 make(map[string][]string),
	}
	t.Cleanup(nodeB.CloseAll)

	if _, err := nodeA.mountRange(ctx, leftDesc); err != nil {
		t.Fatalf("mount left on nodeA: %v", err)
	}
	if _, err := nodeB.mountRange(ctx, rightDesc); err != nil {
		t.Fatalf("mount right on nodeB: %v", err)
	}

	cacheA := rangedir.NewRangeCache(dir)
	rrA, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{Cache: cacheA, Provider: nodeA})
	if err != nil {
		t.Fatalf("NewRangeRouter A: %v", err)
	}
	cacheB := rangedir.NewRangeCache(dir)
	rrB, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{Cache: cacheB, Provider: nodeB})
	if err != nil {
		t.Fatalf("NewRangeRouter B: %v", err)
	}

	var remoteBarrierCalls int
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == gateway.ForwardReadBarrierHTTPPath {
			remoteBarrierCalls++
			rrB.BaseRouter().HandleGatewayReadBarrierHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	}))
	defer srvB.Close()

	nodeA.selfURL = "http://node-a.local"
	nodeB.selfURL = srvB.URL
	nodeA.peerURLs[rightDesc.PartitionID()] = []string{srvB.URL}

	// 1. Scoped read targeting local range-1 ("alpha") must NOT call Node B!
	if _, err := rrA.CoordinateScopedRead(ctx, []byte("alpha"), nativewire.ClusterReadRequest{
		Policy: nativewire.ConsistencyLinearizable,
	}); err != nil {
		t.Fatalf("CoordinateScopedRead(local alpha): %v", err)
	}
	if remoteBarrierCalls != 0 {
		t.Fatalf("local scoped read triggered %d remote barrier calls, want 0", remoteBarrierCalls)
	}

	// 2. Scoped read targeting nonlocal range-2 ("zeta") forwards to Node B and succeeds!
	if _, err := rrA.CoordinateScopedRead(ctx, []byte("zeta"), nativewire.ClusterReadRequest{
		Policy: nativewire.ConsistencyLinearizable,
	}); err != nil {
		t.Fatalf("CoordinateScopedRead(remote zeta): %v", err)
	}
	if remoteBarrierCalls != 1 {
		t.Fatalf("remote scoped read triggered %d remote barrier calls, want 1", remoteBarrierCalls)
	}

	// 3. Unscoped read still fences BOTH range-1 (locally) and range-2 (remotely on Node B)!
	if _, err := rrA.CoordinateRead(ctx, nativewire.ClusterReadRequest{
		Policy: nativewire.ConsistencyLinearizable,
	}); err != nil {
		t.Fatalf("CoordinateRead(unscoped): %v", err)
	}
	if remoteBarrierCalls != 2 {
		t.Fatalf("unscoped read triggered %d remote barrier calls, want 2", remoteBarrierCalls)
	}
}

func TestMongoReadBarrierConn_SurfacesCommandErrorInsteadOfDroppingConn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Empty directory + no peers -> CoordinateRead will fail.
	store := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(store)
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	if _, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	}); err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}

	nodeA := &partialPlacementHostProvider{
		rangeGatewayHostProvider: newRangeGatewayHostProvider(t),
		nodeID:                   "node-a",
		raftID:                   1,
		peerURLs:                 make(map[string][]string),
	}
	t.Cleanup(nodeA.CloseAll)

	// Intentionally do NOT mount range-1 and provide NO peers so CoordinateRead fails!
	rr, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    rangedir.NewRangeCache(dir),
		Provider: nodeA,
	})
	if err != nil {
		t.Fatalf("NewRangeRouter: %v", err)
	}

	ps, err := gateway.StartRangeProtocolServers(ctx, rr, gateway.ProtocolConfig{
		MongoAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("StartRangeProtocolServers: %v", err)
	}
	defer func() { _ = ps.Close(context.Background()) }()

	conn, err := net.DialTimeout("tcp", ps.MongoAddr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial mongo: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	// Send an OP_MSG find command.
	cmdDoc, err := bson.Marshal(bson.D{
		{Key: "find", Value: "users"},
		{Key: "$db", Value: "test"},
	})
	if err != nil {
		t.Fatalf("marshal find: %v", err)
	}
	reqFrame, err := wire.AppendMsgMessage(nil, 42, 0, 0, wire.Document(cmdDoc))
	if err != nil {
		t.Fatalf("AppendMsgMessage: %v", err)
	}
	if _, err := conn.Write(reqFrame); err != nil {
		t.Fatalf("write find frame: %v", err)
	}

	// Expect a structured Mongo OP_MSG command error reply (ok: 0, code: 10107),
	// NOT an abrupt EOF!
	hdr, body, err := wire.ReadMessage(conn, 1<<20)
	if err != nil {
		t.Fatalf("expected Mongo error reply, got read err: %v", err)
	}
	if hdr.OpCode != wire.OpMsg || hdr.ResponseTo != 42 {
		t.Fatalf("unexpected reply header: %+v", hdr)
	}
	msg, err := wire.ParseMsg(body)
	if err != nil {
		t.Fatalf("ParseMsg: %v", err)
	}
	var replyDoc struct {
		OK       float64 `bson:"ok"`
		Code     int32   `bson:"code"`
		CodeName string  `bson:"codeName"`
		ErrMsg   string  `bson:"errmsg"`
	}
	if err := bson.Unmarshal(msg.Body, &replyDoc); err != nil {
		t.Fatalf("unmarshal reply doc: %v", err)
	}
	if replyDoc.OK != 0 || replyDoc.Code != 10107 || replyDoc.ErrMsg == "" {
		t.Fatalf("unexpected mongo error reply: %+v", replyDoc)
	}
	_ = binary.LittleEndian // keep import clean if needed
	_ = replication.Watermark{}
}
