package gateway_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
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
	nodeA.selfURL = "http://node-a.local"

	// 1. Scoped read targeting local range-1 ("alpha") MUST succeed even though
	// unrelated range-2 is NOT mounted on Node A!
	if _, err := rrA.CoordinateScopedRead(ctx, []byte("alpha"), nativewire.ClusterReadRequest{
		Policy: nativewire.ConsistencyLinearizable,
	}); err != nil {
		t.Fatalf("CoordinateScopedRead(local alpha): %v", err)
	}

	// 2. Scoped read targeting unmounted range-2 ("zeta") MUST fail closed so
	// local DB never serves missing/stale data while claiming linearizability!
	if _, err := rrA.CoordinateScopedRead(ctx, []byte("zeta"), nativewire.ClusterReadRequest{
		Policy: nativewire.ConsistencyLinearizable,
	}); !errors.Is(err, virtuallog.ErrNoActiveLoglet) {
		t.Fatalf("CoordinateScopedRead(unmounted zeta) err = %v, want ErrNoActiveLoglet", err)
	}

	// 3. Unscoped read MUST fail closed on partial-placement Node A because
	// full-coverage fencing requires all active ranges to be mounted locally.
	if _, err := rrA.CoordinateRead(ctx, nativewire.ClusterReadRequest{
		Policy: nativewire.ConsistencyLinearizable,
	}); !errors.Is(err, virtuallog.ErrNoActiveLoglet) {
		t.Fatalf("CoordinateRead(unscoped) err = %v, want ErrNoActiveLoglet", err)
	}
}

func TestMongoReadBarrierConn_PartialPlacementAndCustomKeyExtractor(t *testing.T) {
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
	leftDesc, _, _, err := dir.CommitSplitDescriptors(ctx, initDesc.RangeID, initDesc.RangeEpoch, []byte("m"), 2)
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

	// Mount ONLY range-1 ["", "m") on Node A; leave range-2 ["m", "") unmounted.
	if _, err := nodeA.mountRange(ctx, leftDesc); err != nil {
		t.Fatalf("mount left on nodeA: %v", err)
	}

	sendMongoCmd := func(t *testing.T, conn net.Conn, reqID int32, doc bson.D) (ok float64, code int32, errmsg string) {
		t.Helper()
		cmdDoc, err := bson.Marshal(doc)
		if err != nil {
			t.Fatalf("marshal cmd: %v", err)
		}
		frame, err := wire.AppendMsgMessage(nil, reqID, 0, 0, wire.Document(cmdDoc))
		if err != nil {
			t.Fatalf("AppendMsgMessage: %v", err)
		}
		if _, err := conn.Write(frame); err != nil {
			t.Fatalf("write cmd: %v", err)
		}
		hdr, body, err := wire.ReadMessage(conn, 1<<20)
		if err != nil {
			t.Fatalf("ReadMessage: %v", err)
		}
		if hdr.OpCode != wire.OpMsg || hdr.ResponseTo != reqID {
			t.Fatalf("unexpected header: %+v", hdr)
		}
		msg, err := wire.ParseMsg(body)
		if err != nil {
			t.Fatalf("ParseMsg: %v", err)
		}
		var reply struct {
			OK     float64 `bson:"ok"`
			Code   int32   `bson:"code"`
			ErrMsg string  `bson:"errmsg"`
		}
		if err := bson.Unmarshal(msg.Body, &reply); err != nil {
			t.Fatalf("unmarshal reply: %v", err)
		}
		return reply.OK, reply.Code, reply.ErrMsg
	}

	// Case A: default routing (KeyExtractor == nil) scopes Mongo reads by
	// "$db.<coll>" (matching mongo_gateway's gatewayCollectionName):
	// - "app.alpha" (mounted range-1 ["", "m")) succeeds!
	// - "zdb.alpha" (unmounted range-2 ["m", "")) fails closed with a Mongo
	//   command error while keeping the TCP connection alive!
	// - "aggregate" on "app.alpha" MUST NOT be single-collection scoped (so
	//   $lookup foreign collections are fenced) -> fails closed on unmounted range-2!
	rrDefault, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    rangedir.NewRangeCache(dir),
		Provider: nodeA,
	})
	if err != nil {
		t.Fatalf("NewRangeRouter default: %v", err)
	}
	psDefault, err := gateway.StartRangeProtocolServers(ctx, rrDefault, gateway.ProtocolConfig{
		MongoAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("StartRangeProtocolServers default: %v", err)
	}
	defer func() { _ = psDefault.Close(context.Background()) }()

	connDef, err := net.DialTimeout("tcp", psDefault.MongoAddr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial default mongo: %v", err)
	}
	defer func() { _ = connDef.Close() }()
	_ = connDef.SetDeadline(time.Now().Add(5 * time.Second))

	if ok, code, msg := sendMongoCmd(t, connDef, 10, bson.D{{Key: "find", Value: "alpha"}, {Key: "$db", Value: "app"}}); ok != 1 {
		t.Fatalf("default find(app.alpha) failed: ok=%v code=%d msg=%q", ok, code, msg)
	}
	if ok, code, msg := sendMongoCmd(t, connDef, 11, bson.D{{Key: "find", Value: "alpha"}, {Key: "$db", Value: "zdb"}}); ok != 0 || code != 10107 || msg == "" {
		t.Fatalf("default find(zdb.alpha) = (ok=%v, code=%d, msg=%q), want command error (0, 10107)", ok, code, msg)
	}
	if ok, code, msg := sendMongoCmd(t, connDef, 12, bson.D{{Key: "aggregate", Value: "alpha"}, {Key: "pipeline", Value: bson.A{}}, {Key: "cursor", Value: bson.D{}}, {Key: "$db", Value: "app"}}); ok != 0 || code != 10107 || msg == "" {
		t.Fatalf("default aggregate(app.alpha) = (ok=%v, code=%d, msg=%q), want all-range barrier error (0, 10107)", ok, code, msg)
	}
	// Verify connection stayed alive after surfacing command errors!
	if ok, code, msg := sendMongoCmd(t, connDef, 13, bson.D{{Key: "find", Value: "alpha"}, {Key: "$db", Value: "app"}}); ok != 1 {
		t.Fatalf("follow-up find(app.alpha) after error failed: ok=%v code=%d msg=%q", ok, code, msg)
	}

	// Case B: custom KeyExtractor != nil MUST NOT scope Mongo read barriers by
	// collection name; even find(app.alpha) triggers all-range fencing and fails
	// closed on unmounted range-2!
	rrCustom, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    rangedir.NewRangeCache(dir),
		Provider: nodeA,
		KeyExtractor: func(_ []byte, _ nativewire.ClusterRequestMetadata) []byte {
			return []byte("z/custom")
		},
	})
	if err != nil {
		t.Fatalf("NewRangeRouter custom: %v", err)
	}
	psCustom, err := gateway.StartRangeProtocolServers(ctx, rrCustom, gateway.ProtocolConfig{
		MongoAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("StartRangeProtocolServers custom: %v", err)
	}
	defer func() { _ = psCustom.Close(context.Background()) }()

	connCust, err := net.DialTimeout("tcp", psCustom.MongoAddr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial custom mongo: %v", err)
	}
	defer func() { _ = connCust.Close() }()
	_ = connCust.SetDeadline(time.Now().Add(5 * time.Second))

	if ok, code, msg := sendMongoCmd(t, connCust, 20, bson.D{{Key: "find", Value: "alpha"}, {Key: "$db", Value: "app"}}); ok != 0 || code != 10107 || msg == "" {
		t.Fatalf("custom KeyExtractor find(app.alpha) = (ok=%v, code=%d, msg=%q), want all-range barrier error (0, 10107)", ok, code, msg)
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
