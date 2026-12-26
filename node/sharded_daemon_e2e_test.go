package node

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/protocol/mongo_gateway/wire"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestMultiRangeConfigValidation(t *testing.T) {
	baseDir := t.TempDir()

	invalidCases := []struct {
		name string
		cfg  NodeConfig
	}{
		{
			name: "cloud_hot_rejected",
			cfg: NodeConfig{
				Mode:       ModeCloudHot,
				NodeID:     1,
				DataDir:    filepath.Join(baseDir, "ch"),
				MultiRange: true,
			},
		},
		{
			name: "cloud_cold_rejected",
			cfg: NodeConfig{
				Mode:       ModeCloudCold,
				NodeID:     1,
				DataDir:    filepath.Join(baseDir, "cc"),
				MultiRange: true,
			},
		},
		{
			name: "query_only_rejected",
			cfg: NodeConfig{
				Mode:       ModeSelfHosted,
				Role:       RoleQueryOnly,
				NodeID:     1,
				DataDir:    filepath.Join(baseDir, "qo"),
				MultiRange: true,
			},
		},
		{
			name: "controlplane_url_rejected",
			cfg: NodeConfig{
				Mode:               ModeSelfHosted,
				NodeID:             1,
				ControlPlaneNodeID: "1",
				ControlPlaneURL:    "http://127.0.0.1:7300",
				DataDir:            filepath.Join(baseDir, "cp"),
				MultiRange:         true,
			},
		},
		{
			name: "legacy_p2p_addr_rejected",
			cfg: NodeConfig{
				Mode:       ModeSelfHosted,
				NodeID:     1,
				DataDir:    filepath.Join(baseDir, "p2p"),
				MultiRange: true,
				P2PAddr:    "127.0.0.1:9001",
			},
		},
		{
			name: "legacy_p2p_snapshot_url_rejected",
			cfg: NodeConfig{
				Mode:           ModeSelfHosted,
				NodeID:         1,
				DataDir:        filepath.Join(baseDir, "snap"),
				MultiRange:     true,
				P2PSnapshotURL: "http://127.0.0.1:9002",
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.cfg.withDefaultsAndValidate()
			if !errors.Is(err, virtuallog.ErrInvalidConfig) {
				t.Fatalf("%s: expected ErrInvalidConfig, got %v", tc.name, err)
			}
		})
	}

	t.Run("valid_defaults_and_empty_partition_allowed", func(t *testing.T) {
		norm, err := (NodeConfig{
			Mode:       ModeSelfHosted,
			NodeID:     1,
			DataDir:    filepath.Join(baseDir, "ok"),
			MultiRange: true,
		}).withDefaultsAndValidate()
		if err != nil {
			t.Fatalf("withDefaultsAndValidate: %v", err)
		}
		if norm.P2PStreamAddr != "127.0.0.1:0" {
			t.Fatalf("P2PStreamAddr = %q, want 127.0.0.1:0", norm.P2PStreamAddr)
		}
		if norm.P2PAddr != "" {
			t.Fatalf("P2PAddr = %q, want empty in multi-range mode", norm.P2PAddr)
		}
	})

	t.Run("disabled_multi_range_returns_501", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		n, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p0",
			Epoch:              1,
			DataDir:            filepath.Join(baseDir, "single"),
			HTTPAddr:           "127.0.0.1:0",
			RaftAddr:           "127.0.0.1:0",
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
		})
		if err != nil {
			t.Fatalf("NewNode single-partition: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		client := &http.Client{Timeout: 5 * time.Second}
		for _, tc := range []struct {
			method string
			path   string
			body   string
		}{
			{http.MethodGet, "/v1/ranges", ""},
			{http.MethodPost, "/v1/ranges/split", `{"range_id":1}`},
			{http.MethodPost, "/v1/ranges/merge", `{"left_range_id":1,"right_range_id":2}`},
		} {
			req, err := http.NewRequestWithContext(ctx, tc.method, n.HTTPURL()+tc.path, strings.NewReader(tc.body))
			if err != nil {
				t.Fatalf("build req %s %s: %v", tc.method, tc.path, err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("do %s %s: %v", tc.method, tc.path, err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusNotImplemented {
				t.Fatalf("%s %s: status=%d, want 501", tc.method, tc.path, resp.StatusCode)
			}
		}
	})
}

func TestRangeManager_SplitAndRetireMergedRightPreservesKeys(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "node-1",
		DataDir:          filepath.Join(t.TempDir(), "rm"),
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		TickInterval:     10 * time.Millisecond,
		ElectionTick:     8,
		HeartbeatTick:    1,
		PollInterval:     10 * time.Millisecond,
		ApplyFuncFactory: makeRangeTestApplyFunc,
		CanBatchApply:    canBatchKVCommand,
	})
	if err != nil {
		t.Fatalf("NewRangeManager: %v", err)
	}
	defer func() { _ = rm.Close() }()

	dir, err := rangedir.NewDirectory(controlplane.NewMemoryStore())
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
	h1, err := rm.MountRange(ctx, MountRangeConfig{
		Descriptor: initDesc,
		Role:       virtuallog.RolePrimary,
	})
	if err != nil {
		t.Fatalf("MountRange(1): %v", err)
	}

	put := func(h *virtuallog.PartitionHost, key, val string) {
		t.Helper()
		payload, err := encodeKVCommand(kvOpPut, key, []byte(val))
		if err != nil {
			t.Fatalf("encodeKVCommand(%s): %v", key, err)
		}
		if _, err := h.Propose(ctx, "k-"+key, payload, nil); err != nil {
			t.Fatalf("Propose(%s): %v", key, err)
		}
	}
	put(h1, "a1", "va1")
	put(h1, "z1", "vz1")

	cache := rangedir.NewRangeCache(dir)
	sc, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
		Directory: dir,
		Cache:     cache,
		Registry:  rm,
	})
	if err != nil {
		t.Fatalf("NewSplitCoordinator: %v", err)
	}

	splitOut, err := sc.AdminSplit(ctx, 1, []byte("m"))
	if err != nil {
		t.Fatalf("AdminSplit: %v", err)
	}
	if splitOut.Right.RangeID != 2 {
		t.Fatalf("split right range_id = %d, want 2", splitOut.Right.RangeID)
	}
	h2 := rm.HostByPartitionID("range-2")
	if h2 == nil {
		t.Fatalf("HostByPartitionID(range-2) = nil after BootSplitRight")
	}
	put(h1, "a2", "va2")
	put(h2, "z2", "vz2")

	mergeOut, err := sc.AdminMerge(ctx, 1, 2)
	if err != nil {
		t.Fatalf("AdminMerge: %v", err)
	}
	if mergeOut.RetiredRight != 2 || rm.Host(2) != nil || rm.RangeCount() != 1 {
		t.Fatalf("unexpected post-merge state: outcome=%+v host2=%v count=%d", mergeOut, rm.Host(2), rm.RangeCount())
	}

	// Verify RetireMergedRight preserved ALL user keys across both merged halves!
	for k, want := range map[string]string{"a1": "va1", "a2": "va2", "z1": "vz1", "z2": "vz2"} {
		got, gerr := rm.DB().Get([]byte(k))
		if gerr != nil || string(got) != want {
			t.Fatalf("post-merge SharedDB key %q: got=%q err=%v want=%q", k, string(got), gerr, want)
		}
	}
}

func TestShardedDaemon_3NodeMultiProtocolSplitMergeAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Pre-allocate distinct loopback ports for 3 nodes (HTTP, Raft, P2PStream, PG, Mongo, Native).
	ports := reserveLoopbackAddrs(t, 18)
	httpAddrs := []string{ports[0], ports[1], ports[2]}
	raftAddrs := []string{ports[3], ports[4], ports[5]}
	streamAddrs := []string{ports[6], ports[7], ports[8]}
	pgAddrs := []string{ports[9], ports[10], ports[11]}
	mongoAddrs := []string{ports[12], ports[13], ports[14]}
	nativeAddrs := []string{ports[15], ports[16], ports[17]}

	peers := map[uint64]string{
		1: raftAddrs[0],
		2: raftAddrs[1],
		3: raftAddrs[2],
	}
	peerStreamAddrs := map[uint64]string{
		1: streamAddrs[0],
		2: streamAddrs[1],
		3: streamAddrs[2],
	}
	peerHTTPAddrs := map[uint64]string{
		1: "http://" + httpAddrs[0],
		2: "http://" + httpAddrs[1],
		3: "http://" + httpAddrs[2],
	}

	dataDirs := []string{
		filepath.Join(t.TempDir(), "node-1"),
		filepath.Join(t.TempDir(), "node-2"),
		filepath.Join(t.TempDir(), "node-3"),
	}

	startCluster := func() []*Node {
		nodes := make([]*Node, 3)
		for i := 0; i < 3; i++ {
			id := uint64(i + 1)
			n, err := NewNode(ctx, NodeConfig{
				Mode:                  ModeSelfHosted,
				NodeID:                id,
				DataDir:               dataDirs[i],
				MultiRange:            true,
				HTTPAddr:              httpAddrs[i],
				RaftAddr:              raftAddrs[i],
				P2PStreamAddr:         streamAddrs[i],
				PGAddr:                pgAddrs[i],
				MongoAddr:             mongoAddrs[i],
				NativeAddr:            nativeAddrs[i],
				Peers:                 peers,
				PeerStreamAddrs:       peerStreamAddrs,
				PeerHTTPAddrs:         peerHTTPAddrs,
				TickInterval:          10 * time.Millisecond,
				ElectionTick:          8,
				HeartbeatTick:         1,
				PollInterval:          15 * time.Millisecond,
				DisableWALSync:        true,
				WANLanes:              true,
				WANMaxBulkBytesPerSec: 64 << 20,
			})
			if err != nil {
				for j := 0; j < i; j++ {
					_ = nodes[j].Close(context.Background())
				}
				t.Fatalf("NewNode(%d): %v", id, err)
			}
			nodes[i] = n
		}
		return nodes
	}

	nodes := startCluster()
	closeCluster := func(ns []*Node) {
		for _, n := range ns {
			if n != nil {
				if err := n.Close(context.Background()); err != nil {
					t.Errorf("Node(%d).Close: %v", n.cfg.NodeID, err)
				}
			}
		}
	}
	defer func() { closeCluster(nodes) }()

	httpClient := &http.Client{Timeout: 10 * time.Second}

	// Wait for initial Range 1 bootstrap & all 3 nodes to mount Range 1.
	waitRangeCount := func(ns []*Node, want int) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			allOK := true
			for _, n := range ns {
				st, err := n.Status()
				if err != nil || !st.MultiRange || st.RangeCount != want {
					allOK = false
					break
				}
			}
			if allOK {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		for _, n := range ns {
			st, _ := n.Status()
			t.Logf("node %d status: %+v metaLeader=%d", n.cfg.NodeID, st, n.MetaRaftStore().LeaderID())
		}
		t.Fatalf("timed out waiting for all 3 nodes to reach RangeCount=%d", want)
	}
	waitRangeCount(nodes, 1)

	// Verify NodeStatus fields & GET /v1/ranges.
	for _, n := range nodes {
		st, err := n.Status()
		if err != nil {
			t.Fatalf("Status node %d: %v", n.cfg.NodeID, err)
		}
		if !st.MultiRange || st.RangeCount != 1 || st.P2PStreamAddr == "" || st.RaftAddr == "" || !st.WANLanes {
			t.Fatalf("unexpected NodeStatus on node %d: %+v", n.cfg.NodeID, st)
		}
	}

	getRanges := func(baseURL string) rangesListResponse {
		t.Helper()
		resp, err := httpClient.Get(baseURL + "/v1/ranges")
		if err != nil {
			t.Fatalf("GET %s/v1/ranges: %v", baseURL, err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s/v1/ranges status=%d body=%s", baseURL, resp.StatusCode, string(body))
		}
		var out rangesListResponse
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("decode /v1/ranges: %v body=%s", err, string(body))
		}
		return out
	}

	putKV := func(baseURL, key, val string) string {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, baseURL+"/kv/"+key, strings.NewReader(val))
		if err != nil {
			t.Fatalf("build PUT %s: %v", key, err)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("PUT %s: %v", key, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT %s status=%d body=%s", key, resp.StatusCode, string(body))
		}
		return resp.Header.Get("X-TreeDB-Range-ID")
	}

	getKV := func(baseURL, key string) (string, string) {
		t.Helper()
		resp, err := httpClient.Get(baseURL + "/kv/" + key + "?consistency=linearizable")
		if err != nil {
			t.Fatalf("GET %s: %v", key, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d body=%s", key, resp.StatusCode, string(body))
		}
		return string(body), resp.Header.Get("X-TreeDB-Range-ID")
	}

	initialRanges := getRanges(nodes[0].HTTPURL())
	if len(initialRanges.Ranges) != 1 || initialRanges.Ranges[0].RangeID != 1 {
		t.Fatalf("initial /v1/ranges = %+v, want [range 1]", initialRanges)
	}

	// 1. Pre-split KV writes across both sides of "kv/m".
	putKV(nodes[0].HTTPURL(), "alpha-01", "val-alpha-01")
	putKV(nodes[1].HTTPURL(), "delta-01", "val-delta-01")
	putKV(nodes[2].HTTPURL(), "zeta-01", "val-zeta-01")
	putKV(nodes[0].HTTPURL(), "omega-01", "val-omega-01")

	// Find the MetaRaft leader and a non-leader node.
	var metaLeader, metaFollower *Node
	for _, n := range nodes {
		if n.MetaRaftStore().IsLeader() {
			metaLeader = n
		} else if metaFollower == nil {
			metaFollower = n
		}
	}
	if metaLeader == nil || metaFollower == nil {
		t.Fatalf("expected both MetaRaft leader and follower (leader=%v follower=%v)", metaLeader, metaFollower)
	}

	// 2. pgwire writes + DIST-2 SET LOCALITY DDL on MetaRaft leader.
	pgc := dialNodePGTest(t, metaLeader.PGAddr())
	if res := pgc.SimpleQuery(`CREATE TABLE orders (id TEXT PRIMARY KEY, qty BIGINT)`); res.err != nil {
		_ = pgc.Close()
		t.Fatalf("pgwire CREATE TABLE: %v", res.err)
	}
	if res := pgc.SimpleQuery(`INSERT INTO orders (id, qty) VALUES ('ord-a1', 10)`); res.err != nil {
		_ = pgc.Close()
		t.Fatalf("pgwire INSERT ord-a1: %v", res.err)
	}
	if res := pgc.SimpleQuery(`INSERT INTO orders (id, qty) VALUES ('ord-z1', 20)`); res.err != nil {
		_ = pgc.Close()
		t.Fatalf("pgwire INSERT ord-z1: %v", res.err)
	}
	if res := pgc.SimpleQuery(`ALTER TABLE orders SET LOCALITY REGIONAL BY ROW`); res.err != nil {
		_ = pgc.Close()
		t.Fatalf("pgwire DIST-2 SET LOCALITY DDL: %v", res.err)
	}
	_ = pgc.Close()

	// Verify DIST-2 placement policy committed into embedded MetaRaftStore!
	metaState, _, err := metaLeader.MetaRaftStore().Load(ctx)
	if err != nil {
		t.Fatalf("MetaRaftStore.Load after SET LOCALITY: %v", err)
	}
	pol, ok := metaState.PlacementPolicies["orders"]
	if !ok || pol == nil || pol.Mode != controlplane.PlacementModeRegionalByRow {
		t.Fatalf("expected orders placement policy REGIONAL_BY_ROW in MetaRaftStore, got %+v", metaState.PlacementPolicies)
	}

	// 3. mongo_gateway writes.
	mgc := dialNodeMongoTest(t, nodes[1].MongoAddr())
	if resp, err := mgc.RunCommand(bson.D{
		{Key: "insert", Value: "events"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "evt-a1"}, {Key: "n", Value: int64(1)}},
			bson.D{{Key: "_id", Value: "evt-z1"}, {Key: "n", Value: int64(2)}},
		}},
		{Key: "$db", Value: "app"},
	}); err != nil || !nodeMongoRespOK(resp) {
		_ = mgc.Close()
		t.Fatalf("mongo insert pre-split: err=%v resp=%s", err, resp.String())
	}
	_ = mgc.Close()

	// 4. Verify validation rejects bad split requests.
	for _, badBody := range []string{
		`{"range_id":0,"split_key":"kv/m"}`,
		`{"range_id":1,"split_key":"kv/m","split_key_hex":"6b762f6d"}`,
	} {
		resp, err := httpClient.Post(metaLeader.HTTPURL()+"/v1/ranges/split", "application/json", strings.NewReader(badBody))
		if err != nil {
			t.Fatalf("POST bad split %s: %v", badBody, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("POST bad split %s: status=%d want 400", badBody, resp.StatusCode)
		}
	}

	// 5. POST /v1/ranges/split sent to a FOLLOWER (proving transparent forwarding to MetaRaft leader!).
	splitResp, err := httpClient.Post(metaFollower.HTTPURL()+"/v1/ranges/split", "application/json", strings.NewReader(`{"range_id":1,"split_key":"kv/m"}`))
	if err != nil {
		t.Fatalf("POST /v1/ranges/split via follower: %v", err)
	}
	splitRaw, _ := io.ReadAll(splitResp.Body)
	_ = splitResp.Body.Close()
	if splitResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/ranges/split status=%d body=%s", splitResp.StatusCode, string(splitRaw))
	}
	var splitOutcome rangedir.SplitOutcome
	if err := json.Unmarshal(splitRaw, &splitOutcome); err != nil {
		t.Fatalf("decode SplitOutcome: %v body=%s", err, string(splitRaw))
	}
	if splitOutcome.Left.RangeID != 1 || splitOutcome.Right.RangeID != 2 {
		t.Fatalf("unexpected SplitOutcome: %+v", splitOutcome)
	}

	// Verify ALL 3 NODES mount Range 2 via follower reconciler!
	waitRangeCount(nodes, 2)
	for _, n := range nodes {
		if n.RangeManager().Host(1) == nil || n.RangeManager().Host(2) == nil {
			t.Fatalf("node %d missing mounted range 1 or 2 after split", n.cfg.NodeID)
		}
	}

	// Verify cross-range reads & writes across BOTH ranges!
	rLeft := putKV(nodes[2].HTTPURL(), "beta-02", "val-beta-02")
	rRight := putKV(nodes[1].HTTPURL(), "sigma-02", "val-sigma-02")
	if rLeft != "1" {
		t.Fatalf("PUT beta-02 routed to range %q, want 1", rLeft)
	}
	if rRight != "2" {
		t.Fatalf("PUT sigma-02 routed to range %q, want 2", rRight)
	}

	for _, n := range nodes {
		if v, rid := getKV(n.HTTPURL(), "alpha-01"); v != "val-alpha-01" || rid != "1" {
			t.Fatalf("node %d alpha-01: v=%q rid=%q", n.cfg.NodeID, v, rid)
		}
		if v, rid := getKV(n.HTTPURL(), "beta-02"); v != "val-beta-02" || rid != "1" {
			t.Fatalf("node %d beta-02: v=%q rid=%q", n.cfg.NodeID, v, rid)
		}
		if v, rid := getKV(n.HTTPURL(), "zeta-01"); v != "val-zeta-01" || rid != "2" {
			t.Fatalf("node %d zeta-01: v=%q rid=%q", n.cfg.NodeID, v, rid)
		}
		if v, rid := getKV(n.HTTPURL(), "sigma-02"); v != "val-sigma-02" || rid != "2" {
			t.Fatalf("node %d sigma-02: v=%q rid=%q", n.cfg.NodeID, v, rid)
		}
	}

	// Post-split pgwire + mongo writes.
	pgc2 := dialNodePGTest(t, nodes[2].PGAddr())
	if res := pgc2.SimpleQuery(`INSERT INTO orders (id, qty) VALUES ('ord-m2', 30)`); res.err != nil {
		_ = pgc2.Close()
		t.Fatalf("pgwire post-split INSERT: %v", res.err)
	}
	qres := pgc2.SimpleQuery(`SELECT id, qty FROM orders ORDER BY id`)
	_ = pgc2.Close()
	if qres.err != nil || len(qres.rows) != 3 {
		t.Fatalf("pgwire post-split SELECT: rows=%v err=%v", qres.rows, qres.err)
	}

	// 6. POST /v1/ranges/merge via FOLLOWER -> merges Range 1 + Range 2 cleanly!
	mergeResp, err := httpClient.Post(metaFollower.HTTPURL()+"/v1/ranges/merge", "application/json", strings.NewReader(`{"left_range_id":1,"right_range_id":2}`))
	if err != nil {
		t.Fatalf("POST /v1/ranges/merge: %v", err)
	}
	mergeRaw, _ := io.ReadAll(mergeResp.Body)
	_ = mergeResp.Body.Close()
	if mergeResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/ranges/merge status=%d body=%s", mergeResp.StatusCode, string(mergeRaw))
	}
	var mergeOutcome rangedir.MergeOutcome
	if err := json.Unmarshal(mergeRaw, &mergeOutcome); err != nil {
		t.Fatalf("decode MergeOutcome: %v body=%s", err, string(mergeRaw))
	}
	if mergeOutcome.Merged.RangeID != 1 || mergeOutcome.RetiredRight != 2 {
		t.Fatalf("unexpected MergeOutcome: %+v", mergeOutcome)
	}

	// Verify ALL 3 NODES converge back to RangeCount == 1 WITHOUT losing any right-half keys!
	waitRangeCount(nodes, 1)
	for _, n := range nodes {
		if n.RangeManager().Host(2) != nil {
			t.Fatalf("node %d still has retired range 2 mounted", n.cfg.NodeID)
		}
		for k, want := range map[string]string{
			"alpha-01": "val-alpha-01",
			"beta-02":  "val-beta-02",
			"delta-01": "val-delta-01",
			"zeta-01":  "val-zeta-01",
			"sigma-02": "val-sigma-02",
			"omega-01": "val-omega-01",
		} {
			if got, rid := getKV(n.HTTPURL(), k); got != want || rid != "1" {
				t.Fatalf("post-merge node %d key %q: got=%q rid=%q want=%q", n.cfg.NodeID, k, got, rid, want)
			}
		}
	}

	// 7. Auto-estimate split_key (omitted in request) -> proves EstimateRangeSplitKey AND monotonic RangeID (3, never reusing retired 2)!
	autoSplitResp, err := httpClient.Post(metaLeader.HTTPURL()+"/v1/ranges/split", "application/json", strings.NewReader(`{"range_id":1}`))
	if err != nil {
		t.Fatalf("POST auto /v1/ranges/split: %v", err)
	}
	autoSplitRaw, _ := io.ReadAll(autoSplitResp.Body)
	_ = autoSplitResp.Body.Close()
	if autoSplitResp.StatusCode != http.StatusOK {
		t.Fatalf("POST auto /v1/ranges/split status=%d body=%s", autoSplitResp.StatusCode, string(autoSplitRaw))
	}
	var autoOutcome rangedir.SplitOutcome
	if err := json.Unmarshal(autoSplitRaw, &autoOutcome); err != nil {
		t.Fatalf("decode auto SplitOutcome: %v", err)
	}
	if autoOutcome.Right.RangeID != 3 {
		t.Fatalf("expected monotonic child RangeID=3 (never reusing retired 2), got %d", autoOutcome.Right.RangeID)
	}
	waitRangeCount(nodes, 2)
	putKV(nodes[0].HTTPURL(), "post-auto-split", "durable-after-restart")

	// 8. Full 3-node close & restart recovery!
	closeCluster(nodes)
	nodes = nil

	nodes = startCluster()
	waitRangeCount(nodes, 2)

	restartedRanges := getRanges(nodes[0].HTTPURL())
	if len(restartedRanges.Ranges) != 2 || restartedRanges.Ranges[0].RangeID != 1 || restartedRanges.Ranges[1].RangeID != 3 {
		t.Fatalf("restarted /v1/ranges = %+v, want [1, 3]", restartedRanges.Ranges)
	}

	// Verify ALL committed KV keys, SQL rows, Mongo docs, and DIST-2 placement policy survived full 3-node restart!
	for _, n := range nodes {
		for k, want := range map[string]string{
			"alpha-01":        "val-alpha-01",
			"beta-02":         "val-beta-02",
			"zeta-01":         "val-zeta-01",
			"sigma-02":        "val-sigma-02",
			"post-auto-split": "durable-after-restart",
		} {
			if got, _ := getKV(n.HTTPURL(), k); got != want {
				t.Fatalf("restarted node %d key %q: got=%q want=%q", n.cfg.NodeID, k, got, want)
			}
		}
	}

	pgRestart := dialNodePGTest(t, nodes[0].PGAddr())
	qRestart := pgRestart.SimpleQuery(`SELECT id, qty FROM orders ORDER BY id`)
	_ = pgRestart.Close()
	if qRestart.err != nil || len(qRestart.rows) != 3 {
		t.Fatalf("restarted pgwire SELECT orders: rows=%v err=%v", qRestart.rows, qRestart.err)
	}

	mgRestart := dialNodeMongoTest(t, nodes[0].MongoAddr())
	docs := nodeMongoFindDocs(t, mgRestart, "app", "events")
	_ = mgRestart.Close()
	if len(docs) != 2 {
		t.Fatalf("restarted mongo app.events docs=%d want 2", len(docs))
	}

	restartedState, _, err := nodes[0].MetaRaftStore().Load(ctx)
	if err != nil {
		t.Fatalf("restarted MetaRaftStore.Load: %v", err)
	}
	if p := restartedState.PlacementPolicies["orders"]; p == nil || p.Mode != controlplane.PlacementModeRegionalByRow {
		t.Fatalf("restarted orders placement policy lost: %+v", restartedState.PlacementPolicies)
	}
}

func TestShardedDaemon_SubprocessCLI_3NodeMultiRange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// Verify CLI fail-closed mutual exclusions first.
	for _, badArgs := range [][]string{
		{"-data-dir=" + t.TempDir(), "-node-id=1", "-multi-range", "-p2p-addr=127.0.0.1:9999"},
		{"-data-dir=" + t.TempDir(), "-node-id=1", "-multi-range", "-controlplane-url=http://127.0.0.1:7300"},
	} {
		cmd := exec.CommandContext(ctx, builtNodeBin, badArgs...)
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("expected non-zero exit for invalid CLI args %v, output:\n%s", badArgs, string(out))
		}
	}

	ports := reserveLoopbackAddrs(t, 9)
	httpAddrs := []string{ports[0], ports[1], ports[2]}
	raftAddrs := []string{ports[3], ports[4], ports[5]}
	streamAddrs := []string{ports[6], ports[7], ports[8]}

	peersFlag := fmt.Sprintf("1=%s,2=%s,3=%s", raftAddrs[0], raftAddrs[1], raftAddrs[2])
	peerStreamFlag := fmt.Sprintf("1=%s,2=%s,3=%s", streamAddrs[0], streamAddrs[1], streamAddrs[2])
	peerHTTPFlag := fmt.Sprintf("1=http://%s,2=http://%s,3=http://%s", httpAddrs[0], httpAddrs[1], httpAddrs[2])

	procs := make([]*managedProcess, 3)
	for i := 0; i < 3; i++ {
		id := i + 1
		procs[i] = startProcess(t, fmt.Sprintf("mr-node-%d", id), builtNodeBin,
			"-mode=selfhosted",
			fmt.Sprintf("-node-id=%d", id),
			"-multi-range",
			"-data-dir="+filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id)),
			"-http-addr="+httpAddrs[i],
			"-raft-addr="+raftAddrs[i],
			"-p2p-stream-addr="+streamAddrs[i],
			"-peers="+peersFlag,
			"-peer-stream-addrs="+peerStreamFlag,
			"-peer-http-addrs="+peerHTTPFlag,
			"-tick-interval=10ms",
			"-election-tick=8",
			"-heartbeat-tick=1",
			"-poll-interval=15ms",
			"-disable-wal-sync",
		)
	}
	defer func() {
		for _, p := range procs {
			if p != nil {
				p.Stop()
			}
		}
	}()

	urls := []string{"http://" + httpAddrs[0], "http://" + httpAddrs[1], "http://" + httpAddrs[2]}
	for i, u := range urls {
		if exited, err := waitProcessHealthyErr(ctx, u, "/healthz", procs[i], 20*time.Second); err != nil {
			t.Fatalf("subprocess node %d unhealthy (exited=%v): %v", i+1, exited, err)
		}
	}

	httpClient := &http.Client{Timeout: 10 * time.Second}
	waitProcRangeCount := func(want int) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			allOK := true
			for _, u := range urls {
				resp, err := httpClient.Get(u + "/admin/status")
				if err != nil {
					allOK = false
					break
				}
				var st NodeStatus
				decErr := json.NewDecoder(resp.Body).Decode(&st)
				_ = resp.Body.Close()
				if decErr != nil || !st.MultiRange || st.RangeCount != want || st.P2PStreamAddr == "" {
					allOK = false
					break
				}
			}
			if allOK {
				return
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for 3 subprocesses to reach range_count=%d", want)
	}
	waitProcRangeCount(1)

	// Write keys, split, verify 2 ranges across all 3 subprocesses, merge, verify keys preserved!
	for _, kv := range [][2]string{{"a-cli", "va"}, {"z-cli", "vz"}} {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPut, urls[0]+"/kv/"+kv[0], strings.NewReader(kv[1]))
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("PUT %s: %v", kv[0], err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT %s status=%d body=%s", kv[0], resp.StatusCode, string(body))
		}
	}

	resp, err := httpClient.Post(urls[1]+"/v1/ranges/split", "application/json", strings.NewReader(`{"range_id":1,"split_key":"kv/m"}`))
	if err != nil {
		t.Fatalf("POST /v1/ranges/split subprocess: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("subprocess split status=%d body=%s", resp.StatusCode, string(raw))
	}
	waitProcRangeCount(2)

	resp, err = httpClient.Post(urls[2]+"/v1/ranges/merge", "application/json", strings.NewReader(`{"left_range_id":1,"right_range_id":2}`))
	if err != nil {
		t.Fatalf("POST /v1/ranges/merge subprocess: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("subprocess merge status=%d body=%s", resp.StatusCode, string(raw))
	}
	waitProcRangeCount(1)

	for _, kv := range [][2]string{{"a-cli", "va"}, {"z-cli", "vz"}} {
		resp, err := httpClient.Get(urls[2] + "/kv/" + kv[0] + "?consistency=linearizable")
		if err != nil {
			t.Fatalf("GET %s: %v", kv[0], err)
		}
		got, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(got) != kv[1] {
			t.Fatalf("GET %s: status=%d got=%q want=%q", kv[0], resp.StatusCode, string(got), kv[1])
		}
	}
}

func TestShardedDaemon_RangeAdminMTLSAuth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir := t.TempDir()
	pki := newClusterTestPKI(t, "range-admin-mtls-ca")
	caFile := filepath.Join(dir, "ca.pem")
	writeFileAtomic(t, caFile, pki.caPEM)

	nodeCert, nodeKey, _ := pki.issue(t, tlsconfig.RoleNode, "node-1")
	nodeCertFile := filepath.Join(dir, "node.crt")
	nodeKeyFile := filepath.Join(dir, "node.key")
	writeFileAtomic(t, nodeCertFile, nodeCert)
	writeFileAtomic(t, nodeKeyFile, nodeKey)

	n, err := NewNode(ctx, NodeConfig{
		Mode:           ModeSelfHosted,
		NodeID:         1,
		DataDir:        filepath.Join(dir, "n1"),
		MultiRange:     true,
		HTTPAddr:       "127.0.0.1:0",
		RaftAddr:       "127.0.0.1:0",
		P2PStreamAddr:  "127.0.0.1:0",
		TickInterval:   10 * time.Millisecond,
		ElectionTick:   8,
		HeartbeatTick:  1,
		PollInterval:   15 * time.Millisecond,
		DisableWALSync: true,
		TLS: TLSConfig{
			CertFile:          nodeCertFile,
			KeyFile:           nodeKeyFile,
			CAFile:            caFile,
			RequireClientCert: true,
		},
	})
	if err != nil {
		t.Fatalf("NewNode mTLS multi-range: %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	mkClient := func(role tlsconfig.Role, id string) *http.Client {
		t.Helper()
		cPEM, kPEM, _ := pki.issue(t, role, id)
		cFile := filepath.Join(dir, id+".crt")
		kFile := filepath.Join(dir, id+".key")
		writeFileAtomic(t, cFile, cPEM)
		writeFileAtomic(t, kFile, kPEM)
		bundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
			CertFile: cFile,
			KeyFile:  kFile,
			CAFile:   caFile,
		})
		if err != nil {
			t.Fatalf("NewDynamicCertBundle(%s): %v", id, err)
		}
		t.Cleanup(func() { _ = bundle.Close() })
		return tlsconfig.NewBundleHTTPClient(bundle, tlsconfig.ClientOptions{}, 2*time.Second, 5*time.Second, 5*time.Second)
	}

	// Wait for initial range 1 bootstrap.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st, err := n.Status(); err == nil && st.RangeCount == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// RoleClient MUST be rejected with 403 Forbidden on /v1/ranges*.
	clientHTTP := mkClient(tlsconfig.RoleClient, "client-1")
	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/v1/ranges", ""},
		{http.MethodPost, "/v1/ranges/split", `{"range_id":1,"split_key":"kv/m"}`},
		{http.MethodPost, "/v1/ranges/merge", `{"left_range_id":1,"right_range_id":2}`},
		{http.MethodPost, "/v1/ranges/exec-split-barrier", `{}`},
		{http.MethodPost, "/v1/ranges/exec-merge-barrier", `{}`},
	} {
		req, _ := http.NewRequestWithContext(ctx, tc.method, n.HTTPURL()+tc.path, strings.NewReader(tc.body))
		resp, err := clientHTTP.Do(req)
		if err != nil {
			t.Fatalf("client %s %s: %v", tc.method, tc.path, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("RoleClient %s %s: status=%d, want 403", tc.method, tc.path, resp.StatusCode)
		}
	}

	// RoleControlPlane MUST be allowed on GET /v1/ranges.
	adminHTTP := mkClient(tlsconfig.RoleControlPlane, "cp-admin-1")
	resp, err := adminHTTP.Get(n.HTTPURL() + "/v1/ranges")
	if err != nil {
		t.Fatalf("admin GET /v1/ranges: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("RoleControlPlane GET /v1/ranges: status=%d body=%s", resp.StatusCode, string(body))
	}
}

func TestRangeManager_ConcurrentMountRangeAndCloseNoDoubleClose(t *testing.T) {
	for iter := 0; iter < 20; iter++ {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		rm, err := NewRangeManager(ctx, RangeManagerConfig{
			NodeID:           1,
			OwnerID:          "node-1",
			DataDir:          filepath.Join(t.TempDir(), fmt.Sprintf("rm-%d", iter)),
			RaftAddr:         "127.0.0.1:0",
			P2PStreamAddr:    "127.0.0.1:0",
			TickInterval:     10 * time.Millisecond,
			ElectionTick:     8,
			HeartbeatTick:    1,
			PollInterval:     10 * time.Millisecond,
			ApplyFuncFactory: makeRangeTestApplyFunc,
			CanBatchApply:    canBatchKVCommand,
		})
		if err != nil {
			cancel()
			t.Fatalf("iter %d NewRangeManager: %v", iter, err)
		}

		var wg sync.WaitGroup
		// Launch both a single-voter mount (which opens quickly and can hit the
		// rm.closed commit race directly) and an unquorumed 3-voter mount (which
		// stays in-flight while Close() shuts down the engine/transport).
		descs := []rangedir.RangeDescriptor{
			{
				RangeID:        1,
				StartKey:       nil,
				EndKey:         []byte("m"),
				RangeEpoch:     1,
				ConsensusEpoch: 1,
				Voters:         []uint64{1},
			},
			{
				RangeID:        2,
				StartKey:       []byte("m"),
				EndKey:         nil,
				RangeEpoch:     1,
				ConsensusEpoch: 1,
				Voters:         []uint64{1, 2, 3},
			},
		}
		for _, d := range descs {
			desc := d
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = rm.MountRange(ctx, MountRangeConfig{
					Descriptor: desc,
					Role:       virtuallog.RolePrimary,
				})
			}()
		}

		// Close concurrently while MountRange calls are racing through OpenPartitionHost/commit.
		time.Sleep(time.Duration(iter%5) * time.Millisecond)
		if err := rm.Close(); err != nil {
			cancel()
			t.Fatalf("iter %d RangeManager.Close: %v", iter, err)
		}
		wg.Wait()
		cancel()
	}
}

func TestShardedDaemon_LaggingReplicaMergeDrainsBeforeUnmount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	ports := reserveLoopbackAddrs(t, 9)
	httpAddrs := []string{ports[0], ports[1], ports[2]}
	raftAddrs := []string{ports[3], ports[4], ports[5]}
	streamAddrs := []string{ports[6], ports[7], ports[8]}

	peers := map[uint64]string{
		1: raftAddrs[0],
		2: raftAddrs[1],
		3: raftAddrs[2],
	}
	peerStreamAddrs := map[uint64]string{
		1: streamAddrs[0],
		2: streamAddrs[1],
		3: streamAddrs[2],
	}
	peerHTTPAddrs := map[uint64]string{
		1: "http://" + httpAddrs[0],
		2: "http://" + httpAddrs[1],
		3: "http://" + httpAddrs[2],
	}

	nodes := make([]*Node, 3)
	for i := 0; i < 3; i++ {
		id := uint64(i + 1)
		n, err := NewNode(ctx, NodeConfig{
			Mode:            ModeSelfHosted,
			NodeID:          id,
			DataDir:         filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id)),
			MultiRange:      true,
			HTTPAddr:        httpAddrs[i],
			RaftAddr:        raftAddrs[i],
			P2PStreamAddr:   streamAddrs[i],
			Peers:           peers,
			PeerStreamAddrs: peerStreamAddrs,
			PeerHTTPAddrs:   peerHTTPAddrs,
			TickInterval:    10 * time.Millisecond,
			ElectionTick:    8,
			HeartbeatTick:   1,
			PollInterval:    15 * time.Millisecond,
			DisableWALSync:  true,
		})
		if err != nil {
			for j := 0; j < i; j++ {
				_ = nodes[j].Close(context.Background())
			}
			t.Fatalf("NewNode(%d): %v", id, err)
		}
		nodes[i] = n
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Close(context.Background())
			}
		}
	}()

	waitAllRangeCount := func(want int) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			ok := true
			for _, n := range nodes {
				if st, err := n.Status(); err != nil || st.RangeCount != want {
					ok = false
					break
				}
			}
			if ok {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for all 3 nodes to reach RangeCount=%d", want)
	}
	waitAllRangeCount(1)

	httpClient := &http.Client{Timeout: 10 * time.Second}
	putKV := func(baseURL, key, val string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, baseURL+"/kv/"+key, strings.NewReader(val))
		if err != nil {
			t.Fatalf("build PUT %s: %v", key, err)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("PUT %s: %v", key, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT %s status=%d body=%s", key, resp.StatusCode, string(body))
		}
	}

	// Split range 1 at "kv/m" and wait for all 3 nodes to mount range 2.
	putKV(nodes[0].HTTPURL(), "a-pre", "va")
	putKV(nodes[0].HTTPURL(), "z-pre", "vz")
	resp, err := httpClient.Post(nodes[0].HTTPURL()+"/v1/ranges/split", "application/json", strings.NewReader(`{"range_id":1,"split_key":"kv/m"}`))
	if err != nil {
		t.Fatalf("POST /v1/ranges/split: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("split status=%d body=%s", resp.StatusCode, string(raw))
	}
	waitAllRangeCount(2)

	// Pick MetaRaft leader (executes merge), one peer holding range-2's Raft log
	// while its reconciler is paused, and one lagging replica whose range-2/e1
	// link is temporarily blackholed during writes + merge.
	var leaderNode, donorNode, laggingNode *Node
	for _, n := range nodes {
		if n.MetaRaftStore().IsLeader() {
			leaderNode = n
		} else if donorNode == nil {
			donorNode = n
		} else {
			laggingNode = n
		}
	}
	if leaderNode == nil || donorNode == nil || laggingNode == nil {
		t.Fatalf("failed to partition 3 nodes into leader/donor/lagging")
	}

	// Pause background reconcilers on donor and lagging nodes so we control
	// reconciliation ordering deterministically.
	donorNode.stopRangeReconciler()
	laggingNode.stopRangeReconciler()

	// Blackhole ONLY range-2#1 traffic to/from laggingNode while keeping
	// _meta_cp/e1 and range-1#1 completely healthy!
	const r2GroupKey = "range-2#1"
	leaderNode.RangeManager().RaftTransport().AddScopedPeer(r2GroupKey, laggingNode.cfg.NodeID, "127.0.0.1:1")
	donorNode.RangeManager().RaftTransport().AddScopedPeer(r2GroupKey, laggingNode.cfg.NodeID, "127.0.0.1:1")
	laggingNode.RangeManager().RaftTransport().AddScopedPeer(r2GroupKey, leaderNode.cfg.NodeID, "127.0.0.1:1")
	laggingNode.RangeManager().RaftTransport().AddScopedPeer(r2GroupKey, donorNode.cfg.NodeID, "127.0.0.1:1")

	// Commit 5 writes into range-2 across the 2/3 quorum {leaderNode, donorNode};
	// laggingNode's range-2 stays strictly behind!
	laggedKeys := make(map[string]string, 5)
	for i := 1; i <= 5; i++ {
		k := fmt.Sprintf("z-lag-%02d", i)
		v := fmt.Sprintf("val-lag-%02d", i)
		laggedKeys[k] = v
		putKV(leaderNode.HTTPURL(), k, v)
	}

	// Commit merge (range 1 + range 2 -> range 1 epoch 3) on leaderNode.
	mergeResp, err := httpClient.Post(leaderNode.HTTPURL()+"/v1/ranges/merge", "application/json", strings.NewReader(`{"left_range_id":1,"right_range_id":2}`))
	if err != nil {
		t.Fatalf("POST /v1/ranges/merge: %v", err)
	}
	mergeRaw, _ := io.ReadAll(mergeResp.Body)
	_ = mergeResp.Body.Close()
	if mergeResp.StatusCode != http.StatusOK {
		t.Fatalf("merge status=%d body=%s", mergeResp.StatusCode, string(mergeRaw))
	}

	// Drive laggingNode.reconcileRangesOnce with a bounded pass context (matching
	// runReconcilePass) while range-2 is isolated and behind the sealed watermark:
	// MUST return a non-nil error (ErrRightRangeNotDrained or pass timeout) AND
	// MUST keep range-2 mounted instead of prematurely unmounting and wedging!
	lagPassCtx, lagPassCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	recErr := laggingNode.reconcileRangesOnce(lagPassCtx)
	lagPassCancel()
	if recErr == nil {
		t.Fatalf("expected laggingNode.reconcileRangesOnce to fail while range-2 is undrained, got nil")
	}
	if laggingNode.RangeManager().Host(2) == nil {
		t.Fatalf("laggingNode prematurely unmounted undrained merged range 2 (reconcile err=%v)", recErr)
	}
	if gotEpoch := laggingNode.RangeManager().Host(1).RangeEpoch(); gotEpoch != 2 {
		t.Fatalf("laggingNode range 1 epoch=%d before MergeBarrier applied, want 2", gotEpoch)
	}

	// Heal range-2/e1 routes between donorNode and laggingNode so donorNode
	// replicates the 5 lagged entries + seal to laggingNode.
	donorNode.RangeManager().RaftTransport().RemoveScopedPeer(r2GroupKey, laggingNode.cfg.NodeID)
	laggingNode.RangeManager().RaftTransport().RemoveScopedPeer(r2GroupKey, donorNode.cfg.NodeID)
	leaderNode.RangeManager().RaftTransport().RemoveScopedPeer(r2GroupKey, laggingNode.cfg.NodeID)
	laggingNode.RangeManager().RaftTransport().RemoveScopedPeer(r2GroupKey, leaderNode.cfg.NodeID)

	// Retry laggingNode.reconcileRangesOnce until range-2 drains, range-1
	// applies MergeBarrier cleanly, and range-2 unmounts!
	healDeadline := time.Now().Add(20 * time.Second)
	var lastErr error
	for time.Now().Before(healDeadline) {
		lastErr = laggingNode.reconcileRangesOnce(ctx)
		if lastErr == nil && laggingNode.RangeManager().Host(2) == nil && laggingNode.RangeManager().RangeCount() == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if lastErr != nil || laggingNode.RangeManager().Host(2) != nil || laggingNode.RangeManager().RangeCount() != 1 {
		t.Fatalf("laggingNode failed to converge after heal: err=%v host2=%v rangeCount=%d",
			lastErr, laggingNode.RangeManager().Host(2), laggingNode.RangeManager().RangeCount())
	}
	if gotEpoch := laggingNode.RangeManager().Host(1).RangeEpoch(); gotEpoch != 3 {
		t.Fatalf("laggingNode range 1 epoch=%d after MergeBarrier, want 3", gotEpoch)
	}

	// Verify ALL 5 lagged keys drained into laggingNode's SharedDB and are readable!
	for k, want := range laggedKeys {
		getResp, gerr := httpClient.Get(laggingNode.HTTPURL() + "/kv/" + k + "?consistency=linearizable")
		if gerr != nil {
			t.Fatalf("laggingNode GET %s: %v", k, gerr)
		}
		got, _ := io.ReadAll(getResp.Body)
		_ = getResp.Body.Close()
		if getResp.StatusCode != http.StatusOK || string(got) != want {
			t.Fatalf("laggingNode GET %s: status=%d got=%q want=%q", k, getResp.StatusCode, string(got), want)
		}
	}

	// Also converge donorNode cleanly.
	donorDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(donorDeadline) {
		if err := donorNode.reconcileRangesOnce(ctx); err == nil && donorNode.RangeManager().RangeCount() == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if donorNode.RangeManager().RangeCount() != 1 {
		t.Fatalf("donorNode rangeCount=%d want 1", donorNode.RangeManager().RangeCount())
	}
}

func TestShardedDaemon_PrePublicationSplitNotRolledBackOrUnmounted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	n, err := NewNode(ctx, NodeConfig{
		Mode:           ModeSelfHosted,
		NodeID:         1,
		DataDir:        filepath.Join(t.TempDir(), "n1"),
		MultiRange:     true,
		HTTPAddr:       "127.0.0.1:0",
		RaftAddr:       "127.0.0.1:0",
		P2PStreamAddr:  "127.0.0.1:0",
		TickInterval:   10 * time.Millisecond,
		ElectionTick:   8,
		HeartbeatTick:  1,
		PollInterval:   15 * time.Millisecond,
		DisableWALSync: true,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st, err := n.Status(); err == nil && st.RangeCount == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	n.stopRangeReconciler()

	h1 := n.RangeManager().Host(1)
	if h1 == nil {
		t.Fatalf("range 1 not mounted")
	}

	// Commit SplitBarrier on range 1 (epoch 1 -> 2) and boot child range 2
	// BEFORE publishing CommitSplitDescriptors to _meta!
	if _, err := h1.ProposeSplitBarrier(ctx, virtuallog.SplitBarrierPayload{
		ParentPartitionID: rangedir.RangeID(1).PartitionID(),
		NewPartitionID:    rangedir.RangeID(2).PartitionID(),
		NewRangeID:        2,
		SplitKey:          []byte("kv/m"),
		NextRangeEpoch:    2,
	}); err != nil {
		t.Fatalf("ProposeSplitBarrier: %v", err)
	}
	leftDesc := rangedir.RangeDescriptor{
		RangeID:           1,
		StartKey:          nil,
		EndKey:            []byte("kv/m"),
		RangeEpoch:        2,
		ConsensusEpoch:    1,
		Voters:            []uint64{1},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	}
	rightDesc := rangedir.RangeDescriptor{
		RangeID:           2,
		StartKey:          []byte("kv/m"),
		EndKey:            nil,
		RangeEpoch:        2,
		ConsensusEpoch:    1,
		Voters:            []uint64{1},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	}
	if _, err := n.RangeManager().BootSplitRight(ctx, leftDesc, rightDesc); err != nil {
		t.Fatalf("BootSplitRight: %v", err)
	}

	// Direct rollback check on RangeManager.UpdateRangeBounds.
	if err := n.RangeManager().UpdateRangeBounds(1, nil, nil, 1); !errors.Is(err, rangedir.ErrStaleRangeEpoch) {
		t.Fatalf("expected ErrStaleRangeEpoch on epoch rollback, got %v", err)
	}

	// Run reconcileRangesOnce while _meta still has stale [range 1 epoch 1]:
	// MUST keep child range 2 mounted AND MUST NOT roll back range 1's epoch 2!
	// (Note: on MetaRaft leader, Phase D RecoverAllPending may also finish
	// publishing range 2 cleanly — in either case range 2 stays mounted and
	// range 1 stays at epoch 2 with shrunk bounds!)
	if err := n.reconcileRangesOnce(ctx); err != nil {
		t.Fatalf("reconcileRangesOnce during pre-publication split: %v", err)
	}
	if n.RangeManager().Host(2) == nil {
		t.Fatalf("reconcileRangesOnce prematurely unmounted pre-publication split child range 2")
	}
	if got := n.RangeManager().Host(1).RangeEpoch(); got != 2 {
		t.Fatalf("range 1 epoch = %d after reconcile, want 2 (no rollback)", got)
	}
	gotBounds, ok := n.RangeManager().Host(1).RangeBounds()
	if !ok || string(gotBounds.EndKey) != "kv/m" {
		t.Fatalf("range 1 bounds = [%q,%q) ok=%v, want [\"\",\"kv/m\")", gotBounds.StartKey, gotBounds.EndKey, ok)
	}
}

func TestShardedDaemon_FollowerKVWriteForwardsViaTypedEndpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	ports := reserveLoopbackAddrs(t, 9)
	httpAddrs := []string{ports[0], ports[1], ports[2]}
	raftAddrs := []string{ports[3], ports[4], ports[5]}
	streamAddrs := []string{ports[6], ports[7], ports[8]}

	peers := map[uint64]string{
		1: raftAddrs[0],
		2: raftAddrs[1],
		3: raftAddrs[2],
	}
	peerStreamAddrs := map[uint64]string{
		1: streamAddrs[0],
		2: streamAddrs[1],
		3: streamAddrs[2],
	}
	peerHTTPAddrs := map[uint64]string{
		1: "http://" + httpAddrs[0],
		2: "http://" + httpAddrs[1],
		3: "http://" + httpAddrs[2],
	}

	roles := []virtuallog.Role{virtuallog.RolePrimary, virtuallog.RolePrimary, virtuallog.RoleFollower}
	nodes := make([]*Node, 3)
	for i := 0; i < 3; i++ {
		id := uint64(i + 1)
		n, err := NewNode(ctx, NodeConfig{
			Mode:            ModeSelfHosted,
			Role:            roles[i],
			NodeID:          id,
			DataDir:         filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id)),
			MultiRange:      true,
			HTTPAddr:        httpAddrs[i],
			RaftAddr:        raftAddrs[i],
			P2PStreamAddr:   streamAddrs[i],
			Peers:           peers,
			PeerStreamAddrs: peerStreamAddrs,
			PeerHTTPAddrs:   peerHTTPAddrs,
			TickInterval:    10 * time.Millisecond,
			ElectionTick:    8,
			HeartbeatTick:   1,
			PollInterval:    15 * time.Millisecond,
			DisableWALSync:  true,
		})
		if err != nil {
			for j := 0; j < i; j++ {
				_ = nodes[j].Close(context.Background())
			}
			t.Fatalf("NewNode(%d): %v", id, err)
		}
		nodes[i] = n
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Close(context.Background())
			}
		}
	}()

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, n := range nodes {
			if st, err := n.Status(); err != nil || st.RangeCount != 1 {
				ok = false
				break
			}
		}
		if ok {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if nodes[2].RangeManager().Host(1).Role() != virtuallog.RoleFollower {
		t.Fatalf("expected node 3 range 1 to mount as RoleFollower")
	}

	httpClient := &http.Client{Timeout: 10 * time.Second}
	// PUT /kv/fwd-key sent directly to RoleFollower node 3 -> forwards via /v1/ranges/kv-submit!
	req, _ := http.NewRequestWithContext(ctx, http.MethodPut, nodes[2].HTTPURL()+"/kv/fwd-key", strings.NewReader("fwd-val"))
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("follower PUT /kv/fwd-key: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("follower PUT /kv/fwd-key status=%d body=%s", resp.StatusCode, string(body))
	}

	// Verify linearizable read on follower node 3 sees forwarded write!
	getResp, err := httpClient.Get(nodes[2].HTTPURL() + "/kv/fwd-key?consistency=linearizable")
	if err != nil {
		t.Fatalf("follower GET /kv/fwd-key: %v", err)
	}
	got, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || string(got) != "fwd-val" {
		t.Fatalf("follower GET /kv/fwd-key: status=%d got=%q want fwd-val", getResp.StatusCode, string(got))
	}

	// POST /v1/kv/write on follower node 3 -> forwards via /v1/ranges/kv-submit!
	v1Resp, err := httpClient.Post(nodes[2].HTTPURL()+"/v1/kv/write", "application/json", strings.NewReader(`{"key":"v1-fwd","value":"v1-val"}`))
	if err != nil {
		t.Fatalf("follower POST /v1/kv/write: %v", err)
	}
	v1Body, _ := io.ReadAll(v1Resp.Body)
	_ = v1Resp.Body.Close()
	if v1Resp.StatusCode != http.StatusOK {
		t.Fatalf("follower POST /v1/kv/write status=%d body=%s", v1Resp.StatusCode, string(v1Body))
	}

	// DELETE /kv/fwd-key on follower node 3 -> forwards via /v1/ranges/kv-submit!
	delReq, _ := http.NewRequestWithContext(ctx, http.MethodDelete, nodes[2].HTTPURL()+"/kv/fwd-key", nil)
	delResp, err := httpClient.Do(delReq)
	if err != nil {
		t.Fatalf("follower DELETE /kv/fwd-key: %v", err)
	}
	delBody, _ := io.ReadAll(delResp.Body)
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("follower DELETE /kv/fwd-key status=%d body=%s", delResp.StatusCode, string(delBody))
	}

	getDelResp, err := httpClient.Get(nodes[0].HTTPURL() + "/kv/fwd-key?consistency=linearizable")
	if err != nil {
		t.Fatalf("primary GET deleted /kv/fwd-key: %v", err)
	}
	_, _ = io.Copy(io.Discard, getDelResp.Body)
	_ = getDelResp.Body.Close()
	if getDelResp.StatusCode != http.StatusNotFound {
		t.Fatalf("primary GET deleted /kv/fwd-key: status=%d want 404", getDelResp.StatusCode)
	}
}

func TestShardedDaemon_LaggingReplicaRestartAfterMergeDrainsRightRange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	ports := reserveLoopbackAddrs(t, 9)
	httpAddrs := []string{ports[0], ports[1], ports[2]}
	raftAddrs := []string{ports[3], ports[4], ports[5]}
	streamAddrs := []string{ports[6], ports[7], ports[8]}

	peers := map[uint64]string{
		1: raftAddrs[0],
		2: raftAddrs[1],
		3: raftAddrs[2],
	}
	peerStreamAddrs := map[uint64]string{
		1: streamAddrs[0],
		2: streamAddrs[1],
		3: streamAddrs[2],
	}
	peerHTTPAddrs := map[uint64]string{
		1: "http://" + httpAddrs[0],
		2: "http://" + httpAddrs[1],
		3: "http://" + httpAddrs[2],
	}

	rootDir := t.TempDir()
	dataDirs := []string{
		filepath.Join(rootDir, "n1"),
		filepath.Join(rootDir, "n2"),
		filepath.Join(rootDir, "n3"),
	}
	mkCfg := func(i int) NodeConfig {
		return NodeConfig{
			Mode:            ModeSelfHosted,
			NodeID:          uint64(i + 1),
			DataDir:         dataDirs[i],
			MultiRange:      true,
			HTTPAddr:        httpAddrs[i],
			RaftAddr:        raftAddrs[i],
			P2PStreamAddr:   streamAddrs[i],
			Peers:           peers,
			PeerStreamAddrs: peerStreamAddrs,
			PeerHTTPAddrs:   peerHTTPAddrs,
			TickInterval:    10 * time.Millisecond,
			ElectionTick:    8,
			HeartbeatTick:   1,
			PollInterval:    15 * time.Millisecond,
			DisableWALSync:  true,
		}
	}

	nodes := make([]*Node, 3)
	for i := 0; i < 3; i++ {
		n, err := NewNode(ctx, mkCfg(i))
		if err != nil {
			for j := 0; j < i; j++ {
				_ = nodes[j].Close(context.Background())
			}
			t.Fatalf("NewNode(%d): %v", i+1, err)
		}
		nodes[i] = n
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Close(context.Background())
			}
		}
	}()

	waitAllRangeCount := func(want int) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			ok := true
			for _, n := range nodes {
				if st, err := n.Status(); err != nil || st.RangeCount != want {
					ok = false
					break
				}
			}
			if ok {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for all 3 nodes to reach RangeCount=%d", want)
	}
	waitAllRangeCount(1)

	httpClient := &http.Client{Timeout: 10 * time.Second}
	putKV := func(baseURL, key, val string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, baseURL+"/kv/"+key, strings.NewReader(val))
		if err != nil {
			t.Fatalf("build PUT %s: %v", key, err)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("PUT %s: %v", key, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT %s status=%d body=%s", key, resp.StatusCode, string(body))
		}
	}

	// Split range 1 at "kv/m" and wait for all 3 nodes to persist range-1 & range-2 at epoch 2.
	putKV(nodes[0].HTTPURL(), "a-pre", "va")
	putKV(nodes[0].HTTPURL(), "z-pre", "vz")
	resp, err := httpClient.Post(nodes[0].HTTPURL()+"/v1/ranges/split", "application/json", strings.NewReader(`{"range_id":1,"split_key":"kv/m"}`))
	if err != nil {
		t.Fatalf("POST /v1/ranges/split: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("split status=%d body=%s", resp.StatusCode, string(raw))
	}
	waitAllRangeCount(2)

	var leaderNode, peerNode *Node
	laggingIdx := -1
	for i, n := range nodes {
		if n.MetaRaftStore().IsLeader() {
			leaderNode = n
		} else if peerNode == nil {
			peerNode = n
		} else {
			laggingIdx = i
		}
	}
	if leaderNode == nil || peerNode == nil || laggingIdx < 0 {
		t.Fatalf("failed to partition 3 nodes into leader/peer/lagging")
	}

	// Shut down laggingNode completely BEFORE committing right-range writes and merge.
	// Keep BOTH live peers' reconcilers running normally so both peers unmount
	// retired range-2 BEFORE laggingNode restarts!
	if err := nodes[laggingIdx].Close(ctx); err != nil {
		t.Fatalf("close lagging node %d: %v", laggingIdx+1, err)
	}
	nodes[laggingIdx] = nil

	// Commit 5 writes into range-2 across the 2/3 quorum {leaderNode, peerNode}.
	missedKeys := make(map[string]string, 7)
	for i := 1; i <= 5; i++ {
		k := fmt.Sprintf("z-restart-%02d", i)
		v := fmt.Sprintf("val-restart-%02d", i)
		missedKeys[k] = v
		putKV(leaderNode.HTTPURL(), k, v)
	}

	// Commit merge (range 1 + range 2 -> range 1 epoch 3) on leaderNode so _meta
	// advances to [range-1 ["", +inf) epoch 3] and removes range-2 before restart.
	mergeResp, err := httpClient.Post(leaderNode.HTTPURL()+"/v1/ranges/merge", "application/json", strings.NewReader(`{"left_range_id":1,"right_range_id":2}`))
	if err != nil {
		t.Fatalf("POST /v1/ranges/merge: %v", err)
	}
	mergeRaw, _ := io.ReadAll(mergeResp.Body)
	_ = mergeResp.Body.Close()
	if mergeResp.StatusCode != http.StatusOK {
		t.Fatalf("merge status=%d body=%s", mergeResp.StatusCode, string(mergeRaw))
	}

	// Confirm BOTH live peers have converged to merged range-1 (epoch 3) and
	// completely unmounted retired range-2 BEFORE laggingNode restarts!
	liveConvergeDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(liveConvergeDeadline) {
		lOK := leaderNode.RangeManager().RangeCount() == 1 && leaderNode.RangeManager().Host(2) == nil &&
			leaderNode.RangeManager().Host(1) != nil && leaderNode.RangeManager().Host(1).RangeEpoch() == 3
		pOK := peerNode.RangeManager().RangeCount() == 1 && peerNode.RangeManager().Host(2) == nil &&
			peerNode.RangeManager().Host(1) != nil && peerNode.RangeManager().Host(1).RangeEpoch() == 3
		if lOK && pOK {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, live := range []*Node{leaderNode, peerNode} {
		if live.RangeManager().RangeCount() != 1 || live.RangeManager().Host(2) != nil {
			t.Fatalf("live node %d did not unmount retired range-2 before restart (rangeCount=%d host2=%v)",
				live.cfg.NodeID, live.RangeManager().RangeCount(), live.RangeManager().Host(2) != nil)
		}
	}

	// Also commit post-merge writes across both halves of merged range-1 while
	// laggingNode is still offline.
	missedKeys["a-post-01"] = "val-post-left"
	missedKeys["z-post-01"] = "val-post-right"
	putKV(leaderNode.HTTPURL(), "a-post-01", "val-post-left")
	putKV(leaderNode.HTTPURL(), "z-post-01", "val-post-right")

	// Restart the lagging node from disk: neither live peer still hosts range-2,
	// so Phase C mounts range-1 at persisted epoch 2, detects ErrRightRangeNotDrained
	// with no live range-2 quorum, and recovers merged range-1 (epoch 3) via
	// P2PRangeStreamServer snapshot from a live peer!
	restarted, err := NewNode(ctx, mkCfg(laggingIdx))
	if err != nil {
		t.Fatalf("restart lagging node %d: %v", laggingIdx+1, err)
	}
	nodes[laggingIdx] = restarted

	convergeDeadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(convergeDeadline) {
		h1 := restarted.RangeManager().Host(1)
		if h1 != nil && h1.RangeEpoch() == 3 && restarted.RangeManager().RangeCount() == 1 {
			b, ok := h1.RangeBounds()
			if ok && len(b.StartKey) == 0 && len(b.EndKey) == 0 {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	h1 := restarted.RangeManager().Host(1)
	if h1 == nil || h1.RangeEpoch() != 3 || restarted.RangeManager().RangeCount() != 1 {
		var ep uint64
		if h1 != nil {
			ep = h1.RangeEpoch()
		}
		t.Fatalf("restarted lagging node did not converge to merged range-1 epoch 3: host1=%v epoch=%d rangeCount=%d",
			h1 != nil, ep, restarted.RangeManager().RangeCount())
	}

	// Verify ALL 5 pre-merge right-range keys AND both post-merge keys are present
	// directly in restarted's SharedDB and readable via linearizable GET!
	for k, want := range missedKeys {
		rawVal, gerr := restarted.RangeManager().DB().Get(makeKVDBKey(k))
		if gerr != nil || string(rawVal) != want {
			t.Fatalf("restarted SharedDB.Get(%q): got=%q err=%v want=%q", k, string(rawVal), gerr, want)
		}
		getResp, herr := httpClient.Get(restarted.HTTPURL() + "/kv/" + k + "?consistency=linearizable")
		if herr != nil {
			t.Fatalf("restarted GET %s: %v", k, herr)
		}
		got, _ := io.ReadAll(getResp.Body)
		_ = getResp.Body.Close()
		if getResp.StatusCode != http.StatusOK || string(got) != want {
			t.Fatalf("restarted GET %s: status=%d got=%q want=%q", k, getResp.StatusCode, string(got), want)
		}
	}

	// Verify range-2's LocalRangeMeta on restarted node is marked Retired so future
	// restarts never mistake it as active.
	if r2Meta, found, merr := virtuallog.ReadLocalRangeMeta(restarted.RangeManager().DB(), rangedir.RangeID(2).PartitionID()); merr != nil || !found || !r2Meta.Retired {
		t.Fatalf("expected range-2 LocalRangeMeta to be Retired=true after snapshot recovery, got found=%v retired=%v err=%v", found, r2Meta.Retired, merr)
	}
}

func TestShardedDaemon_MultiFollowerKVForwardSkipsReadOnlyCandidate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	ports := reserveLoopbackAddrs(t, 9)
	httpAddrs := []string{ports[0], ports[1], ports[2]}
	raftAddrs := []string{ports[3], ports[4], ports[5]}
	streamAddrs := []string{ports[6], ports[7], ports[8]}

	peers := map[uint64]string{
		1: raftAddrs[0],
		2: raftAddrs[1],
		3: raftAddrs[2],
	}
	peerStreamAddrs := map[uint64]string{
		1: streamAddrs[0],
		2: streamAddrs[1],
		3: streamAddrs[2],
	}
	peerHTTPAddrs := map[uint64]string{
		1: "http://" + httpAddrs[0],
		2: "http://" + httpAddrs[1],
		3: "http://" + httpAddrs[2],
	}

	// Node 1 (first in Voters and default LeaseholderNodeID=1) and Node 2 are
	// RoleFollower (returning HTTP 409 read_only_replica on /v1/ranges/kv-submit),
	// while Node 3 is RolePrimary. Forwarding from Node 2 MUST skip Node 1's 409
	// read_only_replica rather than aborting as a stale epoch and succeed on Node 3!
	roles := []virtuallog.Role{virtuallog.RoleFollower, virtuallog.RoleFollower, virtuallog.RolePrimary}
	nodes := make([]*Node, 3)
	for i := 0; i < 3; i++ {
		id := uint64(i + 1)
		n, err := NewNode(ctx, NodeConfig{
			Mode:            ModeSelfHosted,
			Role:            roles[i],
			NodeID:          id,
			DataDir:         filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id)),
			MultiRange:      true,
			HTTPAddr:        httpAddrs[i],
			RaftAddr:        raftAddrs[i],
			P2PStreamAddr:   streamAddrs[i],
			Peers:           peers,
			PeerStreamAddrs: peerStreamAddrs,
			PeerHTTPAddrs:   peerHTTPAddrs,
			TickInterval:    10 * time.Millisecond,
			ElectionTick:    8,
			HeartbeatTick:   1,
			PollInterval:    15 * time.Millisecond,
			DisableWALSync:  true,
		})
		if err != nil {
			for j := 0; j < i; j++ {
				_ = nodes[j].Close(context.Background())
			}
			t.Fatalf("NewNode(%d): %v", id, err)
		}
		nodes[i] = n
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Close(context.Background())
			}
		}
	}()

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, n := range nodes {
			if st, err := n.Status(); err != nil || st.RangeCount != 1 {
				ok = false
				break
			}
		}
		if ok {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if nodes[0].RangeManager().Host(1).Role() != virtuallog.RoleFollower ||
		nodes[1].RangeManager().Host(1).Role() != virtuallog.RoleFollower ||
		nodes[2].RangeManager().Host(1).Role() != virtuallog.RolePrimary {
		t.Fatalf("unexpected range 1 roles: n1=%v n2=%v n3=%v",
			nodes[0].RangeManager().Host(1).Role(),
			nodes[1].RangeManager().Host(1).Role(),
			nodes[2].RangeManager().Host(1).Role())
	}

	httpClient := &http.Client{Timeout: 10 * time.Second}
	// PUT /kv/multi-fwd sent to RoleFollower node 2 -> candidate 1 (node 1) returns
	// 409 read_only_replica -> MUST continue to candidate 2 (node 3, RolePrimary) and succeed!
	req, _ := http.NewRequestWithContext(ctx, http.MethodPut, nodes[1].HTTPURL()+"/kv/multi-fwd", strings.NewReader("multi-val"))
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("follower PUT /kv/multi-fwd: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("follower PUT /kv/multi-fwd status=%d body=%s", resp.StatusCode, string(body))
	}

	// Verify linearizable read on both follower node 2 and primary node 3.
	for _, idx := range []int{1, 2} {
		getResp, gerr := httpClient.Get(nodes[idx].HTTPURL() + "/kv/multi-fwd?consistency=linearizable")
		if gerr != nil {
			t.Fatalf("node %d GET /kv/multi-fwd: %v", idx+1, gerr)
		}
		got, _ := io.ReadAll(getResp.Body)
		_ = getResp.Body.Close()
		if getResp.StatusCode != http.StatusOK || string(got) != "multi-val" {
			t.Fatalf("node %d GET /kv/multi-fwd: status=%d got=%q want multi-val", idx+1, getResp.StatusCode, string(got))
		}
	}

	// POST /v1/kv/write on follower node 2 also skips read-only node 1 and succeeds on node 3!
	v1Resp, err := httpClient.Post(nodes[1].HTTPURL()+"/v1/kv/write", "application/json", strings.NewReader(`{"key":"multi-v1","value":"multi-v1-val"}`))
	if err != nil {
		t.Fatalf("follower POST /v1/kv/write: %v", err)
	}
	v1Body, _ := io.ReadAll(v1Resp.Body)
	_ = v1Resp.Body.Close()
	if v1Resp.StatusCode != http.StatusOK {
		t.Fatalf("follower POST /v1/kv/write status=%d body=%s", v1Resp.StatusCode, string(v1Body))
	}

	// DELETE /kv/multi-fwd on follower node 2 skips read-only node 1 and succeeds on node 3!
	delReq, _ := http.NewRequestWithContext(ctx, http.MethodDelete, nodes[1].HTTPURL()+"/kv/multi-fwd", nil)
	delResp, err := httpClient.Do(delReq)
	if err != nil {
		t.Fatalf("follower DELETE /kv/multi-fwd: %v", err)
	}
	delBody, _ := io.ReadAll(delResp.Body)
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("follower DELETE /kv/multi-fwd status=%d body=%s", delResp.StatusCode, string(delBody))
	}

	getDelResp, err := httpClient.Get(nodes[2].HTTPURL() + "/kv/multi-fwd?consistency=linearizable")
	if err != nil {
		t.Fatalf("primary GET deleted /kv/multi-fwd: %v", err)
	}
	_, _ = io.Copy(io.Discard, getDelResp.Body)
	_ = getDelResp.Body.Close()
	if getDelResp.StatusCode != http.StatusNotFound {
		t.Fatalf("primary GET deleted /kv/multi-fwd: status=%d want 404", getDelResp.StatusCode)
	}
}

func TestShardedDaemon_FollowerKVForwardLargePayloadBase64(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	ports := reserveLoopbackAddrs(t, 9)
	httpAddrs := []string{ports[0], ports[1], ports[2]}
	raftAddrs := []string{ports[3], ports[4], ports[5]}
	streamAddrs := []string{ports[6], ports[7], ports[8]}

	peers := map[uint64]string{
		1: raftAddrs[0],
		2: raftAddrs[1],
		3: raftAddrs[2],
	}
	peerStreamAddrs := map[uint64]string{
		1: streamAddrs[0],
		2: streamAddrs[1],
		3: streamAddrs[2],
	}
	peerHTTPAddrs := map[uint64]string{
		1: "http://" + httpAddrs[0],
		2: "http://" + httpAddrs[1],
		3: "http://" + httpAddrs[2],
	}

	const maxBody = int64(4 << 20) // 4 MiB -> base64 JSON is ~5.33 MiB (> 4 MiB + 1 MiB)
	roles := []virtuallog.Role{virtuallog.RoleFollower, virtuallog.RolePrimary, virtuallog.RolePrimary}
	nodes := make([]*Node, 3)
	for i := 0; i < 3; i++ {
		id := uint64(i + 1)
		n, err := NewNode(ctx, NodeConfig{
			Mode:            ModeSelfHosted,
			Role:            roles[i],
			NodeID:          id,
			DataDir:         filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id)),
			MultiRange:      true,
			HTTPAddr:        httpAddrs[i],
			RaftAddr:        raftAddrs[i],
			P2PStreamAddr:   streamAddrs[i],
			Peers:           peers,
			PeerStreamAddrs: peerStreamAddrs,
			PeerHTTPAddrs:   peerHTTPAddrs,
			MaxBodyBytes:    maxBody,
			TickInterval:    10 * time.Millisecond,
			ElectionTick:    8,
			HeartbeatTick:   1,
			PollInterval:    15 * time.Millisecond,
			DisableWALSync:  true,
		})
		if err != nil {
			for j := 0; j < i; j++ {
				_ = nodes[j].Close(context.Background())
			}
			t.Fatalf("NewNode(%d): %v", id, err)
		}
		nodes[i] = n
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Close(context.Background())
			}
		}
	}()

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, n := range nodes {
			if st, err := n.Status(); err != nil || st.RangeCount != 1 {
				ok = false
				break
			}
		}
		if ok {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	httpClient := &http.Client{Timeout: 15 * time.Second}

	// Exact MaxBodyBytes (4 MiB) payload sent to RoleFollower node 1: base64 JSON
	// expands to ~5.33 MiB (> maxBody + 1 MiB) and MUST succeed when forwarded!
	payload := bytes.Repeat([]byte("A"), int(maxBody))
	req, _ := http.NewRequestWithContext(ctx, http.MethodPut, nodes[0].HTTPURL()+"/kv/big-b64", bytes.NewReader(payload))
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("follower PUT 4 MiB /kv/big-b64: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("follower PUT 4 MiB /kv/big-b64 status=%d body=%s", resp.StatusCode, string(body))
	}

	getResp, err := httpClient.Get(nodes[0].HTTPURL() + "/kv/big-b64?consistency=linearizable")
	if err != nil {
		t.Fatalf("follower GET /kv/big-b64: %v", err)
	}
	got, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || !bytes.Equal(got, payload) {
		t.Fatalf("follower GET /kv/big-b64: status=%d len=%d want %d", getResp.StatusCode, len(got), len(payload))
	}

	// MaxBodyBytes + 1 byte PUT to follower MUST still be rejected with 413.
	tooBig := bytes.Repeat([]byte("B"), int(maxBody)+1)
	overReq, _ := http.NewRequestWithContext(ctx, http.MethodPut, nodes[0].HTTPURL()+"/kv/too-big", bytes.NewReader(tooBig))
	overResp, err := httpClient.Do(overReq)
	if err != nil {
		t.Fatalf("follower PUT 4 MiB+1: %v", err)
	}
	_, _ = io.Copy(io.Discard, overResp.Body)
	_ = overResp.Body.Close()
	if overResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("follower PUT 4 MiB+1 status=%d want 413", overResp.StatusCode)
	}

	// Direct /v1/ranges/kv-submit to primary with decoded Value > MaxBodyBytes
	// (even though the base64 JSON fits under maxWireBytes) MUST be rejected with 413!
	directBody, err := json.Marshal(rangeKVForwardRequest{
		Key:            []byte("too-big-direct"),
		Op:             "put",
		Value:          tooBig,
		IdempotencyKey: "idem-too-big-direct",
		ExpectedEpoch:  1,
	})
	if err != nil {
		t.Fatalf("marshal direct oversized kv-submit: %v", err)
	}
	directReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, nodes[1].HTTPURL()+"/v1/ranges/kv-submit", bytes.NewReader(directBody))
	directReq.Header.Set("Content-Type", "application/json")
	directResp, err := httpClient.Do(directReq)
	if err != nil {
		t.Fatalf("direct POST /v1/ranges/kv-submit 4 MiB+1: %v", err)
	}
	directRespBody, _ := io.ReadAll(directResp.Body)
	_ = directResp.Body.Close()
	if directResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("direct POST /v1/ranges/kv-submit 4 MiB+1 status=%d body=%s want 413", directResp.StatusCode, string(directRespBody))
	}
}

func TestShardedDaemon_OfflineReplicaBeforeFirstSplitRecoversRightKeys(t *testing.T) {
	runCase := func(t *testing.T, deleteInitialMeta bool, writePostSplit bool) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()

		ports := reserveLoopbackAddrs(t, 9)
		httpAddrs := []string{ports[0], ports[1], ports[2]}
		raftAddrs := []string{ports[3], ports[4], ports[5]}
		streamAddrs := []string{ports[6], ports[7], ports[8]}

		peers := map[uint64]string{
			1: raftAddrs[0],
			2: raftAddrs[1],
			3: raftAddrs[2],
		}
		peerStreamAddrs := map[uint64]string{
			1: streamAddrs[0],
			2: streamAddrs[1],
			3: streamAddrs[2],
		}
		peerHTTPAddrs := map[uint64]string{
			1: "http://" + httpAddrs[0],
			2: "http://" + httpAddrs[1],
			3: "http://" + httpAddrs[2],
		}

		rootDir := t.TempDir()
		dataDirs := []string{
			filepath.Join(rootDir, "n1"),
			filepath.Join(rootDir, "n2"),
			filepath.Join(rootDir, "n3"),
		}
		mkCfg := func(i int) NodeConfig {
			return NodeConfig{
				Mode:            ModeSelfHosted,
				NodeID:          uint64(i + 1),
				DataDir:         dataDirs[i],
				MultiRange:      true,
				HTTPAddr:        httpAddrs[i],
				RaftAddr:        raftAddrs[i],
				P2PStreamAddr:   streamAddrs[i],
				Peers:           peers,
				PeerStreamAddrs: peerStreamAddrs,
				PeerHTTPAddrs:   peerHTTPAddrs,
				TickInterval:    10 * time.Millisecond,
				ElectionTick:    8,
				HeartbeatTick:   1,
				PollInterval:    15 * time.Millisecond,
				DisableWALSync:  true,
			}
		}

		nodes := make([]*Node, 3)
		for i := 0; i < 3; i++ {
			n, err := NewNode(ctx, mkCfg(i))
			if err != nil {
				for j := 0; j < i; j++ {
					_ = nodes[j].Close(context.Background())
				}
				t.Fatalf("NewNode(%d): %v", i+1, err)
			}
			nodes[i] = n
		}
		defer func() {
			for _, n := range nodes {
				if n != nil {
					_ = n.Close(context.Background())
				}
			}
		}()

		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			ok := true
			for _, n := range nodes {
				if st, err := n.Status(); err != nil || st.RangeCount != 1 {
					ok = false
					break
				}
			}
			if ok {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}

		// Verify initial mount durably persisted LocalRangeMeta at epoch 1.
		for i, n := range nodes {
			meta, found, err := virtuallog.ReadLocalRangeMeta(n.RangeManager().DB(), rangedir.RangeID(1).PartitionID())
			if err != nil || !found || meta.RangeEpoch != 1 {
				t.Fatalf("node %d initial LocalRangeMeta: found=%v epoch=%d err=%v (want found=true epoch=1)",
					i+1, found, meta.RangeEpoch, err)
			}
		}

		var leaderNode *Node
		offlineIdx := -1
		for i, n := range nodes {
			if n.MetaRaftStore().IsLeader() {
				leaderNode = n
			} else if offlineIdx < 0 {
				offlineIdx = i
			}
		}
		if leaderNode == nil || offlineIdx < 0 {
			t.Fatalf("failed to pick MetaRaft leader and offline follower")
		}

		if deleteInitialMeta {
			// Simulate a legacy/crash DB where LocalRangeMeta was absent before the first split.
			metaKey := []byte(replication.SystemRangePrefix + rangedir.RangeID(1).PartitionID() + "/\x00meta")
			if err := nodes[offlineIdx].RangeManager().DB().Delete(metaKey); err != nil {
				t.Fatalf("delete initial LocalRangeMeta: %v", err)
			}
			if _, found, err := virtuallog.ReadLocalRangeMeta(nodes[offlineIdx].RangeManager().DB(), rangedir.RangeID(1).PartitionID()); err != nil || found {
				t.Fatalf("expected LocalRangeMeta absent after Delete, got found=%v err=%v", found, err)
			}
		}

		// Stop offline replica BEFORE the very first split!
		if err := nodes[offlineIdx].Close(ctx); err != nil {
			t.Fatalf("close offline node %d: %v", offlineIdx+1, err)
		}
		nodes[offlineIdx] = nil

		httpClient := &http.Client{Timeout: 10 * time.Second}
		putKV := func(baseURL, key, val string) {
			t.Helper()
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, baseURL+"/kv/"+key, strings.NewReader(val))
			if err != nil {
				t.Fatalf("build PUT %s: %v", key, err)
			}
			resp, err := httpClient.Do(req)
			if err != nil {
				t.Fatalf("PUT %s: %v", key, err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("PUT %s status=%d body=%s", key, resp.StatusCode, string(body))
			}
		}

		// Commit pre-split keys spanning BOTH halves of the future split on the 2/3 quorum.
		wantKeys := map[string]string{
			"a-pre-split": "val-a-pre",
			"z-pre-split": "val-z-pre",
		}
		putKV(leaderNode.HTTPURL(), "a-pre-split", "val-a-pre")
		putKV(leaderNode.HTTPURL(), "z-pre-split", "val-z-pre")

		// Split range 1 at "kv/m" -> range 1 ["", "kv/m")@epoch2 + range 2 ["kv/m", "")@epoch2.
		splitResp, err := httpClient.Post(leaderNode.HTTPURL()+"/v1/ranges/split", "application/json", strings.NewReader(`{"range_id":1,"split_key":"kv/m"}`))
		if err != nil {
			t.Fatalf("POST /v1/ranges/split: %v", err)
		}
		splitRaw, _ := io.ReadAll(splitResp.Body)
		_ = splitResp.Body.Close()
		if splitResp.StatusCode != http.StatusOK {
			t.Fatalf("split status=%d body=%s", splitResp.StatusCode, string(splitRaw))
		}

		// Wait for both live nodes to converge to RangeCount == 2.
		liveDeadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(liveDeadline) {
			ok := true
			for i, n := range nodes {
				if i == offlineIdx || n == nil {
					continue
				}
				if n.RangeManager().RangeCount() != 2 {
					ok = false
					break
				}
			}
			if ok {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}

		if writePostSplit {
			wantKeys["z-post-split"] = "val-z-post"
			putKV(leaderNode.HTTPURL(), "z-post-split", "val-z-post")
		}

		// Restart the offline node from disk: it MUST replay epoch-1 writes + SplitBarrier
		// (preserving z-pre-split in SharedDB) and mount both range-1 & range-2 at epoch 2!
		restarted, err := NewNode(ctx, mkCfg(offlineIdx))
		if err != nil {
			t.Fatalf("restart offline node %d: %v", offlineIdx+1, err)
		}
		nodes[offlineIdx] = restarted

		convergeDeadline := time.Now().Add(25 * time.Second)
		for time.Now().Before(convergeDeadline) {
			h1 := restarted.RangeManager().Host(1)
			h2 := restarted.RangeManager().Host(2)
			if h1 != nil && h2 != nil && h1.RangeEpoch() == 2 && h2.RangeEpoch() == 2 && restarted.RangeManager().RangeCount() == 2 {
				b1, ok1 := h1.RangeBounds()
				b2, ok2 := h2.RangeBounds()
				if ok1 && ok2 && string(b1.EndKey) == "kv/m" && string(b2.StartKey) == "kv/m" {
					break
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		h1 := restarted.RangeManager().Host(1)
		h2 := restarted.RangeManager().Host(2)
		if h1 == nil || h2 == nil || h1.RangeEpoch() != 2 || h2.RangeEpoch() != 2 || restarted.RangeManager().RangeCount() != 2 {
			t.Fatalf("restarted node did not converge to split ranges at epoch 2: h1=%v h2=%v rangeCount=%d",
				h1 != nil, h2 != nil, restarted.RangeManager().RangeCount())
		}

		// Verify EVERY pre-split (and post-split) key exists directly in restarted's
		// SharedDB and is served cleanly via linearizable GET!
		for k, want := range wantKeys {
			rawVal, gerr := restarted.RangeManager().DB().Get(makeKVDBKey(k))
			if gerr != nil || string(rawVal) != want {
				t.Fatalf("restarted SharedDB.Get(%q): got=%q err=%v want=%q", k, string(rawVal), gerr, want)
			}
			getResp, herr := httpClient.Get(restarted.HTTPURL() + "/kv/" + k + "?consistency=linearizable")
			if herr != nil {
				t.Fatalf("restarted GET %s: %v", k, herr)
			}
			got, _ := io.ReadAll(getResp.Body)
			_ = getResp.Body.Close()
			if getResp.StatusCode != http.StatusOK || string(got) != want {
				t.Fatalf("restarted GET %s: status=%d got=%q want=%q", k, getResp.StatusCode, string(got), want)
			}
		}
	}

	t.Run("persisted_initial_meta_zero_post_split_writes", func(t *testing.T) {
		runCase(t, false, false)
	})
	t.Run("missing_local_meta_with_post_split_writes", func(t *testing.T) {
		runCase(t, true, true)
	})
}

func TestRangeManager_MountRangeInitialMetaBeforeOpenAndRollbackOnError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var (
		mu              sync.Mutex
		sawMetaInOpen   bool
		seenMetaEpoch   uint64
		seenMetaPartID  string
		shouldCheckPart = rangedir.RangeID(1).PartitionID()
	)
	rm, err := NewRangeManager(ctx, RangeManagerConfig{
		NodeID:        1,
		OwnerID:       "n1",
		DataDir:       t.TempDir(),
		RaftAddr:      "127.0.0.1:0",
		P2PStreamAddr: "127.0.0.1:0",
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  8,
		HeartbeatTick: 1,
		PollInterval:  15 * time.Millisecond,
		ApplyFuncFactory: func(db *treedb.DB) replication.ApplyFunc {
			// ApplyFuncFactory runs inside OpenReplicaHost/OpenPartitionHost
			// BEFORE cold-mount replay and BEFORE background tailing starts!
			if meta, found, rerr := virtuallog.ReadLocalRangeMeta(db, shouldCheckPart); rerr == nil && found {
				mu.Lock()
				sawMetaInOpen = true
				seenMetaEpoch = meta.RangeEpoch
				seenMetaPartID = meta.PartitionID
				mu.Unlock()
			}
			return func(_ treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
				return nil, nil
			}
		},
	})
	if err != nil {
		t.Fatalf("NewRangeManager: %v", err)
	}
	defer func() { _ = rm.Close() }()

	// 1. Mount as RoleFollower with AutoStartTailing=true and verify LocalRangeMeta
	// was ALREADY persisted before OpenReplicaHost invoked ApplyFuncFactory / tailing!
	desc1 := rangedir.RangeDescriptor{
		RangeID:           1,
		StartKey:          nil,
		EndKey:            []byte("kv/m"),
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	}
	if _, err := rm.MountRange(ctx, MountRangeConfig{
		Descriptor:       desc1,
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: true,
	}); err != nil {
		t.Fatalf("MountRange(1): %v", err)
	}
	mu.Lock()
	gotSaw := sawMetaInOpen
	gotEpoch := seenMetaEpoch
	gotPart := seenMetaPartID
	mu.Unlock()
	if !gotSaw || gotEpoch != 1 || gotPart != desc1.PartitionID() {
		t.Fatalf("expected LocalRangeMeta persisted before OpenReplicaHost tailing: saw=%v epoch=%d part=%q", gotSaw, gotEpoch, gotPart)
	}

	// 2. Verify rollback when OpenReplicaHost fails (unreachable 2-voter quorum with
	// short timeout causes cold replay WaitLeader to fail inside OpenReplicaHost):
	// newly written initial LocalRangeMeta for range 2 MUST be cleaned up!
	desc2 := rangedir.RangeDescriptor{
		RangeID:           2,
		StartKey:          []byte("kv/m"),
		EndKey:            nil,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1, 2, 3},
		LeaseholderNodeID: 2,
		Tier:              virtuallog.TierHotSafekeeper,
	}
	failCtx, failCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer failCancel()
	if _, err := rm.MountRange(failCtx, MountRangeConfig{
		Descriptor:       desc2,
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: true,
	}); err == nil {
		t.Fatalf("expected MountRange(2) on unreachable 3-voter quorum to fail, got nil")
	}
	if _, found, err := virtuallog.ReadLocalRangeMeta(rm.DB(), desc2.PartitionID()); err != nil || found {
		t.Fatalf("expected failed MountRange(2) to roll back initial LocalRangeMeta, got found=%v err=%v", found, err)
	}

	// 3. Verify pre-existing LocalRangeMeta is NOT deleted if a subsequent MountRange fails!
	preMeta := virtuallog.LocalRangeMeta{
		PartitionID: desc2.PartitionID(),
		Bounds:      replication.RangeBounds{StartKey: []byte("kv/m"), EndKey: nil},
		RangeEpoch:  2,
	}
	rawPre, _ := json.Marshal(preMeta)
	if err := rm.DB().Set([]byte(replication.SystemRangePrefix+desc2.PartitionID()+"/\x00meta"), rawPre); err != nil {
		t.Fatalf("seed pre-existing LocalRangeMeta: %v", err)
	}
	failCtx2, failCancel2 := context.WithTimeout(ctx, 150*time.Millisecond)
	defer failCancel2()
	if _, err := rm.MountRange(failCtx2, MountRangeConfig{
		Descriptor:       desc2,
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: true,
	}); err == nil {
		t.Fatalf("expected second MountRange(2) to fail, got nil")
	}
	if gotMeta, found, err := virtuallog.ReadLocalRangeMeta(rm.DB(), desc2.PartitionID()); err != nil || !found || gotMeta.RangeEpoch != 2 {
		t.Fatalf("expected pre-existing LocalRangeMeta preserved after failed MountRange(2), got found=%v epoch=%d err=%v", found, gotMeta.RangeEpoch, err)
	}
}

func TestShardedDaemon_MixedRoleFollowerMetaLeaderSplitMerge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	ports := reserveLoopbackAddrs(t, 9)
	httpAddrs := []string{ports[0], ports[1], ports[2]}
	raftAddrs := []string{ports[3], ports[4], ports[5]}
	streamAddrs := []string{ports[6], ports[7], ports[8]}

	peers := map[uint64]string{
		1: raftAddrs[0],
		2: raftAddrs[1],
		3: raftAddrs[2],
	}
	peerStreamAddrs := map[uint64]string{
		1: streamAddrs[0],
		2: streamAddrs[1],
		3: streamAddrs[2],
	}
	peerHTTPAddrs := map[uint64]string{
		1: "http://" + httpAddrs[0],
		2: "http://" + httpAddrs[1],
		3: "http://" + httpAddrs[2],
	}

	// Node 1 is RoleFollower (non-writable data ranges) yet is a MetaRaft voter
	// (NodeIDs[0]) with the shortest election timeout so it becomes the
	// embedded MetaRaftStore leader.
	roles := []virtuallog.Role{virtuallog.RoleFollower, virtuallog.RolePrimary, virtuallog.RolePrimary}
	electionTicks := []int{6, 30, 30}
	nodes := make([]*Node, 3)
	for i := 0; i < 3; i++ {
		id := uint64(i + 1)
		n, err := NewNode(ctx, NodeConfig{
			Mode:            ModeSelfHosted,
			Role:            roles[i],
			NodeID:          id,
			DataDir:         filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id)),
			MultiRange:      true,
			HTTPAddr:        httpAddrs[i],
			RaftAddr:        raftAddrs[i],
			P2PStreamAddr:   streamAddrs[i],
			Peers:           peers,
			PeerStreamAddrs: peerStreamAddrs,
			PeerHTTPAddrs:   peerHTTPAddrs,
			TickInterval:    10 * time.Millisecond,
			ElectionTick:    electionTicks[i],
			HeartbeatTick:   1,
			PollInterval:    15 * time.Millisecond,
			DisableWALSync:  true,
		})
		if err != nil {
			for j := 0; j < i; j++ {
				_ = nodes[j].Close(context.Background())
			}
			t.Fatalf("NewNode(%d): %v", id, err)
		}
		nodes[i] = n
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Close(context.Background())
			}
		}
	}()

	waitAllRangeCount := func(want int) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			ok := true
			for _, n := range nodes {
				if st, err := n.Status(); err != nil || st.RangeCount != want {
					ok = false
					break
				}
			}
			if ok {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		for _, n := range nodes {
			st, _ := n.Status()
			t.Logf("node %d role=%s status=%+v metaLeader=%d", n.cfg.NodeID, n.cfg.Role, st, n.MetaRaftStore().LeaderID())
		}
		t.Fatalf("timed out waiting for all 3 nodes to reach RangeCount=%d", want)
	}
	waitAllRangeCount(1)

	leaderDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(leaderDeadline) && !nodes[0].MetaRaftStore().IsLeader() {
		time.Sleep(20 * time.Millisecond)
	}
	if !nodes[0].MetaRaftStore().IsLeader() {
		t.Fatalf("expected RoleFollower node 1 to hold MetaRaftStore leadership (leader=%d)", nodes[0].MetaRaftStore().LeaderID())
	}
	if nodes[0].RangeManager().Host(1).Role() != virtuallog.RoleFollower {
		t.Fatalf("expected node 1 range 1 role=RoleFollower, got %s", nodes[0].RangeManager().Host(1).Role())
	}
	if nodes[1].RangeManager().Host(1).Role() != virtuallog.RolePrimary || nodes[2].RangeManager().Host(1).Role() != virtuallog.RolePrimary {
		t.Fatalf("expected nodes 2 and 3 range 1 role=RolePrimary")
	}

	httpClient := &http.Client{Timeout: 15 * time.Second}
	putKV := func(baseURL, key, val string) string {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, baseURL+"/kv/"+key, strings.NewReader(val))
		if err != nil {
			t.Fatalf("build PUT %s: %v", key, err)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("PUT %s: %v", key, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT %s status=%d body=%s", key, resp.StatusCode, string(body))
		}
		return resp.Header.Get("X-TreeDB-Range-ID")
	}
	getKV := func(baseURL, key string) (string, string) {
		t.Helper()
		resp, err := httpClient.Get(baseURL + "/kv/" + key + "?consistency=linearizable")
		if err != nil {
			t.Fatalf("GET %s: %v", key, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d body=%s", key, resp.StatusCode, string(body))
		}
		return string(body), resp.Header.Get("X-TreeDB-Range-ID")
	}
	postJSON := func(url, body string) (int, []byte) {
		t.Helper()
		resp, err := httpClient.Post(url, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST %s: %v", url, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, raw
	}

	// Internal barrier endpoint on the RoleFollower MUST fail closed with 409
	// read_only_replica and MUST NOT forward/loop back through MetaRaft routing.
	snap, _, err := nodes[0].rangeDir.Snapshot(ctx)
	if err != nil || len(snap) != 1 {
		t.Fatalf("snapshot initial range: err=%v len=%d", err, len(snap))
	}
	roReq, _ := json.Marshal(rangeExecSplitBarrierRequest{
		Parent:         snap[0],
		NewRangeID:     99,
		SplitKey:       []byte("kv/m"),
		NextRangeEpoch: snap[0].RangeEpoch + 1,
	})
	roStatus, roBody := postJSON(nodes[0].HTTPURL()+"/v1/ranges/exec-split-barrier", string(roReq))
	if roStatus != http.StatusConflict || !strings.Contains(string(roBody), errCodeReadOnlyReplica) {
		t.Fatalf("expected 409 read_only_replica on RoleFollower exec-split-barrier, got status=%d body=%s", roStatus, string(roBody))
	}

	// Pre-split writes (one routed through the RoleFollower MetaRaft leader).
	putKV(nodes[0].HTTPURL(), "a-pre", "val-a-pre")
	putKV(nodes[1].HTTPURL(), "z-pre", "val-z-pre")

	// 1. POST /v1/ranges/split sent directly to RoleFollower MetaRaft leader.
	status, raw := postJSON(nodes[0].HTTPURL()+"/v1/ranges/split", `{"range_id":1,"split_key":"kv/m"}`)
	if status != http.StatusOK {
		t.Fatalf("split via RoleFollower MetaRaft leader: status=%d body=%s", status, string(raw))
	}
	var split1 rangedir.SplitOutcome
	if err := json.Unmarshal(raw, &split1); err != nil {
		t.Fatalf("decode split1: %v body=%s", err, string(raw))
	}
	if split1.Left.RangeID != 1 || split1.Right.RangeID != 2 {
		t.Fatalf("unexpected split1 outcome: %+v", split1)
	}
	waitAllRangeCount(2)

	if rid := putKV(nodes[0].HTTPURL(), "b-post", "val-b-post"); rid != "1" {
		t.Fatalf("PUT b-post routed to range %q, want 1", rid)
	}
	if rid := putKV(nodes[2].HTTPURL(), "y-post", "val-y-post"); rid != "2" {
		t.Fatalf("PUT y-post routed to range %q, want 2", rid)
	}
	for _, n := range nodes {
		if v, rid := getKV(n.HTTPURL(), "a-pre"); v != "val-a-pre" || rid != "1" {
			t.Fatalf("node %d a-pre: v=%q rid=%q", n.cfg.NodeID, v, rid)
		}
		if v, rid := getKV(n.HTTPURL(), "z-pre"); v != "val-z-pre" || rid != "2" {
			t.Fatalf("node %d z-pre: v=%q rid=%q", n.cfg.NodeID, v, rid)
		}
	}

	// 2. POST /v1/ranges/merge sent directly to RoleFollower MetaRaft leader.
	if !nodes[0].MetaRaftStore().IsLeader() {
		t.Fatalf("RoleFollower node 1 lost MetaRaft leadership before merge 1")
	}
	status, raw = postJSON(nodes[0].HTTPURL()+"/v1/ranges/merge", `{"left_range_id":1,"right_range_id":2}`)
	if status != http.StatusOK {
		t.Fatalf("merge via RoleFollower MetaRaft leader: status=%d body=%s", status, string(raw))
	}
	var merge1 rangedir.MergeOutcome
	if err := json.Unmarshal(raw, &merge1); err != nil {
		t.Fatalf("decode merge1: %v body=%s", err, string(raw))
	}
	if merge1.Merged.RangeID != 1 || merge1.RetiredRight != 2 {
		t.Fatalf("unexpected merge1 outcome: %+v", merge1)
	}
	waitAllRangeCount(1)

	for _, n := range nodes {
		for k, want := range map[string]string{
			"a-pre":  "val-a-pre",
			"b-post": "val-b-post",
			"y-post": "val-y-post",
			"z-pre":  "val-z-pre",
		} {
			if v, rid := getKV(n.HTTPURL(), k); v != want || rid != "1" {
				t.Fatalf("post-merge1 node %d %s: v=%q rid=%q want=%q", n.cfg.NodeID, k, v, rid, want)
			}
		}
	}

	// 3. POST /v1/ranges/split (auto-estimated split key!) sent to RolePrimary
	// non-leader node 2 (forwards to RoleFollower MetaRaft leader, which
	// dispatches barrier execution back to a writable RolePrimary peer).
	if !nodes[0].MetaRaftStore().IsLeader() {
		t.Fatalf("RoleFollower node 1 lost MetaRaft leadership before split 2")
	}
	status, raw = postJSON(nodes[1].HTTPURL()+"/v1/ranges/split", `{"range_id":1}`)
	if status != http.StatusOK {
		t.Fatalf("auto split via RolePrimary node 2: status=%d body=%s", status, string(raw))
	}
	var split2 rangedir.SplitOutcome
	if err := json.Unmarshal(raw, &split2); err != nil {
		t.Fatalf("decode split2: %v body=%s", err, string(raw))
	}
	if split2.Left.RangeID != 1 || split2.Right.RangeID != 3 {
		t.Fatalf("unexpected split2 outcome: %+v (want monotonic right=3)", split2)
	}
	waitAllRangeCount(2)

	// 4. POST /v1/ranges/merge sent to RolePrimary non-leader node 3.
	if !nodes[0].MetaRaftStore().IsLeader() {
		t.Fatalf("RoleFollower node 1 lost MetaRaft leadership before merge 2")
	}
	status, raw = postJSON(nodes[2].HTTPURL()+"/v1/ranges/merge", `{"left_range_id":1,"right_range_id":3}`)
	if status != http.StatusOK {
		t.Fatalf("merge via RolePrimary node 3: status=%d body=%s", status, string(raw))
	}
	var merge2 rangedir.MergeOutcome
	if err := json.Unmarshal(raw, &merge2); err != nil {
		t.Fatalf("decode merge2: %v body=%s", err, string(raw))
	}
	if merge2.Merged.RangeID != 1 || merge2.RetiredRight != 3 {
		t.Fatalf("unexpected merge2 outcome: %+v", merge2)
	}
	waitAllRangeCount(1)

	for _, n := range nodes {
		for k, want := range map[string]string{
			"a-pre":  "val-a-pre",
			"b-post": "val-b-post",
			"y-post": "val-y-post",
			"z-pre":  "val-z-pre",
		} {
			if v, rid := getKV(n.HTTPURL(), k); v != want || rid != "1" {
				t.Fatalf("post-merge2 node %d %s: v=%q rid=%q want=%q", n.cfg.NodeID, k, v, rid, want)
			}
		}
	}
}

func TestShardedDaemon_CodeRabbitRegressions(t *testing.T) {
	t.Run("atomic_host_epoch_and_update_range_epoch", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		rm, err := NewRangeManager(ctx, RangeManagerConfig{
			NodeID:           1,
			OwnerID:          "node-1",
			DataDir:          filepath.Join(t.TempDir(), "rm"),
			RaftAddr:         "127.0.0.1:0",
			P2PStreamAddr:    "127.0.0.1:0",
			TickInterval:     10 * time.Millisecond,
			ElectionTick:     8,
			HeartbeatTick:    1,
			PollInterval:     10 * time.Millisecond,
			ApplyFuncFactory: makeRangeTestApplyFunc,
			CanBatchApply:    canBatchKVCommand,
		})
		if err != nil {
			t.Fatalf("NewRangeManager: %v", err)
		}
		defer func() { _ = rm.Close() }()

		desc := rangedir.RangeDescriptor{
			RangeID:           1,
			StartKey:          nil,
			EndKey:            nil,
			RangeEpoch:        2,
			ConsensusEpoch:    1,
			Voters:            []uint64{1},
			LeaseholderNodeID: 1,
			Tier:              virtuallog.TierHotSafekeeper,
		}
		host, err := rm.MountRange(ctx, MountRangeConfig{
			Descriptor: desc,
			Role:       virtuallog.RolePrimary,
		})
		if err != nil {
			t.Fatalf("MountRange: %v", err)
		}

		// Simulate a concurrent barrier advancing the host directly to epoch 3
		// while manager metadata still shows epoch 2.
		if prev, ok := host.SetRangeEpochIfAtLeast(3); !ok || prev != 2 {
			t.Fatalf("SetRangeEpochIfAtLeast(3) = (%d, %v), want (2, true)", prev, ok)
		}
		if cur, ok := host.SetRangeEpochIfAtLeast(2); ok || cur != 3 {
			t.Fatalf("SetRangeEpochIfAtLeast(2) = (%d, %v), want (3, false)", cur, ok)
		}
		if err := rm.UpdateRangeBounds(1, nil, []byte("m"), 2); !errors.Is(err, rangedir.ErrStaleRangeEpoch) {
			t.Fatalf("UpdateRangeBounds stale epoch err=%v, want ErrStaleRangeEpoch", err)
		}
		if err := rm.UpdateRangeEpoch(1, 2); !errors.Is(err, rangedir.ErrStaleRangeEpoch) {
			t.Fatalf("UpdateRangeEpoch stale epoch err=%v, want ErrStaleRangeEpoch", err)
		}
		if got := host.RangeEpoch(); got != 3 {
			t.Fatalf("host epoch=%d after rejected updates, want 3", got)
		}
		mounted := rm.MountedDescriptors()
		if len(mounted) != 1 || len(mounted[0].EndKey) != 0 || mounted[0].RangeEpoch != 2 {
			t.Fatalf("manager descriptor mutated on rejected update: %+v", mounted)
		}
		if err := rm.UpdateRangeBounds(1, nil, []byte("m"), 3); err != nil {
			t.Fatalf("UpdateRangeBounds(epoch=3) failed: %v", err)
		}
		if err := rm.UpdateRangeEpoch(1, 4); err != nil {
			t.Fatalf("UpdateRangeEpoch(4) failed: %v", err)
		}
		if host.RangeEpoch() != 4 {
			t.Fatalf("host epoch=%d, want 4", host.RangeEpoch())
		}
	})

	t.Run("follower_forward_preserves_invalid_utf8_key", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		ports := reserveLoopbackAddrs(t, 9)
		httpAddrs := []string{ports[0], ports[1], ports[2]}
		raftAddrs := []string{ports[3], ports[4], ports[5]}
		streamAddrs := []string{ports[6], ports[7], ports[8]}
		peers := map[uint64]string{1: raftAddrs[0], 2: raftAddrs[1], 3: raftAddrs[2]}
		peerStreamAddrs := map[uint64]string{1: streamAddrs[0], 2: streamAddrs[1], 3: streamAddrs[2]}
		peerHTTPAddrs := map[uint64]string{1: "http://" + httpAddrs[0], 2: "http://" + httpAddrs[1], 3: "http://" + httpAddrs[2]}

		roles := []virtuallog.Role{virtuallog.RolePrimary, virtuallog.RolePrimary, virtuallog.RoleFollower}
		nodes := make([]*Node, 3)
		for i := 0; i < 3; i++ {
			id := uint64(i + 1)
			n, err := NewNode(ctx, NodeConfig{
				Mode:            ModeSelfHosted,
				Role:            roles[i],
				NodeID:          id,
				DataDir:         filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id)),
				MultiRange:      true,
				HTTPAddr:        httpAddrs[i],
				RaftAddr:        raftAddrs[i],
				P2PStreamAddr:   streamAddrs[i],
				Peers:           peers,
				PeerStreamAddrs: peerStreamAddrs,
				PeerHTTPAddrs:   peerHTTPAddrs,
				TickInterval:    10 * time.Millisecond,
				ElectionTick:    8,
				HeartbeatTick:   1,
				PollInterval:    15 * time.Millisecond,
				DisableWALSync:  true,
			})
			if err != nil {
				for j := 0; j < i; j++ {
					_ = nodes[j].Close(context.Background())
				}
				t.Fatalf("NewNode(%d): %v", id, err)
			}
			nodes[i] = n
		}
		defer func() {
			for _, n := range nodes {
				if n != nil {
					_ = n.Close(context.Background())
				}
			}
		}()

		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			ok := true
			for _, n := range nodes {
				if st, err := n.Status(); err != nil || st.RangeCount != 1 {
					ok = false
					break
				}
			}
			if ok {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}

		httpClient := &http.Client{Timeout: 10 * time.Second}
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, nodes[2].HTTPURL()+"/kv/%FF", strings.NewReader("raw-ff-val"))
		if err != nil {
			t.Fatalf("build PUT /kv/%%FF: %v", err)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("follower PUT /kv/%%FF: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("follower PUT /kv/%%FF status=%d body=%s", resp.StatusCode, string(body))
		}

		for _, n := range nodes {
			getResp, err := httpClient.Get(n.HTTPURL() + "/kv/%FF?consistency=linearizable")
			if err != nil {
				t.Fatalf("node %d GET /kv/%%FF: %v", n.cfg.NodeID, err)
			}
			got, _ := io.ReadAll(getResp.Body)
			_ = getResp.Body.Close()
			if getResp.StatusCode != http.StatusOK || string(got) != "raw-ff-val" {
				t.Fatalf("node %d GET /kv/%%FF: status=%d got=%q want raw-ff-val", n.cfg.NodeID, getResp.StatusCode, string(got))
			}
			if getResp.Header.Get("X-TreeDB-Epoch") == "" || getResp.Header.Get("X-TreeDB-Index") == "" || getResp.Header.Get("X-TreeDB-Index") == "0" {
				t.Fatalf("node %d GET /kv/%%FF missing/zero watermark headers: epoch=%q index=%q",
					n.cfg.NodeID, getResp.Header.Get("X-TreeDB-Epoch"), getResp.Header.Get("X-TreeDB-Index"))
			}
		}

		// Replacement character U+FFFD (%EF%BF%BD) MUST NOT have been written!
		fffdResp, err := httpClient.Get(nodes[0].HTTPURL() + "/kv/%EF%BF%BD?consistency=linearizable")
		if err != nil {
			t.Fatalf("GET /kv/%%EF%%BF%%BD: %v", err)
		}
		_, _ = io.Copy(io.Discard, fffdResp.Body)
		_ = fffdResp.Body.Close()
		if fffdResp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET /kv/%%EF%%BF%%BD: status=%d want 404 (key bytes corrupted to U+FFFD)", fffdResp.StatusCode)
		}
	})

	t.Run("mixed_role_executor_recovers_frozen_merge", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()

		ports := reserveLoopbackAddrs(t, 9)
		httpAddrs := []string{ports[0], ports[1], ports[2]}
		raftAddrs := []string{ports[3], ports[4], ports[5]}
		streamAddrs := []string{ports[6], ports[7], ports[8]}
		peers := map[uint64]string{1: raftAddrs[0], 2: raftAddrs[1], 3: raftAddrs[2]}
		peerStreamAddrs := map[uint64]string{1: streamAddrs[0], 2: streamAddrs[1], 3: streamAddrs[2]}
		peerHTTPAddrs := map[uint64]string{1: "http://" + httpAddrs[0], 2: "http://" + httpAddrs[1], 3: "http://" + httpAddrs[2]}

		roles := []virtuallog.Role{virtuallog.RoleFollower, virtuallog.RolePrimary, virtuallog.RolePrimary}
		electionTicks := []int{6, 30, 30}
		nodes := make([]*Node, 3)
		for i := 0; i < 3; i++ {
			id := uint64(i + 1)
			n, err := NewNode(ctx, NodeConfig{
				Mode:            ModeSelfHosted,
				Role:            roles[i],
				NodeID:          id,
				DataDir:         filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id)),
				MultiRange:      true,
				HTTPAddr:        httpAddrs[i],
				RaftAddr:        raftAddrs[i],
				P2PStreamAddr:   streamAddrs[i],
				Peers:           peers,
				PeerStreamAddrs: peerStreamAddrs,
				PeerHTTPAddrs:   peerHTTPAddrs,
				TickInterval:    10 * time.Millisecond,
				ElectionTick:    electionTicks[i],
				HeartbeatTick:   1,
				PollInterval:    20 * time.Millisecond,
				DisableWALSync:  true,
			})
			if err != nil {
				for j := 0; j < i; j++ {
					_ = nodes[j].Close(context.Background())
				}
				t.Fatalf("NewNode(%d): %v", id, err)
			}
			nodes[i] = n
		}
		defer func() {
			for _, n := range nodes {
				if n != nil {
					_ = n.Close(context.Background())
				}
			}
		}()

		waitAllRangeCount := func(want int) {
			t.Helper()
			deadline := time.Now().Add(20 * time.Second)
			for time.Now().Before(deadline) {
				ok := true
				for _, n := range nodes {
					if st, err := n.Status(); err != nil || st.RangeCount != want {
						ok = false
						break
					}
				}
				if ok {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			t.Fatalf("timed out waiting for RangeCount=%d", want)
		}
		waitAllRangeCount(1)

		leaderDeadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(leaderDeadline) && !nodes[0].MetaRaftStore().IsLeader() {
			time.Sleep(20 * time.Millisecond)
		}
		if !nodes[0].MetaRaftStore().IsLeader() {
			t.Fatalf("expected RoleFollower node 1 to hold MetaRaft leadership")
		}

		httpClient := &http.Client{Timeout: 15 * time.Second}
		for _, kv := range [][2]string{{"a-frz", "va"}, {"z-frz", "vz"}} {
			req, _ := http.NewRequestWithContext(ctx, http.MethodPut, nodes[1].HTTPURL()+"/kv/"+kv[0], strings.NewReader(kv[1]))
			resp, err := httpClient.Do(req)
			if err != nil {
				t.Fatalf("PUT %s: %v", kv[0], err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("PUT %s status=%d", kv[0], resp.StatusCode)
			}
		}

		splitResp, err := httpClient.Post(nodes[0].HTTPURL()+"/v1/ranges/split", "application/json", strings.NewReader(`{"range_id":1,"split_key":"kv/m"}`))
		if err != nil {
			t.Fatalf("POST split: %v", err)
		}
		raw, _ := io.ReadAll(splitResp.Body)
		_ = splitResp.Body.Close()
		if splitResp.StatusCode != http.StatusOK {
			t.Fatalf("split status=%d body=%s", splitResp.StatusCode, string(raw))
		}
		waitAllRangeCount(2)

		// Simulate exec-merge-barrier being canceled on RolePrimary executor node 2
		// right after FreezeForMerge succeeds and before ProposeMergeBarrier commits!
		r2 := nodes[1].RangeManager().Host(2)
		if r2 == nil {
			t.Fatalf("node 2 missing range 2")
		}
		if _, err := r2.FreezeForMerge(ctx, rangedir.RangeID(1).PartitionID(), 1); err != nil {
			t.Fatalf("FreezeForMerge on executor: %v", err)
		}
		if _, frozen := nodes[0].RangeManager().Host(2).FrozenForMergeState(); frozen {
			t.Fatalf("expected RoleFollower MetaRaft leader to have no local FrozenForMerge state")
		}

		// Executor's background reconciler MUST resume and complete the merge via MetaRaft leader!
		waitAllRangeCount(1)
		for _, n := range nodes {
			for _, kv := range [][2]string{{"a-frz", "va"}, {"z-frz", "vz"}} {
				resp, err := httpClient.Get(n.HTTPURL() + "/kv/" + kv[0] + "?consistency=linearizable")
				if err != nil {
					t.Fatalf("node %d GET %s: %v", n.cfg.NodeID, kv[0], err)
				}
				got, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK || string(got) != kv[1] {
					t.Fatalf("node %d GET %s: status=%d got=%q want=%q", n.cfg.NodeID, kv[0], resp.StatusCode, string(got), kv[1])
				}
			}
		}
	})

	t.Run("close_cancels_http_work_before_waiting_for_reconciler", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		n, err := NewNode(ctx, NodeConfig{
			Mode:           ModeSelfHosted,
			NodeID:         1,
			DataDir:        filepath.Join(t.TempDir(), "n1"),
			MultiRange:     true,
			HTTPAddr:       "127.0.0.1:0",
			RaftAddr:       "127.0.0.1:0",
			P2PStreamAddr:  "127.0.0.1:0",
			TickInterval:   10 * time.Millisecond,
			ElectionTick:   8,
			HeartbeatTick:  1,
			PollInterval:   10 * time.Millisecond,
			DisableWALSync: true,
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}

		// Hold reconcileMu from a goroutine simulating an HTTP request blocked on
		// n.baseCtx (canceled by Node.Close), and kick the reconciler so it
		// blocks waiting on reconcileMu.
		locked := make(chan struct{})
		released := make(chan struct{})
		go func() {
			n.reconcileMu.Lock()
			close(locked)
			<-n.baseCtx.Done()
			n.reconcileMu.Unlock()
			close(released)
		}()
		<-locked
		n.triggerRangeReconcile()
		time.Sleep(30 * time.Millisecond)

		closeDone := make(chan error, 1)
		go func() {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			closeDone <- n.Close(closeCtx)
		}()

		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Node.Close: %v", err)
			}
		case <-time.After(4 * time.Second):
			t.Fatalf("Node.Close hung waiting for reconciler before canceling baseCtx")
		}
		<-released
	})

	t.Run("remote_split_retry_reuses_pending_child_id", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()

		ports := reserveLoopbackAddrs(t, 9)
		httpAddrs := []string{ports[0], ports[1], ports[2]}
		raftAddrs := []string{ports[3], ports[4], ports[5]}
		streamAddrs := []string{ports[6], ports[7], ports[8]}
		peers := map[uint64]string{1: raftAddrs[0], 2: raftAddrs[1], 3: raftAddrs[2]}
		peerStreamAddrs := map[uint64]string{1: streamAddrs[0], 2: streamAddrs[1], 3: streamAddrs[2]}
		peerHTTPAddrs := map[uint64]string{1: "http://" + httpAddrs[0], 2: "http://" + httpAddrs[1], 3: "http://" + httpAddrs[2]}

		roles := []virtuallog.Role{virtuallog.RoleFollower, virtuallog.RolePrimary, virtuallog.RolePrimary}
		electionTicks := []int{6, 30, 30}
		nodes := make([]*Node, 3)
		for i := 0; i < 3; i++ {
			id := uint64(i + 1)
			n, err := NewNode(ctx, NodeConfig{
				Mode:            ModeSelfHosted,
				Role:            roles[i],
				NodeID:          id,
				DataDir:         filepath.Join(t.TempDir(), fmt.Sprintf("n%d", id)),
				MultiRange:      true,
				HTTPAddr:        httpAddrs[i],
				RaftAddr:        raftAddrs[i],
				P2PStreamAddr:   streamAddrs[i],
				Peers:           peers,
				PeerStreamAddrs: peerStreamAddrs,
				PeerHTTPAddrs:   peerHTTPAddrs,
				TickInterval:    10 * time.Millisecond,
				ElectionTick:    electionTicks[i],
				HeartbeatTick:   1,
				PollInterval:    20 * time.Millisecond,
				DisableWALSync:  true,
			})
			if err != nil {
				for j := 0; j < i; j++ {
					_ = nodes[j].Close(context.Background())
				}
				t.Fatalf("NewNode(%d): %v", id, err)
			}
			nodes[i] = n
		}
		defer func() {
			for _, n := range nodes {
				if n != nil {
					_ = n.Close(context.Background())
				}
			}
		}()

		waitAllRangeCount := func(want int) {
			t.Helper()
			deadline := time.Now().Add(20 * time.Second)
			for time.Now().Before(deadline) {
				ok := true
				for _, n := range nodes {
					if st, err := n.Status(); err != nil || st.RangeCount != want {
						ok = false
						break
					}
				}
				if ok {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			t.Fatalf("timed out waiting for RangeCount=%d", want)
		}
		waitAllRangeCount(1)

		leaderDeadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(leaderDeadline) && !nodes[0].MetaRaftStore().IsLeader() {
			time.Sleep(20 * time.Millisecond)
		}
		if !nodes[0].MetaRaftStore().IsLeader() {
			t.Fatalf("expected RoleFollower node 1 to hold MetaRaft leadership")
		}

		// Pause MetaRaft leader's background reconciler and confirm the
		// catalog still holds only range 1 epoch 1 before testing reuse.
		nodes[0].stopRangeReconciler()

		snap, _, err := nodes[0].rangeDir.Snapshot(ctx)
		if err != nil || len(snap) != 1 {
			t.Fatalf("snapshot initial range: err=%v len=%d", err, len(snap))
		}
		origChildID, err := nodes[0].rangeDir.AllocateRangeID(ctx)
		if err != nil {
			t.Fatalf("AllocateRangeID: %v", err)
		}
		firstReqBody, _ := json.Marshal(rangeExecSplitBarrierRequest{
			Parent:         snap[0],
			NewRangeID:     uint64(origChildID),
			SplitKey:       []byte("kv/m"),
			NextRangeEpoch: snap[0].RangeEpoch + 1,
		})
		httpClient := &http.Client{Timeout: 15 * time.Second}
		resp, err := httpClient.Post(nodes[1].HTTPURL()+"/v1/ranges/exec-split-barrier", "application/json", bytes.NewReader(firstReqBody))
		if err != nil {
			t.Fatalf("first exec-split-barrier: %v", err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("first exec-split-barrier status=%d body=%s", resp.StatusCode, string(raw))
		}

		// Simulate a retry arriving at the executor with a newly allocated
		// child ID while the first barrier is still unpublished in _meta:
		// the executor MUST reuse origChildID and flag Recovered=true.
		retryChildID, err := nodes[0].rangeDir.AllocateRangeID(ctx)
		if err != nil {
			t.Fatalf("AllocateRangeID(retry): %v", err)
		}
		retryReqBody, _ := json.Marshal(rangeExecSplitBarrierRequest{
			Parent:         snap[0],
			NewRangeID:     uint64(retryChildID),
			SplitKey:       []byte("kv/m"),
			NextRangeEpoch: snap[0].RangeEpoch + 1,
		})
		retryResp, err := httpClient.Post(nodes[1].HTTPURL()+"/v1/ranges/exec-split-barrier", "application/json", bytes.NewReader(retryReqBody))
		if err != nil {
			t.Fatalf("retry exec-split-barrier: %v", err)
		}
		retryRaw, _ := io.ReadAll(retryResp.Body)
		_ = retryResp.Body.Close()
		if retryResp.StatusCode != http.StatusOK {
			t.Fatalf("retry exec-split-barrier status=%d body=%s", retryResp.StatusCode, string(retryRaw))
		}
		var barResp rangeExecSplitBarrierResponse
		if err := json.Unmarshal(retryRaw, &barResp); err != nil {
			t.Fatalf("decode retry barrier response: %v", err)
		}
		if !barResp.Recovered || barResp.Right.RangeID != origChildID || string(barResp.SplitKey) != "kv/m" {
			t.Fatalf("unexpected retry barrier response: %+v (want Recovered=true Right.RangeID=%d SplitKey=kv/m)", barResp, origChildID)
		}

		// A retry explicitly requesting a DIFFERENT split key MUST fail with 409.
		badKeyBody, _ := json.Marshal(rangeExecSplitBarrierRequest{
			Parent:         snap[0],
			NewRangeID:     uint64(retryChildID),
			SplitKey:       []byte("kv/t"),
			NextRangeEpoch: snap[0].RangeEpoch + 1,
		})
		badResp, err := httpClient.Post(nodes[1].HTTPURL()+"/v1/ranges/exec-split-barrier", "application/json", bytes.NewReader(badKeyBody))
		if err != nil {
			t.Fatalf("mismatched split key exec-split-barrier: %v", err)
		}
		_, _ = io.Copy(io.Discard, badResp.Body)
		_ = badResp.Body.Close()
		if badResp.StatusCode != http.StatusConflict {
			t.Fatalf("mismatched split key status=%d, want 409", badResp.StatusCode)
		}

		// Publish the recovered child ID on the MetaRaft leader and verify convergence.
		if _, _, _, err := nodes[0].commitSplitDescriptorsIdempotent(ctx, snap[0], barResp.SplitKey, barResp.Right.RangeID); err != nil {
			t.Fatalf("commitSplitDescriptorsIdempotent: %v", err)
		}
		nodes[0].startRangeReconciler()
		waitAllRangeCount(2)
		postSnap, _, err := nodes[0].rangeDir.Snapshot(ctx)
		if err != nil || len(postSnap) != 2 || postSnap[1].RangeID != origChildID {
			t.Fatalf("unexpected post-recovery catalog: err=%v snap=%+v (want child %d)", err, postSnap, origChildID)
		}
	})
}

func TestShardedDaemon_GatewayPayloadFencedAfterSplit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	n, err := NewNode(ctx, NodeConfig{
		Mode:           ModeSelfHosted,
		NodeID:         1,
		DataDir:        filepath.Join(t.TempDir(), "n1"),
		MultiRange:     true,
		HTTPAddr:       "127.0.0.1:0",
		RaftAddr:       "127.0.0.1:0",
		P2PStreamAddr:  "127.0.0.1:0",
		PGAddr:         "127.0.0.1:0",
		TickInterval:   10 * time.Millisecond,
		ElectionTick:   8,
		HeartbeatTick:  1,
		PollInterval:   15 * time.Millisecond,
		DisableWALSync: true,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st, err := n.Status(); err == nil && st.RangeCount == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Create table pre-split in the CollectionManager-backed SQL store used by
	// legacy {'G', 2} gateway payloads (pgwire in MultiRange uses DistributedSQLConnector's
	// separate MVCC keyspace).
	st, err := n.collectionStateForDB(n.RangeManager().DB())
	if err != nil {
		t.Fatalf("collectionStateForDB: %v", err)
	}
	if _, err := st.sqlDB.ExecContext(ctx, `CREATE TABLE items (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE items in CollectionManager store: %v", err)
	}

	// Split range 1 at "kv/m" -> range 1 ["", "kv/m")@2, range 2 ["kv/m", +inf)@2.
	httpClient := &http.Client{Timeout: 10 * time.Second}
	splitResp, err := httpClient.Post(n.HTTPURL()+"/v1/ranges/split", "application/json", strings.NewReader(`{"range_id":1,"split_key":"kv/m"}`))
	if err != nil {
		t.Fatalf("POST /v1/ranges/split: %v", err)
	}
	splitRaw, _ := io.ReadAll(splitResp.Body)
	_ = splitResp.Body.Close()
	if splitResp.StatusCode != http.StatusOK {
		t.Fatalf("split status=%d body=%s", splitResp.StatusCode, string(splitRaw))
	}

	// Build a replicated SQL gateway payload mutating child-owned key "z-child-1".
	sqlPayload := append([]byte{'G', 2}, []byte(`{"query":"INSERT INTO items (id, val) VALUES ('z-child-1', 'v-child')","routing_key":"ei1jaGlsZC0x"}`)...)
	if gotKey, ok := gateway.ExtractPayloadRoutingKey(sqlPayload); !ok || string(gotKey) != "z-child-1" {
		t.Fatalf("ExtractPayloadRoutingKey = (%q, %v), want (\"z-child-1\", true)", string(gotKey), ok)
	}

	postForward := func(partID string, expectedEpoch uint64, routingKey []byte, idemKey string) (int, string) {
		t.Helper()
		reqBody, _ := json.Marshal(struct {
			PartitionID   string `json:"partition_id"`
			IdemKey       string `json:"idem_key"`
			PayloadB64    string `json:"payload_b64"`
			ExpectedEpoch uint64 `json:"expected_epoch,omitempty"`
			RoutingKey    []byte `json:"routing_key,omitempty"`
		}{
			PartitionID:   partID,
			IdemKey:       idemKey,
			PayloadB64:    base64.StdEncoding.EncodeToString(sqlPayload),
			ExpectedEpoch: expectedEpoch,
			RoutingKey:    routingKey,
		})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, n.HTTPURL()+gateway.ForwardHTTPPath, bytes.NewReader(reqBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-TreeDB-Gateway-Hop", "1")
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", gateway.ForwardHTTPPath, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, string(raw)
	}

	// 1. Stale parent epoch via forwarding receiver -> 409 range_epoch_mismatch.
	if st, body := postForward("range-1", 1, []byte("z-child-1"), "idem-stale-ep"); st != http.StatusConflict || !strings.Contains(body, "range_epoch_mismatch") {
		t.Fatalf("stale parent epoch: status=%d body=%s, want 409 range_epoch_mismatch", st, body)
	}
	// 2. Current parent epoch, child-owned key via forwarding receiver -> 409 range_epoch_mismatch.
	if st, body := postForward("range-1", 2, []byte("z-child-1"), "idem-wrong-range"); st != http.StatusConflict || !strings.Contains(body, "range_epoch_mismatch") {
		t.Fatalf("wrong range forward: status=%d body=%s, want 409 range_epoch_mismatch", st, body)
	}
	// 3. Spoofed parent routing_key with child-owned payload -> 409 range_epoch_mismatch.
	if st, body := postForward("range-1", 0, []byte("a-parent"), "idem-spoofed-rk"); st != http.StatusConflict || !strings.Contains(body, "range_epoch_mismatch") {
		t.Fatalf("spoofed routing key forward: status=%d body=%s, want 409 range_epoch_mismatch", st, body)
	}

	// 4. Direct host1.Propose bypassing HTTP forward receiver -> rejected at apply time!
	h1 := n.RangeManager().Host(1)
	if _, err := h1.Propose(ctx, "idem-direct-parent", sqlPayload, nil); !errors.Is(err, virtuallog.ErrRangeEpochMismatch) {
		t.Fatalf("direct parent Propose err=%v, want ErrRangeEpochMismatch", err)
	}

	// Verify child row was NOT inserted by any of the rejected attempts.
	countRows := func() int {
		t.Helper()
		rows, qerr := st.sqlDB.QueryContext(ctx, `SELECT id, val FROM items WHERE id = 'z-child-1'`)
		if qerr != nil {
			t.Fatalf("QueryContext z-child-1: %v", qerr)
		}
		defer func() { _ = rows.Close() }()
		count := 0
		for rows.Next() {
			count++
		}
		if rerr := rows.Err(); rerr != nil {
			t.Fatalf("rows.Err: %v", rerr)
		}
		return count
	}
	if got := countRows(); got != 0 {
		t.Fatalf("expected 0 rows for z-child-1 after rejected parent writes, got %d", got)
	}

	// 5. Same payload submitted to owning range-2 at epoch 2 succeeds!
	if st, body := postForward("range-2", 2, []byte("z-child-1"), "idem-owner-r2"); st != http.StatusOK {
		t.Fatalf("owner range-2 forward: status=%d body=%s, want 200", st, body)
	}
	if got := countRows(); got != 1 {
		t.Fatalf("expected 1 row for z-child-1 after range-2 forward, got %d", got)
	}

	// 6. Verify /v1/health advertises CAS=false & AppendTxn=false and both
	//    unsupported Jepsen endpoints return 501 in multi-range mode.
	healthResp, err := httpClient.Get(n.HTTPURL() + "/v1/health")
	if err != nil {
		t.Fatalf("GET /v1/health: %v", err)
	}
	var health JepsenHealthResponse
	if decErr := json.NewDecoder(healthResp.Body).Decode(&health); decErr != nil {
		_ = healthResp.Body.Close()
		t.Fatalf("decode /v1/health: %v", decErr)
	}
	_ = healthResp.Body.Close()
	if health.Capabilities.CAS || health.Capabilities.AppendTxn {
		t.Fatalf("expected CAS=false and AppendTxn=false in multi-range /v1/health, got %+v", health.Capabilities)
	}
	if health.Partitions != 2 {
		t.Fatalf("expected Partitions=2 in multi-range /v1/health, got %d", health.Partitions)
	}
	for _, tc := range []struct {
		path string
		body string
	}{
		{"/v1/kv/cas", `{"key":"a","from":"x","to":"y"}`},
		{"/v1/txn/append", `{"ops":[{"op":"r","key":"a"}]}`},
	} {
		resp, err := httpClient.Post(n.HTTPURL()+tc.path, "application/json", strings.NewReader(tc.body))
		if err != nil {
			t.Fatalf("POST %s: %v", tc.path, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotImplemented {
			t.Fatalf("POST %s in multi-range mode: status=%d, want 501", tc.path, resp.StatusCode)
		}
	}
}

func TestShardedDaemon_HighDataIntegrityGuards(t *testing.T) {
	t.Run("reconcile_verifies_applied_epoch_when_bounds_unchanged", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		n, err := NewNode(ctx, NodeConfig{
			Mode:           ModeSelfHosted,
			NodeID:         1,
			DataDir:        filepath.Join(t.TempDir(), "n1"),
			MultiRange:     true,
			HTTPAddr:       "127.0.0.1:0",
			RaftAddr:       "127.0.0.1:0",
			P2PStreamAddr:  "127.0.0.1:0",
			TickInterval:   10 * time.Millisecond,
			ElectionTick:   8,
			HeartbeatTick:  1,
			PollInterval:   15 * time.Millisecond,
			DisableWALSync: true,
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if st, err := n.Status(); err == nil && st.RangeCount == 1 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		n.stopRangeReconciler()

		// Simulate a missed split+merge in _meta: range 1 still has full bounds
		// ["", "") (boundsChanged == false), but catalog epoch advanced 1 -> 3
		// while the local host is still at epoch 1!
		if _, _, _, err := n.rangeDir.CommitSplitDescriptors(ctx, 1, 1, []byte("kv/m"), 2); err != nil {
			t.Fatalf("CommitSplitDescriptors: %v", err)
		}
		if _, _, err := n.rangeDir.CommitMergeDescriptors(ctx, 1, 2, 2, 2); err != nil {
			t.Fatalf("CommitMergeDescriptors: %v", err)
		}

		recErr := n.reconcileRangesOnce(ctx)
		if recErr == nil {
			t.Fatalf("expected reconcileRangesOnce to refuse advancing epoch 1 -> 3 without replaying missed barriers")
		}
		if got := n.RangeManager().Host(1).RangeEpoch(); got != 1 {
			t.Fatalf("host epoch advanced prematurely to %d, want 1", got)
		}
	})

	t.Run("freeze_for_merge_with_expectation_rejects_stale_epoch_without_sealing", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		n, err := NewNode(ctx, NodeConfig{
			Mode:           ModeSelfHosted,
			NodeID:         1,
			DataDir:        filepath.Join(t.TempDir(), "n1"),
			MultiRange:     true,
			HTTPAddr:       "127.0.0.1:0",
			RaftAddr:       "127.0.0.1:0",
			P2PStreamAddr:  "127.0.0.1:0",
			TickInterval:   10 * time.Millisecond,
			ElectionTick:   8,
			HeartbeatTick:  1,
			PollInterval:   15 * time.Millisecond,
			DisableWALSync: true,
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if st, err := n.Status(); err == nil && st.RangeCount == 1 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		httpClient := &http.Client{Timeout: 10 * time.Second}
		splitResp, err := httpClient.Post(n.HTTPURL()+"/v1/ranges/split", "application/json", strings.NewReader(`{"range_id":1,"split_key":"kv/m"}`))
		if err != nil {
			t.Fatalf("split: %v", err)
		}
		_, _ = io.Copy(io.Discard, splitResp.Body)
		_ = splitResp.Body.Close()
		if splitResp.StatusCode != http.StatusOK {
			t.Fatalf("split status=%d, want 200", splitResp.StatusCode)
		}

		r2 := n.RangeManager().Host(2)
		if r2 == nil {
			t.Fatalf("missing range 2")
		}
		// Advance right host epoch as if a concurrent split won right before freeze lock.
		r2.SetRangeEpoch(3)
		wantBounds := replication.RangeBounds{StartKey: []byte("kv/m"), EndKey: nil}
		if _, err := r2.FreezeForMergeWithExpectation(ctx, rangedir.RangeID(1).PartitionID(), 1, 2, &wantBounds); !errors.Is(err, virtuallog.ErrRangeEpochMismatch) {
			t.Fatalf("FreezeForMergeWithExpectation err=%v, want ErrRangeEpochMismatch", err)
		}
		if r2.IsRetired() {
			t.Fatalf("range 2 was retired/sealed despite stale expected epoch")
		}
		if _, err := r2.Propose(ctx, "post-reject-write", mustEncodeKVPut(t, "z-alive", "ok"), nil); err != nil {
			t.Fatalf("expected range 2 to stay writable after rejected stale freeze, got %v", err)
		}
	})

	t.Run("split_child_without_meta_or_peer_snapshot_stays_unmounted", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		n, err := NewNode(ctx, NodeConfig{
			Mode:           ModeSelfHosted,
			NodeID:         1,
			DataDir:        filepath.Join(t.TempDir(), "n1"),
			MultiRange:     true,
			HTTPAddr:       "127.0.0.1:0",
			RaftAddr:       "127.0.0.1:0",
			P2PStreamAddr:  "127.0.0.1:0",
			TickInterval:   10 * time.Millisecond,
			ElectionTick:   8,
			HeartbeatTick:  1,
			PollInterval:   15 * time.Millisecond,
			DisableWALSync: true,
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if st, err := n.Status(); err == nil && st.RangeCount == 1 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		n.stopRangeReconciler()

		// Publish a split child (range 2 at epoch 2) in _meta with no local metadata
		// and no remote peer stream addresses available.
		if _, _, _, err := n.rangeDir.CommitSplitDescriptors(ctx, 1, 1, []byte("kv/m"), 2); err != nil {
			t.Fatalf("CommitSplitDescriptors: %v", err)
		}
		if err := n.RangeManager().UpdateRangeBounds(1, nil, []byte("kv/m"), 2); err != nil {
			t.Fatalf("UpdateRangeBounds(1): %v", err)
		}

		if err := n.reconcileRangesOnce(ctx); err == nil {
			t.Fatalf("expected reconcileRangesOnce to refuse mounting split child 2 without metadata or peer snapshot")
		}
		if n.RangeManager().Host(2) != nil {
			t.Fatalf("split child 2 was mounted without local metadata or peer snapshot")
		}
	})
}

func mustEncodeKVPut(t *testing.T, key, val string) []byte {
	t.Helper()
	b, err := encodeKVCommand(kvOpPut, key, []byte(val))
	if err != nil {
		t.Fatalf("encodeKVCommand(%s): %v", key, err)
	}
	return b
}

// --- Minimal pgwire & mongo wire helpers for sharded daemon E2E tests ---

type nodePGClient struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

type nodePGResult struct {
	cols []string
	rows [][]string
	err  error
}

func dialNodePGTest(tb testing.TB, addr string) *nodePGClient {
	tb.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		tb.Fatalf("dial pgwire %s: %v", addr, err)
	}
	c := &nodePGClient{
		conn: conn,
		r:    bufio.NewReaderSize(conn, 32<<10),
		w:    bufio.NewWriterSize(conn, 32<<10),
	}
	var payload bytes.Buffer
	_ = binary.Write(&payload, binary.BigEndian, uint32(196608))
	payload.WriteString("user\x00treedb\x00database\x00treedb\x00\x00")
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(4+payload.Len()))
	if _, err := c.w.Write(hdr[:]); err != nil {
		_ = conn.Close()
		tb.Fatalf("pg startup hdr: %v", err)
	}
	if _, err := c.w.Write(payload.Bytes()); err != nil {
		_ = conn.Close()
		tb.Fatalf("pg startup payload: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		_ = conn.Close()
		tb.Fatalf("pg startup flush: %v", err)
	}
	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			_ = conn.Close()
			tb.Fatalf("pg startup read: %v", err)
		}
		if msgType == 'E' {
			_ = conn.Close()
			tb.Fatalf("pg startup error: %s", string(body))
		}
		if msgType == 'Z' {
			break
		}
	}
	return c
}

func (c *nodePGClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_, _ = c.w.Write([]byte{'X', 0, 0, 0, 4})
	_ = c.w.Flush()
	return c.conn.Close()
}

func (c *nodePGClient) readMsg() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, nil, err
	}
	length := int(binary.BigEndian.Uint32(hdr[1:5]))
	if length < 4 {
		return 0, nil, fmt.Errorf("invalid pg msg len %d", length)
	}
	body := make([]byte, length-4)
	if len(body) > 0 {
		if _, err := io.ReadFull(c.r, body); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], body, nil
}

func (c *nodePGClient) SimpleQuery(sql string) nodePGResult {
	var res nodePGResult
	var hdr [5]byte
	hdr[0] = 'Q'
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(sql)+1))
	if _, err := c.w.Write(hdr[:]); err != nil {
		res.err = err
		return res
	}
	if _, err := c.w.WriteString(sql); err != nil {
		res.err = err
		return res
	}
	if err := c.w.WriteByte(0); err != nil {
		res.err = err
		return res
	}
	if err := c.w.Flush(); err != nil {
		res.err = err
		return res
	}
	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			res.err = err
			return res
		}
		switch msgType {
		case 'T':
			if len(body) < 2 {
				continue
			}
			n := int(binary.BigEndian.Uint16(body[:2]))
			off := 2
			res.cols = make([]string, 0, n)
			for i := 0; i < n && off < len(body); i++ {
				nul := bytes.IndexByte(body[off:], 0)
				if nul < 0 {
					break
				}
				res.cols = append(res.cols, string(body[off:off+nul]))
				off += nul + 1 + 18
			}
		case 'D':
			if len(body) < 2 {
				continue
			}
			n := int(binary.BigEndian.Uint16(body[:2]))
			off := 2
			row := make([]string, n)
			for i := 0; i < n && off+4 <= len(body); i++ {
				colLen := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
				off += 4
				if colLen < 0 {
					row[i] = "<NULL>"
					continue
				}
				if off+colLen > len(body) {
					break
				}
				row[i] = string(body[off : off+colLen])
				off += colLen
			}
			res.rows = append(res.rows, row)
		case 'E':
			res.err = errors.New(string(body))
		case 'Z':
			return res
		}
	}
}

type nodeMongoClient struct {
	conn   net.Conn
	r      *bufio.Reader
	reqSeq int32
}

func dialNodeMongoTest(tb testing.TB, addr string) *nodeMongoClient {
	tb.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		tb.Fatalf("dial mongo %s: %v", addr, err)
	}
	return &nodeMongoClient{
		conn: conn,
		r:    bufio.NewReaderSize(conn, 32<<10),
	}
}

func (c *nodeMongoClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *nodeMongoClient) RunCommand(cmd bson.D) (bson.Raw, error) {
	rawDoc, err := bson.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	c.reqSeq++
	frame, err := wire.AppendMsgMessage(nil, c.reqSeq, 0, 0, rawDoc)
	if err != nil {
		return nil, err
	}
	if _, err := c.conn.Write(frame); err != nil {
		return nil, err
	}
	_, body, err := wire.ReadMessage(c.r, 0)
	if err != nil {
		return nil, err
	}
	msg, err := wire.ParseMsg(body)
	if err != nil {
		return nil, err
	}
	return bson.Raw(msg.Body), nil
}

func nodeMongoRespOK(resp bson.Raw) bool {
	val, err := resp.LookupErr("ok")
	if err != nil {
		return false
	}
	switch val.Type {
	case bson.TypeDouble:
		return val.Double() == 1
	case bson.TypeInt32:
		return val.Int32() == 1
	case bson.TypeInt64:
		return val.Int64() == 1
	default:
		return false
	}
}

func nodeMongoFindDocs(tb testing.TB, c *nodeMongoClient, dbName, collName string) []bson.Raw {
	tb.Helper()
	resp, err := c.RunCommand(bson.D{
		{Key: "find", Value: collName},
		{Key: "filter", Value: bson.D{}},
		{Key: "$db", Value: dbName},
	})
	if err != nil || !nodeMongoRespOK(resp) {
		tb.Fatalf("mongo find %s.%s: err=%v resp=%s", dbName, collName, err, resp.String())
	}
	cursorDoc, ok := resp.Lookup("cursor").DocumentOK()
	if !ok {
		tb.Fatalf("mongo cursor lookup failed: %s", resp.String())
	}
	batch, ok := cursorDoc.Lookup("firstBatch").ArrayOK()
	if !ok {
		tb.Fatalf("mongo cursor.firstBatch lookup failed: %s", resp.String())
	}
	vals, err := batch.Values()
	if err != nil {
		tb.Fatalf("mongo firstBatch values: %v", err)
	}
	out := make([]bson.Raw, 0, len(vals))
	for _, v := range vals {
		if d, ok := v.DocumentOK(); ok {
			out = append(out, d)
		}
	}
	return out
}
