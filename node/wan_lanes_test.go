package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func issueWANTestNodeTLS(t *testing.T, pki *clusterTestPKI, caPath, dir, id string) TLSConfig {
	t.Helper()
	certPEM, keyPEM, _ := pki.issue(t, tlsconfig.RoleNode, id)
	certPath := filepath.Join(dir, id+".crt")
	keyPath := filepath.Join(dir, id+".key")
	writeFileAtomic(t, certPath, certPEM)
	writeFileAtomic(t, keyPath, keyPEM)
	return TLSConfig{
		CertFile:            certPath,
		KeyFile:             keyPath,
		CAFile:              caPath,
		RequireClientCert:   true,
		ReloadCheckInterval: 50 * time.Millisecond,
	}
}

func TestNodeConfig_WANLanesValidationAndJSON(t *testing.T) {
	t.Run("defaults_disabled", func(t *testing.T) {
		cfg, err := (NodeConfig{
			Mode:        ModeSelfHosted,
			NodeID:      1,
			PartitionID: "p0",
			DataDir:     t.TempDir(),
		}).withDefaultsAndValidate()
		if err != nil {
			t.Fatalf("withDefaultsAndValidate(defaults): %v", err)
		}
		if cfg.WANLanes {
			t.Fatalf("default WANLanes = true, want false")
		}
		if cfg.WANMaxBulkBytesPerSec != 0 {
			t.Fatalf("default WANMaxBulkBytesPerSec = %d, want 0", cfg.WANMaxBulkBytesPerSec)
		}
	})

	t.Run("valid_selfhosted_and_json_roundtrip", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "node.json")
		raw := `{
			"mode": "selfhosted",
			"node_id": 1,
			"partition_id": "p0",
			"data_dir": "` + filepath.ToSlash(dir) + `",
			"wan_lanes": true,
			"wan_max_bulk_bytes_per_sec": 8388608
		}`
		if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
			t.Fatalf("write json config: %v", err)
		}
		var loaded NodeConfig
		if err := LoadJSONConfig(cfgPath, &loaded); err != nil {
			t.Fatalf("LoadJSONConfig: %v", err)
		}
		norm, err := loaded.withDefaultsAndValidate()
		if err != nil {
			t.Fatalf("withDefaultsAndValidate(json): %v", err)
		}
		if !norm.WANLanes {
			t.Fatalf("WANLanes = false, want true")
		}
		if norm.WANMaxBulkBytesPerSec != 8<<20 {
			t.Fatalf("WANMaxBulkBytesPerSec = %d, want %d", norm.WANMaxBulkBytesPerSec, int64(8<<20))
		}

		// Zero max bulk bps with WANLanes=true is valid (lane isolation without rate cap).
		uncapped, err := (NodeConfig{
			Mode:        ModeSelfHosted,
			NodeID:      1,
			PartitionID: "p0",
			DataDir:     t.TempDir(),
			WANLanes:    true,
		}).withDefaultsAndValidate()
		if err != nil {
			t.Fatalf("withDefaultsAndValidate(uncapped): %v", err)
		}
		if !uncapped.WANLanes || uncapped.WANMaxBulkBytesPerSec != 0 {
			t.Fatalf("uncapped config mismatch: wan=%v maxBulk=%d", uncapped.WANLanes, uncapped.WANMaxBulkBytesPerSec)
		}
	})

	t.Run("fail_closed_invalid_configs", func(t *testing.T) {
		baseDir := t.TempDir()
		s3Dir := t.TempDir()
		cases := []struct {
			name string
			cfg  NodeConfig
		}{
			{
				name: "negative_bulk_bps_without_wan_lanes",
				cfg: NodeConfig{
					Mode:                  ModeSelfHosted,
					NodeID:                1,
					PartitionID:           "p0",
					DataDir:               baseDir,
					WANMaxBulkBytesPerSec: -1,
				},
			},
			{
				name: "negative_bulk_bps_with_wan_lanes",
				cfg: NodeConfig{
					Mode:                  ModeSelfHosted,
					NodeID:                1,
					PartitionID:           "p0",
					DataDir:               baseDir,
					WANLanes:              true,
					WANMaxBulkBytesPerSec: -1024,
				},
			},
			{
				name: "unpaired_bulk_bps_without_wan_lanes",
				cfg: NodeConfig{
					Mode:                  ModeSelfHosted,
					NodeID:                1,
					PartitionID:           "p0",
					DataDir:               baseDir,
					WANLanes:              false,
					WANMaxBulkBytesPerSec: 1 << 20,
				},
			},
			{
				name: "wan_lanes_cloud_hot",
				cfg: NodeConfig{
					Mode:            ModeCloudHot,
					NodeID:          1,
					PartitionID:     "p0",
					DataDir:         baseDir,
					SafekeeperAddrs: []string{"http://127.0.0.1:9001"},
					S3:              S3Config{FSDir: s3Dir},
					WANLanes:        true,
				},
			},
			{
				name: "wan_lanes_cloud_cold",
				cfg: NodeConfig{
					Mode:        ModeCloudCold,
					NodeID:      1,
					PartitionID: "p0",
					DataDir:     baseDir,
					S3:          S3Config{FSDir: s3Dir},
					WANLanes:    true,
				},
			},
			{
				name: "wan_lanes_query_only_role",
				cfg: NodeConfig{
					Mode:        ModeSelfHosted,
					NodeID:      1,
					PartitionID: "p0",
					Role:        RoleQueryOnly,
					DataDir:     baseDir,
					S3:          S3Config{FSDir: s3Dir},
					WANLanes:    true,
				},
			},
			{
				name: "wan_lanes_dynamic_controlplane_selfhosted",
				cfg: NodeConfig{
					Mode:               ModeSelfHosted,
					ControlPlaneURL:    "http://127.0.0.1:9090",
					ControlPlaneNodeID: "node-1",
					PartitionID:        "",
					Role:               virtuallog.RolePrimary,
					DataDir:            baseDir,
					WANLanes:           true,
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := tc.cfg.withDefaultsAndValidate(); !errors.Is(err, virtuallog.ErrInvalidConfig) {
					t.Fatalf("%s: expected ErrInvalidConfig, got %v", tc.name, err)
				}
			})
		}
	})

	t.Run("status_nil_host_branch_and_nil_transport_stats", func(t *testing.T) {
		var nilNode *Node
		if nilNode.WANLanesEnabled() {
			t.Fatalf("nil Node WANLanesEnabled() = true, want false")
		}
		if st := nilNode.TransportStats(); st != (tcp.TCPTransportStats{}) {
			t.Fatalf("nil Node TransportStats() = %+v, want zero", st)
		}

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen: %v", err)
		}
		defer func() { _ = ln.Close() }()

		// Synthetic host==nil Node with raftTransport==nil must report WANLanes==false
		// even if cfg.WANLanes is true, so status never overreports inactive WAN lanes.
		hostlessNoTransport := &Node{
			cfg: NodeConfig{
				NodeID:      7,
				OwnerID:     "node-7",
				Mode:        ModeSelfHosted,
				Role:        virtuallog.RolePrimary,
				PartitionID: "p0",
				WANLanes:    true,
			},
			httpLn: ln,
		}
		if hostlessNoTransport.WANLanesEnabled() {
			t.Fatalf("hostless nil raftTransport WANLanesEnabled() = true, want false")
		}
		if st := hostlessNoTransport.TransportStats(); st != (tcp.TCPTransportStats{}) {
			t.Fatalf("hostless nil raftTransport TransportStats() = %+v, want zero", st)
		}
		nsOff, err := hostlessNoTransport.Status()
		if err != nil {
			t.Fatalf("hostless nil raftTransport Status(): %v", err)
		}
		if nsOff.WANLanes {
			t.Fatalf("hostless nil raftTransport Status().WANLanes = true, want false")
		}

		// Synthetic host==nil Node with an active WAN-enabled raftTransport verifies
		// the n.host == nil branch of Node.Status() populates WANLanes=true.
		wanTr, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr:     "127.0.0.1:0",
			EnableWANLanes: true,
		})
		if err != nil {
			t.Fatalf("NewTCPTransport: %v", err)
		}
		defer func() { _ = wanTr.Close() }()

		hostless := &Node{
			cfg: NodeConfig{
				NodeID:      7,
				OwnerID:     "node-7",
				Mode:        ModeSelfHosted,
				Role:        virtuallog.RolePrimary,
				PartitionID: "p0",
				WANLanes:    true,
			},
			httpLn:        ln,
			raftTransport: wanTr,
		}
		if !hostless.WANLanesEnabled() {
			t.Fatalf("hostless active transport WANLanesEnabled() = false, want true")
		}
		ns, err := hostless.Status()
		if err != nil {
			t.Fatalf("hostless Status(): %v", err)
		}
		if !ns.WANLanes {
			t.Fatalf("hostless Status().WANLanes = false, want true")
		}

		// Real RoleQueryOnly Node (n.host == nil, n.raftTransport == nil).
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		qoNode, err := NewNode(ctx, NodeConfig{
			Mode:        ModeCloudCold,
			Role:        RoleQueryOnly,
			PartitionID: "p0",
			DataDir:     filepath.Join(t.TempDir(), "qo"),
			HTTPAddr:    "127.0.0.1:0",
			S3:          S3Config{FSDir: filepath.Join(t.TempDir(), "s3")},
		})
		if err != nil {
			t.Fatalf("NewNode(query-only): %v", err)
		}
		defer func() { _ = qoNode.Close(context.Background()) }()
		if qoNode.WANLanesEnabled() {
			t.Fatalf("query-only WANLanesEnabled() = true, want false")
		}
		if st := qoNode.TransportStats(); st != (tcp.TCPTransportStats{}) {
			t.Fatalf("query-only TransportStats() = %+v, want zero", st)
		}
		qoStatus, err := qoNode.Status()
		if err != nil {
			t.Fatalf("query-only Status(): %v", err)
		}
		if qoStatus.WANLanes {
			t.Fatalf("query-only Status().WANLanes = true, want false")
		}
	})
}

func TestRangeManager_WANLanesValidation(t *testing.T) {
	ctx := context.Background()

	var nilRM *RangeManager
	if nilRM.RaftTransport() != nil {
		t.Fatalf("nil RangeManager RaftTransport() != nil")
	}
	if st := nilRM.TransportStats(); st != (tcp.TCPTransportStats{}) {
		t.Fatalf("nil RangeManager TransportStats() = %+v, want zero", st)
	}

	cases := []struct {
		name string
		cfg  RangeManagerConfig
	}{
		{
			name: "negative_bulk_bps_without_wan_lanes",
			cfg: RangeManagerConfig{
				NodeID:             1,
				DataDir:            t.TempDir(),
				MaxBulkBytesPerSec: -1,
			},
		},
		{
			name: "negative_bulk_bps_with_wan_lanes",
			cfg: RangeManagerConfig{
				NodeID:             1,
				DataDir:            t.TempDir(),
				EnableWANLanes:     true,
				MaxBulkBytesPerSec: -512,
			},
		},
		{
			name: "unpaired_bulk_bps_without_wan_lanes",
			cfg: RangeManagerConfig{
				NodeID:             1,
				DataDir:            t.TempDir(),
				EnableWANLanes:     false,
				MaxBulkBytesPerSec: 4 << 20,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rm, err := NewRangeManager(ctx, tc.cfg)
			if rm != nil {
				_ = rm.Close()
			}
			if !errors.Is(err, virtuallog.ErrInvalidConfig) {
				t.Fatalf("%s: expected ErrInvalidConfig, got %v", tc.name, err)
			}
		})
	}
}

func fetchNodeStatusEventually(t *testing.T, client *http.Client, statusURL string, timeout time.Duration) NodeStatus {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get(statusURL)
		if err != nil {
			lastErr = err
			time.Sleep(20 * time.Millisecond)
			continue
		}
		body, rerr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if rerr != nil {
			lastErr = rerr
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(body)))
			time.Sleep(20 * time.Millisecond)
			continue
		}
		var st NodeStatus
		if err := json.Unmarshal(body, &st); err != nil {
			t.Fatalf("unmarshal status %q: %v", string(body), err)
		}
		return st
	}
	t.Fatalf("timed out fetching %s: %v", statusURL, lastErr)
	return NodeStatus{}
}

func TestTreeDBNodeCLI_WANLanesFlagsAndJSONPrecedence(t *testing.T) {
	if builtNodeBin == "" {
		t.Fatal("builtNodeBin not initialized by TestMain")
	}

	t.Run("fail_closed_invalid_cli_flags", func(t *testing.T) {
		s3Dir := t.TempDir()
		jsonDir := t.TempDir()
		jsonCfgPath := filepath.Join(jsonDir, "wan-enabled.json")
		jsonRaw := fmt.Sprintf(`{
			"mode": "selfhosted",
			"node_id": 1,
			"partition_id": "p0",
			"data_dir": %q,
			"wan_lanes": true,
			"wan_max_bulk_bytes_per_sec": 4194304
		}`, filepath.ToSlash(filepath.Join(jsonDir, "data")))
		if err := os.WriteFile(jsonCfgPath, []byte(jsonRaw), 0o600); err != nil {
			t.Fatalf("write json config: %v", err)
		}
		paddedQOPath := filepath.Join(jsonDir, "padded-query-only.json")
		paddedQORaw := fmt.Sprintf(`{
			"mode": " SelfHosted ",
			"role": " Query-Only ",
			"node_id": 1,
			"partition_id": "p0",
			"data_dir": %q,
			"s3": {"fs_dir": %q},
			"wan_lanes": true
		}`, filepath.ToSlash(filepath.Join(jsonDir, "qo-data")), filepath.ToSlash(s3Dir))
		if err := os.WriteFile(paddedQOPath, []byte(paddedQORaw), 0o600); err != nil {
			t.Fatalf("write padded query-only json config: %v", err)
		}

		cases := []struct {
			name string
			args []string
		}{
			{
				name: "negative_bulk_bps",
				args: []string{"-mode=selfhosted", "-node-id=1", "-data-dir=" + t.TempDir(), "-wan-lanes=true", "-wan-max-bulk-bps=-1"},
			},
			{
				name: "unpaired_bulk_bps",
				args: []string{"-mode=selfhosted", "-node-id=1", "-data-dir=" + t.TempDir(), "-wan-max-bulk-bps=1048576"},
			},
			{
				name: "cloud_hot_with_wan_lanes",
				args: []string{"-mode=cloud-hot", "-node-id=1", "-data-dir=" + t.TempDir(), "-safekeeper-addrs=http://127.0.0.1:9999", "-s3-fs-dir=" + s3Dir, "-wan-lanes=true"},
			},
			{
				name: "cloud_cold_with_wan_lanes",
				args: []string{"-mode=cloud-cold", "-node-id=1", "-data-dir=" + t.TempDir(), "-s3-fs-dir=" + s3Dir, "-wan-lanes=true"},
			},
			{
				name: "query_only_with_wan_lanes",
				args: []string{"-mode=selfhosted", "-role=query-only", "-node-id=1", "-data-dir=" + t.TempDir(), "-s3-fs-dir=" + s3Dir, "-wan-lanes=true"},
			},
			{
				name: "dynamic_controlplane_selfhosted_with_wan_lanes",
				args: []string{"-mode=selfhosted", "-controlplane-url=http://127.0.0.1:9090", "-node-id=node-1", "-data-dir=" + t.TempDir(), "-wan-lanes=true"},
			},
			{
				name: "padded_json_query_only_with_wan_lanes",
				args: []string{"-config=" + paddedQOPath},
			},
			{
				name: "cli_disables_wan_lanes_leaving_json_bulk_bps_unpaired",
				args: []string{"-config=" + jsonCfgPath, "-wan-lanes=false"},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, builtNodeBin, tc.args...)
				out, err := cmd.CombinedOutput()
				if err == nil {
					t.Fatalf("%s: expected non-zero exit, got success; output:\n%s", tc.name, string(out))
				}
				if !strings.Contains(strings.ToLower(string(out)), "invalid") {
					t.Fatalf("%s: expected invalid config error in output, got:\n%s", tc.name, string(out))
				}
			})
		}
	})

	t.Run("json_config_and_cli_override_precedence", func(t *testing.T) {
		httpClient := &http.Client{Timeout: 2 * time.Second}

		runAndCheckStatus := func(name string, args []string, httpAddr string, wantWAN bool) {
			t.Helper()
			proc := startProcess(t, name, builtNodeBin, args...)
			defer proc.Stop()
			st := fetchNodeStatusEventually(t, httpClient, "http://"+httpAddr+"/admin/status", 15*time.Second)
			if st.WANLanes != wantWAN {
				t.Fatalf("%s: /admin/status wan_lanes=%v, want %v (logs:\n%s)", name, st.WANLanes, wantWAN, proc.logs.String())
			}
		}

		// 1. JSON config enables wan_lanes + wan_max_bulk_bytes_per_sec; no CLI override -> JSON wins.
		addrs1 := reserveLoopbackAddrs(t, 2)
		dir1 := t.TempDir()
		cfgFile1 := filepath.Join(dir1, "node.json")
		raw1 := fmt.Sprintf(`{
			"mode": "selfhosted",
			"node_id": 1,
			"partition_id": "p0",
			"data_dir": %q,
			"http_addr": %q,
			"raft_addr": %q,
			"disable_p2p_snapshot": true,
			"disable_wal_sync": true,
			"wan_lanes": true,
			"wan_max_bulk_bytes_per_sec": 8388608
		}`, filepath.ToSlash(filepath.Join(dir1, "data")), addrs1[0], addrs1[1])
		if err := os.WriteFile(cfgFile1, []byte(raw1), 0o600); err != nil {
			t.Fatalf("write cfgFile1: %v", err)
		}
		runAndCheckStatus("cli-json-enabled", []string{"-config=" + cfgFile1}, addrs1[0], true)

		// 2. Same JSON config, overridden via CLI -wan-lanes=false -wan-max-bulk-bps=0 -> CLI wins.
		addrs2 := reserveLoopbackAddrs(t, 2)
		runAndCheckStatus("cli-override-disable", []string{
			"-config=" + cfgFile1,
			"-data-dir=" + filepath.Join(t.TempDir(), "data"),
			"-http-addr=" + addrs2[0],
			"-raft-addr=" + addrs2[1],
			"-wan-lanes=false",
			"-wan-max-bulk-bps=0",
		}, addrs2[0], false)

		// 3. JSON config has wan_lanes=false, overridden via CLI -wan-lanes=true -wan-max-bulk-bps=4194304 -> CLI wins.
		addrs3 := reserveLoopbackAddrs(t, 2)
		dir3 := t.TempDir()
		cfgFile3 := filepath.Join(dir3, "node.json")
		raw3 := fmt.Sprintf(`{
			"mode": "selfhosted",
			"node_id": 1,
			"partition_id": "p0",
			"data_dir": %q,
			"http_addr": %q,
			"raft_addr": %q,
			"disable_p2p_snapshot": true,
			"disable_wal_sync": true,
			"wan_lanes": false
		}`, filepath.ToSlash(filepath.Join(dir3, "data")), addrs3[0], addrs3[1])
		if err := os.WriteFile(cfgFile3, []byte(raw3), 0o600); err != nil {
			t.Fatalf("write cfgFile3: %v", err)
		}
		runAndCheckStatus("cli-override-enable", []string{
			"-config=" + cfgFile3,
			"-wan-lanes=true",
			"-wan-max-bulk-bps=4194304",
		}, addrs3[0], true)

		// 4. Mixed-case, whitespace-padded JSON mode & role without CLI overrides
		//    must normalize before WAN-lanes validation and report wan_lanes=true.
		addrs4 := reserveLoopbackAddrs(t, 2)
		dir4 := t.TempDir()
		cfgFile4 := filepath.Join(dir4, "node-padded.json")
		raw4 := fmt.Sprintf(`{
			"mode": " SelfHosted ",
			"role": " Primary ",
			"node_id": 1,
			"partition_id": "p0",
			"data_dir": %q,
			"http_addr": %q,
			"raft_addr": %q,
			"disable_p2p_snapshot": true,
			"disable_wal_sync": true,
			"wan_lanes": true,
			"wan_max_bulk_bytes_per_sec": 4194304
		}`, filepath.ToSlash(filepath.Join(dir4, "data")), addrs4[0], addrs4[1])
		if err := os.WriteFile(cfgFile4, []byte(raw4), 0o600); err != nil {
			t.Fatalf("write cfgFile4: %v", err)
		}
		runAndCheckStatus("cli-json-padded-mode-role", []string{"-config=" + cfgFile4}, addrs4[0], true)
	})
}

func TestNode_SelfHostedThreeNode_MTLS_WANLanes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	pkiDir := t.TempDir()
	pki := newClusterTestPKI(t, "wan-lanes-node-ca")
	caPath := filepath.Join(pkiDir, "ca.crt")
	writeFileAtomic(t, caPath, pki.caPEM)

	nodeIDs := []uint64{1, 2, 3}
	tlsCfgs := make(map[uint64]TLSConfig, 3)
	for _, id := range nodeIDs {
		tlsCfgs[id] = issueWANTestNodeTLS(t, pki, caPath, pkiDir, fmt.Sprintf("node-%d", id))
	}

	var nodes []*Node
	baseDir := t.TempDir()
	for attempt := 1; attempt <= maxBindRetryAttempts; attempt++ {
		addrs := reserveLoopbackAddrs(t, 6)
		raftAddrs := map[uint64]string{
			1: addrs[0],
			2: addrs[1],
			3: addrs[2],
		}
		httpAddrs := map[uint64]string{
			1: addrs[3],
			2: addrs[4],
			3: addrs[5],
		}
		peerHTTP := map[uint64]string{
			1: "https://" + httpAddrs[1],
			2: "https://" + httpAddrs[2],
			3: "https://" + httpAddrs[3],
		}
		attemptDir := filepath.Join(baseDir, fmt.Sprintf("attempt-%d", attempt))

		cand := make([]*Node, 3)
		errs := make([]error, 3)
		var wg sync.WaitGroup
		for i, id := range nodeIDs {
			wg.Add(1)
			go func(idx int, nodeID uint64) {
				defer wg.Done()
				role := virtuallog.RoleFollower
				if nodeID == 1 {
					role = virtuallog.RolePrimary
				}
				nd, err := NewNode(ctx, NodeConfig{
					Mode:                  ModeSelfHosted,
					OwnerID:               fmt.Sprintf("wan-node-%d", nodeID),
					NodeID:                nodeID,
					NodeIDs:               nodeIDs,
					PartitionID:           "p-wan",
					Epoch:                 1,
					Role:                  role,
					DataDir:               filepath.Join(attemptDir, fmt.Sprintf("node-%d", nodeID)),
					HTTPAddr:              httpAddrs[nodeID],
					RaftAddr:              raftAddrs[nodeID],
					Peers:                 raftAddrs,
					PeerHTTPAddrs:         peerHTTP,
					TickInterval:          10 * time.Millisecond,
					ElectionTick:          8,
					HeartbeatTick:         1,
					PollInterval:          10 * time.Millisecond,
					DisableWALSync:        true,
					TLS:                   tlsCfgs[nodeID],
					WANLanes:              true,
					WANMaxBulkBytesPerSec: 8 << 20,
				})
				cand[idx] = nd
				errs[idx] = err
			}(i, id)
		}
		wg.Wait()

		var firstErr error
		bindErr := false
		for _, err := range errs {
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				if isAddrInUseErr(err) {
					bindErr = true
				}
			}
		}
		if firstErr == nil {
			nodes = cand
			break
		}
		for _, nd := range cand {
			if nd != nil {
				_ = nd.Close(context.Background())
			}
		}
		if !bindErr || attempt == maxBindRetryAttempts {
			t.Fatalf("NewNode(selfhosted mTLS WANLanes): %v", firstErr)
		}
	}
	defer func() {
		for _, nd := range nodes {
			if nd != nil {
				_ = nd.Close(context.Background())
			}
		}
	}()

	// Build an mTLS node-role HTTP client to inspect /admin/status over HTTPS.
	adminBundle, err := tlsconfig.NewDynamicCertBundle(tlsCfgs[1].toTLSConfig())
	if err != nil {
		t.Fatalf("NewDynamicCertBundle: %v", err)
	}
	defer func() { _ = adminBundle.Close() }()
	adminHTTP := tlsconfig.NewBundleHTTPClient(
		adminBundle,
		tlsconfig.ClientOptions{AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode}},
		2*time.Second,
		10*time.Second,
		0,
	)

	for i, nd := range nodes {
		if !nd.WANLanesEnabled() {
			t.Fatalf("node %d WANLanesEnabled() = false, want true", i+1)
		}
		st, err := nd.Status()
		if err != nil {
			t.Fatalf("node %d Status(): %v", i+1, err)
		}
		if !st.WANLanes {
			t.Fatalf("node %d Status().WANLanes = false, want true", i+1)
		}
		httpSt := fetchNodeStatusEventually(t, adminHTTP, nd.HTTPURL()+"/admin/status", 10*time.Second)
		if !httpSt.WANLanes {
			t.Fatalf("node %d GET /admin/status wan_lanes = false, want true", i+1)
		}
	}

	// Write 20 small OLTP entries through the primary and verify both followers replicate via ReadSession.
	var lastWM replication.Watermark
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("wan-k-%03d", i)
		val := fmt.Sprintf("wan-v-%03d", i)
		payload, err := encodeKVCommand(kvOpPut, key, []byte(val))
		if err != nil {
			t.Fatalf("encodeKVCommand: %v", err)
		}
		res, err := nodes[0].Host().Propose(ctx, fmt.Sprintf("wan-req-%d", i), payload, nil)
		if err != nil {
			t.Fatalf("Propose %d: %v", i, err)
		}
		lastWM = res.Watermark
	}

	for followerIdx := 1; followerIdx < len(nodes); followerIdx++ {
		if err := nodes[followerIdx].Host().Read(ctx, virtuallog.ReadOptions{
			Consistency: virtuallog.ReadSession,
			MinEpoch:    lastWM.Epoch,
			MinIndex:    lastWM.Index,
		}, func(db *treedb.DB) error {
			for i := 0; i < 20; i++ {
				key := fmt.Sprintf("wan-k-%03d", i)
				want := fmt.Sprintf("wan-v-%03d", i)
				got, err := db.Get([]byte(kvKeyPrefix + key))
				if err != nil {
					return fmt.Errorf("follower %d get %s: %w", followerIdx+1, key, err)
				}
				if string(got) != want {
					return fmt.Errorf("follower %d %s=%q, want %q", followerIdx+1, key, string(got), want)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("follower %d ReadSession verify: %v", followerIdx+1, err)
		}
	}

	// Verify dual-lane WAN stats recorded both ControlSent > 0 and OLTPSent > 0 across the cluster.
	var totalControl, totalOLTP uint64
	for _, nd := range nodes {
		st := nd.TransportStats()
		totalControl += st.ControlSent
		totalOLTP += st.OLTPSent
	}
	if totalControl == 0 || totalOLTP == 0 {
		t.Fatalf("expected ControlSent > 0 and OLTPSent > 0 across WAN-lane nodes; got control=%d oltp=%d", totalControl, totalOLTP)
	}
}

func TestRangeManager_ThreeNode_MTLS_WANLanes_P2PCatchUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pkiDir := t.TempDir()
	pki := newClusterTestPKI(t, "wan-lanes-rm-ca")
	caPath := filepath.Join(pkiDir, "ca.crt")
	writeFileAtomic(t, caPath, pki.caPEM)

	tlsCfgs := make([]TLSConfig, 3)
	dirs := make([]string, 3)
	for i := 0; i < 3; i++ {
		tlsCfgs[i] = issueWANTestNodeTLS(t, pki, caPath, pkiDir, fmt.Sprintf("rm-node-%d", i+1))
		dirs[i] = filepath.Join(t.TempDir(), fmt.Sprintf("rm-node-%d", i+1))
	}

	descs := []rangedir.RangeDescriptor{
		{
			RangeID:        1,
			StartKey:       []byte("k00"),
			EndKey:         []byte("k10"),
			RangeEpoch:     1,
			ConsensusEpoch: 1,
			Voters:         []uint64{1, 2, 3},
		},
		{
			RangeID:        2,
			StartKey:       []byte("k10"),
			EndKey:         []byte("k20"),
			RangeEpoch:     1,
			ConsensusEpoch: 1,
			Voters:         []uint64{1, 2, 3},
		},
	}

	rms := make([]*RangeManager, 3)
	for i := 0; i < 3; i++ {
		rm, err := NewRangeManager(ctx, RangeManagerConfig{
			NodeID:             uint64(i + 1),
			OwnerID:            fmt.Sprintf("rm-node-%d", i+1),
			DataDir:            dirs[i],
			RaftAddr:           "127.0.0.1:0",
			P2PStreamAddr:      "127.0.0.1:0",
			EngineWorkers:      4,
			TickInterval:       10 * time.Millisecond,
			ElectionTick:       8,
			HeartbeatTick:      1,
			PollInterval:       10 * time.Millisecond,
			ApplyFuncFactory:   makeRangeTestApplyFunc,
			CanBatchApply:      canBatchKVCommand,
			TLS:                tlsCfgs[i],
			EnableWANLanes:     true,
			MaxBulkBytesPerSec: 8 << 20,
		})
		if err != nil {
			t.Fatalf("NewRangeManager node %d: %v", i+1, err)
		}
		if rm.RaftTransport() == nil {
			t.Fatalf("node %d RaftTransport() == nil", i+1)
		}
		if rm.RaftTransport().BulkPacer() == nil {
			t.Fatalf("node %d RaftTransport().BulkPacer() == nil with EnableWANLanes=true", i+1)
		}
		rms[i] = rm
	}
	defer func() {
		for _, rm := range rms {
			if rm != nil {
				_ = rm.Close()
			}
		}
	}()

	raftAddrs := map[uint64]string{
		1: rms[0].RaftAddr(),
		2: rms[1].RaftAddr(),
		3: rms[2].RaftAddr(),
	}
	streamAddrs := map[uint64]string{
		1: rms[0].StreamAddr(),
		2: rms[1].StreamAddr(),
		3: rms[2].StreamAddr(),
	}
	for i, rm := range rms {
		id := uint64(i + 1)
		for peerID, rAddr := range raftAddrs {
			if peerID != id {
				rm.SetPeerAddr(peerID, rAddr, streamAddrs[peerID])
			}
		}
	}

	// 1. Mount Range 1 across all 3 mTLS WAN-lane RangeManagers and verify
	//    normal 3-node OLTP replication.
	{
		var wg sync.WaitGroup
		errs := make(chan error, len(rms))
		for i, rm := range rms {
			role := virtuallog.RoleFollower
			if i == 0 {
				role = virtuallog.RolePrimary
			}
			wg.Add(1)
			go func(nodeIdx int, mgr *RangeManager, r virtuallog.Role) {
				defer wg.Done()
				if _, err := mgr.MountRange(ctx, MountRangeConfig{
					Descriptor:       descs[0],
					Role:             r,
					AutoStartTailing: r == virtuallog.RoleFollower,
				}); err != nil {
					errs <- fmt.Errorf("node %d MountRange(1): %w", nodeIdx+1, err)
				}
			}(i, rm, role)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("%v", err)
		}
	}

	var r1LastWM replication.Watermark
	for j := 0; j < 10; j++ {
		k := fmt.Sprintf("k00/base-%02d", j)
		v := fmt.Sprintf("base-r1-%02d", j)
		payload, err := encodeKVCommand(kvOpPut, k, []byte(v))
		if err != nil {
			t.Fatalf("encodeKVCommand r1: %v", err)
		}
		res, err := rms[0].Host(1).Propose(ctx, fmt.Sprintf("base-r1-%d", j), payload, nil)
		if err != nil {
			t.Fatalf("range 1 Propose(%s): %v", k, err)
		}
		r1LastWM = res.Watermark
	}
	for _, followerIdx := range []int{1, 2} {
		if err := rms[followerIdx].Host(1).Read(ctx, virtuallog.ReadOptions{
			Consistency: virtuallog.ReadSession,
			MinEpoch:    r1LastWM.Epoch,
			MinIndex:    r1LastWM.Index,
		}, func(db *treedb.DB) error {
			got, err := db.Get([]byte("k00/base-09"))
			if err != nil || string(got) != "base-r1-09" {
				return fmt.Errorf("node %d range 1 verify failed: got=%q err=%v", followerIdx+1, string(got), err)
			}
			return nil
		}); err != nil {
			t.Fatalf("node %d range 1 sync: %v", followerIdx+1, err)
		}
	}

	// 2. Mount Range 2 on Nodes 1 & 2 only (2-of-3 quorum), write 25 multi-KiB
	//    keys, compact WAL on Nodes 1 & 2, and write 5 post-compaction tail keys.
	//    Because Node 3 has never mounted Range 2 (Match=0, local WAL index 0),
	//    mounting Range 2 on Node 3 afterward deterministically requires Raft
	//    MsgSnap (ClassBulk) + P2PRangeStreamServer hydration over the shared
	//    BulkPacer, followed by post-compaction WAL tail replay.
	{
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for i := 0; i < 2; i++ {
			role := virtuallog.RoleFollower
			if i == 0 {
				role = virtuallog.RolePrimary
			}
			wg.Add(1)
			go func(nodeIdx int, mgr *RangeManager, r virtuallog.Role) {
				defer wg.Done()
				if _, err := mgr.MountRange(ctx, MountRangeConfig{
					Descriptor:       descs[1],
					Role:             r,
					AutoStartTailing: r == virtuallog.RoleFollower,
				}); err != nil {
					errs <- fmt.Errorf("node %d MountRange(2): %w", nodeIdx+1, err)
				}
			}(i, rms[i], role)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("%v", err)
		}
	}

	h1r2 := rms[0].Host(2)
	valPad := bytes.Repeat([]byte("w"), 4096)
	var compactTargetWM replication.Watermark
	for i := 0; i < 25; i++ {
		k := fmt.Sprintf("k10/offline-%03d", i)
		v := append([]byte(fmt.Sprintf("off-%03d-", i)), valPad...)
		payload, err := encodeKVCommand(kvOpPut, k, v)
		if err != nil {
			t.Fatalf("encodeKVCommand offline: %v", err)
		}
		res, err := h1r2.Propose(ctx, fmt.Sprintf("r2-off-%d", i), payload, nil)
		if err != nil {
			t.Fatalf("range 2 offline Propose %d: %v", i, err)
		}
		compactTargetWM = res.Watermark
	}
	if err := rms[1].Host(2).Read(ctx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadSession,
		MinEpoch:    compactTargetWM.Epoch,
		MinIndex:    compactTargetWM.Index,
	}, func(db *treedb.DB) error { return nil }); err != nil {
		t.Fatalf("node 2 sync before compact: %v", err)
	}
	for _, idx := range []int{0, 1} {
		if err := rms[idx].CompactRangeWAL(ctx, 2, compactTargetWM.Index); err != nil {
			t.Fatalf("node %d CompactRangeWAL: %v", idx+1, err)
		}
	}

	var finalR2WM replication.Watermark
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("k10/tail-%03d", i)
		v := fmt.Sprintf("tail-%03d", i)
		payload, err := encodeKVCommand(kvOpPut, k, []byte(v))
		if err != nil {
			t.Fatalf("encodeKVCommand tail: %v", err)
		}
		res, err := h1r2.Propose(ctx, fmt.Sprintf("r2-tail-%d", i), payload, nil)
		if err != nil {
			t.Fatalf("range 2 tail Propose %d: %v", i, err)
		}
		finalR2WM = res.Watermark
	}

	// 3. Now mount Range 2 on Node 3 and verify P2P range snapshot catch-up
	//    over the shared BulkPacer plus post-compaction tail replay.
	if _, err := rms[2].MountRange(ctx, MountRangeConfig{
		Descriptor:       descs[1],
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: true,
	}); err != nil {
		t.Fatalf("node 3 MountRange(2): %v", err)
	}

	if err := rms[2].Host(2).Read(ctx, virtuallog.ReadOptions{
		Consistency: virtuallog.ReadSession,
		MinEpoch:    finalR2WM.Epoch,
		MinIndex:    finalR2WM.Index,
	}, func(db *treedb.DB) error {
		for i := 0; i < 25; i++ {
			k := fmt.Sprintf("k10/offline-%03d", i)
			want := append([]byte(fmt.Sprintf("off-%03d-", i)), valPad...)
			got, err := db.Get([]byte(k))
			if err != nil {
				return fmt.Errorf("get %s: %w", k, err)
			}
			if !bytes.Equal(got, want) {
				return fmt.Errorf("value mismatch for %s (len=%d want=%d)", k, len(got), len(want))
			}
		}
		for i := 0; i < 5; i++ {
			k := fmt.Sprintf("k10/tail-%03d", i)
			want := fmt.Sprintf("tail-%03d", i)
			got, err := db.Get([]byte(k))
			if err != nil || string(got) != want {
				return fmt.Errorf("tail %s=%q (err=%v), want %q", k, string(got), err, want)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("node 3 P2P catch-up verify: %v", err)
	}

	// Verify P2P range streaming actually served the snapshot over the shared BulkPacer
	// AND dual-lane Raft transport counters recorded ControlSent > 0, OLTPSent > 0,
	// and BulkSent > 0.
	// Note: P2PRangeStreamServer increments StreamsServed immediately after flushing
	// RangeFrameEOF on its server goroutine, so poll briefly for visibility.
	var streamsServed uint64
	streamDeadline := time.Now().Add(2 * time.Second)
	for {
		streamsServed = rms[0].StreamsServed() + rms[1].StreamsServed()
		if streamsServed > 0 || time.Now().After(streamDeadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if streamsServed == 0 {
		t.Fatalf("expected P2PRangeStreamServer StreamsServed() > 0 across nodes 1..2, got 0 (n1=%+v n2=%+v n3=%+v)",
			rms[0].TransportStats(), rms[1].TransportStats(), rms[2].TransportStats())
	}
	var totalControl, totalOLTP, totalBulk, totalBulkPaced uint64
	for _, rm := range rms {
		st := rm.TransportStats()
		totalControl += st.ControlSent
		totalOLTP += st.OLTPSent
		totalBulk += st.BulkSent
		totalBulkPaced += st.BulkPacedBytes
	}
	if totalControl == 0 || totalOLTP == 0 || totalBulk == 0 {
		t.Fatalf("expected ControlSent > 0, OLTPSent > 0, and BulkSent > 0 across RangeManagers; got control=%d oltp=%d bulk=%d",
			totalControl, totalOLTP, totalBulk)
	}
	if totalBulkPaced == 0 {
		t.Fatalf("expected BulkPacedBytes > 0 from shared Raft+P2PRangeStreamServer BulkPacer, got 0 (streams=%d n1=%+v n2=%+v n3=%+v)",
			streamsServed, rms[0].TransportStats(), rms[1].TransportStats(), rms[2].TransportStats())
	}
}
