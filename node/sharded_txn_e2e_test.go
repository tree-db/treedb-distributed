package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/protocol/nativewire"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/txn"
)

type shardedTxnTestCluster struct {
	t               *testing.T
	ctx             context.Context
	nodes           []*Node
	dataDirs        []string
	httpAddrs       []string
	raftAddrs       []string
	streamAddrs     []string
	pgAddrs         []string
	mongoAddrs      []string
	nativeAddrs     []string
	peers           map[uint64]string
	peerStreamAddrs map[uint64]string
	peerHTTPAddrs   map[uint64]string
	httpClient      *http.Client
}

func startShardedTxnCluster(t *testing.T, ctx context.Context) *shardedTxnTestCluster {
	t.Helper()
	ports := reserveLoopbackAddrs(t, 18)
	c := &shardedTxnTestCluster{
		t:           t,
		ctx:         ctx,
		httpAddrs:   []string{ports[0], ports[1], ports[2]},
		raftAddrs:   []string{ports[3], ports[4], ports[5]},
		streamAddrs: []string{ports[6], ports[7], ports[8]},
		pgAddrs:     []string{ports[9], ports[10], ports[11]},
		mongoAddrs:  []string{ports[12], ports[13], ports[14]},
		nativeAddrs: []string{ports[15], ports[16], ports[17]},
		dataDirs: []string{
			filepath.Join(t.TempDir(), "n1"),
			filepath.Join(t.TempDir(), "n2"),
			filepath.Join(t.TempDir(), "n3"),
		},
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}
	c.peers = map[uint64]string{1: c.raftAddrs[0], 2: c.raftAddrs[1], 3: c.raftAddrs[2]}
	c.peerStreamAddrs = map[uint64]string{1: c.streamAddrs[0], 2: c.streamAddrs[1], 3: c.streamAddrs[2]}
	c.peerHTTPAddrs = map[uint64]string{
		1: "http://" + c.httpAddrs[0],
		2: "http://" + c.httpAddrs[1],
		3: "http://" + c.httpAddrs[2],
	}
	c.startAll()
	t.Cleanup(func() { c.closeAll() })
	c.waitRangeCount(1)
	c.waitRangeLeader(1)
	return c
}

func (c *shardedTxnTestCluster) startNode(idx int) *Node {
	c.t.Helper()
	id := uint64(idx + 1)
	n, err := NewNode(c.ctx, NodeConfig{
		Mode:                  ModeSelfHosted,
		NodeID:                id,
		DataDir:               c.dataDirs[idx],
		MultiRange:            true,
		HTTPAddr:              c.httpAddrs[idx],
		RaftAddr:              c.raftAddrs[idx],
		P2PStreamAddr:         c.streamAddrs[idx],
		PGAddr:                c.pgAddrs[idx],
		MongoAddr:             c.mongoAddrs[idx],
		NativeAddr:            c.nativeAddrs[idx],
		Peers:                 c.peers,
		PeerStreamAddrs:       c.peerStreamAddrs,
		PeerHTTPAddrs:         c.peerHTTPAddrs,
		TickInterval:          10 * time.Millisecond,
		ElectionTick:          8,
		HeartbeatTick:         1,
		PollInterval:          15 * time.Millisecond,
		DisableWALSync:        true,
		WANLanes:              true,
		WANMaxBulkBytesPerSec: 64 << 20,
	})
	if err != nil {
		c.t.Fatalf("NewNode(%d): %v", id, err)
	}
	return n
}

func (c *shardedTxnTestCluster) startAll() {
	c.t.Helper()
	c.nodes = make([]*Node, 3)
	for i := 0; i < 3; i++ {
		c.nodes[i] = c.startNode(i)
	}
}

func (c *shardedTxnTestCluster) closeAll() {
	for i, n := range c.nodes {
		if n != nil {
			_ = n.Close(context.Background())
			c.nodes[i] = nil
		}
	}
}

func (c *shardedTxnTestCluster) waitRangeCount(want int) {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, n := range c.nodes {
			if n == nil {
				continue
			}
			st, err := n.Status()
			if err != nil || !st.MultiRange || st.RangeCount != want {
				ok = false
				break
			}
		}
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for RangeCount=%d", want)
}

func (c *shardedTxnTestCluster) waitRangeLeader(rangeID rangedir.RangeID) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range c.nodes {
			if n == nil || n.RangeManager() == nil {
				continue
			}
			if lid := n.RangeManager().RangeLeaderID(rangeID); lid != 0 {
				if idx := int(lid) - 1; idx >= 0 && idx < len(c.nodes) && c.nodes[idx] != nil &&
					c.nodes[idx].RangeManager().RangeLeaderID(rangeID) == lid {
					return lid
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for Raft leader on range %d", rangeID)
	return 0
}

func (c *shardedTxnTestCluster) splitRange(rangeID rangedir.RangeID, splitKey string) rangedir.SplitOutcome {
	c.t.Helper()
	body := fmt.Sprintf(`{"range_id":%d,"split_key":%q}`, rangeID, splitKey)
	deadline := time.Now().Add(15 * time.Second)
	var lastStatus int
	var lastRaw string
	for time.Now().Before(deadline) {
		resp, err := c.httpClient.Post(c.nodes[0].HTTPURL()+"/v1/ranges/split", "application/json", strings.NewReader(body))
		if err != nil {
			time.Sleep(30 * time.Millisecond)
			continue
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		lastStatus = resp.StatusCode
		lastRaw = string(raw)
		if resp.StatusCode == http.StatusOK {
			var out rangedir.SplitOutcome
			if uerr := json.Unmarshal(raw, &out); uerr != nil {
				c.t.Fatalf("decode split outcome: %v body=%s", uerr, string(raw))
			}
			return out
		}
		time.Sleep(40 * time.Millisecond)
	}
	c.t.Fatalf("split range %d at %q failed: status=%d body=%s", rangeID, splitKey, lastStatus, lastRaw)
	return rangedir.SplitOutcome{}
}

// transferRangeLeader transfers Raft leadership of rangeID to targetNodeID and
// waits until targetNodeID reports itself as leader.
func (c *shardedTxnTestCluster) transferRangeLeader(rangeID rangedir.RangeID, targetNodeID uint64) {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		curLeader := c.waitRangeLeader(rangeID)
		if curLeader == targetNodeID {
			return
		}
		leaderNode := c.nodes[curLeader-1]
		if leaderNode != nil && leaderNode.RangeManager() != nil {
			rm := leaderNode.RangeManager()
			rm.mu.RLock()
			mr := rm.rangesByID[rangeID]
			rm.mu.RUnlock()
			if mr != nil && mr.skLoglet != nil {
				tCtx, cancel := context.WithTimeout(c.ctx, 3*time.Second)
				_ = mr.skLoglet.TransferLeader(tCtx, targetNodeID)
				cancel()
			}
		}
		if c.nodes[targetNodeID-1] != nil && c.nodes[targetNodeID-1].RangeManager().RangeLeaderID(rangeID) == targetNodeID {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	c.t.Fatalf("timed out transferring range %d leadership to node %d", rangeID, targetNodeID)
}

func (c *shardedTxnTestCluster) ensureDifferentLeaders(r1, r2 rangedir.RangeID) (uint64, uint64) {
	c.t.Helper()
	l1 := c.waitRangeLeader(r1)
	target := (l1 % 3) + 1
	c.transferRangeLeader(r2, target)
	l2 := c.waitRangeLeader(r2)
	if l1 == l2 {
		c.t.Fatalf("expected distinct leaders for range %d and range %d, both on node %d", r1, r2, l1)
	}
	return l1, l2
}

// TestShardedTxn_3NodeCrossRangePGWireSSIAndSI verifies cross-range pgwire
// SERIALIZABLE (SSI) and REPEATABLE READ (SI) transactions across 2 ranges
// led by DIFFERENT nodes in a real 3-node ModeSelfHosted -multi-range cluster.
func TestShardedTxn_3NodeCrossRangePGWireSSIAndSI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := startShardedTxnCluster(t, ctx)

	// Split at "sql/accounts/m" so:
	// - sql/accounts/a1 lies in Range 1 ["", "sql/accounts/m")
	// - sql/accounts/z1 AND sql/doctors/* lie in Range 2 ["sql/accounts/m", +inf)
	split1 := c.splitRange(1, "sql/accounts/m")
	c.waitRangeCount(2)
	// Second split at "sql/doctors/doc_b" so:
	// - sql/doctors/doc_a lies in Range 2 ["sql/accounts/m", "sql/doctors/doc_b")
	// - sql/doctors/doc_b lies in Range 3 ["sql/doctors/doc_b", +inf)
	split2 := c.splitRange(split1.Right.RangeID, "sql/doctors/doc_b")
	c.waitRangeCount(3)

	// Ensure distinct Raft leaders across nodes 1, 2, 3!
	c.transferRangeLeader(1, 1)
	c.transferRangeLeader(split1.Right.RangeID, 2)
	c.transferRangeLeader(split2.Right.RangeID, 3)

	if l1, l2, l3 := c.waitRangeLeader(1), c.waitRangeLeader(split1.Right.RangeID), c.waitRangeLeader(split2.Right.RangeID); l1 != 1 || l2 != 2 || l3 != 3 {
		t.Fatalf("expected distinct leaders (1,2,3), got (%d,%d,%d)", l1, l2, l3)
	}

	pg1 := dialNodePGTest(t, c.nodes[0].PGAddr())
	defer func() { _ = pg1.Close() }()
	pg2 := dialNodePGTest(t, c.nodes[1].PGAddr())
	defer func() { _ = pg2.Close() }()
	pg3 := dialNodePGTest(t, c.nodes[2].PGAddr())
	defer func() { _ = pg3.Close() }()

	// Seed tables & rows across all 3 ranges.
	for _, q := range []string{
		`CREATE TABLE accounts (id TEXT PRIMARY KEY, bal BIGINT)`,
		`CREATE TABLE doctors (id TEXT PRIMARY KEY, status TEXT)`,
		`INSERT INTO accounts (id, bal) VALUES ('a1', 100)`,
		`INSERT INTO accounts (id, bal) VALUES ('z1', 100)`,
		`INSERT INTO doctors (id, status) VALUES ('doc_a', 'on_call')`,
		`INSERT INTO doctors (id, status) VALUES ('doc_b', 'on_call')`,
	} {
		if res := pg1.SimpleQuery(q); res.err != nil {
			t.Fatalf("seed %q: %v", q, res.err)
		}
	}

	// 1. Cross-range SERIALIZABLE transfer across Range 1 (leader=node1) & Range 2 (leader=node2),
	//    executed from node 3 (non-leader for both ranges!).
	for _, q := range []string{
		`BEGIN ISOLATION LEVEL SERIALIZABLE`,
		`UPDATE accounts SET bal = 75 WHERE id = 'a1'`,
		`UPDATE accounts SET bal = 125 WHERE id = 'z1'`,
		`COMMIT`,
	} {
		if res := pg3.SimpleQuery(q); res.err != nil {
			t.Fatalf("cross-range SSI transfer %q: %v", q, res.err)
		}
	}
	if stats := c.nodes[2].TxnCoordinator().Stats(); stats.ParallelCommits < 1 {
		t.Fatalf("expected cross-range transfer to execute 1-RTT Parallel Commit, stats=%+v", stats)
	}

	// Verify read-back from ALL 3 nodes!
	for i, cli := range []*nodePGClient{pg1, pg2, pg3} {
		res := cli.SimpleQuery(`SELECT id, bal FROM accounts ORDER BY id`)
		if res.err != nil || len(res.rows) != 2 || res.rows[0][0] != "a1" || res.rows[0][1] != "75" || res.rows[1][0] != "z1" || res.rows[1][1] != "125" {
			t.Fatalf("node %d post-SSI SELECT accounts: rows=%v err=%v", i+1, res.rows, res.err)
		}
	}

	// 2. Cross-range SSI 2-doctor write skew (doc_a on Range 2 leader=node2, doc_b on Range 3 leader=node3):
	//    second committer MUST abort with SQLSTATE 40001!
	if res := pg1.SimpleQuery(`BEGIN ISOLATION LEVEL SERIALIZABLE`); res.err != nil {
		t.Fatalf("pg1 BEGIN SSI: %v", res.err)
	}
	if res := pg2.SimpleQuery(`BEGIN ISOLATION LEVEL SERIALIZABLE`); res.err != nil {
		t.Fatalf("pg2 BEGIN SSI: %v", res.err)
	}
	if res := pg1.SimpleQuery(`SELECT id, status FROM doctors ORDER BY id`); res.err != nil || len(res.rows) != 2 {
		t.Fatalf("pg1 SELECT doctors: %+v", res)
	}
	if res := pg2.SimpleQuery(`SELECT id, status FROM doctors ORDER BY id`); res.err != nil || len(res.rows) != 2 {
		t.Fatalf("pg2 SELECT doctors: %+v", res)
	}
	if res := pg1.SimpleQuery(`UPDATE doctors SET status = 'off_call' WHERE id = 'doc_a'`); res.err != nil {
		t.Fatalf("pg1 UPDATE doc_a: %v", res.err)
	}
	if res := pg2.SimpleQuery(`UPDATE doctors SET status = 'off_call' WHERE id = 'doc_b'`); res.err != nil {
		t.Fatalf("pg2 UPDATE doc_b: %v", res.err)
	}
	if res := pg1.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("pg1 COMMIT: %v", res.err)
	}
	pg2Commit := pg2.SimpleQuery(`COMMIT`)
	if pg2Commit.err == nil || !strings.Contains(pg2Commit.err.Error(), "40001") {
		t.Fatalf("cross-range SSI write skew MUST abort with SQLSTATE 40001, got: %+v", pg2Commit)
	}
	_ = pg2.SimpleQuery(`ROLLBACK`)

	// Verify doc_b remained on_call!
	if res := pg3.SimpleQuery(`SELECT id, status FROM doctors WHERE id = 'doc_b'`); res.err != nil || len(res.rows) != 1 || res.rows[0][1] != "on_call" {
		t.Fatalf("expected doc_b=on_call after SSI abort, got rows=%v err=%v", res.rows, res.err)
	}

	// 3. Cross-range REPEATABLE READ (SI) multi-row transfer across Range 1 & Range 2!
	for _, q := range []string{
		`BEGIN ISOLATION LEVEL REPEATABLE READ`,
		`UPDATE accounts SET bal = 50 WHERE id = 'a1'`,
		`UPDATE accounts SET bal = 150 WHERE id = 'z1'`,
		`COMMIT`,
	} {
		if res := pg2.SimpleQuery(q); res.err != nil {
			t.Fatalf("cross-range SI transfer %q: %v", q, res.err)
		}
	}
	res := pg1.SimpleQuery(`SELECT id, bal FROM accounts ORDER BY id`)
	if res.err != nil || len(res.rows) != 2 || res.rows[0][1] != "50" || res.rows[1][1] != "150" {
		t.Fatalf("post-SI SELECT accounts: rows=%v err=%v", res.rows, res.err)
	}

	// 4. Cross-range ROLLBACK leaves 0 phantom mutations across both ranges!
	for _, q := range []string{
		`BEGIN ISOLATION LEVEL SERIALIZABLE`,
		`INSERT INTO accounts (id, bal) VALUES ('a-phantom', 999)`,
		`INSERT INTO accounts (id, bal) VALUES ('z-phantom', 999)`,
		`ROLLBACK`,
	} {
		if res := pg1.SimpleQuery(q); res.err != nil {
			t.Fatalf("rollback sequence %q: %v", q, res.err)
		}
	}
	res = pg3.SimpleQuery(`SELECT id, bal FROM accounts ORDER BY id`)
	if res.err != nil || len(res.rows) != 2 {
		t.Fatalf("ROLLBACK left phantom rows: rows=%v err=%v", res.rows, res.err)
	}
}

// TestShardedTxn_3NodeFlashSaleContentionNoDoubleSell verifies that concurrent
// qty=1 flash-sale buyers spread across all 3 nodes abort losers with SQLSTATE
// 40001 and guarantee zero double-sell across split ranges with distinct leaders.
func TestShardedTxn_3NodeFlashSaleContentionNoDoubleSell(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := startShardedTxnCluster(t, ctx)

	// Split at "sql/orders/" so inventory lives on Range 1 and orders live on Range 2.
	split := c.splitRange(1, "sql/orders/")
	c.waitRangeCount(2)
	c.ensureDifferentLeaders(1, split.Right.RangeID)

	seed := dialNodePGTest(t, c.nodes[0].PGAddr())
	for _, q := range []string{
		`CREATE TABLE inventory (id TEXT PRIMARY KEY, qty BIGINT)`,
		`CREATE TABLE orders (id TEXT PRIMARY KEY, buyer TEXT)`,
		`INSERT INTO inventory (id, qty) VALUES ('sku1', 1)`,
	} {
		if res := seed.SimpleQuery(q); res.err != nil {
			_ = seed.Close()
			t.Fatalf("seed %q: %v", q, res.err)
		}
	}
	_ = seed.Close()

	// Deterministic 2-buyer overlap check first on sku0: both buyers BEGIN and
	// SELECT qty=1 BEFORE either updates, proving SQLSTATE 40001 fires 100%
	// deterministically on cross-node write-write contention!
	seed0 := dialNodePGTest(t, c.nodes[0].PGAddr())
	if res := seed0.SimpleQuery(`INSERT INTO inventory (id, qty) VALUES ('sku0', 1)`); res.err != nil {
		_ = seed0.Close()
		t.Fatalf("seed sku0: %v", res.err)
	}
	_ = seed0.Close()

	b1 := dialNodePGTest(t, c.nodes[0].PGAddr())
	b2 := dialNodePGTest(t, c.nodes[2].PGAddr())
	if res := b1.SimpleQuery(`BEGIN ISOLATION LEVEL SERIALIZABLE`); res.err != nil {
		t.Fatalf("b1 BEGIN: %v", res.err)
	}
	if res := b2.SimpleQuery(`BEGIN ISOLATION LEVEL SERIALIZABLE`); res.err != nil {
		t.Fatalf("b2 BEGIN: %v", res.err)
	}
	if res := b1.SimpleQuery(`SELECT id, qty FROM inventory WHERE id = 'sku0'`); res.err != nil || len(res.rows) != 1 || res.rows[0][1] != "1" {
		t.Fatalf("b1 SELECT sku0: %+v", res)
	}
	if res := b2.SimpleQuery(`SELECT id, qty FROM inventory WHERE id = 'sku0'`); res.err != nil || len(res.rows) != 1 || res.rows[0][1] != "1" {
		t.Fatalf("b2 SELECT sku0: %+v", res)
	}
	if res := b1.SimpleQuery(`UPDATE inventory SET qty = 0 WHERE id = 'sku0'`); res.err != nil {
		t.Fatalf("b1 UPDATE sku0: %v", res.err)
	}
	if res := b2.SimpleQuery(`UPDATE inventory SET qty = 0 WHERE id = 'sku0'`); res.err != nil {
		t.Fatalf("b2 UPDATE sku0: %v", res.err)
	}
	if res := b1.SimpleQuery(`INSERT INTO orders (id, buyer) VALUES ('ord-det-1', 'b1')`); res.err != nil {
		t.Fatalf("b1 INSERT order: %v", res.err)
	}
	if res := b2.SimpleQuery(`INSERT INTO orders (id, buyer) VALUES ('ord-det-2', 'b2')`); res.err != nil {
		t.Fatalf("b2 INSERT order: %v", res.err)
	}
	if res := b1.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("b1 COMMIT: %v", res.err)
	}
	b2Commit := b2.SimpleQuery(`COMMIT`)
	if b2Commit.err == nil || !strings.Contains(b2Commit.err.Error(), "40001") {
		t.Fatalf("deterministic flash-sale loser MUST abort with SQLSTATE 40001, got: %+v", b2Commit)
	}
	_ = b2.SimpleQuery(`ROLLBACK`)
	_ = b1.Close()
	_ = b2.Close()

	const numBuyers = 6
	var (
		wg              sync.WaitGroup
		startGate       = make(chan struct{})
		committedCount  atomic.Int32
		conflict40001   atomic.Int32
		soldOutObserved atomic.Int32
		unexpectedErrs  = make(chan error, numBuyers)
	)

	for i := 0; i < numBuyers; i++ {
		i := i
		nodeIdx := i % 3
		wg.Add(1)
		go func() {
			defer wg.Done()
			cli := dialNodePGTest(t, c.nodes[nodeIdx].PGAddr())
			defer func() { _ = cli.Close() }()

			<-startGate
			for attempt := 0; attempt < 8; attempt++ {
				if attempt > 0 {
					time.Sleep(time.Duration(10*(attempt+1)+i*3) * time.Millisecond)
				}
				if res := cli.SimpleQuery(`BEGIN ISOLATION LEVEL SERIALIZABLE`); res.err != nil {
					unexpectedErrs <- fmt.Errorf("buyer %d BEGIN: %w", i, res.err)
					return
				}
				qRes := cli.SimpleQuery(`SELECT id, qty FROM inventory WHERE id = 'sku1'`)
				if qRes.err != nil {
					_ = cli.SimpleQuery(`ROLLBACK`)
					if strings.Contains(qRes.err.Error(), "40001") {
						conflict40001.Add(1)
						continue
					}
					unexpectedErrs <- fmt.Errorf("buyer %d SELECT: %w", i, qRes.err)
					return
				}
				if len(qRes.rows) != 1 || qRes.rows[0][1] != "1" {
					_ = cli.SimpleQuery(`ROLLBACK`)
					soldOutObserved.Add(1)
					return
				}
				if uRes := cli.SimpleQuery(`UPDATE inventory SET qty = 0 WHERE id = 'sku1'`); uRes.err != nil {
					_ = cli.SimpleQuery(`ROLLBACK`)
					if strings.Contains(uRes.err.Error(), "40001") {
						conflict40001.Add(1)
						continue
					}
					unexpectedErrs <- fmt.Errorf("buyer %d UPDATE: %w", i, uRes.err)
					return
				}
				if iRes := cli.SimpleQuery(fmt.Sprintf(`INSERT INTO orders (id, buyer) VALUES ('ord-%d', 'buyer-%d')`, i, i)); iRes.err != nil {
					_ = cli.SimpleQuery(`ROLLBACK`)
					if strings.Contains(iRes.err.Error(), "40001") {
						conflict40001.Add(1)
						continue
					}
					unexpectedErrs <- fmt.Errorf("buyer %d INSERT: %w", i, iRes.err)
					return
				}
				cRes := cli.SimpleQuery(`COMMIT`)
				if cRes.err != nil {
					_ = cli.SimpleQuery(`ROLLBACK`)
					if strings.Contains(cRes.err.Error(), "40001") {
						conflict40001.Add(1)
						continue
					}
					unexpectedErrs <- fmt.Errorf("buyer %d COMMIT: %w", i, cRes.err)
					return
				}
				committedCount.Add(1)
				return
			}
		}()
	}

	close(startGate)
	wg.Wait()
	close(unexpectedErrs)

	for err := range unexpectedErrs {
		t.Fatalf("unexpected flash-sale error: %v", err)
	}
	if committedCount.Load() != 1 {
		t.Fatalf("flash-sale double-sell or zero-sell! committed=%d conflict40001=%d soldOut=%d",
			committedCount.Load(), conflict40001.Load(), soldOutObserved.Load())
	}
	if conflict40001.Load()+soldOutObserved.Load() < numBuyers-1 {
		t.Fatalf("unexpected loser breakdown: committed=%d conflict40001=%d soldOut=%d",
			committedCount.Load(), conflict40001.Load(), soldOutObserved.Load())
	}
	if conflict40001.Load() == 0 {
		t.Logf("note: all losers observed sold-out after winner committed (no simultaneous overlap)")
	}

	// Verify final durable state across ALL 3 nodes: qty=0 and exactly 1 order!
	for idx, n := range c.nodes {
		cli := dialNodePGTest(t, n.PGAddr())
		inv := cli.SimpleQuery(`SELECT id, qty FROM inventory WHERE id = 'sku1'`)
		ords := cli.SimpleQuery(`SELECT id, buyer FROM orders ORDER BY id`)
		_ = cli.Close()
		if inv.err != nil || len(inv.rows) != 1 || inv.rows[0][1] != "0" {
			t.Fatalf("node %d final inventory: rows=%v err=%v", idx+1, inv.rows, inv.err)
		}
		if ords.err != nil || len(ords.rows) != 2 {
			t.Fatalf("node %d final orders (1 deterministic sku0 + 1 concurrent sku1 = 2): rows=%v err=%v", idx+1, ords.rows, ords.err)
		}
	}
}

// TestShardedTxn_3NodeCrossRangeNativeWireAndMongoTxn verifies cross-range
// transactions across both mongo_gateway and nativewire over 3 ranges led by
// different nodes.
func TestShardedTxn_3NodeCrossRangeNativeWireAndMongoTxn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := startShardedTxnCluster(t, ctx)

	// Split at "mongo/p" and "native/l" so:
	// - Range 1: ["", "mongo/p")         -> mongo/orders/* (and mongo/shop.orders/*)
	// - Range 2: ["mongo/p", "native/l") -> mongo/wallets/* AND native/accounts/*
	// - Range 3: ["native/l", +inf)      -> native/ledger/*
	s1 := c.splitRange(1, "mongo/p")
	c.waitRangeCount(2)
	s2 := c.splitRange(s1.Right.RangeID, "native/l")
	c.waitRangeCount(3)

	c.transferRangeLeader(1, 1)
	c.transferRangeLeader(s1.Right.RangeID, 2)
	c.transferRangeLeader(s2.Right.RangeID, 3)

	// 1. Cross-range MongoDB multi-shard session transaction (orders on Range 1, wallets on Range 2),
	//    executed against Node 3 and read back from Node 1!
	mgWrite := dialNodeMongoTest(t, c.nodes[2].MongoAddr())
	defer func() { _ = mgWrite.Close() }()

	sess := bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: []byte("1122334455667788")}}}
	if resp, err := mgWrite.RunCommand(bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ord-1"}, {Key: "amt", Value: int32(42)}}}},
		{Key: "lsid", Value: sess},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "shop"},
	}); err != nil || !nodeMongoRespOK(resp) {
		t.Fatalf("mongo txn insert orders: err=%v resp=%s", err, resp.String())
	}
	if resp, err := mgWrite.RunCommand(bson.D{
		{Key: "insert", Value: "wallets"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "w-1"}, {Key: "bal", Value: int32(42)}}}},
		{Key: "lsid", Value: sess},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "shop"},
	}); err != nil || !nodeMongoRespOK(resp) {
		t.Fatalf("mongo txn insert wallets: err=%v resp=%s", err, resp.String())
	}
	if resp, err := mgWrite.RunCommand(bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "lsid", Value: sess},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}); err != nil || !nodeMongoRespOK(resp) {
		t.Fatalf("mongo commitTransaction: err=%v resp=%s", err, resp.String())
	}

	// Read back from Node 1!
	mgRead := dialNodeMongoTest(t, c.nodes[0].MongoAddr())
	defer func() { _ = mgRead.Close() }()
	ordDocs := nodeMongoFindDocs(t, mgRead, "shop", "orders")
	walDocs := nodeMongoFindDocs(t, mgRead, "shop", "wallets")
	if len(ordDocs) != 1 || len(walDocs) != 1 {
		t.Fatalf("mongo cross-range read-back failed: orders=%d wallets=%d", len(ordDocs), len(walDocs))
	}

	// Aborted Mongo txn leaves zero documents!
	if resp, err := mgWrite.RunCommand(bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ord-aborted"}}}},
		{Key: "lsid", Value: sess},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "shop"},
	}); err != nil || !nodeMongoRespOK(resp) {
		t.Fatalf("mongo aborted txn insert: err=%v resp=%s", err, resp.String())
	}
	if resp, err := mgWrite.RunCommand(bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "lsid", Value: sess},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
		{Key: "$db", Value: "admin"},
	}); err != nil || !nodeMongoRespOK(resp) {
		t.Fatalf("mongo abortTransaction: err=%v resp=%s", err, resp.String())
	}
	if docs := nodeMongoFindDocs(t, mgRead, "shop", "orders"); len(docs) != 1 {
		t.Fatalf("mongo abortTransaction leaked doc: got %d docs", len(docs))
	}

	// 2. Cross-range nativewire multi-shard transaction (accounts on Range 2, ledger on Range 3),
	//    executed against Node 1 and read back from Node 2!
	nwWrite, err := nativewire.DialContext(ctx, "tcp", c.nodes[0].NativeAddr())
	if err != nil {
		t.Fatalf("nativewire.DialContext node 1: %v", err)
	}
	defer func() { _ = nwWrite.Close() }()
	if err := nwWrite.Hello(ctx); err != nil {
		t.Fatalf("nativewire.Hello node 1: %v", err)
	}

	txID, err := nwWrite.BeginTxn(ctx, collections.TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("nativewire BeginTxn: %v", err)
	}
	if err := nwWrite.TxnInsert(ctx, txID, "accounts", []byte("acct-1"), []byte(`{"_id":"acct-1","bal":500}`)); err != nil {
		t.Fatalf("nativewire TxnInsert accounts: %v", err)
	}
	if err := nwWrite.TxnInsert(ctx, txID, "ledger", []byte("led-1"), []byte(`{"_id":"led-1","delta":500}`)); err != nil {
		t.Fatalf("nativewire TxnInsert ledger: %v", err)
	}
	if err := nwWrite.CommitTxn(ctx, txID); err != nil {
		t.Fatalf("nativewire CommitTxn: %v", err)
	}

	nwRead, err := nativewire.DialContext(ctx, "tcp", c.nodes[1].NativeAddr())
	if err != nil {
		t.Fatalf("nativewire.DialContext node 2: %v", err)
	}
	defer func() { _ = nwRead.Close() }()
	if err := nwRead.Hello(ctx); err != nil {
		t.Fatalf("nativewire.Hello node 2: %v", err)
	}

	roID, err := nwRead.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("nativewire BeginTxn RO: %v", err)
	}
	gotA, okA, err := nwRead.TxnGet(ctx, roID, "accounts", []byte("acct-1"))
	if err != nil || !okA || !strings.Contains(string(gotA), `"bal":500`) {
		t.Fatalf("nativewire cross-range TxnGet accounts/acct-1 = (%q,%v,%v)", gotA, okA, err)
	}
	gotL, okL, err := nwRead.TxnGet(ctx, roID, "ledger", []byte("led-1"))
	if err != nil || !okL || !strings.Contains(string(gotL), `"delta":500`) {
		t.Fatalf("nativewire cross-range TxnGet ledger/led-1 = (%q,%v,%v)", gotL, okL, err)
	}
	if err := nwRead.CommitTxn(ctx, roID); err != nil {
		t.Fatalf("nativewire CommitTxn RO: %v", err)
	}
}

// TestShardedTxn_3NodeLeaderFailoverAndRestartDurability verifies that
// committed MVCC rows and staged cross-range STAGING intents survive both
// Raft leader failover and a full 3-node close + restart with zero data loss.
func TestShardedTxn_3NodeLeaderFailoverAndRestartDurability(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	c := startShardedTxnCluster(t, ctx)

	// Split at "sql/accounts/m" so a1 is on Range 1 and z1 is on Range 2.
	s1 := c.splitRange(1, "sql/accounts/m")
	c.waitRangeCount(2)
	r1 := rangedir.RangeID(1)
	r2 := s1.Right.RangeID
	c.transferRangeLeader(r1, 1)
	c.transferRangeLeader(r2, 2)

	pg1 := dialNodePGTest(t, c.nodes[0].PGAddr())
	for _, q := range []string{
		`CREATE TABLE accounts (id TEXT PRIMARY KEY, bal BIGINT)`,
		`BEGIN ISOLATION LEVEL SERIALIZABLE`,
		`INSERT INTO accounts (id, bal) VALUES ('a1', 100)`,
		`INSERT INTO accounts (id, bal) VALUES ('z1', 200)`,
		`COMMIT`,
	} {
		if res := pg1.SimpleQuery(q); res.err != nil {
			_ = pg1.Close()
			t.Fatalf("seed %q: %v", q, res.err)
		}
	}
	_ = pg1.Close()

	// Manually stage a cross-range STAGING transaction (both participant intents
	// + STAGING anchor committed in Raft, simulating a coordinator crash BEFORE
	// async intent resolution!).
	coord := c.nodes[0].TxnCoordinator()
	rpc := coord.RPC()
	keyLeft := []byte("sql/accounts/a2")
	keyRight := []byte("sql/accounts/z2")
	valLeft := []byte(`{"id":"a2","bal":"333"}`)
	valRight := []byte(`{"id":"z2","bal":"444"}`)

	sidLeft, err := rpc.RouteKey(keyLeft)
	if err != nil {
		t.Fatalf("RouteKey(a2): %v", err)
	}
	sidRight, err := rpc.RouteKey(keyRight)
	if err != nil {
		t.Fatalf("RouteKey(z2): %v", err)
	}
	if sidLeft == sidRight {
		t.Fatalf("expected a2 and z2 on different shards, both on %s", sidLeft)
	}

	now := coord.Clock().Now()
	stagedID := txn.TxnID{0xDE, 0xAD, 0xBE, 0xEF, 1, 2, 3, 4}
	stageRec := txn.TxnRecord{
		ID:            stagedID,
		AnchorKey:     keyLeft,
		State:         txn.TxnStaging,
		Isolation:     txn.IsolationSerializable,
		Priority:      uint64(now.WallTime),
		Epoch:         1,
		ReadTS:        now,
		CommitTS:      now,
		LastHeartbeat: now,
		Participants:  [][]byte{keyLeft, keyRight},
	}
	stageWithBumpRetry := func(sid string, key, val []byte, isAnchor bool) {
		t.Helper()
		for attempt := 0; attempt < 8; attempt++ {
			recCopy := stageRec
			_, serr := rpc.StageIntentBatch(ctx, sid, &recCopy, []txn.WriteIntent{{
				TxnID: stagedID, AnchorKey: keyLeft, Epoch: stageRec.Epoch, Priority: stageRec.Priority,
				Op: txn.IntentPut, Key: key, Value: val,
			}}, isAnchor)
			if serr == nil {
				return
			}
			var bumpErr *txn.CommitTSBumpedError
			if errors.As(serr, &bumpErr) {
				if stageRec.CommitTS.Less(bumpErr.MinCommitTS) {
					stageRec.CommitTS = bumpErr.MinCommitTS
				}
				stageRec.Epoch++
				continue
			}
			t.Fatalf("StageIntentBatch (%s, anchor=%v): %v", sid, isAnchor, serr)
		}
		t.Fatalf("StageIntentBatch (%s) exceeded bump retries", sid)
	}
	stageWithBumpRetry(sidRight, keyRight, valRight, false)
	stageWithBumpRetry(sidLeft, keyLeft, valLeft, true)

	// 1. Trigger Raft leader failover on BOTH ranges (Range 1 -> Node 3, Range 2 -> Node 3)
	//    AND verify reading from the newly elected leader rolls forward the STAGING
	//    transaction cleanly via RecoverStagingTxn!
	c.transferRangeLeader(r1, 3)
	c.transferRangeLeader(r2, 3)

	pgAfterFailover := dialNodePGTest(t, c.nodes[2].PGAddr())
	qFail := pgAfterFailover.SimpleQuery(`SELECT id, bal FROM accounts ORDER BY id`)
	_ = pgAfterFailover.Close()
	if qFail.err != nil || len(qFail.rows) != 4 ||
		qFail.rows[0][0] != "a1" || qFail.rows[0][1] != "100" ||
		qFail.rows[1][0] != "a2" || qFail.rows[1][1] != "333" ||
		qFail.rows[2][0] != "z1" || qFail.rows[2][1] != "200" ||
		qFail.rows[3][0] != "z2" || qFail.rows[3][1] != "444" {
		t.Fatalf("post-failover SELECT accounts expected all 4 rows (including recovered STAGING a2/z2), got rows=%v err=%v", qFail.rows, qFail.err)
	}

	// 2. Full 3-node close & restart recovery!
	c.closeAll()
	c.startAll()
	c.waitRangeCount(2)
	c.waitRangeLeader(r1)
	c.waitRangeLeader(r2)

	// Verify ALL 4 MVCC rows survive full 3-node restart across every node!
	for idx, n := range c.nodes {
		pgR := dialNodePGTest(t, n.PGAddr())
		res := pgR.SimpleQuery(`SELECT id, bal FROM accounts ORDER BY id`)
		_ = pgR.Close()
		if res.err != nil || len(res.rows) != 4 ||
			res.rows[0][1] != "100" || res.rows[1][1] != "333" ||
			res.rows[2][1] != "200" || res.rows[3][1] != "444" {
			t.Fatalf("restarted node %d SELECT accounts: rows=%v err=%v", idx+1, res.rows, res.err)
		}
	}

	// Verify new cross-range transaction commits cleanly after restart!
	pgPost := dialNodePGTest(t, c.nodes[1].PGAddr())
	for _, q := range []string{
		`BEGIN ISOLATION LEVEL SERIALIZABLE`,
		`UPDATE accounts SET bal = 900 WHERE id = 'a1'`,
		`UPDATE accounts SET bal = 950 WHERE id = 'z1'`,
		`COMMIT`,
	} {
		if res := pgPost.SimpleQuery(q); res.err != nil {
			_ = pgPost.Close()
			t.Fatalf("post-restart cross-range txn %q: %v", q, res.err)
		}
	}
	finalRes := pgPost.SimpleQuery(`SELECT id, bal FROM accounts ORDER BY id`)
	_ = pgPost.Close()
	if finalRes.err != nil || len(finalRes.rows) != 4 || finalRes.rows[0][1] != "900" || finalRes.rows[2][1] != "950" {
		t.Fatalf("post-restart final accounts: rows=%v err=%v", finalRes.rows, finalRes.err)
	}
}

// TestShardedTxn_InternalTxnEndpointMTLSAuth verifies that /v1/internal/txn/*
// enforces mTLS RoleNode authorization when client-cert auth is enabled.
func TestShardedTxn_InternalTxnEndpointMTLSAuth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir := t.TempDir()
	pki := newClusterTestPKI(t, "internal-txn-mtls-ca")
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
		t.Fatalf("NewNode mTLS: %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	// Wait for range 1 bootstrap & election.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st, err := n.Status(); err == nil && st.RangeCount == 1 && n.RangeManager().RangeLeaderID(1) == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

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

	reqBody := `{"shard_id":"range-1","key":"aGVsbG8="}`

	// RoleClient MUST be rejected with 403 Forbidden.
	clientHTTP := mkClient(tlsconfig.RoleClient, "client-1")
	resp, err := clientHTTP.Post(n.HTTPURL()+"/v1/internal/txn/read-key", "application/json", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("RoleClient POST /v1/internal/txn/read-key: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("RoleClient status=%d, want 403", resp.StatusCode)
	}

	// RoleNode MUST be authorized (200 OK).
	peerHTTP := mkClient(tlsconfig.RoleNode, "node-2")
	resp, err = peerHTTP.Post(n.HTTPURL()+"/v1/internal/txn/read-key", "application/json", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("RoleNode POST /v1/internal/txn/read-key: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("RoleNode status=%d body=%s, want 200", resp.StatusCode, string(body))
	}
	var out internalTxnReadKeyResp
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode internalTxnReadKeyResp: %v body=%s", err, string(body))
	}
	if out.Found || out.TxnErr != nil {
		t.Fatalf("expected absent key with nil txn_err, got %+v", out)
	}
}

// TestShardedTxn_3NodeReelectionWithoutWritesBumpsReadTSCacheFloor verifies
// that when leadership moves A -> B -> A while B serves linearizable reads
// without committing any Raft commands (leaving Watermark().Term unchanged and
// sending zero requests to A while follower), A detects the higher live Raft
// consensus term on re-election and raises its ReadTSCache low-water floor
// above B's read timestamp before serving writes.
func TestShardedTxn_3NodeReelectionWithoutWritesBumpsReadTSCacheFloor(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := startShardedTxnCluster(t, ctx)
	r1 := rangedir.RangeID(1)
	const shardID = "range-1"
	c.transferRangeLeader(r1, 1)

	nodeA := c.nodes[0]
	nodeB := c.nodes[1]
	hostA := nodeA.RangeManager().Host(r1)
	if hostA == nil {
		t.Fatalf("nodeA missing range 1 host")
	}

	// 1. Commit an initial write on leader A so A's ReadTSCache is primed at term1.
	key := []byte("ssi/reelect/key")
	initTS := nodeA.TxnCoordinator().Clock().Now()
	initRec := txn.TxnRecord{
		ID:        txn.TxnID{0x11, 0x22, 0x33, 0x44},
		AnchorKey: key,
		Isolation: txn.IsolationSerializable,
		ReadTS:    initTS,
		CommitTS:  initTS,
	}
	for attempt := 0; attempt < 8; attempt++ {
		recCopy := initRec
		_, err := nodeA.TxnCoordinator().RPC().CommitSingleRange(ctx, shardID, &recCopy, []txn.WriteIntent{{
			TxnID: initRec.ID, AnchorKey: key, Key: key, Value: []byte("v1"), Op: txn.IntentPut,
		}}, nil, nil)
		if err == nil {
			break
		}
		var bumpErr *txn.CommitTSBumpedError
		if errors.As(err, &bumpErr) {
			initRec.CommitTS = bumpErr.MinCommitTS
			continue
		}
		t.Fatalf("initial CommitSingleRange on A: %v", err)
	}

	wmBefore, err := hostA.Watermark()
	if err != nil {
		t.Fatalf("hostA.Watermark before failover: %v", err)
	}
	leadBefore, termBefore := nodeA.RangeManager().RangeLeaderAndTerm(r1)
	if leadBefore != 1 || termBefore == 0 {
		t.Fatalf("expected nodeA leader with non-zero term before failover, got lead=%d term=%d", leadBefore, termBefore)
	}
	lwBefore := nodeA.replicatedTxn.ReadTSCacheLowWater(shardID)
	if lwBefore.IsZero() {
		t.Fatalf("expected non-zero ReadTSCache low-water on A after initial write")
	}

	// 2. Move leadership A -> B. Serve a linearizable SSI read on B with ZERO
	//    writes committed while B leads, and send ZERO requests to A while
	//    follower.
	c.transferRangeLeader(r1, 2)
	var readTSB hlc.Timestamp
	var val []byte
	var found bool
	if err := nodeB.TxnCoordinator().RunInTxn(ctx, txn.IsolationSerializable, func(tctx context.Context, tx *txn.CoordinatorTx) error {
		var gerr error
		val, found, gerr = tx.Get(tctx, key)
		if gerr != nil {
			return gerr
		}
		readTSB = tx.ReadTS()
		return nil
	}); err != nil || !found || string(val) != "v1" {
		t.Fatalf("linearizable ReadKey on leader B = (%q, %v, %v), want (v1, true, nil)", val, found, err)
	}

	// 3. Move leadership B -> A with zero Raft commands committed in B's term.
	c.transferRangeLeader(r1, 1)

	wmAfter, err := hostA.Watermark()
	if err != nil {
		t.Fatalf("hostA.Watermark after re-election: %v", err)
	}
	if wmAfter.Term != wmBefore.Term {
		t.Fatalf("expected Watermark().Term unchanged when B committed 0 writes: before=%d after=%d", wmBefore.Term, wmAfter.Term)
	}
	leadAfter, termAfter := nodeA.RangeManager().RangeLeaderAndTerm(r1)
	if leadAfter != 1 || termAfter < termBefore+2 {
		t.Fatalf("expected live Raft term on A to advance by >=2 across A->B->A: lead=%d before=%d after=%d", leadAfter, termBefore, termAfter)
	}

	// 4. Propose a write on re-elected leader A with CommitTS == readTSB (an
	//    older txn attempting to write at/below B's acknowledged read). A MUST
	//    detect the live term increase, bump ReadTSCache low-water above readTSB,
	//    and reject/bump the stale CommitTS via CommitTSBumpedError.
	staleID := txn.TxnID{0x77, 0x88}
	staleRec := txn.TxnRecord{
		ID:            staleID,
		AnchorKey:     key,
		State:         txn.TxnStaging,
		Isolation:     txn.IsolationSerializable,
		Epoch:         1,
		ReadTS:        readTSB,
		CommitTS:      readTSB,
		LastHeartbeat: readTSB,
		Participants:  [][]byte{key},
	}
	_, stageErr := nodeA.TxnCoordinator().RPC().StageIntentBatch(ctx, shardID, &staleRec, []txn.WriteIntent{{
		TxnID: staleID, AnchorKey: key, Key: key, Value: []byte("stale-write"), Op: txn.IntentPut,
	}}, true)
	var bumpErr *txn.CommitTSBumpedError
	if !errors.As(stageErr, &bumpErr) {
		t.Fatalf("expected CommitTSBumpedError for write at B's readTS %s after A->B->A re-election, got %v", readTSB, stageErr)
	}
	if !readTSB.Less(bumpErr.MinCommitTS) {
		t.Fatalf("expected MinCommitTS > B's readTS (%s), got %s", readTSB, bumpErr.MinCommitTS)
	}
	lwAfter := nodeA.replicatedTxn.ReadTSCacheLowWater(shardID)
	if !readTSB.Less(lwAfter) || !lwBefore.Less(lwAfter) {
		t.Fatalf("expected ReadTSCache low-water on A raised above B's readTS (%s) and prior floor (%s), got %s", readTSB, lwBefore, lwAfter)
	}
}

// TestShardedTxn_3NodeRemotePaginatedScanRetryIdempotencyAndMergeReroute
// verifies three cluster-level distributed transaction edge cases:
//  1. Retrying CommitSingleRange over HTTP (both same-leader lost reply and
//     post-failover leader change) returns the exact original CommitTS without
//     triggering a 40001 write-write self-conflict.
//  2. Remote HTTP ScanSpan paginates transparently across multiple pages when
//     a range exceeds the per-RPC byte budget.
//  3. ResolveIntentBatch targeting a range ID retired/unmounted by a merge
//     immediately receives range_mismatch, refreshes RangeCache, and re-routes
//     to the surviving merged range.
func TestShardedTxn_3NodeRemotePaginatedScanRetryIdempotencyAndMergeReroute(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	c := startShardedTxnCluster(t, ctx)
	r1 := rangedir.RangeID(1)
	const shard1 = "range-1"
	c.transferRangeLeader(r1, 1)

	// 1. Remote CommitSingleRange from non-leader Node 2 -> replay same RPC
	//    (simulating lost HTTP reply) -> failover Range 1 to Node 3 -> replay
	//    again from Node 2. All 3 must return identical CommitTS with nil err.
	rpc2 := c.nodes[1].TxnCoordinator().RPC()
	idemKey := []byte("idem/counter")
	idemTxnID := txn.TxnID{0xFE, 0xED, 0x01}
	readTS := c.nodes[1].TxnCoordinator().Clock().Now()
	rec := txn.TxnRecord{
		ID:        idemTxnID,
		AnchorKey: idemKey,
		Isolation: txn.IsolationSerializable,
		ReadTS:    readTS,
		CommitTS:  readTS,
	}
	writes := []txn.WriteIntent{{TxnID: idemTxnID, AnchorKey: idemKey, Key: idemKey, Value: []byte("100"), Op: txn.IntentPut}}

	ts1, err := rpc2.CommitSingleRange(ctx, shard1, &rec, writes, nil, nil)
	if err != nil {
		t.Fatalf("first remote CommitSingleRange: %v", err)
	}
	ts2, err := rpc2.CommitSingleRange(ctx, shard1, &rec, writes, nil, nil)
	if err != nil || ts2 != ts1 {
		t.Fatalf("lost-reply retry CommitSingleRange = (%s, %v), want (%s, nil)", ts2, err, ts1)
	}
	c.transferRangeLeader(r1, 3)
	ts3, err := rpc2.CommitSingleRange(ctx, shard1, &rec, writes, nil, nil)
	if err != nil || ts3 != ts1 {
		t.Fatalf("post-failover retry CommitSingleRange = (%s, %v), want (%s, nil)", ts3, err, ts1)
	}

	// 2. Paginated remote HTTP ScanSpan from non-leader Node 2 -> leader Node 3.
	const numKeys = 14
	batchWrites := make([]txn.WriteIntent, 0, numKeys)
	seedID := txn.TxnID{0xFE, 0xED, 0x02}
	for i := 0; i < numKeys; i++ {
		k := []byte(fmt.Sprintf("pgscan/%02d", i))
		v := []byte(strings.Repeat(fmt.Sprintf("%02d", i), 40))
		batchWrites = append(batchWrites, txn.WriteIntent{TxnID: seedID, AnchorKey: []byte("pgscan/00"), Key: k, Value: v, Op: txn.IntentPut})
	}
	seedTS := c.nodes[1].TxnCoordinator().Clock().Now()
	commitTS, err := rpc2.CommitSingleRange(ctx, shard1, &txn.TxnRecord{
		ID: seedID, AnchorKey: []byte("pgscan/00"), Isolation: txn.IsolationSerializable, ReadTS: seedTS, CommitTS: seedTS,
	}, batchWrites, nil, nil)
	if err != nil {
		t.Fatalf("seed paginated scan keys: %v", err)
	}

	c.nodes[1].shardRPC.scanPageBytes.Store(400)
	defer c.nodes[1].shardRPC.scanPageBytes.Store(0)

	scanRec := &txn.TxnRecord{
		ID:            txn.TxnID{0xFE, 0xED, 0x03},
		Isolation:     txn.IsolationSerializable,
		ReadTS:        commitTS,
		LastHeartbeat: commitTS.AddWall(hlc.DefaultMaxOffset),
	}
	entries, err := rpc2.ScanSpan(ctx, shard1, scanRec, []byte("pgscan/"), []byte("pgscan0"))
	if err != nil {
		t.Fatalf("paginated remote ScanSpan: %v", err)
	}
	if len(entries) != numKeys {
		t.Fatalf("paginated remote ScanSpan returned %d entries, want %d", len(entries), numKeys)
	}
	for i := 0; i < numKeys; i++ {
		wantKey := fmt.Sprintf("pgscan/%02d", i)
		if string(entries[i].Key) != wantKey {
			t.Fatalf("entry[%d].Key = %q, want %q", i, string(entries[i].Key), wantKey)
		}
	}

	// 3. Split Range 1 -> Range 1 + Range 2, stage an intent on Range 2, merge
	//    Range 2 back into Range 1 (unmounting Range 2), then call
	//    ResolveIntentBatch targeting the obsolete Range 2 shard ID -> must
	//    immediately re-route to surviving Range 1 and commit the intent!
	splitRes := c.splitRange(1, "merge/m")
	c.waitRangeCount(2)
	r2 := splitRes.Right.RangeID
	c.transferRangeLeader(r2, 2)

	mergeKey := []byte("merge/z1")
	mergeTxnID := txn.TxnID{0xFE, 0xED, 0x04}
	mNow := c.nodes[1].TxnCoordinator().Clock().Now()
	stageRec := txn.TxnRecord{
		ID:            mergeTxnID,
		AnchorKey:     mergeKey,
		State:         txn.TxnStaging,
		Isolation:     txn.IsolationSerializable,
		Epoch:         1,
		ReadTS:        mNow,
		CommitTS:      mNow,
		LastHeartbeat: mNow,
		Participants:  [][]byte{mergeKey},
	}
	var stagedTS hlc.Timestamp
	for attempt := 0; attempt < 8; attempt++ {
		rc := stageRec
		ts, serr := rpc2.StageIntentBatch(ctx, r2.PartitionID(), &rc, []txn.WriteIntent{{
			TxnID: mergeTxnID, AnchorKey: mergeKey, Key: mergeKey, Value: []byte("merged-val"), Op: txn.IntentPut,
		}}, true)
		if serr == nil {
			stagedTS = ts
			break
		}
		var bumpErr *txn.CommitTSBumpedError
		if errors.As(serr, &bumpErr) {
			stageRec.CommitTS = bumpErr.MinCommitTS
			stageRec.Epoch++
			continue
		}
		t.Fatalf("StageIntentBatch on range %d before merge: %v", r2, serr)
	}

	// Merge Range 2 back into Range 1 via admin endpoint and wait until Range 2 is unmounted.
	mergeReq := fmt.Sprintf(`{"left_range_id":1,"right_range_id":%d}`, r2)
	var mergeOK bool
	for _, n := range c.nodes {
		resp, merr := http.Post(n.HTTPURL()+"/v1/ranges/merge", "application/json", strings.NewReader(mergeReq))
		if merr == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				mergeOK = true
				break
			}
			_ = body
		}
	}
	if !mergeOK {
		t.Fatalf("failed to merge range %d back into range 1", r2)
	}
	c.waitRangeCount(1)
	c.transferRangeLeader(r1, 1)

	// Call ResolveIntentBatch targeting the obsolete merged-away shard ID r2 from Node 2!
	resCtx, resCancel := context.WithTimeout(ctx, 10*time.Second)
	defer resCancel()
	if err := rpc2.ResolveIntentBatch(resCtx, r2.PartitionID(), mergeTxnID, txn.TxnCommitted, stagedTS, [][]byte{mergeKey}); err != nil {
		t.Fatalf("ResolveIntentBatch targeting obsolete merged range %s failed: %v", r2.PartitionID(), err)
	}

	// Verify the resolved intent is now readable on surviving Range 1!
	var gotVal []byte
	var gotOK bool
	if err := c.nodes[1].TxnCoordinator().RunInTxn(ctx, txn.IsolationSerializable, func(tctx context.Context, tx *txn.CoordinatorTx) error {
		var gerr error
		gotVal, gotOK, gerr = tx.Get(tctx, mergeKey)
		return gerr
	}); err != nil || !gotOK || string(gotVal) != "merged-val" {
		t.Fatalf("post-merge read of resolved key = (%q, %v, %v), want (merged-val, true, nil)", gotVal, gotOK, err)
	}
}

// TestShardedTxn_3NodeNativeWireUnifiedDirectAndTxnMVCC verifies across a real
// 3-node ModeSelfHosted -multi-range cluster with split ranges led by distinct
// nodes that direct nativewire writes/reads and transactional nativewire
// operations share ONE authoritative TxnCoordinator MVCC document store.
func TestShardedTxn_3NodeNativeWireUnifiedDirectAndTxnMVCC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := startShardedTxnCluster(t, ctx)

	// Split at "native/ledger/" so native/accounts/* lives on Range 1 (leader=node1)
	// and native/ledger/* lives on Range 2 (leader=node2).
	s1 := c.splitRange(1, "native/ledger/")
	c.waitRangeCount(2)
	c.transferRangeLeader(1, 1)
	c.transferRangeLeader(s1.Right.RangeID, 2)

	dialNW := func(idx int) *nativewire.Client {
		t.Helper()
		cli, err := nativewire.DialContext(ctx, "tcp", c.nodes[idx].NativeAddr())
		if err != nil {
			t.Fatalf("nativewire.DialContext node %d: %v", idx+1, err)
		}
		if err := cli.Hello(ctx); err != nil {
			_ = cli.Close()
			t.Fatalf("nativewire.Hello node %d: %v", idx+1, err)
		}
		t.Cleanup(func() { _ = cli.Close() })
		return cli
	}

	nw1 := dialNW(0)
	nw2 := dialNW(1)
	nw3 := dialNW(2)

	// 1. Direct InsertBatch on Node 1 -> transactional TxnGet on Node 2 sees it
	//    AND transactional duplicate TxnInsert on Node 3 fails with duplicate conflict!
	if _, err := nw1.InsertBatch(ctx, "accounts", collections.DocumentFormatJSON,
		[][]byte{[]byte("direct-1")},
		[][]byte{[]byte(`{"_id":"direct-1","bal":100}`)},
		nativewire.AckVisible,
	); err != nil {
		t.Fatalf("Node 1 direct InsertBatch: %v", err)
	}

	roTx, err := nw2.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("Node 2 BeginTxn RO: %v", err)
	}
	gotD1, okD1, err := nw2.TxnGet(ctx, roTx, "accounts", []byte("direct-1"))
	if err != nil || !okD1 || string(gotD1) != `{"_id":"direct-1","bal":100}` {
		t.Fatalf("Node 2 TxnGet(direct-1) = (%q, %v, %v)", gotD1, okD1, err)
	}
	if err := nw2.CommitTxn(ctx, roTx); err != nil {
		t.Fatalf("Node 2 CommitTxn RO: %v", err)
	}

	dupTx, err := nw3.BeginTxn(ctx, collections.TransactionOptions{})
	if err != nil {
		t.Fatalf("Node 3 BeginTxn dup: %v", err)
	}
	if err := nw3.TxnInsert(ctx, dupTx, "accounts", []byte("direct-1"), []byte(`{"_id":"direct-1","bal":999}`)); err != nil {
		_ = nw3.AbortTxn(ctx, dupTx)
	} else if err := nw3.CommitTxn(ctx, dupTx); err == nil {
		t.Fatalf("expected Node 3 transactional duplicate TxnInsert for direct-1 to fail")
	}

	// 2. Transactional cross-range TxnInsert on Node 2 -> direct GetMany & OpenScan on Node 3 see both docs!
	wTx, err := nw2.BeginTxn(ctx, collections.TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("Node 2 BeginTxn write: %v", err)
	}
	if err := nw2.TxnInsert(ctx, wTx, "accounts", []byte("txn-1"), []byte(`{"_id":"txn-1","bal":250}`)); err != nil {
		t.Fatalf("Node 2 TxnInsert accounts/txn-1: %v", err)
	}
	if err := nw2.TxnInsert(ctx, wTx, "ledger", []byte("led-1"), []byte(`{"_id":"led-1","delta":250}`)); err != nil {
		t.Fatalf("Node 2 TxnInsert ledger/led-1: %v", err)
	}
	if err := nw2.CommitTxn(ctx, wTx); err != nil {
		t.Fatalf("Node 2 CommitTxn write: %v", err)
	}

	docs, pres, err := nw3.GetMany(ctx, "accounts", [][]byte{[]byte("direct-1"), []byte("txn-1")})
	if err != nil || len(pres) != 2 || !pres[0] || !pres[1] {
		t.Fatalf("Node 3 direct GetMany(accounts): pres=%v err=%v", pres, err)
	}
	if string(docs[1]) != `{"_id":"txn-1","bal":250}` {
		t.Fatalf("Node 3 direct GetMany txn-1 = %q", docs[1])
	}
	scanRes, err := nw3.OpenScan(ctx, "ledger", nativewire.CursorLimits{MaxItems: 10})
	if err != nil || len(scanRes.Docs) != 1 || string(scanRes.IDs[0]) != "led-1" {
		t.Fatalf("Node 3 direct OpenScan(ledger): ids=%q docs=%q err=%v", scanRes.IDs, scanRes.Docs, err)
	}

	// 3. Direct ReplaceBatch & DeleteBatch on Node 3 after transactional write,
	//    and transactional TxnPut & TxnDelete on Node 1 after direct write!
	if m, mod, err := nw3.ReplaceBatch(ctx, "accounts", collections.DocumentFormatJSON,
		[][]byte{[]byte("txn-1")}, [][]byte{[]byte(`{"_id":"txn-1","bal":275}`)}, nativewire.AckVisible,
	); err != nil || m != 1 || mod != 1 {
		t.Fatalf("Node 3 direct ReplaceBatch(txn-1) = (%d,%d,%v)", m, mod, err)
	}
	if del, err := nw3.DeleteBatch(ctx, "ledger", [][]byte{[]byte("led-1")}, nativewire.AckVisible); err != nil || del != 1 {
		t.Fatalf("Node 3 direct DeleteBatch(led-1) = (%d,%v)", del, err)
	}

	txUpd, err := nw1.BeginTxn(ctx, collections.TransactionOptions{})
	if err != nil {
		t.Fatalf("Node 1 BeginTxn upd: %v", err)
	}
	gotT1, okT1, err := nw1.TxnGet(ctx, txUpd, "accounts", []byte("txn-1"))
	if err != nil || !okT1 || string(gotT1) != `{"_id":"txn-1","bal":275}` {
		t.Fatalf("Node 1 TxnGet(txn-1) after direct ReplaceBatch = (%q,%v,%v)", gotT1, okT1, err)
	}
	if _, err := nw1.TxnDelete(ctx, txUpd, "accounts", []byte("direct-1")); err != nil {
		t.Fatalf("Node 1 TxnDelete(direct-1): %v", err)
	}
	if err := nw1.CommitTxn(ctx, txUpd); err != nil {
		t.Fatalf("Node 1 CommitTxn upd: %v", err)
	}

	finalDocs, finalPres, err := nw2.GetMany(ctx, "accounts", [][]byte{[]byte("direct-1"), []byte("txn-1")})
	if err != nil || finalPres[0] || !finalPres[1] || string(finalDocs[1]) != `{"_id":"txn-1","bal":275}` {
		t.Fatalf("Node 2 final direct GetMany = docs=%q pres=%v err=%v", finalDocs, finalPres, err)
	}
}

// Keep errors import used if needed across build tags.
var _ = errors.Is
