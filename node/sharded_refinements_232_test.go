package node

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
)

func TestMultiRange_RangeScopedSessionTokensAcrossSplit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	c := startShardedTxnCluster(t, ctx)
	leader := c.nodes[0]

	putKV := func(k, v string) (rangeID, epoch, index string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, leader.HTTPURL()+"/kv/"+k, strings.NewReader(v))
		if err != nil {
			t.Fatalf("build PUT %s: %v", k, err)
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			t.Fatalf("PUT %s: %v", k, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT %s status=%d body=%s", k, resp.StatusCode, string(body))
		}
		return resp.Header.Get("X-TreeDB-Range-ID"), resp.Header.Get("X-TreeDB-Epoch"), resp.Header.Get("X-TreeDB-Index")
	}

	rID1, ep1, idx1 := putKV("a1", "va1")
	rIDP, epP, idxP := putKV("p1", "vp1")
	rIDZ, epZ, idxZ := putKV("z1", "vz1")
	if rID1 != "1" || rIDP != "1" || rIDZ != "1" || epP == "" || idxP == "" || epZ == "" || idxZ == "" || ep1 == "" || idx1 == "" {
		t.Fatalf("unexpected pre-split headers: a1=(%s,%s,%s) p1=(%s,%s,%s) z1=(%s,%s,%s)", rID1, ep1, idx1, rIDP, epP, idxP, rIDZ, epZ, idxZ)
	}

	// Split range 1 at "kv/m" so "z1" moves to range 2 (split child with WAL index 0).
	c.splitRange(1, "kv/m")
	c.waitRangeCount(2)
	c.waitRangeLeader(1)
	c.waitRangeLeader(2)

	// 1. Pre-split session token (range_id=1, epZ, idxZ) is <= parent cut:
	// verified split lineage must satisfy immediately on range 2 without waiting
	// on range 2's unrelated WAL index!
	getSession := func(url string, hdrs map[string]string) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("build GET: %v", err)
		}
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", url, err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, b
	}

	resp, body := getSession(
		fmt.Sprintf("%s/kv/z1?consistency=session&range_id=1&min_epoch=%s&min_index=%s", leader.HTTPURL(), epZ, idxZ),
		nil,
	)
	if resp.StatusCode != http.StatusOK || string(body) != "vz1" {
		t.Fatalf("lineage-verified session read status=%d body=%q, want 200 \"vz1\"", resp.StatusCode, string(body))
	}
	if gotRID := resp.Header.Get("X-TreeDB-Range-ID"); gotRID != "2" {
		t.Fatalf("post-split X-TreeDB-Range-ID = %q, want \"2\"", gotRID)
	}

	// Also verify header-based range-scoped session token works identically.
	resp, body = getSession(
		fmt.Sprintf("%s/kv/z1?consistency=session", leader.HTTPURL()),
		map[string]string{
			"X-TreeDB-Range-ID": "1",
			"X-TreeDB-Epoch":    epZ,
			"X-TreeDB-Index":    idxZ,
		},
	)
	if resp.StatusCode != http.StatusOK || string(body) != "vz1" {
		t.Fatalf("header-based lineage session read status=%d body=%q, want 200 \"vz1\"", resp.StatusCode, string(body))
	}

	// 2. Stale/ahead-of-cut session token from range 1 (min_index=999999 > parent cut)
	// MUST return 409 Conflict with code="stale_session_token" rather than blocking!
	resp, body = getSession(
		fmt.Sprintf("%s/kv/z1?consistency=session&range_id=1&min_epoch=%s&min_index=999999", leader.HTTPURL(), epZ),
		nil,
	)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("stale-ahead token status=%d body=%s, want 409", resp.StatusCode, string(body))
	}
	var apiErr apiErrorResponse
	if err := json.Unmarshal(body, &apiErr); err != nil || apiErr.Code != errCodeStaleSessionToken {
		t.Fatalf("stale-ahead token error=%q, want code %q", string(body), errCodeStaleSessionToken)
	}

	// 3. Unrelated range_id=999 MUST return 409 stale_session_token.
	resp, body = getSession(
		fmt.Sprintf("%s/kv/z1?consistency=session&range_id=999&min_epoch=1&min_index=1", leader.HTTPURL()),
		nil,
	)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("unrelated range token status=%d body=%s, want 409", resp.StatusCode, string(body))
	}
	apiErr = apiErrorResponse{}
	if err := json.Unmarshal(body, &apiErr); err != nil || apiErr.Code != errCodeStaleSessionToken {
		t.Fatalf("unrelated range token error=%q, want code %q", string(body), errCodeStaleSessionToken)
	}

	// 4. Backward compatibility: omitting range_id still works normally.
	resp, body = getSession(
		fmt.Sprintf("%s/kv/z1?consistency=session&min_epoch=0&min_index=0", leader.HTTPURL()),
		nil,
	)
	if resp.StatusCode != http.StatusOK || string(body) != "vz1" {
		t.Fatalf("backward-compat unscoped session read status=%d body=%q, want 200 \"vz1\"", resp.StatusCode, string(body))
	}

	// 5. Multi-hop split ancestry preservation: split range 2 at "kv/t" into
	// range 2 ["kv/m", "kv/t") and range 3 ["kv/t", ""). Pre-first-split tokens
	// from range 1 must STILL verify on BOTH range 2 ("p1") AND range 3 ("z1"),
	// while ahead-of-cut range-1 tokens must still return 409 stale_session_token!
	c.splitRange(2, "kv/t")
	c.waitRangeCount(3)
	c.waitRangeLeader(2)
	c.waitRangeLeader(3)

	resp, body = getSession(
		fmt.Sprintf("%s/kv/p1?consistency=session&range_id=1&min_epoch=%s&min_index=%s", leader.HTTPURL(), epP, idxP),
		nil,
	)
	if resp.StatusCode != http.StatusOK || string(body) != "vp1" || resp.Header.Get("X-TreeDB-Range-ID") != "2" {
		t.Fatalf("post-second-split range-2 lineage read status=%d body=%q rid=%q, want 200 \"vp1\" rid=2",
			resp.StatusCode, string(body), resp.Header.Get("X-TreeDB-Range-ID"))
	}

	resp, body = getSession(
		fmt.Sprintf("%s/kv/z1?consistency=session&range_id=1&min_epoch=%s&min_index=%s", leader.HTTPURL(), epZ, idxZ),
		nil,
	)
	if resp.StatusCode != http.StatusOK || string(body) != "vz1" || resp.Header.Get("X-TreeDB-Range-ID") != "3" {
		t.Fatalf("post-second-split range-3 multi-hop lineage read status=%d body=%q rid=%q, want 200 \"vz1\" rid=3",
			resp.StatusCode, string(body), resp.Header.Get("X-TreeDB-Range-ID"))
	}

	resp, body = getSession(
		fmt.Sprintf("%s/kv/z1?consistency=session&range_id=1&min_epoch=%s&min_index=999999", leader.HTTPURL(), epZ),
		nil,
	)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("post-second-split stale-ahead range-1 token on range 3 status=%d body=%s, want 409", resp.StatusCode, string(body))
	}
	apiErr = apiErrorResponse{}
	if err := json.Unmarshal(body, &apiErr); err != nil || apiErr.Code != errCodeStaleSessionToken {
		t.Fatalf("post-second-split stale-ahead error=%q, want code %q", string(body), errCodeStaleSessionToken)
	}

	// 6. Preserve split ancestry across subsequent merge: merge range 2 and
	// range 3 back into surviving range 2 ["kv/m", ""). The pre-first-split
	// range 1 session token must STILL satisfy on surviving range 2!
	mergeResp, err := c.httpClient.Post(leader.HTTPURL()+"/v1/ranges/merge", "application/json", strings.NewReader(`{"left_range_id":2,"right_range_id":3}`))
	if err != nil {
		t.Fatalf("POST /v1/ranges/merge(2,3): %v", err)
	}
	mergeBody, _ := io.ReadAll(mergeResp.Body)
	_ = mergeResp.Body.Close()
	if mergeResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/ranges/merge(2,3) status=%d body=%s", mergeResp.StatusCode, string(mergeBody))
	}
	c.waitRangeCount(2)
	c.waitRangeLeader(2)

	resp, body = getSession(
		fmt.Sprintf("%s/kv/z1?consistency=session&range_id=1&min_epoch=%s&min_index=%s", leader.HTTPURL(), epZ, idxZ),
		nil,
	)
	if resp.StatusCode != http.StatusOK || string(body) != "vz1" || resp.Header.Get("X-TreeDB-Range-ID") != "2" {
		t.Fatalf("post-merge range-2 lineage read status=%d body=%q rid=%q, want 200 \"vz1\" rid=2",
			resp.StatusCode, string(body), resp.Header.Get("X-TreeDB-Range-ID"))
	}
	resp, body = getSession(
		fmt.Sprintf("%s/kv/z1?consistency=session&range_id=1&min_epoch=%s&min_index=999999", leader.HTTPURL(), epZ),
		nil,
	)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("post-merge stale-ahead range-1 token status=%d body=%s, want 409", resp.StatusCode, string(body))
	}

	// 7. Sequential merges into range 1: split range 2 -> (2, 4), write on
	// range 2 to get a range-2 token, merge 2 -> 1, then merge 4 -> 1 (which
	// overwrites range 1's LastMerge). The earlier range-2 session token MUST
	// still validate via retired range-2's preserved FrozenForMerge watermark!
	c.splitRange(2, "kv/t")
	c.waitRangeCount(3)
	c.waitRangeLeader(2)
	c.waitRangeLeader(4)

	rID2, ep2, idx2 := putKV("p2", "vp2")
	if rID2 != "2" || ep2 == "" || idx2 == "" {
		t.Fatalf("unexpected range-2 PUT headers: (%s,%s,%s)", rID2, ep2, idx2)
	}

	doMerge := func(leftID, rightID uint64) {
		t.Helper()
		mr, merr := c.httpClient.Post(
			leader.HTTPURL()+"/v1/ranges/merge",
			"application/json",
			strings.NewReader(fmt.Sprintf(`{"left_range_id":%d,"right_range_id":%d}`, leftID, rightID)),
		)
		if merr != nil {
			t.Fatalf("POST /v1/ranges/merge(%d,%d): %v", leftID, rightID, merr)
		}
		mb, _ := io.ReadAll(mr.Body)
		_ = mr.Body.Close()
		if mr.StatusCode != http.StatusOK {
			t.Fatalf("POST /v1/ranges/merge(%d,%d) status=%d body=%s", leftID, rightID, mr.StatusCode, string(mb))
		}
	}

	doMerge(1, 2)
	c.waitRangeCount(2)
	c.waitRangeLeader(1)

	// While range 4 ["kv/t", "") is still active and its intermediate split
	// parent (range 2) has been retired via merge into range 1, traversing
	// range 4 -> retired range 2 -> range 1 must STILL validate the original
	// pre-first-split range-1 session token!
	resp, body = getSession(
		fmt.Sprintf("%s/kv/z1?consistency=session&range_id=1&min_epoch=%s&min_index=%s", leader.HTTPURL(), epZ, idxZ),
		nil,
	)
	if resp.StatusCode != http.StatusOK || string(body) != "vz1" || resp.Header.Get("X-TreeDB-Range-ID") != "4" {
		t.Fatalf("post-parent-retire range-4 multi-hop lineage read status=%d body=%q rid=%q, want 200 \"vz1\" rid=4",
			resp.StatusCode, string(body), resp.Header.Get("X-TreeDB-Range-ID"))
	}

	doMerge(1, 4)
	c.waitRangeCount(1)
	c.waitRangeLeader(1)

	resp, body = getSession(
		fmt.Sprintf("%s/kv/p2?consistency=session&range_id=2&min_epoch=%s&min_index=%s", leader.HTTPURL(), ep2, idx2),
		nil,
	)
	if resp.StatusCode != http.StatusOK || string(body) != "vp2" || resp.Header.Get("X-TreeDB-Range-ID") != "1" {
		t.Fatalf("post-multi-merge earlier range-2 token status=%d body=%q rid=%q, want 200 \"vp2\" rid=1",
			resp.StatusCode, string(body), resp.Header.Get("X-TreeDB-Range-ID"))
	}
	resp, body = getSession(
		fmt.Sprintf("%s/kv/p2?consistency=session&range_id=2&min_epoch=%s&min_index=999999", leader.HTTPURL(), ep2),
		nil,
	)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("post-multi-merge stale-ahead range-2 token status=%d body=%s, want 409", resp.StatusCode, string(body))
	}

	// 8. Chained merge lineage (range 6 -> range 5 -> range 1): split 1 -> (1, 5),
	// split 5 -> (5, 6), write on range 6, merge 6 -> 5, then merge 5 -> 1.
	// The pre-merge range-6 token MUST still validate on surviving range 1 via
	// chained MergedInto hops (range 6 -> range 5 -> range 1)!
	c.splitRange(1, "kv/m")
	c.waitRangeCount(2)
	c.waitRangeLeader(5)
	c.splitRange(5, "kv/t")
	c.waitRangeCount(3)
	c.waitRangeLeader(6)

	rID6, ep6, idx6 := putKV("z6", "vz6")
	if rID6 != "6" || ep6 == "" || idx6 == "" {
		t.Fatalf("unexpected range-6 PUT headers: (%s,%s,%s)", rID6, ep6, idx6)
	}
	doMerge(5, 6)
	c.waitRangeCount(2)
	c.waitRangeLeader(5)
	doMerge(1, 5)
	c.waitRangeCount(1)
	c.waitRangeLeader(1)

	resp, body = getSession(
		fmt.Sprintf("%s/kv/z6?consistency=session&range_id=6&min_epoch=%s&min_index=%s", leader.HTTPURL(), ep6, idx6),
		nil,
	)
	if resp.StatusCode != http.StatusOK || string(body) != "vz6" || resp.Header.Get("X-TreeDB-Range-ID") != "1" {
		t.Fatalf("chained-merge range-6 token status=%d body=%q rid=%q, want 200 \"vz6\" rid=1",
			resp.StatusCode, string(body), resp.Header.Get("X-TreeDB-Range-ID"))
	}
	resp, body = getSession(
		fmt.Sprintf("%s/kv/z6?consistency=session&range_id=6&min_epoch=%s&min_index=999999", leader.HTTPURL(), ep6),
		nil,
	)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("chained-merge stale-ahead range-6 token status=%d body=%s, want 409", resp.StatusCode, string(body))
	}

	// 9. Mixed merge + split lineage (range 6 -> merged into 5 -> merged into 1
	// -> now split 1 into (1, 7) at "kv/m"): pre-merge range-6 token MUST still
	// validate on newly split range 7 via self-contained InheritedCuts!
	c.splitRange(1, "kv/m")
	c.waitRangeCount(2)
	c.waitRangeLeader(7)

	resp, body = getSession(
		fmt.Sprintf("%s/kv/z6?consistency=session&range_id=6&min_epoch=%s&min_index=%s", leader.HTTPURL(), ep6, idx6),
		nil,
	)
	if resp.StatusCode != http.StatusOK || string(body) != "vz6" || resp.Header.Get("X-TreeDB-Range-ID") != "7" {
		t.Fatalf("mixed-merge-then-split range-6 token on range-7 status=%d body=%q rid=%q, want 200 \"vz6\" rid=7",
			resp.StatusCode, string(body), resp.Header.Get("X-TreeDB-Range-ID"))
	}
	resp, body = getSession(
		fmt.Sprintf("%s/kv/z6?consistency=session&range_id=6&min_epoch=%s&min_index=999999", leader.HTTPURL(), ep6),
		nil,
	)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("mixed-merge-then-split stale-ahead range-6 token status=%d body=%s, want 409", resp.StatusCode, string(body))
	}
}

func TestMultiRange_PlacementDDLForwardedFromMetaFollowerPGWire(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	c := startShardedTxnCluster(t, ctx)

	// Find a MetaRaftStore FOLLOWER node (strictly NOT the MetaRaft leader!).
	var (
		metaLeader   *Node
		metaFollower *Node
	)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		metaLeader = nil
		metaFollower = nil
		for _, n := range c.nodes {
			if n.MetaRaftStore().IsLeader() {
				metaLeader = n
			} else {
				metaFollower = n
			}
		}
		if metaLeader != nil && metaFollower != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if metaLeader == nil || metaFollower == nil {
		t.Fatalf("expected both MetaRaft leader and follower in 3-node cluster")
	}

	// Seed regions in _meta so MULTI REGION / SURVIVE REGION FAILURE validates cleanly.
	st, tok, err := metaLeader.MetaRaftStore().Load(ctx)
	if err != nil {
		t.Fatalf("Load meta: %v", err)
	}
	for i, reg := range []string{"us-east", "us-west", "eu-central"} {
		nid := fmt.Sprintf("node-%d", i+1)
		loc := controlplane.Locality{{Key: "region", Value: reg}}
		if st.Nodes[nid] == nil {
			st.Nodes[nid] = &controlplane.NodeInfo{
				NodeID:   nid,
				Role:     controlplane.NodeRoleCombined,
				Health:   controlplane.NodeHealthy,
				Locality: loc,
			}
		} else {
			st.Nodes[nid].Role = controlplane.NodeRoleCombined
			st.Nodes[nid].Health = controlplane.NodeHealthy
			st.Nodes[nid].Locality = loc
		}
	}
	if _, err := metaLeader.MetaRaftStore().CompareAndSwap(ctx, tok, st); err != nil {
		t.Fatalf("seed multi-region nodes in _meta: %v", err)
	}

	// Connect to the MetaRaft FOLLOWER's pgwire port and execute placement DDL!
	pg := dialNodePGTest(t, metaFollower.PGAddr())
	defer func() { _ = pg.Close() }()

	if res := pg.SimpleQuery("ALTER TABLE orders SET LOCALITY REGIONAL IN us-east"); res.err != nil {
		t.Fatalf("follower pgwire ALTER TABLE SET LOCALITY failed: %v", res.err)
	}
	if res := pg.SimpleQuery("ALTER DATABASE app SURVIVE REGION FAILURE"); res.err != nil {
		t.Fatalf("follower pgwire ALTER DATABASE SURVIVE failed: %v", res.err)
	}

	// Verify both placement policies are durably persisted on the MetaRaft leader!
	polOrders, err := gateway.GetPlacementPolicy(ctx, metaLeader.MetaRaftStore(), "orders")
	if err != nil {
		t.Fatalf("GetPlacementPolicy(orders): %v", err)
	}
	if polOrders.Mode != controlplane.PlacementModeRegional || polOrders.PrimaryRegion != "us-east" {
		t.Fatalf("orders policy = %+v, want REGIONAL IN us-east", polOrders)
	}

	polApp, err := gateway.GetPlacementPolicy(ctx, metaLeader.MetaRaftStore(), "db:app")
	if err != nil {
		t.Fatalf("GetPlacementPolicy(db:app): %v", err)
	}
	if polApp.Mode != controlplane.PlacementModeMultiRegion || polApp.SurvivalGoal != controlplane.SurvivalGoalRegion {
		t.Fatalf("db:app policy = %+v, want MULTI_REGION / SURVIVE REGION", polApp)
	}
}
