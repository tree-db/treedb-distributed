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
