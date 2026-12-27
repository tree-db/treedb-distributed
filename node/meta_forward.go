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
	"strings"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
)

type metaStateResponse struct {
	State *controlplane.ClusterState `json:"state"`
	Token string                     `json:"token"`
}

type metaCASRequest struct {
	ExpectedToken string                     `json:"expected_token"`
	State         *controlplane.ClusterState `json:"state"`
}

type metaCASResponse struct {
	NewToken string `json:"new_token"`
}

// leaderForwardingMetaStore wraps a multi-range Node's embedded MetaRaftStore
// so controlplane.MetadataStore consumers (including SQL placement & conflict
// policy DDL over pgwire) transparently forward CompareAndSwap to the current
// embedded MetaRaft leader when invoked on a follower node.
type leaderForwardingMetaStore struct {
	n *Node
}

var _ controlplane.MetadataStore = (*leaderForwardingMetaStore)(nil)

func newLeaderForwardingMetaStore(n *Node) controlplane.MetadataStore {
	return &leaderForwardingMetaStore{n: n}
}

func (s *leaderForwardingMetaStore) Load(ctx context.Context) (*controlplane.ClusterState, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if s == nil || s.n == nil || s.n.metaStore == nil {
		return nil, "", controlplane.ErrNotFound
	}
	if !s.n.metaStore.IsLeader() {
		_, leaderURL := s.n.metaLeaderInfo()
		selfURL := strings.TrimRight(strings.TrimSpace(s.n.AdvertiseHTTPURL()), "/")
		if leaderURL != "" && leaderURL != selfURL {
			if req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, leaderURL+"/v1/meta/state", nil); rerr == nil {
				req.Header.Set("Accept", "application/json")
				req.Header.Set(headerRangeAdminHop, "1")
				if resp, derr := s.n.forwardClient.Do(req); derr == nil {
					limit := s.n.maxForwardRespBytes
					if limit <= 0 {
						limit = maxForwardResponseBytes
					}
					raw, readErr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
					_ = resp.Body.Close()
					if readErr == nil && int64(len(raw)) <= limit {
						if resp.StatusCode == http.StatusNotFound {
							return nil, "", controlplane.ErrNotFound
						}
						if resp.StatusCode == http.StatusOK {
							var out metaStateResponse
							if uerr := json.Unmarshal(raw, &out); uerr == nil && out.State != nil {
								return out.State, out.Token, nil
							}
						}
					}
				}
			}
		}
	}
	return s.n.metaStore.Load(ctx)
}

func (s *leaderForwardingMetaStore) CompareAndSwap(ctx context.Context, expectedToken string, next *controlplane.ClusterState) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s == nil || s.n == nil || s.n.metaStore == nil {
		return "", controlplane.ErrNotLeader
	}
	if next == nil {
		return "", fmt.Errorf("%w: next cluster state is nil", controlplane.ErrInvalidArgument)
	}

	selfURL := strings.TrimRight(strings.TrimSpace(s.n.AdvertiseHTTPURL()), "/")
	body, err := json.Marshal(metaCASRequest{
		ExpectedToken: expectedToken,
		State:         next,
	})
	if err != nil {
		return "", err
	}

	limit := s.n.maxForwardRespBytes
	if limit <= 0 {
		limit = maxForwardResponseBytes
	}

	var lastErr error = controlplane.ErrNotLeader
	for attempt := 0; attempt < 8; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if s.n.metaStore.IsLeader() {
			tok, cerr := s.n.metaStore.CompareAndSwap(ctx, expectedToken, next)
			if cerr == nil || !errors.Is(cerr, controlplane.ErrNotLeader) {
				return tok, cerr
			}
			lastErr = cerr
		} else {
			_, leaderURL := s.n.metaLeaderInfo()
			if leaderURL != "" && leaderURL != selfURL {
				req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, leaderURL+"/v1/meta/cas", bytes.NewReader(body))
				if rerr != nil {
					return "", rerr
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Accept", "application/json")
				req.Header.Set(headerRangeAdminHop, "1")

				resp, derr := s.n.forwardClient.Do(req)
				if derr != nil {
					// Only retry if the error is known to have occurred before
					// sending the request (TCP dial failure); otherwise the CAS
					// commit outcome is indeterminate and retrying could replay
					// or mask a committed mutation.
					var opErr *net.OpError
					if errors.As(derr, &opErr) && opErr.Op == "dial" {
						lastErr = derr
					} else {
						return "", fmt.Errorf("node: forwarded meta CAS outcome indeterminate: %w", derr)
					}
				} else {
					raw, readErr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
					_ = resp.Body.Close()
					if readErr != nil {
						return "", fmt.Errorf("node: forwarded meta CAS response read failed (outcome indeterminate): %w", readErr)
					} else if int64(len(raw)) > limit {
						return "", errors.New("node: forwarded meta CAS response too large")
					} else if resp.StatusCode == http.StatusOK {
						var out metaCASResponse
						if uerr := json.Unmarshal(raw, &out); uerr != nil {
							return "", uerr
						}
						return out.NewToken, nil
					} else {
						var apiErr apiErrorResponse
						_ = json.Unmarshal(raw, &apiErr)
						msg := strings.TrimSpace(apiErr.Error)
						if msg == "" {
							msg = strings.TrimSpace(string(raw))
						}
						switch resp.StatusCode {
						case http.StatusConflict:
							if apiErr.Code == errCodeConflict {
								return "", fmt.Errorf("%w: %s", controlplane.ErrConflict, msg)
							}
							if apiErr.Code == errCodeNotLeader {
								lastErr = fmt.Errorf("%w: %s", controlplane.ErrNotLeader, msg)
							} else {
								return "", fmt.Errorf("%w: %s", controlplane.ErrConflict, msg)
							}
						case http.StatusBadRequest:
							return "", fmt.Errorf("%w: %s", controlplane.ErrInvalidArgument, msg)
						case http.StatusServiceUnavailable:
							lastErr = fmt.Errorf("%w: %s", controlplane.ErrNotLeader, msg)
						default:
							return "", fmt.Errorf("node: forward meta CAS to %s failed (HTTP %d): %s", leaderURL, resp.StatusCode, msg)
						}
					}
				}
			}
		}

		backoff := 25 * time.Millisecond * time.Duration(attempt+1)
		if backoff > 200*time.Millisecond {
			backoff = 200 * time.Millisecond
		}
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return "", ctx.Err()
		case <-t.C:
		}
	}
	return "", lastErr
}

func (n *Node) handleV1MetaState(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.MultiRange || n.metaStore == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeNotImplemented, "multi-range mode (-multi-range) is not enabled on this node")
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	st, tok, err := n.metaStore.Load(r.Context())
	if errors.Is(err, controlplane.ErrNotFound) {
		if !n.metaStore.IsLeader() && r.Header.Get(headerRangeAdminHop) == "" {
			_, leaderURL := n.metaLeaderInfo()
			selfURL := strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")
			if leaderURL != "" && leaderURL != selfURL {
				n.forwardRangeAdminHTTP(w, r, leaderURL, nil)
				return
			}
		}
		writeAPIError(w, http.StatusNotFound, errCodeNotFound, err.Error())
		return
	}
	if err != nil {
		n.writeRangeAdminError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, metaStateResponse{
		State: st,
		Token: tok,
	})
}

func (n *Node) handleV1MetaCAS(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.MultiRange || n.metaStore == nil {
		writeAPIError(w, http.StatusNotImplemented, errCodeNotImplemented, "multi-range mode (-multi-range) is not enabled on this node")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	limit := n.maxForwardRespBytes
	if limit <= 0 {
		limit = maxForwardResponseBytes
	}
	rawBody, err := n.readRawAdminBody(w, r, limit)
	if err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	var req metaCASRequest
	if err := decodeSingleJSON(rawBody, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if req.State == nil {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "state is required")
		return
	}
	if n.writeNotMetaLeaderOrForward(w, r, rawBody) {
		return
	}
	newTok, err := n.metaStore.CompareAndSwap(r.Context(), req.ExpectedToken, req.State)
	if err != nil {
		n.writeRangeAdminError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, metaCASResponse{NewToken: newTok})
}
