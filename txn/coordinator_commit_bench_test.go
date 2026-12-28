package txn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"

	"github.com/tree-db/treedb-distributed/hlc"
)

type w8CoordCommitStageCall struct {
	shardID     string
	stageAnchor bool
	recPtr      *TxnRecord
	rec         TxnRecord
	intents     []WriteIntent
}

type w8CoordCommitRPC struct {
	routeKeyFn func(key []byte) (string, error)
	stageFn    func(ctx context.Context, shardID string, txn *TxnRecord, intents []WriteIntent, stageAnchor bool) (hlc.Timestamp, error)
	probeFn    func(ctx context.Context, shardID string, txnID TxnID, key []byte, commitTS hlc.Timestamp) (ProbeIntentStatus, error)
	finalizeFn func(ctx context.Context, shardID string, anchorKey []byte, txnID TxnID, state TxnState, commitTS hlc.Timestamp, expectedEpoch uint32) (TxnRecord, error)
	resolveFn  func(ctx context.Context, shardID string, txnID TxnID, state TxnState, commitTS hlc.Timestamp, keys [][]byte) error

	recordCalls bool
	mu          sync.Mutex
	stageCalls  []w8CoordCommitStageCall
	probeCalls  atomic.Int64
	finalCalls  atomic.Int64
	abortCalls  atomic.Int64
}

func (r *w8CoordCommitRPC) RouteKey(key []byte) (string, error) {
	if r.routeKeyFn != nil {
		return r.routeKeyFn(key)
	}
	return "s0", nil
}

func (r *w8CoordCommitRPC) RouteSpan(start, end []byte) ([]ShardRoute, error) {
	return []ShardRoute{{ShardID: "s0", Start: start, End: end}}, nil
}

func (r *w8CoordCommitRPC) ReadKey(context.Context, string, *TxnRecord, []byte) ([]byte, bool, hlc.Timestamp, error) {
	return nil, false, hlc.Timestamp{}, nil
}

func (r *w8CoordCommitRPC) ScanSpan(context.Context, string, *TxnRecord, []byte, []byte) ([]KVEntry, error) {
	return nil, nil
}

func (r *w8CoordCommitRPC) RefreshReadSpans(context.Context, string, TxnID, hlc.Timestamp, hlc.Timestamp, [][]byte, []KeySpan) error {
	return nil
}

func (r *w8CoordCommitRPC) StageIntentBatch(ctx context.Context, shardID string, txn *TxnRecord, intents []WriteIntent, stageAnchor bool) (hlc.Timestamp, error) {
	if r.recordCalls {
		intentsCopy := make([]WriteIntent, len(intents))
		for i, in := range intents {
			intentsCopy[i] = in.Clone()
		}
		r.mu.Lock()
		r.stageCalls = append(r.stageCalls, w8CoordCommitStageCall{
			shardID:     shardID,
			stageAnchor: stageAnchor,
			recPtr:      txn,
			rec:         txn.Clone(),
			intents:     intentsCopy,
		})
		r.mu.Unlock()
	}
	if r.stageFn != nil {
		return r.stageFn(ctx, shardID, txn, intents, stageAnchor)
	}
	return txn.CommitTS, nil
}

func (r *w8CoordCommitRPC) CommitSingleRange(_ context.Context, _ string, txn *TxnRecord, _ []WriteIntent, _ [][]byte, _ []KeySpan) (hlc.Timestamp, error) {
	return txn.CommitTS, nil
}

func (r *w8CoordCommitRPC) ResolveIntentBatch(ctx context.Context, shardID string, txnID TxnID, state TxnState, commitTS hlc.Timestamp, keys [][]byte) error {
	if state == TxnAborted {
		r.abortCalls.Add(1)
	}
	if r.resolveFn != nil {
		return r.resolveFn(ctx, shardID, txnID, state, commitTS, keys)
	}
	return nil
}

func (r *w8CoordCommitRPC) ProbeOrPreventIntent(ctx context.Context, shardID string, txnID TxnID, key []byte, commitTS hlc.Timestamp) (ProbeIntentStatus, error) {
	r.probeCalls.Add(1)
	if r.probeFn != nil {
		return r.probeFn(ctx, shardID, txnID, key, commitTS)
	}
	return ProbeIntentPrevented, nil
}

func (r *w8CoordCommitRPC) FinalizeStagingRecord(ctx context.Context, shardID string, anchorKey []byte, txnID TxnID, state TxnState, commitTS hlc.Timestamp, expectedEpoch uint32) (TxnRecord, error) {
	r.finalCalls.Add(1)
	if r.finalizeFn != nil {
		return r.finalizeFn(ctx, shardID, anchorKey, txnID, state, commitTS, expectedEpoch)
	}
	return TxnRecord{
		ID:        txnID,
		AnchorKey: anchorKey,
		State:     state,
		CommitTS:  commitTS,
		Epoch:     expectedEpoch,
	}, nil
}

func (r *w8CoordCommitRPC) PushTxnRecord(context.Context, string, *TxnRecord, []byte, TxnID, hlc.Timestamp, time.Duration) (TxnRecord, error) {
	return TxnRecord{}, ErrTxnNotFound
}

func w8CoordCommitNewCoord(tb testing.TB, rpc ShardRPC, w *dst.World) *TxnCoordinator {
	tb.Helper()
	cfg := hlc.Config{}
	if w != nil {
		cfg.Source = hlc.NewDSTClockSource(w, hlc.DefaultMaxOffset)
	}
	clk, err := hlc.NewClock(cfg)
	if err != nil {
		tb.Fatalf("hlc.NewClock: %v", err)
	}
	coord, err := NewTxnCoordinator(CoordinatorConfig{
		RPC:                   rpc,
		Clock:                 clk,
		World:                 w,
		AsyncResolveWorkers:   4,
		AsyncResolveQueueSize: 4096,
	})
	if err != nil {
		tb.Fatalf("NewTxnCoordinator: %v", err)
	}
	tb.Cleanup(coord.Close)
	return coord
}

func w8CoordCommitShardByPrefix(key []byte) (string, error) {
	return fmt.Sprintf("s%c", key[0]), nil
}

func TestCoordinatorTx_CommitMultiRange_HappyPaths(t *testing.T) {
	ctx := context.Background()
	for _, numShards := range []int{2, 3, 4} {
		t.Run(fmt.Sprintf("%dShards", numShards), func(t *testing.T) {
			rpc := &w8CoordCommitRPC{
				recordCalls: true,
				routeKeyFn:  w8CoordCommitShardByPrefix,
			}
			coord := w8CoordCommitNewCoord(t, rpc, nil)

			tx := coord.Begin(IsolationSnapshot)
			// Write in reverse shard order to exercise canonical AnchorKey and Participants sorting.
			wantKeys := make([]string, 0, numShards*2)
			for i := 0; i < numShards; i++ {
				wantKeys = append(wantKeys, fmt.Sprintf("%d/a", i), fmt.Sprintf("%d/b", i))
			}
			for i := len(wantKeys) - 1; i >= 0; i-- {
				k := wantKeys[i]
				if err := tx.Put([]byte(k), []byte("v-"+k)); err != nil {
					t.Fatalf("Put(%s): %v", k, err)
				}
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("Commit: %v", err)
			}

			rpc.mu.Lock()
			calls := append([]w8CoordCommitStageCall(nil), rpc.stageCalls...)
			rpc.mu.Unlock()

			if len(calls) != numShards {
				t.Fatalf("StageIntentBatch calls = %d, want %d", len(calls), numShards)
			}
			byShard := make(map[string]w8CoordCommitStageCall, len(calls))
			for _, c := range calls {
				byShard[c.shardID] = c
			}
			for i := 0; i < numShards; i++ {
				sid := fmt.Sprintf("s%d", i)
				c, ok := byShard[sid]
				if !ok {
					t.Fatalf("missing call for shard %s", sid)
				}
				if wantAnchor := i == 0; c.stageAnchor != wantAnchor {
					t.Fatalf("shard %s stageAnchor=%v, want %v", sid, c.stageAnchor, wantAnchor)
				}
				if string(c.rec.AnchorKey) != "0/a" {
					t.Fatalf("shard %s AnchorKey=%q, want 0/a", sid, c.rec.AnchorKey)
				}
				if len(c.rec.Participants) != len(wantKeys) {
					t.Fatalf("shard %s Participants len=%d, want %d", sid, len(c.rec.Participants), len(wantKeys))
				}
				for j, wk := range wantKeys {
					if string(c.rec.Participants[j]) != wk {
						t.Fatalf("shard %s Participants[%d]=%q, want %q", sid, j, c.rec.Participants[j], wk)
					}
				}
				if len(c.intents) != 2 ||
					string(c.intents[0].Key) != fmt.Sprintf("%d/a", i) ||
					string(c.intents[1].Key) != fmt.Sprintf("%d/b", i) {
					t.Fatalf("shard %s unexpected intents: %+v", sid, c.intents)
				}
			}
			if got := coord.Stats().ParallelCommits; got != 1 {
				t.Fatalf("ParallelCommits = %d, want 1", got)
			}
			if rpc.probeCalls.Load() != 0 {
				t.Fatalf("unexpected RecoverStagingTxn probe calls on happy path: probe=%d", rpc.probeCalls.Load())
			}
		})
	}
}

func TestCoordinatorTx_CommitMultiRange_RemoteConflictOnSecondShard(t *testing.T) {
	ctx := context.Background()
	rpc := &w8CoordCommitRPC{
		recordCalls: true,
		routeKeyFn:  w8CoordCommitShardByPrefix,
		stageFn: func(_ context.Context, shardID string, txn *TxnRecord, _ []WriteIntent, _ bool) (hlc.Timestamp, error) {
			if shardID == "s1" {
				return hlc.Timestamp{}, ErrIntentConflict
			}
			return txn.CommitTS, nil
		},
	}
	coord := w8CoordCommitNewCoord(t, rpc, nil)

	tx := coord.Begin(IsolationSnapshot)
	for _, k := range []string{"0/a", "1/a", "2/a"} {
		if err := tx.Put([]byte(k), []byte("v-"+k)); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
	}
	err := tx.Commit(ctx)
	if !errors.Is(err, ErrIntentConflict) || !errors.Is(err, ErrSerializationFailure) {
		t.Fatalf("Commit err = %v, want wrapped ErrSerializationFailure + ErrIntentConflict", err)
	}
	if rpc.probeCalls.Load() != 3 {
		t.Fatalf("ProbeOrPreventIntent calls = %d, want 3 (RecoverStagingTxn must run when anchor staged)", rpc.probeCalls.Load())
	}
	if rpc.finalCalls.Load() != 1 {
		t.Fatalf("FinalizeStagingRecord calls = %d, want 1", rpc.finalCalls.Load())
	}
	if got := coord.Stats().SerializationAborts; got != 1 {
		t.Fatalf("SerializationAborts = %d, want 1", got)
	}
}

func TestCoordinatorTx_CommitMultiRange_AnchorErrorPriorityAndRecovery(t *testing.T) {
	ctx := context.Background()

	t.Run("DefinitiveAnchorRejectSkipsRecoveryAndTakesPriority", func(t *testing.T) {
		remoteErr := errors.New("remote s1 secondary error")
		rpc := &w8CoordCommitRPC{
			routeKeyFn: w8CoordCommitShardByPrefix,
			stageFn: func(_ context.Context, shardID string, _ *TxnRecord, _ []WriteIntent, _ bool) (hlc.Timestamp, error) {
				if shardID == "s0" {
					return hlc.Timestamp{}, ErrWriteTooOld
				}
				return hlc.Timestamp{}, remoteErr
			},
		}
		coord := w8CoordCommitNewCoord(t, rpc, nil)

		tx := coord.Begin(IsolationSnapshot)
		for _, k := range []string{"0/a", "1/a", "2/a"} {
			if err := tx.Put([]byte(k), []byte("v-"+k)); err != nil {
				t.Fatalf("Put(%s): %v", k, err)
			}
		}
		err := tx.Commit(ctx)
		if !errors.Is(err, ErrWriteTooOld) || !errors.Is(err, ErrSerializationFailure) {
			t.Fatalf("Commit err = %v, want anchor ErrWriteTooOld taking priority over remote error", err)
		}
		if errors.Is(err, remoteErr) {
			t.Fatalf("Commit err unexpectedly returned remoteErr instead of anchorErr: %v", err)
		}
		if rpc.probeCalls.Load() != 0 {
			t.Fatalf("definitive anchor reject should skip RecoverStagingTxn: probe=%d", rpc.probeCalls.Load())
		}
		// Close drains asyncResolveQueue so abortCalls reflects cleanupAbortedStaging deterministically.
		coord.Close()
		if rpc.abortCalls.Load() == 0 {
			t.Fatalf("expected cleanupAbortedStaging to enqueue TxnAborted resolve")
		}
	})

	t.Run("AmbiguousAnchorErrorRunsRecoveryRollback", func(t *testing.T) {
		ambigErr := errors.New("anchor rpc timeout")
		rpc := &w8CoordCommitRPC{
			routeKeyFn: w8CoordCommitShardByPrefix,
			stageFn: func(_ context.Context, shardID string, txn *TxnRecord, _ []WriteIntent, _ bool) (hlc.Timestamp, error) {
				if shardID == "s0" {
					return hlc.Timestamp{}, ambigErr
				}
				return txn.CommitTS, nil
			},
		}
		coord := w8CoordCommitNewCoord(t, rpc, nil)

		tx := coord.Begin(IsolationSnapshot)
		for _, k := range []string{"0/a", "1/a"} {
			if err := tx.Put([]byte(k), []byte("v-"+k)); err != nil {
				t.Fatalf("Put(%s): %v", k, err)
			}
		}
		err := tx.Commit(ctx)
		if !errors.Is(err, ambigErr) {
			t.Fatalf("Commit err = %v, want %v", err, ambigErr)
		}
		if rpc.probeCalls.Load() != 2 || rpc.finalCalls.Load() != 1 {
			t.Fatalf("ambiguous anchor error must invoke RecoverStagingTxn: probe=%d final=%d", rpc.probeCalls.Load(), rpc.finalCalls.Load())
		}
	})

	t.Run("AmbiguousAnchorErrorRollForwardCommits", func(t *testing.T) {
		ambigErr := errors.New("anchor ack lost after persist")
		rpc := &w8CoordCommitRPC{
			routeKeyFn: w8CoordCommitShardByPrefix,
			stageFn: func(_ context.Context, shardID string, txn *TxnRecord, _ []WriteIntent, _ bool) (hlc.Timestamp, error) {
				if shardID == "s0" {
					return hlc.Timestamp{}, ambigErr
				}
				return txn.CommitTS, nil
			},
			probeFn: func(context.Context, string, TxnID, []byte, hlc.Timestamp) (ProbeIntentStatus, error) {
				return ProbeIntentPresent, nil
			},
		}
		coord := w8CoordCommitNewCoord(t, rpc, nil)

		tx := coord.Begin(IsolationSnapshot)
		for _, k := range []string{"0/a", "1/a", "2/a"} {
			if err := tx.Put([]byte(k), []byte("v-"+k)); err != nil {
				t.Fatalf("Put(%s): %v", k, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit err = %v, want nil (roll-forward)", err)
		}
		if rpc.probeCalls.Load() != 3 || rpc.finalCalls.Load() != 1 {
			t.Fatalf("roll-forward recovery counts: probe=%d final=%d, want 3/1", rpc.probeCalls.Load(), rpc.finalCalls.Load())
		}
		if got := coord.Stats().ParallelCommits; got != 1 {
			t.Fatalf("ParallelCommits = %d, want 1", got)
		}
	})
}

func TestCoordinatorTx_CommitMultiRange_DistinctTxnRecordPointers(t *testing.T) {
	t.Run("RealWorldBarrierAndMutationIsolation", func(t *testing.T) {
		for _, numShards := range []int{2, 3, 4} {
			t.Run(fmt.Sprintf("%dShards", numShards), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				var (
					arrived atomic.Int32
					release = make(chan struct{})
					mu      sync.Mutex
					ptrs    = make(map[*TxnRecord]string, numShards)
				)
				rpc := &w8CoordCommitRPC{
					routeKeyFn: w8CoordCommitShardByPrefix,
					stageFn: func(ctx context.Context, shardID string, txn *TxnRecord, _ []WriteIntent, _ bool) (hlc.Timestamp, error) {
						// Mutate per-goroutine TxnRecord fields to prove under -race that
						// callers never share a *TxnRecord across concurrent RPC goroutines.
						sentinel := uint64(shardID[1]-'0') + 100
						txn.Priority = sentinel
						txn.Epoch = uint32(sentinel)

						mu.Lock()
						if prev, dup := ptrs[txn]; dup {
							mu.Unlock()
							return hlc.Timestamp{}, fmt.Errorf("duplicate *TxnRecord pointer %p shared between %s and %s", txn, prev, shardID)
						}
						ptrs[txn] = shardID
						mu.Unlock()

						if int(arrived.Add(1)) == numShards {
							close(release)
						}
						select {
						case <-release:
						case <-ctx.Done():
							return hlc.Timestamp{}, ctx.Err()
						}
						if txn.Priority != sentinel || txn.Epoch != uint32(sentinel) {
							return hlc.Timestamp{}, fmt.Errorf("shard %s TxnRecord mutated by peer: priority=%d epoch=%d want=%d", shardID, txn.Priority, txn.Epoch, sentinel)
						}
						return txn.CommitTS, nil
					},
				}
				coord := w8CoordCommitNewCoord(t, rpc, nil)

				tx := coord.Begin(IsolationSnapshot)
				for i := 0; i < numShards; i++ {
					k := fmt.Sprintf("%d/k", i)
					if err := tx.Put([]byte(k), []byte("v")); err != nil {
						t.Fatalf("Put(%s): %v", k, err)
					}
				}
				if err := tx.Commit(ctx); err != nil {
					t.Fatalf("Commit: %v", err)
				}
				if len(ptrs) != numShards {
					t.Fatalf("distinct *TxnRecord pointers = %d, want %d", len(ptrs), numShards)
				}
			})
		}
	})

	t.Run("DSTSimulatedDistinctPointers", func(t *testing.T) {
		dsttest.Run(t, dsttest.Options{Seeds: 3}, func(h *dsttest.Harness) {
			h.Host("coord", func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)
				rpc := &w8CoordCommitRPC{
					recordCalls: true,
					routeKeyFn: func(key []byte) (string, error) {
						if bytes.HasPrefix(key, []byte("0/")) {
							return "s0", nil
						}
						if bytes.HasPrefix(key, []byte("1/")) {
							return "s1", nil
						}
						if bytes.HasPrefix(key, []byte("2/")) {
							return "s2", nil
						}
						return "s3", nil
					},
					stageFn: func(_ context.Context, shardID string, txn *TxnRecord, _ []WriteIntent, _ bool) (hlc.Timestamp, error) {
						txn.Priority = uint64(shardID[1]-'0') + 200
						return txn.CommitTS, nil
					},
				}
				coord := w8CoordCommitNewCoord(t, rpc, w)

				tx := coord.Begin(IsolationSnapshot)
				for _, k := range []string{"3/k", "1/k", "2/k", "0/k"} {
					if err := tx.Put([]byte(k), []byte("v")); err != nil {
						t.Fatalf("Put(%s): %v", k, err)
					}
				}
				if err := tx.Commit(ctx); err != nil {
					t.Fatalf("Commit: %v", err)
				}
				seen := make(map[*TxnRecord]string, 4)
				rpc.mu.Lock()
				calls := append([]w8CoordCommitStageCall(nil), rpc.stageCalls...)
				rpc.mu.Unlock()
				for _, c := range calls {
					if prev, dup := seen[c.recPtr]; dup {
						t.Fatalf("DST duplicate *TxnRecord pointer %p shared between %s and %s", c.recPtr, prev, c.shardID)
					}
					seen[c.recPtr] = c.shardID
				}
				if len(seen) != 4 {
					t.Fatalf("DST distinct *TxnRecord pointers = %d, want 4", len(seen))
				}
			})
		})
	})
}

func BenchmarkCoordinatorTx_CommitMultiRange_2And4Shards(b *testing.B) {
	ctx := context.Background()
	shardNames := []string{"s0", "s1", "s2", "s3"}
	rpc := &w8CoordCommitRPC{
		routeKeyFn: func(key []byte) (string, error) {
			return shardNames[int(key[0]-'0')%len(shardNames)], nil
		},
	}
	cases := []struct {
		name string
		keys [][]byte
	}{
		{
			name: "2Shards_2Keys",
			keys: [][]byte{[]byte("0/k1"), []byte("1/k2")},
		},
		{
			name: "2Shards_4Keys",
			keys: [][]byte{[]byte("0/k1"), []byte("1/k2"), []byte("0/k3"), []byte("1/k4")},
		},
		{
			name: "4Shards_4Keys",
			keys: [][]byte{[]byte("0/k1"), []byte("1/k2"), []byte("2/k3"), []byte("3/k4")},
		},
		{
			name: "4Shards_8Keys",
			keys: [][]byte{
				[]byte("0/k1"), []byte("1/k2"), []byte("2/k3"), []byte("3/k4"),
				[]byte("0/k5"), []byte("1/k6"), []byte("2/k7"), []byte("3/k8"),
			},
		},
	}
	val := []byte("benchmark-payload-value")
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			coord := w8CoordCommitNewCoord(b, rpc, nil)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx := coord.Begin(IsolationSnapshot)
				for _, k := range tc.keys {
					if err := tx.Put(k, val); err != nil {
						b.Fatalf("Put: %v", err)
					}
				}
				if err := tx.Commit(ctx); err != nil {
					b.Fatalf("Commit: %v", err)
				}
			}
			b.StopTimer()
		})
	}
}
