package txn

import (
	"bytes"
	"context"
	"math/bits"
	"sync/atomic"

	"github.com/prince776/go-dst-kit/dst"
)

const numLatchStripes = 256

type latchStripe struct {
	mu             dst.Mutex
	cond           *dst.Cond
	readers        int32
	writer         bool
	waitingWriters int32
	activeWriters  atomic.Int32
	activeReaders  atomic.Int32
	_              [24]byte // cache-line isolation across stripes
}

type activeSpan struct {
	id         uint64
	start, end []byte
	write      bool
}

// LatchManager provides 256-stripe hash-partitioned point latches with a bounded
// immutable COW span snapshot consulted lock-free on the point fast path.
// Lock order is strictly stripe[0] < ... < stripe[255] < spanMu; stripes and
// spanMu are never held simultaneously.
type LatchManager struct {
	world     *dst.World
	spansSnap atomic.Pointer[[]activeSpan]
	_         [56]byte
	stripes   [numLatchStripes]latchStripe
	spanMu    dst.Mutex
	spanCond  *dst.Cond
	nextSpan  uint64
	spans     []activeSpan
}

func NewLatchManager(world *dst.World) *LatchManager {
	w := dst.Or(world)
	lm := &LatchManager{world: w}
	for i := range lm.stripes {
		lm.stripes[i].cond = dst.NewCond(&lm.stripes[i].mu)
	}
	lm.spanCond = dst.NewCond(&lm.spanMu)
	return lm
}

// LatchGuard is a stack-allocated handle holding acquired point stripes or a
// span latch until Release(). Returning by value avoids heap allocations and
// sync.Pool reuse hazards, keeping released strictly monotonic so early
// g.Release() paired with defer g.Release() is always race-free and idempotent.
// A LatchGuard must not be copied after acquisition.
type LatchGuard struct {
	lm       *LatchManager
	inline   [4]uint8
	extra    []uint8
	n        int
	write    bool
	spanID   uint64
	released bool
}

func (g *LatchGuard) Release() {
	if g == nil || g.released {
		return
	}
	g.released = true
	lm := g.lm
	if lm == nil {
		return
	}
	if g.spanID != 0 {
		lm.releaseSpan(g.spanID)
		return
	}
	for i := g.n - 1; i >= 0; i-- {
		var s uint8
		if i < len(g.inline) {
			s = g.inline[i]
		} else {
			s = g.extra[i-len(g.inline)]
		}
		lm.unlockStripe(s, g.write)
	}
}

func (lm *LatchManager) lockStripe(ctx context.Context, s uint8, write bool) error {
	st := &lm.stripes[s]
	st.mu.Lock()
	if write {
		if !st.writer && st.readers == 0 {
			st.writer = true
			st.activeWriters.Add(1)
			st.mu.Unlock()
			return nil
		}
	} else {
		if !st.writer && st.waitingWriters == 0 {
			st.readers++
			st.activeReaders.Add(1)
			st.mu.Unlock()
			return nil
		}
	}

	if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
		st.mu.Unlock()
		return ctx.Err()
	}

	if write {
		st.waitingWriters++
	}
	var stop func() bool
	if ctx != nil && ctx.Done() != nil {
		stop = dst.AfterDone(ctx, func() {
			st.mu.Lock()
			st.cond.Broadcast()
			st.mu.Unlock()
		})
	}
	for (write && (st.writer || st.readers > 0)) || (!write && (st.writer || st.waitingWriters > 0)) {
		if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
			if write {
				st.waitingWriters--
				if st.waitingWriters == 0 && !st.writer {
					st.cond.Broadcast()
				}
			}
			st.mu.Unlock()
			if stop != nil {
				stop()
			}
			return ctx.Err()
		}
		st.cond.Wait()
	}
	if write {
		st.waitingWriters--
		st.writer = true
		st.activeWriters.Add(1)
	} else {
		st.readers++
		st.activeReaders.Add(1)
	}
	st.mu.Unlock()
	if stop != nil {
		stop()
	}
	return nil
}

func (lm *LatchManager) unlockStripe(s uint8, write bool) {
	st := &lm.stripes[s]
	st.mu.Lock()
	if write {
		st.writer = false
		st.activeWriters.Add(-1)
		st.cond.Broadcast()
	} else {
		st.readers--
		st.activeReaders.Add(-1)
		if st.readers == 0 {
			st.cond.Broadcast()
		}
	}
	st.mu.Unlock()
}

// maxFastSpanSnapshot bounds the immutable COW span snapshot copied under
// spanMu. When more than maxFastSpanSnapshot spans are concurrently active,
// publishSpansLocked stores &spansSnapOverflow so point operations check the
// live lm.spans slice under spanMu instead of paying O(N^2) copy overhead.
const maxFastSpanSnapshot = 64

var spansSnapOverflow []activeSpan

// AcquirePoint acquires a shared or exclusive point latch on key's stripe.
func (lm *LatchManager) AcquirePoint(ctx context.Context, key []byte, write bool) (LatchGuard, error) {
	if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
		return LatchGuard{}, ctx.Err()
	}
	s := hashLatchKey(key)
	for {
		if err := lm.lockStripe(ctx, s, write); err != nil {
			return LatchGuard{}, err
		}
		snap := lm.spansSnap.Load()
		if snap == nil {
			return LatchGuard{lm: lm, inline: [4]uint8{s}, n: 1, write: write}, nil
		}
		if snap != &spansSnapOverflow {
			if !keyConflictsSpanSlice(*snap, key, write) {
				return LatchGuard{lm: lm, inline: [4]uint8{s}, n: 1, write: write}, nil
			}
			lm.unlockStripe(s, write)
			lm.spanMu.Lock()
			err := lm.waitSpanCondLocked(ctx, func() bool { return lm.keyConflictsSpanLocked(key, write) })
			lm.spanMu.Unlock()
			if err != nil {
				return LatchGuard{}, err
			}
			if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
				return LatchGuard{}, ctx.Err()
			}
			continue
		}
		lm.spanMu.Lock()
		if !lm.keyConflictsSpanLocked(key, write) {
			lm.spanMu.Unlock()
			return LatchGuard{lm: lm, inline: [4]uint8{s}, n: 1, write: write}, nil
		}
		lm.unlockStripe(s, write)
		err := lm.waitSpanCondLocked(ctx, func() bool { return lm.keyConflictsSpanLocked(key, write) })
		lm.spanMu.Unlock()
		if err != nil {
			return LatchGuard{}, err
		}
		if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
			return LatchGuard{}, ctx.Err()
		}
	}
}

// AcquirePoints acquires point latches in canonical ascending stripe order.
func (lm *LatchManager) AcquirePoints(ctx context.Context, keys [][]byte, write bool) (LatchGuard, error) {
	if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
		return LatchGuard{}, ctx.Err()
	}
	if len(keys) == 0 {
		return LatchGuard{lm: lm}, nil
	}
	if len(keys) == 1 {
		return lm.AcquirePoint(ctx, keys[0], write)
	}
	var bm [4]uint64
	for _, k := range keys {
		s := hashLatchKey(k)
		bm[s>>6] |= 1 << (s & 63)
	}
	var stack [8]uint8
	stripes := stack[:0]
	for wi, w := range bm {
		for w != 0 {
			stripes = append(stripes, uint8((wi<<6)+bits.TrailingZeros64(w)))
			w &= w - 1
		}
	}
	for {
		acquired := 0
		var lockErr error
		for _, s := range stripes {
			if err := lm.lockStripe(ctx, s, write); err != nil {
				lockErr = err
				break
			}
			acquired++
		}
		if lockErr != nil {
			for i := acquired - 1; i >= 0; i-- {
				lm.unlockStripe(stripes[i], write)
			}
			return LatchGuard{}, lockErr
		}
		snap := lm.spansSnap.Load()
		if snap == nil {
			return lm.makeMultiGuard(stripes, write), nil
		}
		if snap != &spansSnapOverflow {
			if !keysConflictSpanSlice(*snap, keys, write) {
				return lm.makeMultiGuard(stripes, write), nil
			}
			for i := len(stripes) - 1; i >= 0; i-- {
				lm.unlockStripe(stripes[i], write)
			}
			lm.spanMu.Lock()
			err := lm.waitSpanCondLocked(ctx, func() bool {
				return keysConflictSpanSlice(lm.spans, keys, write)
			})
			lm.spanMu.Unlock()
			if err != nil {
				return LatchGuard{}, err
			}
			if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
				return LatchGuard{}, ctx.Err()
			}
			continue
		}
		lm.spanMu.Lock()
		if !keysConflictSpanSlice(lm.spans, keys, write) {
			lm.spanMu.Unlock()
			return lm.makeMultiGuard(stripes, write), nil
		}
		for i := len(stripes) - 1; i >= 0; i-- {
			lm.unlockStripe(stripes[i], write)
		}
		err := lm.waitSpanCondLocked(ctx, func() bool {
			return keysConflictSpanSlice(lm.spans, keys, write)
		})
		lm.spanMu.Unlock()
		if err != nil {
			return LatchGuard{}, err
		}
		if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
			return LatchGuard{}, ctx.Err()
		}
	}
}

// AcquireSpan acquires a shared or exclusive latch covering [start, end).
// Single-key point spans [k, k\x00) route through the 256-stripe fast path.
func (lm *LatchManager) AcquireSpan(ctx context.Context, start, end []byte, write bool) (LatchGuard, error) {
	if len(start) > 0 && len(end) == len(start)+1 && end[len(start)] == 0x00 && bytes.Equal(start, end[:len(start)]) {
		return lm.AcquirePoint(ctx, start, write)
	}
	if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
		return LatchGuard{}, ctx.Err()
	}
	lm.spanMu.Lock()
	if err := lm.waitSpanCondLocked(ctx, func() bool { return lm.spanConflictsLocked(start, end, write) }); err != nil {
		lm.spanMu.Unlock()
		return LatchGuard{}, err
	}
	lm.nextSpan++
	id := lm.nextSpan
	lm.spans = append(lm.spans, activeSpan{id: id, start: bytes.Clone(start), end: bytes.Clone(end), write: write})
	lm.publishSpansLocked()
	lm.spanMu.Unlock()

	for i := range lm.stripes {
		st := &lm.stripes[i]
		if write {
			if st.activeWriters.Load() == 0 && st.activeReaders.Load() == 0 {
				continue
			}
		} else {
			if st.activeWriters.Load() == 0 {
				continue
			}
		}
		if err := lm.lockStripe(ctx, uint8(i), write); err != nil {
			lm.releaseSpan(id)
			return LatchGuard{}, err
		}
		lm.unlockStripe(uint8(i), write)
	}
	return LatchGuard{lm: lm, spanID: id, write: write}, nil
}

func (lm *LatchManager) makeMultiGuard(stripes []uint8, write bool) LatchGuard {
	g := LatchGuard{lm: lm, n: len(stripes), write: write}
	copy(g.inline[:], stripes)
	if len(stripes) > len(g.inline) {
		g.extra = append([]uint8(nil), stripes[len(g.inline):]...)
	}
	return g
}

func (lm *LatchManager) publishSpansLocked() {
	n := len(lm.spans)
	if n == 0 {
		lm.spansSnap.Store(nil)
		return
	}
	if n > maxFastSpanSnapshot {
		lm.spansSnap.Store(&spansSnapOverflow)
		return
	}
	cp := make([]activeSpan, n)
	copy(cp, lm.spans)
	lm.spansSnap.Store(&cp)
}

func (lm *LatchManager) releaseSpan(id uint64) {
	lm.spanMu.Lock()
	for i := range lm.spans {
		if lm.spans[i].id == id {
			lm.spans[i] = lm.spans[len(lm.spans)-1]
			lm.spans[len(lm.spans)-1] = activeSpan{}
			lm.spans = lm.spans[:len(lm.spans)-1]
			lm.publishSpansLocked()
			break
		}
	}
	lm.spanCond.Broadcast()
	lm.spanMu.Unlock()
}

func (lm *LatchManager) waitSpanCondLocked(ctx context.Context, blocked func() bool) error {
	if ctx != nil && ctx.Done() != nil {
		stop := dst.AfterDone(ctx, func() { lm.spanMu.Lock(); lm.spanCond.Broadcast(); lm.spanMu.Unlock() })
		defer stop()
	}
	for blocked() {
		if ctx != nil && ctx.Done() != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		lm.spanCond.Wait()
	}
	return nil
}

func keyConflictsSpanSlice(spans []activeSpan, key []byte, write bool) bool {
	for i := range spans {
		sp := &spans[i]
		if (write || sp.write) && (len(sp.start) == 0 || bytes.Compare(key, sp.start) >= 0) && (len(sp.end) == 0 || bytes.Compare(key, sp.end) < 0) {
			return true
		}
	}
	return false
}

func keysConflictSpanSlice(spans []activeSpan, keys [][]byte, write bool) bool {
	for _, k := range keys {
		if keyConflictsSpanSlice(spans, k, write) {
			return true
		}
	}
	return false
}

func (lm *LatchManager) keyConflictsSpanLocked(key []byte, write bool) bool {
	return keyConflictsSpanSlice(lm.spans, key, write)
}

func (lm *LatchManager) spanConflictsLocked(start, end []byte, write bool) bool {
	for i := range lm.spans {
		sp := &lm.spans[i]
		if (write || sp.write) &&
			(len(end) == 0 || len(sp.start) == 0 || bytes.Compare(end, sp.start) > 0) &&
			(len(sp.end) == 0 || len(start) == 0 || bytes.Compare(sp.end, start) > 0) {
			return true
		}
	}
	return false
}

func hashLatchKey(key []byte) uint8 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(key); i++ {
		h = (h ^ uint64(key[i])) * 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	return uint8(h ^ (h >> 33))
}
