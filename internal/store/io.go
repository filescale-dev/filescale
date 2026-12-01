package store

import (
	"context"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"filescale/internal/shard"
)

var (
	wbIdle           = 250 * time.Millisecond
	flushSlice int64 = 1 << 20
)

func acquireSem(ctx context.Context, sem chan struct{}) error {
	if sem == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type bufWaiter struct {
	need    int64
	ch      chan struct{}
	granted bool
}

// bufBudget bounds per-disk PUT write buffer RAM in FIFO order so large uploads aren't starved.
type bufBudget struct {
	mu      sync.Mutex
	limit   int64
	used    int64
	waiters []*bufWaiter
	metric  atomic.Int64
}

func newBufBudget(limit int64) *bufBudget {
	return &bufBudget{limit: limit}
}

func (b *bufBudget) acquire(ctx context.Context, need int64, maxWait time.Duration) bool {
	if need <= 0 {
		return true
	}
	if need > b.limit {
		return false
	}
	b.mu.Lock()
	if len(b.waiters) == 0 && b.used+need <= b.limit {
		b.used += need
		b.metric.Store(b.used)
		b.mu.Unlock()
		return true
	}
	if maxWait <= 0 {
		b.mu.Unlock()
		return false
	}
	w := &bufWaiter{need: need, ch: make(chan struct{})}
	b.waiters = append(b.waiters, w)
	b.mu.Unlock()

	t := time.NewTimer(maxWait)
	defer t.Stop()
	select {
	case <-w.ch:
		return true
	case <-t.C:
	case <-ctx.Done():
	}

	b.mu.Lock()
	if w.granted {
		b.mu.Unlock()
		b.release(need)
		return false
	}
	for i, cur := range b.waiters {
		if cur == w {
			copy(b.waiters[i:], b.waiters[i+1:])
			b.waiters[len(b.waiters)-1] = nil
			b.waiters = b.waiters[:len(b.waiters)-1]
			break
		}
	}
	if len(b.waiters) == 0 {
		b.waiters = nil
	}
	b.wakeLocked()
	b.mu.Unlock()
	return false
}

func (b *bufBudget) release(n int64) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	b.used -= n
	b.wakeLocked()
	b.mu.Unlock()
}

func (b *bufBudget) wakeLocked() {
	for len(b.waiters) > 0 && b.used+b.waiters[0].need <= b.limit {
		w := b.waiters[0]
		b.waiters[0] = nil
		b.waiters = b.waiters[1:]
		b.used += w.need
		w.granted = true
		close(w.ch)
	}
	if len(b.waiters) == 0 {
		b.waiters = nil
	}
	b.metric.Store(b.used)
}

func (b *bufBudget) inUse() int64 { return b.metric.Load() }

// flushRange flushes [off, off+n) in <= flushSlice steps (inW <= 1 when paced, <= 2 unthrottled).
func flushRange(ctx context.Context, f *os.File, off, n int64, limit *shard.RateLimiter, inSync *atomic.Int64, evict bool, onSlice func(int64)) error {
	if n <= 0 {
		return nil
	}
	step := flushSlice
	if step <= 0 {
		step = n
	}
	if limit != nil || n <= step {
		for rem := n; rem > 0; {
			chunk := min(step, rem)
			if err := limit.Wait(ctx, chunk); err != nil {
				return err
			}
			if limit != nil && inSync != nil {
				inSync.Add(chunk)
			}
			err := syncFileRangeWait(f, off, chunk)
			if err == nil && evict {
				dontNeedRange(f, off, chunk)
			}
			if err == nil && onSlice != nil {
				onSlice(chunk)
			}
			if limit != nil && inSync != nil {
				inSync.Add(-chunk)
			}
			if err != nil {
				return err
			}
			off += chunk
			rem -= chunk
		}
		return nil
	}
	prevOff, prevLen := off, step
	syncFileRangeWrite(f, prevOff, prevLen)
	off += prevLen
	rem := n - prevLen
	for rem > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := min(step, rem)
		syncFileRangeWrite(f, off, chunk)
		if err := syncFileRangeWait(f, prevOff, prevLen); err != nil {
			return err
		}
		if evict {
			dontNeedRange(f, prevOff, prevLen)
		}
		if onSlice != nil {
			onSlice(prevLen)
		}
		prevOff, prevLen = off, chunk
		off += chunk
		rem -= chunk
	}
	if err := syncFileRangeWait(f, prevOff, prevLen); err != nil {
		return err
	}
	if evict {
		dontNeedRange(f, prevOff, prevLen)
	}
	if onSlice != nil {
		onSlice(prevLen)
	}
	return nil
}

type wbItem struct {
	f   *os.File
	off int64
	n   int64
}

// writeback bounds dirty kernel writeback to a sliding window; lock order is flushSem -> mu.
type writeback struct {
	dir        string
	maxBytes   int64
	maxFiles   int
	maxFlush   int
	lowBytes   int64
	lowFiles   int
	writeLimit *shard.RateLimiter
	flushFn    func(wbItem) // defaults to flushOne; overridable in tests

	flushSem chan struct{}

	mu           sync.Mutex
	cond         *sync.Cond
	queue        []wbItem
	bytes        int64
	count        int
	batchDone    int64
	bgRunning    bool
	idleDue      bool
	drainAll     int
	drainTargets []int64
	roomWaiters  []chan struct{}
	timerGen     uint64
	idleTimer    *time.Timer

	dirtyBytes  atomic.Int64
	dirtyFiles  atomic.Int64
	inSyncBytes atomic.Int64
}

func newWriteback(dir string, maxBytes int64, maxFiles, maxFlush int, writeLimit *shard.RateLimiter) *writeback {
	if maxFlush <= 0 {
		maxFlush = DefaultMaxFlush
	}
	lowBytes := max(int64(1), maxBytes/2)
	lowFiles := max(1, maxFiles/2)
	if maxFlush == 1 || writeLimit != nil {
		lowBytes, lowFiles = 1, 1
	}
	w := &writeback{
		dir:        dir,
		maxBytes:   maxBytes,
		maxFiles:   maxFiles,
		maxFlush:   maxFlush,
		lowBytes:   lowBytes,
		lowFiles:   lowFiles,
		writeLimit: writeLimit,
		flushSem:   make(chan struct{}, 1),
	}
	w.cond = sync.NewCond(&w.mu)
	w.flushFn = w.flushOne
	return w
}

func (w *writeback) projectedDelay() time.Duration {
	if w.writeLimit == nil {
		return 0
	}
	unpaced := max(int64(0), w.dirtyBytes.Load()-w.inSyncBytes.Load())
	return w.writeLimit.Delay() + w.writeLimit.Duration(unpaced)
}

func (w *writeback) waitRoom(ctx context.Context, maxWait time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	w.mu.Lock()
	if w.count < w.maxFiles && w.bytes < w.maxBytes {
		w.mu.Unlock()
		return true, nil
	}
	if maxWait <= 0 {
		w.mu.Unlock()
		return false, nil
	}
	w.startLocked()
	ch := make(chan struct{})
	w.roomWaiters = append(w.roomWaiters, ch)
	w.mu.Unlock()

	t := time.NewTimer(maxWait)
	defer t.Stop()
	select {
	case <-ch:
		return true, nil
	case <-t.C:
	case <-ctx.Done():
	}

	w.mu.Lock()
	removed := false
	for i, c := range w.roomWaiters {
		if c == ch {
			copy(w.roomWaiters[i:], w.roomWaiters[i+1:])
			w.roomWaiters[len(w.roomWaiters)-1] = nil
			w.roomWaiters = w.roomWaiters[:len(w.roomWaiters)-1]
			removed = true
			break
		}
	}
	if len(w.roomWaiters) == 0 {
		w.roomWaiters = nil
	}
	w.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return !removed, nil
}

func (w *writeback) add(f *os.File, off, n int64) {
	w.mu.Lock()
	w.queue = append(w.queue, wbItem{f: f, off: off, n: n})
	w.bytes += n
	w.count++
	w.dirtyBytes.Store(w.bytes)
	w.dirtyFiles.Store(int64(w.count))
	if w.needFlushLocked() {
		w.stopIdleLocked()
		w.startLocked()
	} else {
		w.armIdleLocked()
	}
	for w.count > w.maxFiles || w.bytes > w.maxBytes {
		w.startLocked()
		w.cond.Wait()
	}
	w.mu.Unlock()
}

func (w *writeback) drainTo(maxBytes int64) {
	w.mu.Lock()
	if w.bytes <= maxBytes {
		w.mu.Unlock()
		return
	}
	w.drainTargets = append(w.drainTargets, maxBytes)
	w.stopIdleLocked()
	w.startLocked()
	for w.bytes > maxBytes {
		w.startLocked()
		w.cond.Wait()
	}
	for i, t := range w.drainTargets {
		if t == maxBytes {
			w.drainTargets[i] = w.drainTargets[len(w.drainTargets)-1]
			w.drainTargets = w.drainTargets[:len(w.drainTargets)-1]
			break
		}
	}
	if len(w.drainTargets) == 0 {
		w.drainTargets = nil
	}
	w.mu.Unlock()
}

func (w *writeback) drain() {
	w.mu.Lock()
	w.stopIdleLocked()
	if w.count == 0 && len(w.queue) == 0 {
		w.mu.Unlock()
		return
	}
	w.drainAll++
	w.startLocked()
	for w.count > 0 || len(w.queue) > 0 {
		w.startLocked()
		w.cond.Wait()
	}
	w.drainAll--
	w.mu.Unlock()
}

// flushSync flushes an active multi-chunk or scrub write serialized with background flushes.
func (w *writeback) flushSync(ctx context.Context, f *os.File, off, n int64, evict bool) error {
	if n <= 0 {
		return nil
	}
	w.mu.Lock()
	w.bytes += n
	w.dirtyBytes.Store(w.bytes)
	w.mu.Unlock()

	var done int64
	releaseRem := func() {
		if rem := n - done; rem > 0 {
			done = n
			w.mu.Lock()
			w.bytes -= rem
			w.dirtyBytes.Store(w.bytes)
			w.wakeLocked()
			w.mu.Unlock()
		}
	}
	defer releaseRem()
	if err := acquireSem(ctx, w.flushSem); err != nil {
		return err
	}
	defer func() {
		releaseRem()
		<-w.flushSem
	}()
	return flushRange(ctx, f, off, n, w.writeLimit, &w.inSyncBytes, evict, func(s int64) {
		done += s
		w.mu.Lock()
		w.bytes -= s
		w.dirtyBytes.Store(w.bytes)
		w.wakeLocked()
		w.mu.Unlock()
	})
}

func (w *writeback) minDrainTargetLocked() int64 {
	if len(w.drainTargets) == 0 {
		return -1
	}
	m := w.drainTargets[0]
	for _, t := range w.drainTargets[1:] {
		if t < m {
			m = t
		}
	}
	return m
}

func (w *writeback) needFlushLocked() bool {
	if len(w.queue) == 0 {
		return false
	}
	if w.drainAll > 0 || w.idleDue || w.count > w.maxFiles || w.bytes > w.maxBytes {
		return true
	}
	if minDrain := w.minDrainTargetLocked(); minDrain >= 0 && w.bytes > minDrain {
		return true
	}
	return w.count >= w.lowFiles || w.bytes >= w.lowBytes
}

func (w *writeback) startLocked() {
	if !w.bgRunning && len(w.queue) > 0 {
		w.bgRunning = true
		go w.bgLoop()
	}
}

func (w *writeback) armIdleLocked() {
	if w.idleTimer != nil {
		return
	}
	w.timerGen++
	gen := w.timerGen
	w.idleTimer = time.AfterFunc(wbIdle, func() {
		w.mu.Lock()
		if w.timerGen == gen {
			w.idleTimer = nil
			if len(w.queue) > 0 {
				w.idleDue = true
				w.startLocked()
			}
		}
		w.mu.Unlock()
	})
}

func (w *writeback) stopIdleLocked() {
	w.timerGen++
	if w.idleTimer != nil {
		w.idleTimer.Stop()
		w.idleTimer = nil
	}
}

func (w *writeback) wakeLocked() {
	w.cond.Broadcast()
	if len(w.roomWaiters) > 0 && w.count < w.maxFiles && w.bytes < w.maxBytes {
		for _, ch := range w.roomWaiters {
			close(ch)
		}
		w.roomWaiters = nil
	}
}

func (w *writeback) bgLoop() {
	for {
		w.flushSem <- struct{}{}
		w.mu.Lock()
		if !w.needFlushLocked() {
			w.idleDue = false
			if len(w.queue) > 0 {
				w.armIdleLocked()
			}
			w.bgRunning = false
			w.mu.Unlock()
			<-w.flushSem
			return
		}
		batch, batchBytes := w.popBatchLocked()
		if len(w.queue) == 0 {
			w.idleDue = false
		}
		w.mu.Unlock()

		w.flushBatch(batch)

		w.mu.Lock()
		rem := batchBytes - w.batchDone
		w.batchDone = 0
		w.bytes -= rem
		w.count -= len(batch)
		w.dirtyBytes.Store(w.bytes)
		w.dirtyFiles.Store(int64(w.count))
		w.wakeLocked()
		if !w.needFlushLocked() {
			w.idleDue = false
			if len(w.queue) > 0 {
				w.armIdleLocked()
			}
			w.bgRunning = false
			w.mu.Unlock()
			<-w.flushSem
			return
		}
		w.mu.Unlock()
		<-w.flushSem
	}
}

func (w *writeback) popBatchLocked() ([]wbItem, int64) {
	maxBatch := w.maxFlush
	if w.writeLimit != nil {
		maxBatch = 1 // avoid interleaving paced slices across files
	}
	maxBatchBytes := w.maxBytes / 4
	if flushSlice > 0 && flushSlice < maxBatchBytes {
		maxBatchBytes = flushSlice
	}
	maxBatchBytes = max(maxBatchBytes, 1)
	onlyDrainTo := w.drainAll == 0 && !w.idleDue &&
		w.count < w.lowFiles && w.bytes < w.lowBytes &&
		w.count <= w.maxFiles && w.bytes <= w.maxBytes
	minDrain := w.minDrainTargetLocked()

	var batch []wbItem
	var batchBytes int64
	remBytes := w.bytes
	for len(w.queue) > 0 && len(batch) < maxBatch {
		next := w.queue[0]
		if len(batch) > 0 {
			if batchBytes+next.n > maxBatchBytes {
				break
			}
			if onlyDrainTo && (minDrain < 0 || remBytes <= minDrain) {
				break
			}
		}
		item := w.popLocked()
		batch = append(batch, item)
		batchBytes += item.n
		remBytes -= item.n
	}
	return batch, batchBytes
}

func (w *writeback) flushBatch(items []wbItem) {
	if len(items) == 1 {
		w.flushFn(items[0])
		return
	}
	var wg sync.WaitGroup
	for _, item := range items {
		wg.Go(func() { w.flushFn(item) })
	}
	wg.Wait()
}

func (w *writeback) popLocked() wbItem {
	item := w.queue[0]
	w.queue[0] = wbItem{}
	w.queue = w.queue[1:]
	if len(w.queue) == 0 {
		w.queue = nil
	}
	return item
}

func (w *writeback) flushOne(item wbItem) {
	evict := flushSlice > 0 && item.n > flushSlice
	err := flushRange(context.Background(), item.f, item.off, item.n, w.writeLimit, &w.inSyncBytes, evict, func(s int64) {
		w.mu.Lock()
		w.bytes -= s
		w.batchDone += s
		w.dirtyBytes.Store(w.bytes)
		w.wakeLocked()
		w.mu.Unlock()
	})
	if err != nil {
		log.Printf("writeback %s: %v", w.dir, err)
	}
	dontNeed(item.f)
	item.f.Close()
}
