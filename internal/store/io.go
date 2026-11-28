package store

import (
	"context"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

var wbIdle = 250 * time.Millisecond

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

type wbItem struct {
	f   *os.File
	off int64
	n   int64
}

// writeback bounds dirty kernel writeback to a sliding window; lock order is flushMu -> mu.
type writeback struct {
	dir      string
	maxBytes int64
	maxFiles int

	flushMu   sync.Mutex
	mu        sync.Mutex
	queue     []wbItem
	bytes     int64
	count     int
	gen       uint64
	idleTimer *time.Timer

	dirtyBytes atomic.Int64
	dirtyFiles atomic.Int64
}

func newWriteback(dir string, maxBytes int64, maxFiles int) *writeback {
	return &writeback{dir: dir, maxBytes: maxBytes, maxFiles: maxFiles}
}

func (w *writeback) add(f *os.File, off, n int64) {
	w.mu.Lock()
	w.queue = append(w.queue, wbItem{f: f, off: off, n: n})
	w.bytes += n
	w.count++
	w.dirtyBytes.Store(w.bytes)
	w.dirtyFiles.Store(int64(w.count))
	w.armIdleLocked()
	over := w.count > w.maxFiles || w.bytes > w.maxBytes
	w.mu.Unlock()
	if over {
		w.flushWhile(func() bool { return w.count > w.maxFiles || w.bytes > w.maxBytes })
	}
}

func (w *writeback) drain() {
	w.mu.Lock()
	w.gen++
	if w.idleTimer != nil {
		w.idleTimer.Stop()
		w.idleTimer = nil
	}
	w.mu.Unlock()
	w.flushWhile(func() bool { return true })
}

func (w *writeback) armIdleLocked() {
	w.gen++
	gen := w.gen
	if w.idleTimer != nil {
		w.idleTimer.Stop()
	}
	w.idleTimer = time.AfterFunc(wbIdle, func() { w.flushWhile(func() bool { return w.gen == gen }) })
}

func (w *writeback) flushWhile(need func() bool) {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()
	for {
		w.mu.Lock()
		if len(w.queue) == 0 || !need() {
			w.mu.Unlock()
			return
		}
		item := w.popLocked()
		w.mu.Unlock()
		w.flushOne(item)
		w.mu.Lock()
		w.bytes -= item.n
		w.count--
		w.dirtyBytes.Store(w.bytes)
		w.dirtyFiles.Store(int64(w.count))
		w.mu.Unlock()
	}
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
	if err := syncFileRangeWait(item.f, item.off, item.n); err != nil {
		log.Printf("writeback %s: %v", w.dir, err)
	}
	dontNeed(item.f)
	item.f.Close()
}
