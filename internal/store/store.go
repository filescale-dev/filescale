package store

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"filescale/internal/db"
	"filescale/internal/erasure"
	"filescale/internal/metrics"
	"filescale/internal/shard"
)

const (
	DefaultMaxWrites     = 1
	DefaultMaxReads      = 4
	DefaultMaxFlush      = 32
	DefaultWriteBuf      = 4 << 20
	DefaultReadBuf       = 1 << 20
	DefaultMaxWriteMem   = 64 << 20
	DefaultMaxReadMem    = 64 << 20
	DefaultMaxDirty      = 16 << 20
	DefaultMaxDirtyFiles = 256
)

const probeSize = 4096

var (
	busyWait     = time.Second
	readBusyWait = 100 * time.Millisecond
)

type Config struct {
	Dirs           []string
	MinFree        int64 // percent of each disk kept for repairs
	Token          string
	DB             db.DB
	Client         *shard.Client // fetches other shards when scrub finds a bad block
	ScrubPass      time.Duration // paced scrub pass length; 0 = DefaultScrubPass (unless DisableScrub)
	DisableScrub   bool          // disable background scrub loop
	ScrubGap       time.Duration // pause between scrub passes
	CleanupPass    time.Duration // paced cleanup pass length; 0 = DefaultCleanupPass (unless DisableCleanup)
	DisableCleanup bool          // disable background cleanup loop
	MaxWrites      int           // concurrent disk writers per dir; 0 = DefaultMaxWrites
	MaxReads       int           // concurrent disk read syscalls per dir; 0 = DefaultMaxReads
	MaxFlush       int           // max concurrent writeback flush waits per dir; 0 = DefaultMaxFlush
	WriteBuf       int64         // per-PUT write buffer bytes; 0 = DefaultWriteBuf
	ReadBuf        int64         // per-GET read buffer bytes; 0 = DefaultReadBuf
	MaxWriteMem    int64         // max PUT write buffer RAM per dir; 0 = DefaultMaxWriteMem
	MaxReadMem     int64         // max GET read buffer RAM per dir; 0 = DefaultMaxReadMem
	MaxDirty       int64         // max dirty writeback bytes per dir; 0 = DefaultMaxDirty
	MaxDirtyFiles  int           // max dirty writeback files per dir; 0 = DefaultMaxDirtyFiles
	MaxWriteRate   int64         // per-dir disk write cap in bytes/s; 0 = unlimited
	MaxReadRate    int64         // per-dir disk read cap in bytes/s; 0 = unlimited
	MaxWriteOps    int           // per-dir disk write cap in ops/s; 0 = unlimited
	MaxReadOps     int           // per-dir disk read cap in ops/s; 0 = unlimited
	EvictReads     bool          // evict read shard pages from page cache via FADV_DONTNEED
}

type Store struct {
	Config
	disks          map[db.UUID]*disk
	list           []*disk
	mux            *http.ServeMux
	writePool      sync.Pool
	readPool       sync.Pool
	requests       metrics.Requests
	received, sent atomic.Int64 // body bytes
}

type disk struct {
	id         db.UUID
	dir        string
	inflight   atomic.Int64 // bytes of PUTs in progress
	failed     atomic.Bool  // failed its last probe
	busy       atomic.Int64 // PUTs rejected with 503 when write budget/IOPS limit was full
	readBusy   atomic.Int64 // GETs rejected with 503 when read buffer budget was full
	writeSem   chan struct{}
	readSem    chan struct{}
	bufs       *bufBudget
	readBufs   *bufBudget
	wb         *writeback
	writeLimit *shard.RateLimiter
	readLimit  *shard.RateLimiter
	writeOps   *shard.RateLimiter
	readOps    *shard.RateLimiter
	// scrub and cleanup, for Metrics
	blocks, missing, orphans, removed atomic.Int64
	scrubbed, cleaned                 atomic.Int64 // unix nanos of the last full pass
}

func New(cfg Config) (*Store, error) {
	if cfg.ScrubPass < 0 {
		return nil, fmt.Errorf("scrubPass %v: want >= 0", cfg.ScrubPass)
	}
	if cfg.ScrubGap < 0 {
		return nil, fmt.Errorf("scrubGap %v: want >= 0", cfg.ScrubGap)
	}
	if !cfg.DisableScrub && cfg.ScrubPass == 0 {
		cfg.ScrubPass = DefaultScrubPass
	}
	if cfg.CleanupPass < 0 {
		return nil, fmt.Errorf("cleanupPass %v: want >= 0", cfg.CleanupPass)
	}
	if !cfg.DisableCleanup && cfg.CleanupPass == 0 {
		cfg.CleanupPass = DefaultCleanupPass
	}
	if cfg.MaxWrites < 0 {
		return nil, fmt.Errorf("maxWrites %d: want >= 0", cfg.MaxWrites)
	}
	if cfg.MaxWrites == 0 {
		cfg.MaxWrites = DefaultMaxWrites
	}
	if cfg.MaxReads < 0 {
		return nil, fmt.Errorf("maxReads %d: want >= 0", cfg.MaxReads)
	}
	if cfg.MaxReads == 0 {
		cfg.MaxReads = DefaultMaxReads
	}
	if cfg.MaxFlush < 0 {
		return nil, fmt.Errorf("maxFlush %d: want >= 0", cfg.MaxFlush)
	}
	if cfg.MaxFlush == 0 {
		cfg.MaxFlush = DefaultMaxFlush
	}
	if cfg.WriteBuf < 0 {
		return nil, fmt.Errorf("writeBuf %d: want >= 0", cfg.WriteBuf)
	}
	if cfg.WriteBuf == 0 {
		cfg.WriteBuf = DefaultWriteBuf
	}
	if cfg.WriteBuf < erasure.BlockSize {
		return nil, fmt.Errorf("writeBuf %d: want >= %d", cfg.WriteBuf, erasure.BlockSize)
	}
	if cfg.MaxWriteMem < 0 {
		return nil, fmt.Errorf("maxWriteMem %d: want >= 0", cfg.MaxWriteMem)
	}
	if cfg.MaxWriteMem == 0 {
		cfg.MaxWriteMem = max(DefaultMaxWriteMem, cfg.WriteBuf)
	}
	if cfg.MaxWriteMem < cfg.WriteBuf {
		return nil, fmt.Errorf("maxWriteMem %d: want >= writeBuf (%d)", cfg.MaxWriteMem, cfg.WriteBuf)
	}
	if cfg.MaxDirty < 0 {
		return nil, fmt.Errorf("maxDirty %d: want >= 0", cfg.MaxDirty)
	}
	if cfg.MaxDirty == 0 {
		cfg.MaxDirty = max(DefaultMaxDirty, cfg.WriteBuf)
	}
	if cfg.MaxDirty < cfg.WriteBuf {
		return nil, fmt.Errorf("maxDirty %d: want >= writeBuf (%d)", cfg.MaxDirty, cfg.WriteBuf)
	}
	cfg.WriteBuf &^= 4095
	if cfg.ReadBuf < 0 {
		return nil, fmt.Errorf("readBuf %d: want >= 0", cfg.ReadBuf)
	}
	if cfg.ReadBuf == 0 {
		cfg.ReadBuf = DefaultReadBuf
	}
	if cfg.ReadBuf < erasure.BlockSize {
		return nil, fmt.Errorf("readBuf %d: want >= %d", cfg.ReadBuf, erasure.BlockSize)
	}
	if cfg.MaxReadMem < 0 {
		return nil, fmt.Errorf("maxReadMem %d: want >= 0", cfg.MaxReadMem)
	}
	if cfg.MaxReadMem == 0 {
		cfg.MaxReadMem = max(DefaultMaxReadMem, cfg.ReadBuf)
	}
	if cfg.MaxReadMem < cfg.ReadBuf {
		return nil, fmt.Errorf("maxReadMem %d: want >= readBuf (%d)", cfg.MaxReadMem, cfg.ReadBuf)
	}
	cfg.ReadBuf &^= 4095
	if cfg.MaxDirtyFiles < 0 {
		return nil, fmt.Errorf("maxDirtyFiles %d: want >= 0", cfg.MaxDirtyFiles)
	}
	if cfg.MaxDirtyFiles == 0 {
		cfg.MaxDirtyFiles = DefaultMaxDirtyFiles
	}
	if cfg.MaxWriteRate < 0 {
		return nil, fmt.Errorf("maxWriteRate %d: want >= 0", cfg.MaxWriteRate)
	}
	if cfg.MaxReadRate < 0 {
		return nil, fmt.Errorf("maxReadRate %d: want >= 0", cfg.MaxReadRate)
	}
	if cfg.MaxWriteOps < 0 {
		return nil, fmt.Errorf("maxWriteOps %d: want >= 0", cfg.MaxWriteOps)
	}
	if cfg.MaxReadOps < 0 {
		return nil, fmt.Errorf("maxReadOps %d: want >= 0", cfg.MaxReadOps)
	}
	stores, err := cfg.DB.Stores(context.Background())
	if err != nil {
		return nil, err
	}
	known := map[db.UUID]bool{}
	for _, st := range stores {
		known[st.ID] = true
	}
	s := &Store{
		Config: cfg,
		disks:  map[db.UUID]*disk{},
		mux:    http.NewServeMux(),
		writePool: sync.Pool{New: func() any {
			b := make([]byte, cfg.WriteBuf+erasure.BlockSize+4)
			return &b
		}},
		readPool: sync.Pool{New: func() any {
			b := make([]byte, cfg.ReadBuf)
			return &b
		}},
	}
	for _, dir := range cfg.Dirs {
		id, err := storeID(dir)
		if err != nil {
			return nil, err
		}
		// cleanup would delete every shard on it
		if !known[id] && hasShards(dir) {
			log.Printf("skipping disk %s: store %s has shards but no stores row (wrong -keyspace or -cassandra, or a decommissioned disk), empty it to reuse it", dir, id)
			continue
		}
		d := &disk{
			id:         id,
			dir:        dir,
			writeSem:   make(chan struct{}, cfg.MaxWrites),
			readSem:    make(chan struct{}, cfg.MaxReads),
			bufs:       newBufBudget(cfg.MaxWriteMem),
			readBufs:   newBufBudget(cfg.MaxReadMem),
			wb:         newWriteback(dir, cfg.MaxDirty, cfg.MaxDirtyFiles, cfg.MaxFlush),
			writeLimit: shard.NewRateLimiter(cfg.MaxWriteRate),
			readLimit:  shard.NewRateLimiter(cfg.MaxReadRate),
			writeOps:   shard.NewRateLimiter(int64(cfg.MaxWriteOps)),
			readOps:    shard.NewRateLimiter(int64(cfg.MaxReadOps)),
		}
		s.disks[id] = d
		s.list = append(s.list, d)
	}
	if len(s.list) == 0 {
		return nil, errors.New("no usable disks")
	}
	s.mux.HandleFunc("PUT /v1/{store}/{file}/{shard}", s.put)
	s.mux.HandleFunc("GET /v1/{store}/{file}/{shard}", s.get)
	return s, nil
}

// Close drains pending writebacks on every disk after the HTTP server stops.
func (s *Store) Close() {
	for _, d := range s.list {
		d.wb.drain()
	}
}

func (s *Store) IDs() []db.UUID {
	var ids []db.UUID
	for _, d := range s.list {
		ids = append(ids, d.id)
	}
	return ids
}

// storeID reads the disk's ID, making one on first start.
func storeID(dir string) (db.UUID, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return db.UUID{}, err
	}
	path := filepath.Join(dir, "store_id")
	b, err := os.ReadFile(path)
	if err == nil {
		return db.ParseID(strings.TrimSpace(string(b)))
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return db.UUID{}, err
	}
	id, err := db.NewID()
	if err != nil {
		return id, err
	}
	return id, writeSync(path, []byte(id.String()+"\n"))
}

// hasShards reports whether dir holds any prefix dir.
func hasShards(dir string) bool {
	f, err := openDirNoAtime(dir)
	if err != nil {
		return false
	}
	defer f.Close()
	entries, _ := f.ReadDir(-1)
	for _, e := range entries {
		if _, ok := hexByte(e.Name()); ok && e.IsDir() {
			return true
		}
	}
	return false
}

func (d *disk) path(file db.UUID, shard int) string {
	id := file.String()
	return filepath.Join(d.dir, id[0:2], id[2:4], id+"."+strconv.Itoa(shard))
}

func (s *Store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	st := &metrics.Status{ResponseWriter: w, Sent: &s.sent}
	defer func() { s.requests.Add(r.Method, st.Code) }()
	w = st
	if r.Method == http.MethodPut {
		r = metrics.CountBody(r, &s.received)
	}
	if s.Token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+s.Token)) != 1 {
		http.Error(w, "bad token", http.StatusUnauthorized)
		return
	}
	s.mux.ServeHTTP(w, r)
}

func (s *Store) target(w http.ResponseWriter, r *http.Request) (*disk, string, bool) {
	sid, err1 := db.ParseID(r.PathValue("store"))
	fid, err2 := db.ParseID(r.PathValue("file"))
	k, err3 := strconv.Atoi(r.PathValue("shard"))
	if err1 != nil || err2 != nil || err3 != nil || k < 0 {
		http.Error(w, "bad shard path", http.StatusBadRequest)
		return nil, "", false
	}
	d := s.disks[sid]
	if d == nil {
		http.Error(w, "unknown store", http.StatusNotFound)
		return nil, "", false
	}
	if d.failed.Load() {
		http.Error(w, "disk failing its probe", http.StatusServiceUnavailable)
		return nil, "", false
	}
	return d, d.path(fid, k), true
}

type clientError struct{ err error }

func (e clientError) Error() string { return e.err.Error() }
func (e clientError) Unwrap() error { return e.err }

func (s *Store) putCharge(size int64) int64 {
	total := int64(len(shard.Magic)) + size
	minCharge := min(s.MaxWriteMem, max(int64(erasure.BlockSize), s.MaxWriteMem/256))
	return min(max(total, minCharge), s.WriteBuf)
}

// put answers before reading the body when it can't take the shard, so with
// Expect: 100-continue the serve hasn't sent any data yet.
func (s *Store) put(w http.ResponseWriter, r *http.Request) {
	d, path, ok := s.target(w, r)
	if !ok {
		return
	}
	size := r.ContentLength
	if size < 0 {
		http.Error(w, "Content-Length required", http.StatusLengthRequired)
		return
	}
	if size < 4 {
		http.Error(w, "shard too short", http.StatusBadRequest)
		return
	}
	free, total, err := diskSpace(d.dir)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	reserve := total * s.MinFree / 100
	if r.URL.Query().Has("repair") {
		reserve = 0
	}
	inflight := d.inflight.Add(size)
	defer d.inflight.Add(-size)
	if free-reserve < inflight {
		http.Error(w, "disk full", http.StatusInsufficientStorage)
		return
	}
	charge := s.putCharge(size)
	if !d.bufs.acquire(r.Context(), charge, busyWait) {
		if r.Context().Err() == nil {
			d.busy.Add(1)
			http.Error(w, "disk busy", http.StatusServiceUnavailable)
		}
		return
	}
	defer d.bufs.release(charge)
	allowed, err := d.writeOps.TryWait(r.Context(), 1, busyWait)
	if err != nil {
		return
	}
	if !allowed {
		d.busy.Add(1)
		http.Error(w, "disk busy", http.StatusServiceUnavailable)
		return
	}
	r.Body.Read(nil) // checks passed: 100 Continue now, creating the file can be slow
	if err := s.writeShard(r.Context(), d, path, r.Body, size, http.NewResponseController(w)); err != nil {
		code := http.StatusInternalServerError
		var ce clientError
		if errors.As(err, &ce) {
			code = http.StatusBadRequest
		}
		http.Error(w, err.Error(), code)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Store) writeShard(ctx context.Context, d *disk, path string, body io.Reader, size int64, rc *http.ResponseController) error {
	if size < 4 {
		return clientError{errors.New("shard too short")}
	}
	total := int64(len(shard.Magic)) + size
	if total <= s.WriteBuf {
		return s.writeShardSingle(ctx, d, path, body, size, total, rc)
	}
	return s.writeShardMulti(ctx, d, path, body, size, total, rc)
}

func (s *Store) writeShardSingle(ctx context.Context, d *disk, path string, body io.Reader, size, total int64, rc *http.ResponseController) error {
	// exact-sized slice (not writePool) so tiny PUTs stay within bufBudget's per-PUT charge
	buf := make([]byte, total)
	off := copy(buf, shard.Magic)
	var deadlineAt time.Time
	for left := size; left > 0; {
		n := int(min(left, int64(erasure.BlockSize+4)))
		if rc != nil {
			if now := time.Now(); now.Sub(deadlineAt) >= time.Second {
				rc.SetReadDeadline(now.Add(shard.Stall))
				deadlineAt = now
			}
		}
		if _, err := io.ReadFull(body, buf[off:off+n]); err != nil {
			return clientError{err}
		}
		if _, good := shard.Check(buf[off : off+n]); !good {
			return clientError{errors.New("bad CRC")}
		}
		off += n
		left -= int64(n)
	}
	var f *os.File
	err := func() error {
		if err := acquireSem(ctx, d.writeSem); err != nil {
			return err
		}
		defer func() { <-d.writeSem }()
		if err := d.writeLimit.Wait(ctx, total); err != nil {
			return err
		}
		// skip fallocate: delalloc gives one contiguous extent without unwritten-extent conversion
		var err error
		f, err = createTemp(path)
		if err != nil {
			return err
		}
		tmp := f.Name()
		if _, err := f.Write(buf); err != nil {
			f.Close()
			os.Remove(tmp)
			return err
		}
		syncFileRangeWrite(f, 0, total)
		if err := os.Rename(tmp, path); err != nil {
			f.Close()
			os.Remove(tmp)
			return err
		}
		return nil
	}()
	if err != nil {
		return err
	}
	buf = nil
	d.wb.add(f, 0, total)
	return nil
}

func (s *Store) writeShardMulti(ctx context.Context, d *disk, path string, body io.Reader, size, total int64, rc *http.ResponseController) error {
	bp := s.writePool.Get().(*[]byte)
	buf := *bp
	defer s.writePool.Put(bp)

	var (
		f       *os.File
		tmp     string
		ok      bool
		fileOff int64
		prevOff int64
		prevLen int64
	)
	defer func() {
		if f != nil {
			f.Close()
		}
		if !ok && tmp != "" {
			os.Remove(tmp)
		}
	}()

	multiWindow := s.WriteBuf
	if s.MaxDirty >= 2*s.WriteBuf {
		multiWindow = 2 * s.WriteBuf
	}
	drainTarget := max(0, s.MaxDirty-multiWindow)

	flush := func(n int, final bool) error {
		if f == nil && !final {
			if err := ctx.Err(); err != nil {
				return err
			}
			d.wb.drainTo(drainTarget)
		}
		if f != nil {
			if err := d.writeOps.Wait(ctx, 1); err != nil {
				return err
			}
		}
		var (
			wbFile  *os.File
			wbOff   int64
			wbBytes int64
		)
		err := func() error {
			if err := acquireSem(ctx, d.writeSem); err != nil {
				return err
			}
			defer func() { <-d.writeSem }()
			if err := d.writeLimit.Wait(ctx, int64(n)); err != nil {
				return err
			}
			if f == nil {
				var err error
				f, err = createTemp(path)
				if err != nil {
					return err
				}
				tmp = f.Name()
				if !final {
					preallocate(f, total)
				}
			}
			if _, err := f.Write(buf[:n]); err != nil {
				return err
			}
			if final {
				syncFileRangeWrite(f, fileOff, int64(n))
				if err := os.Rename(tmp, path); err != nil {
					return err
				}
				wbOff = fileOff
				if prevLen > 0 {
					wbOff = prevOff
				}
				wbBytes = fileOff + int64(n) - wbOff
				wbFile = f
				f = nil
				ok = true
				return nil
			}
			syncFileRangeWrite(f, fileOff, int64(n))
			if s.MaxDirty >= 2*s.WriteBuf {
				if prevLen > 0 {
					if err := syncFileRangeWait(f, prevOff, prevLen); err != nil {
						return err
					}
					dontNeedRange(f, prevOff, prevLen)
				}
				prevOff, prevLen = fileOff, int64(n)
			} else {
				if err := syncFileRangeWait(f, fileOff, int64(n)); err != nil {
					return err
				}
				dontNeedRange(f, fileOff, int64(n))
			}
			fileOff += int64(n)
			return nil
		}()
		if err != nil {
			return err
		}
		if wbFile != nil {
			d.wb.add(wbFile, wbOff, wbBytes)
		}
		return nil
	}

	buffered := copy(buf, shard.Magic)
	var deadlineAt time.Time
	for left := size; left > 0; {
		n := int(min(left, int64(erasure.BlockSize+4)))
		if rc != nil {
			if now := time.Now(); now.Sub(deadlineAt) >= time.Second {
				rc.SetReadDeadline(now.Add(shard.Stall))
				deadlineAt = now
			}
		}
		if _, err := io.ReadFull(body, buf[buffered:buffered+n]); err != nil {
			return clientError{err}
		}
		if _, good := shard.Check(buf[buffered : buffered+n]); !good {
			return clientError{errors.New("bad CRC")}
		}
		buffered += n
		left -= int64(n)
		// slack absorbs a short trailing block so 8 MiB shards land in two 4 MiB writes
		if int64(buffered) >= s.WriteBuf && int64(buffered)+left > int64(len(buf)) {
			aligned := buffered &^ 4095
			if err := flush(aligned, false); err != nil {
				return err
			}
			rem := buffered - aligned
			copy(buf[:rem], buf[aligned:buffered])
			buffered = rem
		}
	}
	return flush(buffered, true)
}

func createTemp(path string) (*os.File, error) {
	dir, base := filepath.Dir(path), filepath.Base(path)+".tmp-*"
	f, err := os.CreateTemp(dir, base)
	if !errors.Is(err, fs.ErrNotExist) {
		return f, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return os.CreateTemp(dir, base)
}

func create(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if !errors.Is(err, fs.ErrNotExist) {
		return f, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	return os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
}

func (s *Store) readCharge(n int64) int64 {
	minCharge := min(s.MaxReadMem, max(int64(erasure.BlockSize), s.MaxReadMem/256))
	return min(max(n, minCharge), s.ReadBuf)
}

func (s *Store) get(w http.ResponseWriter, r *http.Request) {
	d, path, ok := s.target(w, r)
	if !ok {
		return
	}
	rStart, rEndIncl, hasStart, hasEnd := parseRangeHint(r.Header.Get("Range"))
	var charge int64
	if r.Method != http.MethodHead {
		est := s.ReadBuf
		switch {
		case hasStart && hasEnd:
			if rEndIncl-rStart < est {
				est = rEndIncl - rStart + 1
			}
		case !hasStart && hasEnd:
			est = rEndIncl
		}
		charge = s.readCharge(est)
		if !d.readBufs.acquire(r.Context(), charge, readBusyWait) {
			if r.Context().Err() == nil {
				d.readBusy.Add(1)
				http.Error(w, "disk busy", http.StatusServiceUnavailable)
			}
			return
		}
		defer func() { d.readBufs.release(charge) }()
	}

	if err := d.readOps.Wait(r.Context(), 1); err != nil {
		return
	}
	if err := acquireSem(r.Context(), d.readSem); err != nil {
		return
	}
	f, err := openNoAtime(path)
	if err != nil {
		<-d.readSem
		if errors.Is(err, fs.ErrNotExist) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		<-d.readSem
		http.Error(w, fmt.Sprintf("not a shard file: %v", err), http.StatusInternalServerError)
		return
	}
	hdr := int64(len(shard.Magic))
	if st.Size() < hdr {
		<-d.readSem
		http.Error(w, fmt.Sprintf("not a shard file: %v", io.ErrUnexpectedEOF), http.StatusInternalServerError)
		return
	}
	size := st.Size() - hdr
	rangeStart, rangeEnd := int64(0), size
	switch {
	case hasStart && hasEnd:
		rangeStart = rStart
		if size > 0 {
			rangeEnd = min(rEndIncl, size-1) + 1
		}
	case hasStart:
		rangeStart = rStart
	case hasEnd:
		rangeStart = max(0, size-rEndIncl)
	}
	rem := max(int64(0), rangeEnd-rangeStart)
	if r.Method != http.MethodHead {
		if actual := s.readCharge(rem); actual < charge {
			d.readBufs.release(charge - actual)
			charge = actual
		}
	}

	var (
		bp        *[]byte
		buf       []byte
		bufOff    int64
		bufStart  int
		bufN      int
		totalRead int64
		readEnd   int64
		seqSet    bool
		evictedTo = (hdr + 4095) &^ 4095
	)
	defer func() {
		if bp != nil {
			s.readPool.Put(bp)
		}
	}()

	switch {
	case r.Method != http.MethodHead && rangeStart == 0 && rangeEnd > 0:
		// single syscall: check magic and pre-read the first chunk
		if rangeEnd >= 2*s.ReadBuf {
			sequential(f)
			seqSet = true
		} else if rangeEnd < s.ReadBuf {
			randomAccess(f)
		}
		initNeed := hdr + rangeEnd
		if rangeEnd >= erasure.BlockSize {
			bp = s.readPool.Get().(*[]byte)
			buf = *bp
		} else {
			buf = make([]byte, initNeed)
		}
		want := int(min(int64(len(buf)), initNeed))
		if want > 4096 && int64(want) < initNeed {
			want &^= 4095
		}
		n, rerr := io.ReadAtLeast(f, buf[:want], int(hdr))
		<-d.readSem
		if rerr != nil || string(buf[:hdr]) != shard.Magic {
			http.Error(w, fmt.Sprintf("not a shard file: %v", rerr), http.StatusInternalServerError)
			return
		}
		if err := d.readLimit.Wait(r.Context(), int64(n)); err != nil {
			return
		}
		bufStart = int(hdr)
		bufN = n
		totalRead = int64(n)
		readEnd = int64(n)
		evictedTo = 0
	case r.Method != http.MethodHead && rangeStart > 0 && rangeStart < size:
		// single seek: skip offset-0 magic (blocks are CRC32C-checked by reader, scrub checks magic)
		if rem >= 2*s.ReadBuf {
			sequential(f)
			seqSet = true
		} else {
			randomAccess(f)
		}
		if rem >= erasure.BlockSize {
			bp = s.readPool.Get().(*[]byte)
			buf = *bp
		} else {
			buf = make([]byte, rem)
		}
		want := int(min(int64(len(buf)), rem))
		fileOff := hdr + rangeStart
		if want > 4096 && int64(want) < rem {
			if aligned := int(((fileOff + int64(want)) &^ 4095) - fileOff); aligned > 0 {
				want = aligned
			}
		}
		n, rerr := f.ReadAt(buf[:want], fileOff)
		<-d.readSem
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			http.Error(w, rerr.Error(), http.StatusInternalServerError)
			return
		}
		if n > 0 {
			if err := d.readLimit.Wait(r.Context(), int64(n)); err != nil {
				return
			}
		}
		bufOff = rangeStart
		bufN = n
		totalRead = int64(n)
		readEnd = fileOff + int64(n)
		evictedTo = fileOff &^ 4095
	case r.Method != http.MethodHead && rangeStart >= size && size > 0:
		// out-of-range GET: let ServeContent answer 416 with zero data I/O
		<-d.readSem
	default:
		var magic [len(shard.Magic)]byte
		_, rerr := io.ReadFull(f, magic[:])
		<-d.readSem
		if rerr != nil || string(magic[:]) != shard.Magic {
			http.Error(w, fmt.Sprintf("not a shard file: %v", rerr), http.StatusInternalServerError)
			return
		}
	}

	evictAfter := s.WriteBuf
	if s.EvictReads {
		evictAfter = 0
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	cr := &chunkReader{
		SectionReader: io.NewSectionReader(f, hdr, size),
		ctx:           r.Context(),
		d:             d,
		f:             f,
		rc:            http.NewResponseController(w),
		pool:          &s.readPool,
		hdr:           hdr,
		size:          size,
		end:           rangeEnd,
		readBuf:       s.ReadBuf,
		evictAfter:    evictAfter,
		evictReads:    s.EvictReads,
		bp:            bp,
		buf:           buf,
		bufOff:        bufOff,
		bufStart:      bufStart,
		n:             bufN,
		totalRead:     totalRead,
		readEnd:       readEnd,
		evictedTo:     evictedTo,
		seqSet:        seqSet,
	}
	bp = nil
	defer cr.close()
	http.ServeContent(w, r, "", time.Time{}, cr)
}

func parseRangeHint(h string) (start, endIncl int64, hasStart, hasEnd bool) {
	if h == "" || strings.Contains(h, ",") {
		return 0, 0, false, false
	}
	spec, ok := strings.CutPrefix(h, "bytes=")
	if !ok {
		return 0, 0, false, false
	}
	a, b, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, false, false
	}
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	if a == "" {
		n, err := strconv.ParseInt(b, 10, 64)
		if err != nil || n <= 0 {
			return 0, 0, false, false
		}
		return 0, n, false, true
	}
	s, err := strconv.ParseInt(a, 10, 64)
	if err != nil || s < 0 {
		return 0, 0, false, false
	}
	if b == "" {
		return s, 0, true, false
	}
	e, err := strconv.ParseInt(b, 10, 64)
	if err != nil || e < s {
		return 0, 0, false, false
	}
	return s, e, true, true
}

type chunkReader struct {
	*io.SectionReader
	ctx        context.Context
	d          *disk
	f          *os.File
	rc         *http.ResponseController
	pool       *sync.Pool
	hdr        int64
	size       int64
	end        int64
	readBuf    int64
	evictAfter int64
	evictReads bool

	bp        *[]byte
	buf       []byte
	bufStart  int
	bufOff    int64
	n         int
	off       int64
	err       error
	totalRead int64
	readEnd   int64
	evictedTo int64
	seqSet    bool
	last      time.Time
}

func (cr *chunkReader) Seek(offset int64, whence int) (int64, error) {
	newOff, err := cr.SectionReader.Seek(offset, whence)
	if err == nil {
		cr.off = newOff
		cr.err = nil
		if cr.totalRead == 0 {
			cr.evictedTo = (cr.hdr + newOff + 4095) &^ 4095
		}
	}
	return newOff, err
}

func (cr *chunkReader) Read(p []byte) (int, error) {
	if now := time.Now(); now.Sub(cr.last) >= time.Second {
		cr.rc.SetWriteDeadline(now.Add(shard.Stall))
		cr.last = now
	}
	if cr.n > cr.bufStart && cr.off >= cr.bufOff && cr.off < cr.bufOff+int64(cr.n-cr.bufStart) {
		idx := cr.bufStart + int(cr.off-cr.bufOff)
		copied := copy(p, cr.buf[idx:cr.n])
		cr.off += int64(copied)
		if idx+copied == cr.n && cr.err != nil {
			err := cr.err
			cr.err = nil
			return copied, err
		}
		return copied, nil
	}
	if cr.err != nil {
		err := cr.err
		cr.err = nil
		return 0, err
	}
	if cr.off >= cr.size {
		return 0, io.EOF
	}
	rem := cr.end - cr.off
	if rem <= 0 {
		rem = cr.size - cr.off
	}
	if cr.buf == nil {
		if rem >= erasure.BlockSize {
			cr.bp = cr.pool.Get().(*[]byte)
			cr.buf = *cr.bp
		} else {
			cr.buf = make([]byte, rem)
		}
	}
	want := int(min(int64(len(cr.buf)), rem))
	fileOff := cr.hdr + cr.off
	if want > 4096 && int64(want) < rem {
		if aligned := int(((fileOff + int64(want)) &^ 4095) - fileOff); aligned > 0 {
			want = aligned
		}
	}
	if !cr.seqSet && rem >= 2*cr.readBuf {
		sequential(cr.f)
		cr.seqSet = true
	}
	if _, err := cr.SectionReader.Seek(cr.off, io.SeekStart); err != nil {
		return 0, err
	}
	if err := cr.d.readOps.Wait(cr.ctx, 1); err != nil {
		return 0, err
	}
	if err := acquireSem(cr.ctx, cr.d.readSem); err != nil {
		return 0, err
	}
	n, err := cr.SectionReader.Read(cr.buf[:want])
	<-cr.d.readSem
	if n > 0 {
		cr.totalRead += int64(n)
		cr.readEnd = max(cr.readEnd, fileOff+int64(n))
		if rerr := cr.d.readLimit.Wait(cr.ctx, int64(n)); rerr != nil {
			return 0, rerr
		}
		if cr.totalRead > cr.evictAfter {
			if alignedEnd := (fileOff + int64(n)) &^ 4095; alignedEnd > cr.evictedTo {
				dontNeedRange(cr.f, cr.evictedTo, alignedEnd-cr.evictedTo)
				cr.evictedTo = alignedEnd
			}
		}
		cr.bufStart = 0
		cr.bufOff = cr.off
		cr.n = n
		copied := copy(p, cr.buf[:n])
		cr.off += int64(copied)
		if copied < n {
			if err != nil && err != io.EOF {
				cr.err = err
			}
			return copied, nil
		}
		return copied, err
	}
	return 0, err
}

func (cr *chunkReader) close() {
	if cr.evictReads {
		if cr.totalRead > 0 {
			dontNeed(cr.f)
		}
	} else if cr.totalRead > cr.evictAfter {
		if cr.off >= cr.size {
			dontNeedRange(cr.f, cr.evictedTo, 0)
		} else if end := (cr.readEnd + 4095) &^ 4095; end > cr.evictedTo {
			dontNeedRange(cr.f, cr.evictedTo, end-cr.evictedTo)
		}
	}
	if cr.bp != nil {
		cr.pool.Put(cr.bp)
		cr.bp = nil
		cr.buf = nil
	}
}

func writeSync(path string, b []byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(b); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return f.Close()
}

// probeWrite overwrites a fixed 4 KiB file with fdatasync to avoid ext4 journal commits.
func probeWrite(path string) error {
	var buf [probeSize]byte
	copy(buf[:], time.Now().UTC().Format(time.RFC3339Nano))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if _, err := f.WriteAt(buf[:], 0); err != nil {
		return err
	}
	if st.Size() != probeSize {
		if err := f.Truncate(probeSize); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
	} else if err := fdatasync(f); err != nil {
		return err
	}
	dontNeed(f)
	return f.Close()
}

// Heartbeat beats every disk once.
func (s *Store) Heartbeat(ctx context.Context, addr string) {
	for _, d := range s.list {
		s.beat(ctx, d, addr)
	}
}

// beat probes disk d and updates its stores row. A disk failing the probe stops heartbeating.
func (s *Store) beat(ctx context.Context, d *disk, addr string) {
	free, err := s.probe(d)
	d.failed.Store(err != nil)
	if err != nil {
		log.Printf("disk %s (%s) failed its probe: %v", d.id, d.dir, err)
		return
	}
	if err := s.DB.Heartbeat(ctx, db.Store{ID: d.id, Addr: addr, Free: free, LastSeen: time.Now()}); err != nil {
		log.Printf("heartbeat %s: %v", d.id, err)
	}
}

// probe overwrites and fdatasyncs a fixed 4 KiB file and returns bytes left for uploads.
func (s *Store) probe(d *disk) (int64, error) {
	if err := probeWrite(filepath.Join(d.dir, "probe")); err != nil {
		return 0, err
	}
	free, total, err := diskSpace(d.dir)
	return max(0, free-total*s.MinFree/100-d.inflight.Load()), err
}

// CrashedSince is when shards may have been lost, if the machine rebooted after this store's
// last heartbeat: writes then were still in the page cache (30s writeback, a heartbeat a minute).
// Zero if it hasn't rebooted, a plain process restart keeps the page cache.
func (s *Store) CrashedSince(ctx context.Context) time.Time {
	stores, err := s.DB.Stores(ctx)
	if err != nil {
		log.Printf("crash check: %v", err)
		return time.Time{}
	}
	var last time.Time
	for _, st := range stores {
		if s.disks[st.ID] != nil && st.LastSeen.After(last) {
			last = st.LastSeen
		}
	}
	if boot, err := bootTime(); err != nil || last.IsZero() || boot.Before(last) {
		return time.Time{}
	}
	return last.Add(-2 * time.Minute)
}

// Run gives every disk its own loops, so a slow or stuck disk never holds up the others:
// a heartbeat every minute, paced scrub passes over ScrubPass with ScrubGap between them
// (resuming after a restart), and a cleanup spread over each day.
func (s *Store) Run(ctx context.Context, addr string) {
	since := s.CrashedSince(ctx) // before the first heartbeat replaces last_seen
	if !since.IsZero() {
		log.Printf("rebooted since the last heartbeat, checking shards written after %s", since.Format(time.RFC3339))
	}
	for _, d := range s.list {
		go func() {
			for ctx.Err() == nil {
				s.beat(ctx, d, addr)
				sleep(ctx, time.Minute)
			}
		}()
		if !since.IsZero() || !s.DisableScrub {
			go func() {
				if !since.IsZero() {
					if err := s.scrubDisk(ctx, d, pace{}, since); err != nil {
						log.Printf("crash check %s: %v", d.dir, err)
					}
				}
				if !s.DisableScrub {
					s.scrubLoop(ctx, d)
				}
			}()
		}
		if !s.DisableCleanup {
			go func() {
				for ctx.Err() == nil {
					start := time.Now()
					if err := s.cleanDisk(ctx, d, s.CleanupPass); err != nil {
						log.Printf("cleanup %s: %v", d.dir, err)
					}
					sleep(ctx, time.Until(start.Add(s.CleanupPass)))
				}
			}()
		}
	}
	<-ctx.Done()
}

func sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
