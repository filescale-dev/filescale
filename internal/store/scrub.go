package store

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"filescale/internal/db"
	"filescale/internal/erasure"
	"filescale/internal/shard"
)

// young is how long a file or index row may lack its counterpart, an upload may still be committing.
const young = 24 * time.Hour

// Cleanup deletes shard files older than 24h that have no shards_by_store row, every disk at full speed.
func (s *Store) Cleanup(ctx context.Context) error {
	for _, d := range s.list {
		if err := s.cleanDisk(ctx, d, 0); err != nil {
			return err
		}
	}
	return nil
}

// cleanDisk goes through d one prefix dir and its bucket at a time, spread evenly over pass
// (bucket b starts b/65,536 of the way in), 0 = full speed.
func (s *Store) cleanDisk(ctx context.Context, d *disk, pass time.Duration) error {
	err := d.walk(ctx, pass, func(bucket int, dir string, names []string) error {
		rows, err := s.DB.Shards(ctx, d.id, bucket)
		if err != nil { // skip it, the next pass retries
			log.Printf("cleanup %s bucket %d: %v", d.dir, bucket, err)
			return ctx.Err()
		}
		keep := map[db.UUID]bool{}
		for _, r := range rows {
			keep[r.FileID] = true
		}
		var gone []string // old shard files without a row
		for _, name := range names {
			if id, _, ok := parseName(name); ok && keep[id] {
				continue
			}
			path := filepath.Join(dir, name)
			if err := d.readOps.Wait(ctx, 1); err != nil {
				return err
			}
			if err := acquireSem(ctx, d.readSem); err != nil {
				return err
			}
			st, err := os.Stat(path)
			<-d.readSem
			if err == nil && time.Since(st.ModTime()) > young {
				gone = append(gone, path)
			}
		}
		if len(gone) == 0 {
			return ctx.Err()
		}
		rows, err = s.DB.Shards(db.All(ctx), d.id, bucket)
		if err != nil {
			log.Printf("cleanup %s bucket %d: %v", d.dir, bucket, err)
			return ctx.Err()
		}
		if len(rows) == 0 && len(gone) > 1 { // a disk in use: metadata missing, not garbage
			log.Printf("cleanup %s bucket %d: %d old shards and no rows, skipped", d.dir, bucket, len(gone))
			return ctx.Err()
		}
		for _, r := range rows {
			keep[r.FileID] = true
		}
		for i, path := range gone {
			if id, _, _ := parseName(filepath.Base(path)); keep[id] {
				continue
			}
			log.Printf("cleanup: removing %s", path)
			if err := d.writeOps.Wait(ctx, 1); err != nil {
				return err
			}
			if err := acquireSem(ctx, d.writeSem); err != nil {
				return err
			}
			rerr := os.Remove(path)
			<-d.writeSem
			if rerr == nil {
				d.removed.Add(1)
			}
			if pass > 0 && i+1 < len(gone) {
				sleep(ctx, 10*time.Millisecond)
				if err := ctx.Err(); err != nil {
					return err
				}
			}
		}
		return ctx.Err()
	})
	if err == nil {
		d.cleaned.Store(time.Now().UnixNano())
	}
	return err
}

// Default scrub and cleanup pacing.
const (
	DefaultScrubPass   = 28 * 24 * time.Hour
	DefaultScrubGap    = 24 * time.Hour
	DefaultCleanupPass = 24 * time.Hour
)

// Scrub goes through every index row of this store's disks: rebuilds bad blocks, and
// whole shards a crash lost before writeback, from the file's other shards, and drops
// orphaned rows. Rows, not files, so a missing file is found too. Disks run in parallel,
// paced = each spreads its buckets over ScrubPass, else full speed. Rows written before since are skipped.
func (s *Store) Scrub(ctx context.Context, paced bool, since time.Time) error {
	errs := make([]error, len(s.list))
	var wg sync.WaitGroup
	for i, d := range s.list {
		wg.Go(func() {
			p := pace{}
			if paced {
				p = pace{start: time.Now(), pass: s.ScrubPass}
			}
			if err := s.scrubDisk(ctx, d, p, since); err != nil {
				errs[i] = fmt.Errorf("disk %s: %w", d.dir, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// pace spreads a scrub over its buckets: bucket b is due at start + pass × b/65,536.
// By bucket, not by bytes: file_ids are random, so a disk's shards spread evenly over the
// buckets, and the pass takes the same time however much the disk holds (a disk shared with
// other data can't make it read faster).
type pace struct {
	start time.Time
	pass  time.Duration  // 0 = full speed
	next  int            // first bucket to scrub
	save  func(next int) // records progress every 256 buckets, nil = don't
}

func bucketOffset(pass time.Duration, b int) time.Duration {
	return pass/db.Buckets*time.Duration(b) + pass%db.Buckets*time.Duration(b)/db.Buckets
}

// scrubDisk scrubs one disk's buckets from p.next on, see pace.
func (s *Store) scrubDisk(ctx context.Context, d *disk, p pace, since time.Time) error {
	buf := make([]byte, erasure.BlockSize+4)
	br := bufio.NewReaderSize(nil, int(s.ReadBuf))
	var failed int
	var first error
	for b := p.next; b < db.Buckets; b++ {
		if p.pass > 0 {
			sleep(ctx, time.Until(p.start.Add(bucketOffset(p.pass, b))))
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rows, err := s.DB.Shards(ctx, d.id, b)
		if err != nil {
			log.Printf("scrub %s bucket %d: %v", d.dir, b, err)
			failed++
			if first == nil {
				first = err
			}
		}
		for _, row := range rows {
			if row.Written.Before(since) {
				continue
			}
			if _, err := s.scrubShard(ctx, d, row, buf, br); err != nil {
				log.Printf("scrub %s shard %d: %v", row.FileID, row.Index, err)
			}
		}
		if p.save != nil && (b+1)%256 == 0 && b+1 < db.Buckets {
			p.save(b + 1)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if failed > 0 {
		return fmt.Errorf("failed buckets: %d, first: %w", failed, first)
	}
	if since.IsZero() { // a whole pass, not a crash check
		d.scrubbed.Store(time.Now().UnixNano())
	}
	return nil
}

// scrubState is a disk's paced scrub progress, kept in <dir>/scrub so a restart resumes
// the pass where it was instead of starting over.
type scrubState struct {
	start time.Time // bucket b is due at start + pass × b/65,536
	next  int       // first bucket not scrubbed yet in this pass
	last  time.Time // end of the last whole pass, zero = none yet
}

// loadScrub reads d's scrub progress, a fresh pass from now if there's none (or it's unreadable).
// Rebased to now when behind or past the configured pass/gap (downtime or changed flags).
func loadScrub(d *disk, pass, gap time.Duration) scrubState {
	now := time.Now()
	st := scrubState{start: now}
	b, err := os.ReadFile(filepath.Join(d.dir, "scrub"))
	if err == nil {
		var start, last int64
		var next int
		if _, err := fmt.Sscan(string(b), &start, &next, &last); err != nil || next < 0 || next > db.Buckets {
			log.Printf("scrub %s: unreadable progress %q, starting a new pass", d.dir, b)
		} else {
			st = scrubState{start: time.Unix(0, start), next: next}
			if last > 0 {
				st.last = time.Unix(0, last)
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		log.Printf("scrub %s: %v, starting a new pass", d.dir, err)
	}
	off := bucketOffset(pass, st.next)
	if behind := now.Add(-off); behind.After(st.start) {
		st.start = behind
	} else if st.next > 0 {
		if step := max(bucketOffset(pass, 1), time.Nanosecond); st.start.Add(off).After(now.Add(step)) {
			st.start = behind
		}
	} else if limit := now.Add(gap); st.start.After(limit) {
		st.start = limit
	}
	if !st.last.IsZero() {
		d.scrubbed.Store(st.last.UnixNano())
	}
	return st
}

// saveScrub records d's scrub progress. A failed write only costs resuming, it's logged.
func saveScrub(d *disk, st scrubState) {
	var last int64
	if !st.last.IsZero() {
		last = st.last.UnixNano()
	}
	path := filepath.Join(d.dir, "scrub")
	err := os.WriteFile(path+".tmp", fmt.Appendf(nil, "%d %d %d\n", st.start.UnixNano(), st.next, last), 0o644)
	if err == nil {
		err = os.Rename(path+".tmp", path)
	}
	if err != nil {
		log.Printf("scrub %s: saving progress: %v", d.dir, err)
	}
}

// scrubLoop scrubs d forever, paced passes with ScrubGap between them, resuming a pass after a restart.
func (s *Store) scrubLoop(ctx context.Context, d *disk) {
	st := loadScrub(d, s.ScrubPass, s.ScrubGap)
	for ctx.Err() == nil {
		p := pace{start: st.start, pass: s.ScrubPass, next: st.next, save: func(next int) {
			st.next = next
			saveScrub(d, st)
		}}
		if err := s.scrubDisk(ctx, d, p, time.Time{}); err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("scrub %s: %v", d.dir, err)
		}
		now := time.Now()
		st = scrubState{start: now.Add(s.ScrubGap), last: st.last}
		if last := d.scrubbed.Load(); last > 0 {
			st.last = time.Unix(0, last)
		}
		saveScrub(d, st)
	}
}

type diskSeqReader struct {
	ctx context.Context
	d   *disk
	f   *os.File
}

func (r *diskSeqReader) Read(p []byte) (int, error) {
	if err := r.d.readOps.Wait(r.ctx, 1); err != nil {
		return 0, err
	}
	if err := acquireSem(r.ctx, r.d.readSem); err != nil {
		return 0, err
	}
	n, err := r.f.Read(p)
	<-r.d.readSem
	if n > 0 {
		if rerr := r.d.readLimit.Wait(r.ctx, int64(n)); rerr != nil {
			return 0, rerr
		}
	}
	return n, err
}

func (s *Store) scrubShard(ctx context.Context, d *disk, row db.Shard, buf []byte, br *bufio.Reader) (int64, error) {
	f, err := s.DB.File(ctx, row.Name)
	if err != nil {
		return 0, err
	}
	if f != nil {
		if err := f.CheckLayout(); err != nil {
			return 0, fmt.Errorf("corrupt metadata for %s: %w", row.Name, err)
		}
	}
	k := row.Index
	orphan := func(f *db.File) bool {
		if f == nil || k < 0 {
			return true
		}
		i := f.PartOf(row.FileID)
		if i < 0 {
			return true
		}
		p := f.Part(i)
		return k >= len(p.Stores) || p.Stores[k] != d.id
	}
	if orphan(f) {
		if time.Since(row.Written) <= young {
			return 0, nil
		}
		// a replica without the file row yet would have a live shard look orphaned
		if f, err = s.DB.File(db.All(ctx), row.Name); err != nil {
			return 0, err
		}
		if f != nil {
			if err := f.CheckLayout(); err != nil {
				return 0, fmt.Errorf("corrupt metadata for %s: %w", row.Name, err)
			}
		}
		if orphan(f) {
			log.Printf("scrub: dropping orphan row %s on %s", row.FileID, d.id)
			if err := s.DB.DeleteShard(ctx, d.id, row.FileID); err != nil {
				return 0, err
			}
			d.orphans.Add(1)
			return 0, nil
		}
	}
	f = f.Part(f.PartOf(row.FileID))
	path := d.path(row.FileID, k)
	l := erasure.Layout{Size: f.Size, Data: f.DataShards}
	hdr := int64(len(shard.Magic))
	if err := d.readOps.Wait(ctx, 1); err != nil {
		return 0, err
	}
	if err := acquireSem(ctx, d.readSem); err != nil {
		return 0, err
	}
	file, err := openNoAtime(path)
	var st fs.FileInfo
	if err == nil {
		st, _ = file.Stat()
	}
	<-d.readSem
	if errors.Is(err, fs.ErrNotExist) {
		log.Printf("scrub: %s is missing, rebuilding it", path)
		d.missing.Add(1)
		if err := s.rebuildMissing(ctx, d, path, f, k, l); err != nil {
			return 0, err
		}
		d.blocks.Add(l.Stripes())
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if st != nil && st.Size() >= 2*s.ReadBuf {
		sequential(file)
	}
	dr := &diskSeqReader{ctx: ctx, d: d, f: file}
	br.Reset(dr)
	var magic [len(shard.Magic)]byte
	_, merr := io.ReadFull(br, magic[:])
	badMagic := merr != nil || string(magic[:]) != shard.Magic
	if merr != nil {
		if ctx.Err() != nil {
			file.Close()
			return 0, ctx.Err()
		}
		_, _ = file.Seek(hdr, io.SeekStart)
		br.Reset(dr)
	}
	var bad []int64
	var read int64
	stripes := l.Stripes()
	for st := range stripes {
		n := l.BlockLen(st) + 4
		got, rerr := io.ReadFull(br, buf[:n])
		read += int64(got)
		if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
			for rest := st; rest < stripes; rest++ {
				bad = append(bad, rest)
			}
			break
		}
		if rerr != nil {
			if ctx.Err() != nil {
				file.Close()
				return read, ctx.Err()
			}
			bad = append(bad, st)
			_, _ = file.Seek(hdr+l.BlockOffset(st+1), io.SeekStart)
			br.Reset(dr)
			continue
		}
		if _, ok := shard.Check(buf[:n]); !ok {
			bad = append(bad, st)
		}
	}
	if !badMagic && len(bad) == 0 {
		dontNeed(file)
		file.Close()
		return read, nil
	}
	file.Close()
	rw, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return read, err
	}
	defer rw.Close()
	if badMagic {
		if err := acquireSem(ctx, d.writeSem); err != nil {
			return read, err
		}
		_, werr := rw.WriteAt([]byte(shard.Magic), 0)
		if werr == nil {
			werr = syncFileRangeWait(rw, 0, hdr)
		}
		<-d.writeSem
		if werr != nil {
			return read, werr
		}
	}
	if len(bad) > 0 {
		if err := s.rebuild(ctx, d, rw, f, k, bad); err != nil {
			return read, err
		}
		d.blocks.Add(int64(len(bad)))
	}
	dontNeed(rw)
	return read, nil
}

func (s *Store) storeAddrs(ctx context.Context, f *db.File) ([]string, error) {
	stores, err := s.DB.Stores(ctx)
	if err != nil {
		return nil, err
	}
	addr := map[db.UUID]string{}
	for _, st := range stores {
		addr[st.ID] = st.Addr
	}
	addrs := make([]string, len(f.Stores))
	for i, id := range f.Stores {
		addrs[i] = addr[id]
	}
	return addrs, nil
}

type rebuildStream struct {
	r   *shard.Reader
	k   int
	st  int64
	end int64
	cur []byte
	crc [4]byte
	rem []byte
}

func (rs *rebuildStream) Read(p []byte) (int, error) {
	if len(rs.cur) == 0 && len(rs.rem) == 0 {
		if rs.st > rs.end {
			return 0, io.EOF
		}
		b, err := rs.r.Block(rs.st, rs.k)
		if err != nil {
			return 0, err
		}
		rs.st++
		binary.LittleEndian.PutUint32(rs.crc[:], shard.CRC(b))
		rs.cur = b
		rs.rem = rs.crc[:]
	}
	n := copy(p, rs.cur)
	rs.cur = rs.cur[n:]
	if len(rs.cur) == 0 && len(rs.rem) > 0 && n < len(p) {
		m := copy(p[n:], rs.rem)
		rs.rem = rs.rem[m:]
		n += m
	}
	return n, nil
}

func (s *Store) rebuildMissing(ctx context.Context, d *disk, path string, f *db.File, k int, l erasure.Layout) error {
	addrs, err := s.storeAddrs(ctx, f)
	if err != nil {
		return err
	}
	r, err := shard.NewReader(ctx, s.Client, f, addrs, 0, l.Stripes()-1)
	if err != nil {
		return err
	}
	defer r.Close()
	r.Bad(k)
	rs := &rebuildStream{r: r, k: k, end: l.Stripes() - 1}
	return s.writeShard(ctx, d, path, rs, l.ShardSize(), nil)
}

// rebuild rewrites bad blocks of shard k in place from the file's other shards,
// one reader per run of consecutive bad blocks.
func (s *Store) rebuild(ctx context.Context, d *disk, file *os.File, f *db.File, k int, bad []int64) error {
	addrs, err := s.storeAddrs(ctx, f)
	if err != nil {
		return err
	}
	l := erasure.Layout{Size: f.Size, Data: f.DataShards}
	for i := 0; i < len(bad); {
		j := i + 1
		for j < len(bad) && bad[j] == bad[j-1]+1 {
			j++
		}
		if err := s.rebuildBlocks(ctx, d, file, f, addrs, k, bad[i], bad[j-1], l); err != nil {
			return err
		}
		log.Printf("scrub: rebuilt blocks %d-%d of %s shard %d", bad[i], bad[j-1], f.ID, k)
		i = j
	}
	return nil
}

func (s *Store) rebuildBlocks(ctx context.Context, d *disk, file *os.File, f *db.File, addrs []string, k int, first, last int64, l erasure.Layout) error {
	r, err := shard.NewReader(ctx, s.Client, f, addrs, first, last)
	if err != nil {
		return err
	}
	defer r.Close()
	r.Bad(k)
	bp := s.writePool.Get().(*[]byte)
	buf := *bp
	defer s.writePool.Put(bp)

	chunkOff := int64(len(shard.Magic)) + l.BlockOffset(first)
	buffered := 0
	flush := func() error {
		if buffered == 0 {
			return nil
		}
		if err := d.writeOps.Wait(ctx, 1); err != nil {
			return err
		}
		if err := acquireSem(ctx, d.writeSem); err != nil {
			return err
		}
		defer func() { <-d.writeSem }()
		if err := d.writeLimit.Wait(ctx, int64(buffered)); err != nil {
			return err
		}
		if _, err := file.WriteAt(buf[:buffered], chunkOff); err != nil {
			return err
		}
		if err := syncFileRangeWait(file, chunkOff, int64(buffered)); err != nil {
			return err
		}
		chunkOff += int64(buffered)
		buffered = 0
		return nil
	}
	for st := first; st <= last; st++ {
		b, err := r.Block(st, k)
		if err != nil {
			return err
		}
		need := len(b) + 4
		if buffered+need > len(buf) {
			if err := flush(); err != nil {
				return err
			}
		}
		copy(buf[buffered:], b)
		binary.LittleEndian.PutUint32(buf[buffered+len(b):], shard.CRC(b))
		buffered += need
	}
	return flush()
}

func readDirNoAtime(dir string) ([]os.DirEntry, error) {
	f, err := openDirNoAtime(dir)
	if err != nil {
		return nil, err
	}
	entries, err := f.ReadDir(-1)
	f.Close()
	if err != nil {
		return nil, err
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return entries, nil
}

func (d *disk) readDir(ctx context.Context, dir string) ([]os.DirEntry, error) {
	if err := d.readOps.Wait(ctx, 1); err != nil {
		return nil, err
	}
	if err := acquireSem(ctx, d.readSem); err != nil {
		return nil, err
	}
	entries, err := readDirNoAtime(dir)
	<-d.readSem
	return entries, err
}

// walk calls fn for every prefix dir that holds files, pacing every leaf dir over pass.
func (d *disk) walk(ctx context.Context, pass time.Duration, fn func(bucket int, dir string, names []string) error) error {
	start := time.Now()
	tops, err := d.readDir(ctx, d.dir)
	if err != nil {
		return err
	}
	for _, a := range tops {
		hi, ok := hexByte(a.Name())
		if !ok || !a.IsDir() {
			continue
		}
		subs, err := d.readDir(ctx, filepath.Join(d.dir, a.Name()))
		if err != nil {
			return err
		}
		for _, b := range subs {
			lo, ok := hexByte(b.Name())
			if !ok || !b.IsDir() {
				continue
			}
			bucket := hi<<8 | lo
			if pass > 0 {
				sleep(ctx, time.Until(start.Add(bucketOffset(pass, bucket))))
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			dir := filepath.Join(d.dir, a.Name(), b.Name())
			if err := d.readOps.Wait(ctx, 1); err != nil {
				return err
			}
			if err := acquireSem(ctx, d.readSem); err != nil {
				return err
			}
			lf, err := openDirNoAtime(dir)
			var names []string
			if err == nil {
				names, err = lf.Readdirnames(-1)
				lf.Close()
			}
			<-d.readSem
			if err != nil {
				return err
			}
			if len(names) == 0 {
				continue
			}
			if err := fn(bucket, dir, names); err != nil {
				return err
			}
		}
	}
	return nil
}

func hexByte(s string) (int, bool) {
	if len(s) != 2 {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 16, 8)
	return int(v), err == nil
}

// parseName splits "<file_id>.<shard>".
func parseName(name string) (db.UUID, int, bool) {
	id, k, ok := strings.Cut(name, ".")
	if !ok {
		return db.UUID{}, 0, false
	}
	fid, err1 := db.ParseID(id)
	n, err2 := strconv.Atoi(k)
	return fid, n, err1 == nil && err2 == nil
}
