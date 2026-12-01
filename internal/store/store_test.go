package store

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"filescale/internal/db"
	"filescale/internal/erasure"
	"filescale/internal/metrics"
	"filescale/internal/shard"
)

// metric is one series' value in what write produces, -1 if it's missing.
func metric(write func(*metrics.Writer), series string) float64 {
	var b strings.Builder
	write(metrics.NewWriter(&b))
	for _, line := range strings.Split(b.String(), "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			f, _ := strconv.ParseFloat(v, 64)
			return f
		}
	}
	return -1
}

// diskLabels are d's labels in the store's metrics.
func diskLabels(d *disk) string { return fmt.Sprintf(`{store="%s",dir="%s"}`, d.id, d.dir) }

const token = "t0ken"

func TestPutGet(t *testing.T) {
	s, srv, _ := newStore(t, 5)
	fid := newID(t)
	stream := blocks(random(100_000))
	u := shardURL(srv, s.IDs()[0], fid, 3)
	if code, b := do(t, "PUT", u, stream); code != http.StatusCreated {
		t.Fatalf("PUT: %d %s", code, b)
	}
	if code, b := do(t, "GET", u, nil); code != http.StatusOK || !bytes.Equal(b, stream) {
		t.Errorf("GET: %d, %d bytes, want %d", code, len(b), len(stream))
	}
	second := erasure.BlockSize + 4
	if code, b := do(t, "GET", u, nil, "Range", fmt.Sprintf("bytes=%d-", second)); code != http.StatusPartialContent || !bytes.Equal(b, stream[second:]) {
		t.Errorf("GET second block: %d, %d bytes", code, len(b))
	}
	onDisk, err := os.ReadFile(s.list[0].path(fid, 3))
	if err != nil || !bytes.Equal(onDisk, append([]byte(shard.Magic), stream...)) {
		t.Errorf("shard file isn't magic + block stream: %v", err)
	}
	for series, want := range map[string]int{
		`filescale_requests_total{method="PUT",code="201"}`:     1,
		`filescale_requests_total{method="GET",code="200"}`:     1,
		`filescale_requests_total{method="GET",code="206"}`:     1,
		`filescale_received_bytes_total`:                        len(stream),
		`filescale_sent_bytes_total`:                            2*len(stream) - second,
		"filescale_disk_inflight_bytes" + diskLabels(s.list[0]): 0,
		"filescale_disk_failed" + diskLabels(s.list[0]):         0,
	} {
		if got := metric(s.Metrics, series); got != float64(want) {
			t.Errorf("%s = %v, want %d", series, got, want)
		}
	}
	if metric(s.Metrics, "filescale_disk_free_bytes"+diskLabels(s.list[0])) <= 0 {
		t.Error("no free bytes reported")
	}
}

func TestPutRejects(t *testing.T) {
	s, srv, _ := newStore(t, 5)
	sid, fid := s.IDs()[0], newID(t)
	u := shardURL(srv, sid, fid, 0)
	path := s.list[0].path(fid, 0)
	stream := blocks(random(1000))

	if code, _ := do(t, "PUT", u, stream, "Authorization", ""); code != http.StatusUnauthorized {
		t.Errorf("no token: %d", code)
	}
	if code, _ := do(t, "PUT", shardURL(srv, newID(t), fid, 0), stream); code != http.StatusNotFound {
		t.Errorf("unknown store: %d", code)
	}
	if code, _ := do(t, "PUT", srv.URL+"/v1/x/y/z", stream); code != http.StatusBadRequest {
		t.Errorf("bad path: %d", code)
	}
	if code, _ := do(t, "PUT", u, []byte{1, 2}); code != http.StatusBadRequest {
		t.Errorf("2-byte shard: %d", code)
	}
	bad := bytes.Clone(stream)
	bad[10] ^= 1
	if code, _ := do(t, "PUT", u, bad); code != http.StatusBadRequest || exists(path) {
		t.Errorf("bad CRC: %d, file left behind: %v", code, exists(path))
	}

	req, _ := http.NewRequest("PUT", u, io.NopCloser(bytes.NewReader(stream))) // unknown length, sent chunked
	req.Header.Set("Authorization", "Bearer "+token)
	if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != http.StatusLengthRequired {
		t.Errorf("chunked: %v, %v", resp, err)
	}

	req, _ = http.NewRequest("PUT", u, bytes.NewReader(stream))
	req.ContentLength += 100 // the body ends early
	req.Header.Set("Authorization", "Bearer "+token)
	if resp, err := http.DefaultClient.Do(req); err == nil {
		t.Errorf("cut-off body: %s", resp.Status)
	}
	waitFor(t, "cut-off shard removed", func() bool { return !exists(path) })

	// A failed overwrite must leave an existing live shard intact.
	if code, b := do(t, "PUT", u, stream); code != http.StatusCreated {
		t.Fatalf("PUT good: %d %s", code, b)
	}
	if code, _ := do(t, "PUT", u, bad); code != http.StatusBadRequest {
		t.Fatalf("bad overwrite: %d", code)
	}
	if code, b := do(t, "GET", u, nil); code != http.StatusOK || !bytes.Equal(b, stream) {
		t.Errorf("live shard damaged after failed overwrite: %d, %d bytes", code, len(b))
	}
}

// A serve that stops sending mid-shard is dropped at the stall timer, its partial shard removed.
func TestPutStalledClient(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out the stall timer")
	}
	s, srv, _ := newStore(t, 5)
	fid := newID(t)
	stream := blocks(random(100_000))
	c, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	start := time.Now()
	fmt.Fprintf(c, "PUT /v1/%s/%s/0 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\n\r\n",
		s.IDs()[0], fid, token, len(stream))
	c.Write(stream[:1000]) // then nothing, the connection stays up
	c.SetReadDeadline(time.Now().Add(shard.Stall + 15*time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if took := time.Since(start); resp.StatusCode != http.StatusBadRequest || took < shard.Stall-time.Second {
		t.Errorf("%s after %v, want 400 at the stall timer", resp.Status, took)
	}
	if exists(s.list[0].path(fid, 0)) {
		t.Error("partial shard left behind")
	}
}

// Run heartbeats every disk at once and stops with its context.
func TestRun(t *testing.T) {
	s, _, m := newStore(t, 5)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.Run(ctx, "10.0.0.1:8081")
		close(done)
	}()
	waitFor(t, "first heartbeat", func() bool {
		stores, _ := m.Stores(context.Background())
		return len(stores) == 1 && stores[0].Addr == "10.0.0.1:8081"
	})
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run kept going after its context ended")
	}
}

func TestMinFree(t *testing.T) {
	s, srv, _ := newStore(t, 100)
	u := shardURL(srv, s.IDs()[0], newID(t), 0)
	if code, _ := do(t, "PUT", u, blocks(random(10))); code != http.StatusInsufficientStorage {
		t.Errorf("upload into the reserve: %d", code)
	}
	if code, _ := do(t, "PUT", u+"?repair=1", blocks(random(10))); code != http.StatusCreated {
		t.Errorf("repair into the reserve: %d", code)
	}
}

// Early answers reach a client that waits for 100 Continue before sending the body, as the serve
// does: an answer that first waited to read the body would never come.
func TestPutRejectsBeforeContinue(t *testing.T) {
	s, srv, _ := newStore(t, 100)
	u := shardURL(srv, s.IDs()[0], newID(t), 0)
	for _, tt := range []struct {
		url, auth string
		code      int
	}{
		{u, "Bearer " + token, http.StatusInsufficientStorage},
		{u, "Bearer wrong", http.StatusUnauthorized},
		{shardURL(srv, newID(t), newID(t), 0), "Bearer " + token, http.StatusNotFound},
	} {
		if code := expectPut(t, tt.url, 1<<20, "Authorization", tt.auth); code != tt.code {
			t.Errorf("PUT %s with %q: %d, want %d", tt.url, tt.auth, code, tt.code)
		}
	}
}

// expectPut sends a PUT with Expect: 100-continue and a body that never comes,
// and returns the status, 0 if none came within 2s.
func expectPut(t *testing.T, url string, size int64, hdr ...string) int {
	t.Helper()
	pr, pw := io.Pipe()
	defer pw.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "PUT", url, pr)
	req.ContentLength = size
	req.Header.Set("Expect", "100-continue")
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	c := &http.Client{Transport: &http.Transport{ExpectContinueTimeout: time.Minute}}
	resp, err := c.Do(req)
	if err != nil {
		t.Logf("PUT %s: %v", url, err)
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

func TestHeartbeat(t *testing.T) {
	s, srv, m := newStore(t, 5)
	ctx := context.Background()
	s.Heartbeat(ctx, "10.0.0.1:8081")
	stores, _ := m.Stores(ctx)
	if len(stores) != 1 || stores[0].ID != s.IDs()[0] || stores[0].Addr != "10.0.0.1:8081" || time.Since(stores[0].LastSeen) > time.Minute {
		t.Fatalf("stores = %+v", stores)
	}

	// a disk that fails its probe stops heartbeating and refuses shards
	seen := stores[0].LastSeen
	os.RemoveAll(s.list[0].dir)
	s.Heartbeat(ctx, "10.0.0.1:8081")
	if stores, _ := m.Stores(ctx); !stores[0].LastSeen.Equal(seen) {
		t.Error("failed disk still heartbeats")
	}
	if code, _ := do(t, "PUT", shardURL(srv, s.IDs()[0], newID(t), 0), blocks(random(10))); code != http.StatusServiceUnavailable {
		t.Errorf("PUT to a failed disk: %d", code)
	}
}

func TestCleanup(t *testing.T) {
	s, _, m := newStore(t, 5)
	d := s.list[0]
	ctx := context.Background()
	old := time.Now().Add(-25 * time.Hour)
	orphanOld := writeShardFile(t, d, newID(t), 0, old)
	orphanYoung := writeShardFile(t, d, newID(t), 0, time.Now())
	keptID := newID(t)
	kept := writeShardFile(t, d, keptID, 2, old)
	m.PutShard(ctx, db.Shard{StoreID: d.id, FileID: keptID, Index: 2, Name: "kept"})

	if err := s.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	if exists(orphanOld) {
		t.Error("old orphan not removed")
	}
	if !exists(orphanYoung) {
		t.Error("young orphan removed, it may be an upload still committing")
	}
	if !exists(kept) {
		t.Error("indexed shard removed")
	}
	if got := metric(s.Metrics, "filescale_cleanup_removed_total"+diskLabels(d)); got != 1 {
		t.Errorf("removed %v, want 1", got)
	}
	if got := metric(s.Metrics, "filescale_cleanup_last_pass_timestamp_seconds"+diskLabels(d)); time.Since(time.Unix(int64(got), 0)) > time.Minute {
		t.Errorf("last cleanup pass %v", got)
	}
}

// staleDB is a Mem without the rows a replica hasn't got yet: queries at db.All see them, others don't.
type staleDB struct {
	*db.Mem
	fail bool // the ALL query fails, an unreachable replica
}

func (w *staleDB) Shards(ctx context.Context, store db.UUID, b int) ([]db.Shard, error) {
	if !db.IsAll(ctx) {
		return nil, nil
	}
	if w.fail {
		return nil, errors.New("all: unreachable replica")
	}
	return w.Mem.Shards(ctx, store, b)
}

func (w *staleDB) File(ctx context.Context, name string) (*db.File, error) {
	if !db.IsAll(ctx) {
		return nil, nil
	}
	return w.Mem.File(ctx, name)
}

func newStaleStore(t *testing.T) (*Store, *staleDB) {
	m := &staleDB{Mem: db.NewMem()}
	s, err := New(Config{Dirs: []string{t.TempDir()}, MinFree: 5, Token: token, DB: m, Client: shard.NewClient(token)})
	if err != nil {
		t.Fatal(err)
	}
	return s, m
}

// A row a replica hasn't got yet reads as empty: cleanup only deletes what every replica lacks.
func TestCleanupStaleRead(t *testing.T) {
	s, m := newStaleStore(t)
	d := s.list[0]
	ctx := context.Background()
	old := time.Now().Add(-25 * time.Hour)
	keptID, orphanID := newID(t), newID(t)
	kept := writeShardFile(t, d, keptID, 0, old)
	orphan := writeShardFile(t, d, orphanID, 0, old)
	m.Mem.PutShard(ctx, db.Shard{StoreID: d.id, FileID: keptID, Index: 0, Name: "kept"})

	if err := s.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	if !exists(kept) {
		t.Error("deleted on a stale read")
	}
	if exists(orphan) {
		t.Error("orphan kept, every replica lacks its row")
	}
}

// An ALL read that fails skips the bucket, and the pass still ends.
func TestCleanupAllFails(t *testing.T) {
	s, m := newStaleStore(t)
	d := s.list[0]
	old := time.Now().Add(-25 * time.Hour)
	id := newID(t)
	other := id
	other[0], other[1] = id[0], id[1] // same bucket, so not a lone file
	first := writeShardFile(t, d, id, 0, old)
	second := writeShardFile(t, d, other, 1, old)
	m.fail = true

	if err := s.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !exists(first) || !exists(second) {
		t.Error("removed without every replica answering")
	}
}

// A bucket full of old files and no rows at all is missing metadata, not garbage.
func TestCleanupSkipsEmptyBucket(t *testing.T) {
	s, _ := newStaleStore(t)
	d := s.list[0]
	old := time.Now().Add(-25 * time.Hour)
	id := newID(t)
	other := id
	other[0], other[1] = id[0], id[1]
	first := writeShardFile(t, d, id, 0, old)
	second := writeShardFile(t, d, other, 1, old)

	if err := s.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !exists(first) || !exists(second) {
		t.Error("emptied a bucket with no rows")
	}
}

func TestScrubStaleRead(t *testing.T) {
	s, m := newStaleStore(t)
	d := s.list[0]
	ctx := context.Background()
	id := newID(t)
	writeShardFile(t, d, id, 0, time.Now())
	m.Mem.PutFile(ctx, &db.File{Name: "f", ID: id, Size: 100, DataShards: 1, Stores: []db.UUID{d.id}})
	m.Mem.Clock = func() time.Time { return time.Now().Add(-25 * time.Hour) }
	m.Mem.PutShard(ctx, db.Shard{StoreID: d.id, FileID: id, Name: "f"})
	m.Mem.Clock = nil

	if err := s.Scrub(ctx, false, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if !hasRow(m.Mem, d.id, id) {
		t.Error("row dropped on a stale read")
	}
}

func TestScrubDropsOrphanRows(t *testing.T) {
	s, _, m := newStore(t, 5)
	d := s.list[0]
	ctx := context.Background()
	oldID, youngID := newID(t), newID(t)
	writeShardFile(t, d, oldID, 0, time.Now())
	writeShardFile(t, d, youngID, 0, time.Now())
	m.Clock = func() time.Time { return time.Now().Add(-25 * time.Hour) }
	m.PutShard(ctx, db.Shard{StoreID: d.id, FileID: oldID, Name: "overwritten"})
	m.Clock = nil
	m.PutShard(ctx, db.Shard{StoreID: d.id, FileID: youngID, Name: "still-committing"})

	if err := s.Scrub(ctx, false, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if hasRow(m, d.id, oldID) {
		t.Error("old orphan row kept")
	}
	if !hasRow(m, d.id, youngID) {
		t.Error("young row dropped")
	}
	if got := metric(s.Metrics, "filescale_scrub_orphan_rows_total"+diskLabels(d)); got != 1 {
		t.Errorf("orphan rows %v, want 1", got)
	}
}

// A disk with shards but no stores row is skipped: a wrong Cassandra, or a decommissioned disk.
func TestUnknownDisk(t *testing.T) {
	m := db.NewMem()
	ctx := context.Background()
	open := func(dirs ...string) (*Store, error) {
		return New(Config{Dirs: dirs, MinFree: 5, Token: token, DB: m, Client: shard.NewClient(token)})
	}
	known, unknown, empty := t.TempDir(), t.TempDir(), t.TempDir()
	s, err := open(known, unknown)
	if err != nil {
		t.Fatal(err)
	}
	s.Heartbeat(ctx, "10.0.0.1:8081")
	for _, d := range s.list {
		writeShardFile(t, d, newID(t), 0, time.Now())
	}
	m.DeleteStore(ctx, s.list[1].id)

	if s, err = open(known, unknown, empty); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, d := range s.list {
		got = append(got, d.dir)
	}
	if want := []string{known, empty}; !slices.Equal(got, want) {
		t.Errorf("disks = %v, want %v", got, want)
	}
	if _, err := open(unknown); err == nil {
		t.Error("started with only an unknown disk")
	}
}

// A paced scrub spreads its reads over the pass, an unpaced one runs at full speed.
func TestScrubPaced(t *testing.T) {
	s, _, m := newStore(t, 5)
	d := s.list[0]
	ctx := context.Background()
	fid := newID(t)
	path := d.path(fid, 0)
	f, err := create(path)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(append([]byte(shard.Magic), blocks(random(200<<10))...)) // 4 blocks
	f.Close()
	m.PutFile(ctx, &db.File{Name: "paced", ID: fid, Size: 200 << 10, DataShards: 1, Stores: []db.UUID{d.id}})
	m.PutShard(ctx, db.Shard{StoreID: d.id, FileID: fid, Index: 0, Name: "paced"})

	// bucket b is due at start + pass × b/65,536: the last one ~1.5s in, whatever the disk holds
	pass := 1500 * time.Millisecond
	start := time.Now()
	if err := s.scrubDisk(ctx, d, pace{start: start, pass: pass}, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < pass*99/100 {
		t.Errorf("paced scrub took %v, the pace wasn't honored", took)
	}
	// resuming at bucket 3/4 of the way in, rebased to now: only the last quarter is left
	start = time.Now()
	resumed := pace{start: start.Add(-pass * 3 / 4), pass: pass, next: db.Buckets * 3 / 4}
	if err := s.scrubDisk(ctx, d, resumed, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < pass/5 || took > pass/2 {
		t.Errorf("resumed scrub took %v, want ~%v", took, pass/4)
	}
	start = time.Now()
	if err := s.scrubDisk(ctx, d, pace{}, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Errorf("unpaced scrub took %v", took)
	}
}

// A paced pass saves its progress every 256 buckets, a restart resumes from there, rebased to now
// when it fell behind or the scrub timing changed, and the last whole pass's end survives for the metric.
func TestScrubProgress(t *testing.T) {
	s, _, _ := newStore(t, 5)
	d := s.list[0]
	ctx := context.Background()

	if st := loadScrub(d, DefaultScrubPass, DefaultScrubGap); st.next != 0 || !st.last.IsZero() || time.Since(st.start) > time.Second {
		t.Fatalf("fresh disk: %+v, want a new pass from now", st)
	}

	// a pass started long ago, saved at bucket 512: resumes at 512, due now, not in a rush to catch up
	var saved []int
	ctx2, cancel := context.WithCancel(ctx)
	p := pace{save: func(next int) { // full speed up to the cancel
		saved = append(saved, next)
		saveScrub(d, scrubState{start: time.Now().Add(-48 * time.Hour), next: next, last: time.Unix(1000, 0)})
		if next == 512 {
			cancel()
		}
	}}
	if err := s.scrubDisk(ctx2, d, p, time.Time{}); err == nil {
		t.Fatal("cancelled scrub returned no error")
	}
	if !slices.Equal(saved, []int{256, 512}) {
		t.Errorf("saved at %v, want [256 512]", saved)
	}
	d.scrubbed.Store(0)
	st := loadScrub(d, DefaultScrubPass, DefaultScrubGap)
	if st.next != 512 {
		t.Errorf("resumed at bucket %d, want 512", st.next)
	}
	if due := st.start.Add(bucketOffset(DefaultScrubPass, 512)); time.Until(due) > time.Second || time.Since(due) > time.Second {
		t.Errorf("bucket 512 due at %v, want now", due)
	}
	if got := metric(s.Metrics, "filescale_scrub_last_pass_timestamp_seconds"+diskLabels(d)); got != 1000 {
		t.Errorf("last pass %v after a restart, want 1000", got)
	}

	// lengthening pass mid-pass rebases bucket 512 to now instead of sleeping hours
	saveScrub(d, scrubState{start: time.Now().Add(-bucketOffset(time.Hour, 512)), next: 512})
	st = loadScrub(d, DefaultScrubPass, DefaultScrubGap)
	if due := st.start.Add(bucketOffset(DefaultScrubPass, 512)); time.Until(due) > time.Second || time.Since(due) > time.Second {
		t.Errorf("lengthened pass: bucket 512 due at %v, want now", due)
	}

	// same pass restarted right after a save keeps the remaining sub-step wait
	kept := time.Now().Add(bucketOffset(DefaultScrubPass, 1)/2 - bucketOffset(DefaultScrubPass, 512))
	saveScrub(d, scrubState{start: kept, next: 512})
	if st := loadScrub(d, DefaultScrubPass, DefaultScrubGap); !st.start.Equal(time.Unix(0, kept.UnixNano())) {
		t.Errorf("quick restart: start = %v, want %v", st.start, kept)
	}

	// between passes: the next one starts after the gap, not at once
	next := time.Now().Add(DefaultScrubGap)
	saveScrub(d, scrubState{start: next, last: time.Now()})
	if st := loadScrub(d, DefaultScrubPass, DefaultScrubGap); st.next != 0 || !st.start.Equal(time.Unix(0, next.UnixNano())) {
		t.Errorf("between passes: %+v, want bucket 0 at %v", st, next)
	}
	// shortening gap clamps a saved wait to the new gap
	if st := loadScrub(d, DefaultScrubPass, time.Hour); st.next != 0 || time.Until(st.start) > time.Hour+time.Second || time.Until(st.start) < 59*time.Minute {
		t.Errorf("shortened gap: %+v, want ~1h from now", st)
	}
	if st := loadScrub(d, DefaultScrubPass, 0); st.next != 0 || time.Until(st.start) > time.Second || time.Since(st.start) > time.Second {
		t.Errorf("zero gap: %+v, want now", st)
	}

	for _, bad := range []string{"", "garbage", "1 70000 0", "1 -1 0"} {
		os.WriteFile(filepath.Join(d.dir, "scrub"), []byte(bad), 0o644)
		if st := loadScrub(d, DefaultScrubPass, DefaultScrubGap); st.next != 0 || time.Since(st.start) > time.Second {
			t.Errorf("progress %q: %+v, want a new pass from now", bad, st)
		}
	}
}

func TestScrubLoopTiming(t *testing.T) {
	m := db.NewMem()
	base := Config{Dirs: []string{t.TempDir()}, MinFree: 5, Token: token, DB: m, Client: shard.NewClient(token)}
	badPass := base
	badPass.ScrubPass = -time.Second
	if _, err := New(badPass); err == nil {
		t.Error("negative ScrubPass: want error")
	}
	badGap := base
	badGap.ScrubGap = -time.Second
	if _, err := New(badGap); err == nil {
		t.Error("negative ScrubGap: want error")
	}
	def, err := New(base)
	if err != nil {
		t.Fatal(err)
	}
	if def.ScrubPass != DefaultScrubPass {
		t.Errorf("default ScrubPass = %v, want %v", def.ScrubPass, DefaultScrubPass)
	}

	pass, gap := 300*time.Millisecond, 200*time.Millisecond
	cfg := Config{Dirs: []string{t.TempDir()}, MinFree: 5, Token: token, DB: m, Client: shard.NewClient(token), ScrubPass: pass, ScrubGap: gap}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := s.Scrub(context.Background(), true, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < pass*95/100 || took > 5*time.Second {
		t.Errorf("paced Scrub took %v, want ~%v", took, pass)
	}

	d := s.list[0]
	d.scrubbed.Store(0)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.scrubLoop(ctx, d)
		close(done)
	}()
	deadline := time.Now().Add(10 * time.Second)
	var first, second int64
	for time.Now().Before(deadline) {
		v := d.scrubbed.Load()
		if first == 0 && v > 0 {
			first = v
		} else if first > 0 && v > first {
			second = v
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("scrubLoop did not stop on cancel")
	}
	if first == 0 || second == 0 {
		t.Fatalf("scrubLoop passes: first=%d second=%d, want two passes", first, second)
	}
	if diff := time.Duration(second - first); diff < (pass+gap)*95/100 {
		t.Errorf("between pass ends: %v, want >= ~%v", diff, pass+gap)
	}
}

// Scrub drops rows that don't match the file's layout — an index past the shards, or a
// store the file doesn't use — old enough not to be an upload still committing.
func TestScrubOrphanRows(t *testing.T) {
	s, _, m := newStore(t, 5)
	d := s.list[0]
	ctx := context.Background()
	fid, gid, live := newID(t), newID(t), newID(t)
	m.PutFile(ctx, &db.File{Name: "f", ID: fid, Size: 100, DataShards: 1, Stores: []db.UUID{newID(t)}})
	m.PutFile(ctx, &db.File{Name: "g", ID: gid, Size: 100, DataShards: 1, Stores: []db.UUID{newID(t)}})
	m.PutFile(ctx, &db.File{Name: "h", ID: live, Size: 100, DataShards: 1, Stores: []db.UUID{d.id}})
	writeShardFile(t, d, live, 0, time.Now()) // the one valid row has its shard
	m.Clock = func() time.Time { return time.Now().Add(-25 * time.Hour) }
	m.PutShard(ctx, db.Shard{StoreID: d.id, FileID: fid, Index: 5, Name: "f"}) // index past 1+0 shards
	m.PutShard(ctx, db.Shard{StoreID: d.id, FileID: gid, Index: 0, Name: "g"}) // d.id holds no copy of g
	m.PutShard(ctx, db.Shard{StoreID: d.id, FileID: live, Index: 0, Name: "h"})
	m.Clock = nil
	if err := s.Scrub(ctx, false, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if hasRow(m, d.id, fid) || hasRow(m, d.id, gid) {
		t.Error("a row outside the file's layout kept")
	}
	if !hasRow(m, d.id, live) {
		t.Error("the valid row dropped")
	}
}

func TestScrubSkipsCorruptMetadata(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stores func(db.UUID) []db.UUID
	}{
		{"doubled", func(id db.UUID) []db.UUID {
			return []db.UUID{newID(t), newID(t), newID(t), newID(t), newID(t), id, newID(t), newID(t), newID(t), newID(t)}
		}},
		{"short", func(id db.UUID) []db.UUID { return []db.UUID{id, newID(t)} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, m := newStore(t, 5)
			d := s.list[0]
			ctx := context.Background()
			fid := newID(t)
			path := writeShardFile(t, d, fid, 0, time.Now().Add(-25*time.Hour))
			m.PutFile(ctx, &db.File{Name: "bad", ID: fid, Size: 100, DataShards: 1, ParityShards: 4, Stores: tc.stores(d.id)})
			m.Clock = func() time.Time { return time.Now().Add(-25 * time.Hour) }
			m.PutShard(ctx, db.Shard{StoreID: d.id, FileID: fid, Index: 0, Name: "bad"})
			m.Clock = nil

			if err := s.Scrub(ctx, false, time.Time{}); err != nil {
				t.Fatal(err)
			}
			if !hasRow(m, d.id, fid) {
				t.Error("scrub dropped shards_by_store row of corrupt file")
			}
			if !exists(path) {
				t.Error("scrub removed shard file of corrupt file")
			}
			if got := metric(s.Metrics, "filescale_scrub_orphan_rows_total"+diskLabels(d)); got != 0 {
				t.Errorf("orphan rows = %v, want 0", got)
			}
		})
	}
}

func TestScrubFailedMissingLeavesNoFile(t *testing.T) {
	s, _, m := newStore(t, 5)
	d := s.list[0]
	ctx := context.Background()
	fid := newID(t)
	m.PutFile(ctx, &db.File{Name: "m", ID: fid, Size: 100, DataShards: 1, Stores: []db.UUID{d.id}})
	m.PutShard(ctx, db.Shard{StoreID: d.id, FileID: fid, Index: 0, Name: "m"})
	if err := s.Scrub(ctx, false, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if exists(d.path(fid, 0)) {
		t.Error("failed rebuild of missing shard left a file behind")
	}
}

// A shard file without the magic is a 500, and GETs want the store's token too.
func TestGetCorrupt(t *testing.T) {
	s, srv, _ := newStore(t, 5)
	fid := newID(t)
	p := s.list[0].path(fid, 0)
	f, err := create(p) // makes the prefix dirs
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString("junk")
	f.Close()
	if code, _ := do(t, "GET", shardURL(srv, s.IDs()[0], fid, 0), nil); code != http.StatusInternalServerError {
		t.Errorf("junk shard: %d", code)
	}
	req, _ := http.NewRequest("GET", shardURL(srv, s.IDs()[0], newID(t), 0), nil)
	if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("GET without a token: %v, %v", resp, err)
	}
}

func hasRow(m *db.Mem, store, file db.UUID) bool {
	rows, _ := m.Shards(context.Background(), store, db.Bucket(file))
	return slices.ContainsFunc(rows, func(r db.Shard) bool { return r.FileID == file })
}

func newStore(t *testing.T, minFree int64) (*Store, *httptest.Server, *db.Mem) {
	m := db.NewMem()
	s, err := New(Config{Dirs: []string{t.TempDir()}, MinFree: minFree, Token: token, DB: m, Client: shard.NewClient(token)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)
	return s, srv, m
}

func shardURL(srv *httptest.Server, store, file db.UUID, k int) string {
	return fmt.Sprintf("%s/v1/%s/%s/%d", srv.URL, store, file, k)
}

// blocks turns data into a shard's block stream.
func blocks(data []byte) []byte {
	var out []byte
	for first := true; first || len(data) > 0; first = false {
		n := min(len(data), erasure.BlockSize)
		out = append(out, data[:n]...)
		out = binary.LittleEndian.AppendUint32(out, shard.CRC(data[:n]))
		data = data[n:]
	}
	return out
}

func writeShardFile(t *testing.T, d *disk, id db.UUID, k int, mtime time.Time) string {
	path := d.path(id, k)
	f, err := create(path)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(append([]byte(shard.Magic), blocks(random(100))...))
	f.Close()
	os.Chtimes(path, mtime, mtime)
	return path
}

func do(t *testing.T, method, url string, body []byte, hdr ...string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func random(n int) []byte {
	b := make([]byte, n)
	rand.NewChaCha8([32]byte{byte(n), byte(n >> 8), byte(n >> 16)}).Read(b)
	return b
}

func newID(t *testing.T) db.UUID {
	id, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for range 100 {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("timed out waiting for: %s", what)
}

// newServer is httptest.NewServer on the listener production uses (segments capped at a jumbo frame).
func newServer(t *testing.T, h http.Handler) *httptest.Server {
	ln, err := shard.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewUnstartedServer(h)
	s.Listener.Close()
	s.Listener = ln
	s.Start()
	return s
}

func TestConfigValidation(t *testing.T) {
	m := db.NewMem()
	base := func() Config {
		return Config{Dirs: []string{t.TempDir()}, MinFree: 5, Token: token, DB: m, Client: shard.NewClient(token)}
	}
	for _, tc := range []struct {
		name string
		mod  func(*Config)
	}{
		{"negMaxWrites", func(c *Config) { c.MaxWrites = -1 }},
		{"negMaxReads", func(c *Config) { c.MaxReads = -1 }},
		{"negMaxFlush", func(c *Config) { c.MaxFlush = -1 }},
		{"negCleanupPass", func(c *Config) { c.CleanupPass = -time.Second }},
		{"negWriteBuf", func(c *Config) { c.WriteBuf = -1 }},
		{"smallWriteBuf", func(c *Config) { c.WriteBuf = 32 << 10 }},
		{"negReadBuf", func(c *Config) { c.ReadBuf = -1 }},
		{"smallReadBuf", func(c *Config) { c.ReadBuf = 32 << 10 }},
		{"negMaxWriteMem", func(c *Config) { c.MaxWriteMem = -1 }},
		{"memBelowBuf", func(c *Config) { c.WriteBuf = 256 << 10; c.MaxWriteMem = 128 << 10 }},
		{"negMaxReadMem", func(c *Config) { c.MaxReadMem = -1 }},
		{"readMemBelowBuf", func(c *Config) { c.ReadBuf = 256 << 10; c.MaxReadMem = 128 << 10 }},
		{"negMaxDirty", func(c *Config) { c.MaxDirty = -1 }},
		{"dirtyBelowBuf", func(c *Config) { c.WriteBuf = 256 << 10; c.MaxDirty = 128 << 10 }},
		{"negMaxDirtyFiles", func(c *Config) { c.MaxDirtyFiles = -1 }},
		{"negWriteRate", func(c *Config) { c.MaxWriteRate = -1 }},
		{"negReadRate", func(c *Config) { c.MaxReadRate = -1 }},
		{"negWriteOps", func(c *Config) { c.MaxWriteOps = -1 }},
		{"negReadOps", func(c *Config) { c.MaxReadOps = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.mod(&cfg)
			if _, err := New(cfg); err == nil {
				t.Errorf("%s: want error", tc.name)
			}
		})
	}
}

func TestWriteShardAlignmentAndSizes(t *testing.T) {
	oldIdle := wbIdle
	wbIdle = 30 * time.Millisecond
	t.Cleanup(func() { wbIdle = oldIdle })

	for _, tc := range []struct {
		name     string
		maxDirty int64
	}{
		{"pipelined", 256 << 10},
		{"unpipelined", 128 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := db.NewMem()
			s, err := New(Config{
				Dirs:        []string{t.TempDir()},
				MinFree:     5,
				Token:       token,
				DB:          m,
				Client:      shard.NewClient(token),
				WriteBuf:    128 << 10,
				MaxWriteMem: 512 << 10,
				MaxDirty:    tc.maxDirty,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			srv := newServer(t, s)
			t.Cleanup(srv.Close)

			d := s.list[0]
			for _, rawLen := range []int{0, 10 << 10, 128<<10 - 16, 128 << 10, 256 << 10, 400 << 10} {
				fid := newID(t)
				stream := blocks(random(rawLen))
				u := shardURL(srv, d.id, fid, 0)
				if code, b := do(t, "PUT", u, stream); code != http.StatusCreated {
					t.Fatalf("size %d PUT: %d %s", rawLen, code, b)
				}
				onDisk, err := os.ReadFile(d.path(fid, 0))
				if err != nil || !bytes.Equal(onDisk, append([]byte(shard.Magic), stream...)) {
					t.Fatalf("size %d onDisk mismatch: err=%v len=%d want=%d", rawLen, err, len(onDisk), len(shard.Magic)+len(stream))
				}
				if code, got := do(t, "GET", u, nil); code != http.StatusOK || !bytes.Equal(got, stream) {
					t.Fatalf("size %d GET: %d len=%d want=%d", rawLen, code, len(got), len(stream))
				}
			}
			// small PUT triggers wb idle timer, verify auto-drain to 0
			smallID := newID(t)
			if code, b := do(t, "PUT", shardURL(srv, d.id, smallID, 0), blocks(random(4096))); code != http.StatusCreated {
				t.Fatalf("small PUT: %d %s", code, b)
			}
			waitFor(t, "writeback idle drain", func() bool {
				return metric(s.Metrics, "filescale_disk_dirty_files"+diskLabels(d)) == 0 &&
					metric(s.Metrics, "filescale_disk_dirty_bytes"+diskLabels(d)) == 0
			})
		})
	}
}

func TestWriteBufAdmissionBusy(t *testing.T) {
	oldWait := busyWait
	busyWait = 150 * time.Millisecond
	t.Cleanup(func() { busyWait = oldWait })

	m := db.NewMem()
	s, err := New(Config{
		Dirs:        []string{t.TempDir()},
		MinFree:     5,
		Token:       token,
		DB:          m,
		Client:      shard.NewClient(token),
		WriteBuf:    128 << 10,
		MaxWriteMem: 128 << 10,
		MaxDirty:    128 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	stream := blocks(random(120 << 10))
	pr, pw := io.Pipe()
	done := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest("PUT", shardURL(srv, d.id, newID(t), 0), pr)
		req.ContentLength = int64(len(stream))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Expect", "100-continue")
		resp, err := (&http.Client{}).Do(req)
		if err != nil {
			done <- 0
			return
		}
		resp.Body.Close()
		done <- resp.StatusCode
	}()
	// writing the first byte blocks until 100 Continue arrived and bufBudget is held
	if _, err := pw.Write(stream[:1]); err != nil {
		t.Fatal(err)
	}
	if got := metric(s.Metrics, "filescale_disk_write_buf_bytes"+diskLabels(d)); got <= 0 {
		t.Errorf("write_buf_bytes while PUT in flight = %v, want > 0", got)
	}

	if code := expectPut(t, shardURL(srv, d.id, newID(t), 0), int64(len(stream)), "Authorization", "Bearer "+token); code != http.StatusServiceUnavailable {
		t.Errorf("second PUT while budget full: %d, want 503", code)
	}
	if got := metric(s.Metrics, "filescale_disk_busy_total"+diskLabels(d)); got != 1 {
		t.Errorf("disk_busy_total = %v, want 1", got)
	}

	if _, err := pw.Write(stream[1:]); err != nil {
		t.Fatal(err)
	}
	pw.Close()
	if code := <-done; code != http.StatusCreated {
		t.Fatalf("first PUT: %d, want 201", code)
	}
	if got := metric(s.Metrics, "filescale_disk_write_buf_bytes"+diskLabels(d)); got != 0 {
		t.Errorf("write_buf_bytes after PUT = %v, want 0", got)
	}
	if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), stream); code != http.StatusCreated {
		t.Fatalf("PUT after release: %d %s", code, b)
	}
}

func TestBufBudgetFIFO(t *testing.T) {
	b := newBufBudget(100)
	ctx := context.Background()
	if !b.acquire(ctx, 60, time.Second) {
		t.Fatal("initial acquire failed")
	}
	// 80-byte waiter queues at head; 30-byte waiter must wait behind it (FIFO)
	gotLarge := make(chan bool, 1)
	go func() { gotLarge <- b.acquire(ctx, 80, 2*time.Second) }()
	waitFor(t, "large waiter queued", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.waiters) == 1
	})
	if b.acquire(ctx, 30, 30*time.Millisecond) {
		t.Fatal("small waiter jumped ahead of queued large waiter")
	}
	b.release(60)
	if !<-gotLarge {
		t.Fatal("large waiter was not granted after release")
	}
	b.release(80)
	if b.inUse() != 0 {
		t.Errorf("inUse = %d, want 0", b.inUse())
	}

	// when a large head waiter times out, a smaller waiter behind it wakes immediately
	if !b.acquire(ctx, 60, time.Second) {
		t.Fatal("re-acquire failed")
	}
	largeDone := make(chan bool, 1)
	smallDone := make(chan bool, 1)
	go func() { largeDone <- b.acquire(ctx, 80, 50*time.Millisecond) }()
	waitFor(t, "head waiter queued", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.waiters) == 1
	})
	go func() { smallDone <- b.acquire(ctx, 40, time.Second) }()
	if <-largeDone {
		t.Fatal("large waiter should have timed out")
	}
	if !<-smallDone {
		t.Fatal("small waiter behind timed-out head was not woken")
	}
	b.release(40)
	b.release(60)
	if b.inUse() != 0 {
		t.Errorf("final inUse = %d, want 0", b.inUse())
	}
}

func TestWritebackConcurrentStress(t *testing.T) {
	oldIdle := wbIdle
	wbIdle = time.Millisecond
	t.Cleanup(func() { wbIdle = oldIdle })

	m := db.NewMem()
	s, err := New(Config{
		Dirs:        []string{t.TempDir()},
		MinFree:     5,
		Token:       token,
		DB:          m,
		Client:      shard.NewClient(token),
		MaxWrites:   1,
		WriteBuf:    64 << 10,
		MaxWriteMem: 2 << 20,
		MaxDirty:    256 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	small := blocks(random(16 << 10))
	large := blocks(random(200 << 10))

	ctx, cancel := context.WithCancel(context.Background())
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		for ctx.Err() == nil {
			d.wb.drain()
			time.Sleep(time.Millisecond)
		}
	}()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := &http.Client{Transport: &http.Transport{}}
			defer c.CloseIdleConnections()
			for i := range 10 {
				body := small
				if (g+i)%3 == 0 {
					body = large
				}
				u := shardURL(srv, d.id, newID(t), 0)
				req, err := http.NewRequest("PUT", u, bytes.NewReader(body))
				if err != nil {
					t.Errorf("req: %v", err)
					return
				}
				req.Header.Set("Authorization", "Bearer "+token)
				resp, err := c.Do(req)
				if err != nil {
					t.Errorf("PUT: %v", err)
					return
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusCreated {
					t.Errorf("PUT status = %d, want 201", resp.StatusCode)
					return
				}
			}
		}()
	}
	wg.Wait()
	cancel()
	drainWG.Wait()
	s.Close()
	if got := metric(s.Metrics, "filescale_disk_dirty_files"+diskLabels(d)); got != 0 {
		t.Errorf("dirty_files after Close = %v, want 0", got)
	}
	if got := metric(s.Metrics, "filescale_disk_dirty_bytes"+diskLabels(d)); got != 0 {
		t.Errorf("dirty_bytes after Close = %v, want 0", got)
	}
}

func TestProbeInPlace(t *testing.T) {
	s, _, _ := newStore(t, 5)
	d := s.list[0]
	probePath := filepath.Join(d.dir, "probe")
	// simulate upgrading from a legacy short probe file
	if err := os.WriteFile(probePath, []byte("old-short-probe"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s.Heartbeat(ctx, "10.0.0.1:8081")
	st1, err := os.Stat(probePath)
	if err != nil {
		t.Fatal(err)
	}
	if st1.Size() != probeSize {
		t.Fatalf("probe size after upgrade = %d, want %d", st1.Size(), probeSize)
	}
	s.Heartbeat(ctx, "10.0.0.1:8081")
	st2, err := os.Stat(probePath)
	if err != nil {
		t.Fatal(err)
	}
	if st2.Size() != probeSize || !os.SameFile(st1, st2) {
		t.Errorf("second probe replaced or resized file: size=%d same=%v", st2.Size(), os.SameFile(st1, st2))
	}
}

func TestCleanupEmptyDirPacing(t *testing.T) {
	s, _, _ := newStore(t, 5)
	d := s.list[0]
	for _, sub := range []string{"00/00", "ff/ff"} {
		if err := os.MkdirAll(filepath.Join(d.dir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	pass := 200 * time.Millisecond
	start := time.Now()
	if err := s.cleanDisk(context.Background(), d, pass); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < pass*9/10 {
		t.Errorf("empty-dir cleanDisk took %v, want >= ~%v", took, pass)
	}
}

func TestGetRangeAndLargeShard(t *testing.T) {
	m := db.NewMem()
	s, err := New(Config{
		Dirs:        []string{t.TempDir()},
		MinFree:     5,
		Token:       token,
		DB:          m,
		Client:      shard.NewClient(token),
		WriteBuf:    128 << 10,
		ReadBuf:     128 << 10,
		MaxWriteMem: 512 << 10,
		MaxReadMem:  512 << 10,
		MaxDirty:    256 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	// small shard fits in one pre-read syscall; large shard spans multiple ReadBuf chunks
	for _, rawLen := range []int{10 << 10, 400 << 10} {
		fid := newID(t)
		stream := blocks(random(rawLen))
		u := shardURL(srv, d.id, fid, 0)
		if code, b := do(t, "PUT", u, stream); code != http.StatusCreated {
			t.Fatalf("size %d PUT: %d %s", rawLen, code, b)
		}
		if code, b := do(t, "HEAD", u, nil); code != http.StatusOK || len(b) != 0 {
			t.Errorf("size %d HEAD: %d len=%d", rawLen, code, len(b))
		}
		n := len(stream)
		cases := []struct {
			hdr        string
			code       int
			start, end int
		}{
			{"", http.StatusOK, 0, n},
			{"bytes=0-99", http.StatusPartialContent, 0, 100},
			{"bytes=-50", http.StatusPartialContent, n - 50, n},
		}
		if n > 200000 {
			cases = append(cases,
				struct {
					hdr        string
					code       int
					start, end int
				}{"bytes=100-100", http.StatusPartialContent, 100, 101},
				struct {
					hdr        string
					code       int
					start, end int
				}{"bytes=0-131071", http.StatusPartialContent, 0, 131072},
				struct {
					hdr        string
					code       int
					start, end int
				}{"bytes=65540-131079", http.StatusPartialContent, 65540, 131080},
				struct {
					hdr        string
					code       int
					start, end int
				}{"bytes=65540-350000", http.StatusPartialContent, 65540, 350001},
				struct {
					hdr        string
					code       int
					start, end int
				}{"bytes=200000-", http.StatusPartialContent, 200000, n},
			)
		}
		for _, tc := range cases {
			var hdr []string
			if tc.hdr != "" {
				hdr = []string{"Range", tc.hdr}
			}
			code, got := do(t, "GET", u, nil, hdr...)
			if code != tc.code || !bytes.Equal(got, stream[tc.start:tc.end]) {
				t.Errorf("size %d Range %q: %d len=%d, want %d len=%d", rawLen, tc.hdr, code, len(got), tc.code, tc.end-tc.start)
			}
		}
		if code, _ := do(t, "GET", u, nil, "Range", "bytes=99999999-"); code != http.StatusRequestedRangeNotSatisfiable {
			t.Errorf("size %d out-of-range GET: %d, want 416", rawLen, code)
		}
	}
	if got := metric(s.Metrics, "filescale_disk_read_buf_bytes"+diskLabels(d)); got != 0 {
		t.Errorf("read_buf_bytes after GETs = %v, want 0", got)
	}
}

func TestReadBufAdmissionBusy(t *testing.T) {
	oldWait := readBusyWait
	readBusyWait = 50 * time.Millisecond
	t.Cleanup(func() { readBusyWait = oldWait })

	m := db.NewMem()
	s, err := New(Config{
		Dirs:        []string{t.TempDir()},
		MinFree:     5,
		Token:       token,
		DB:          m,
		Client:      shard.NewClient(token),
		ReadBuf:     128 << 10,
		MaxReadMem:  128 << 10,
		WriteBuf:    128 << 10,
		MaxWriteMem: 256 << 10,
		MaxDirty:    256 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	fid := newID(t)
	stream := blocks(random(200 << 10))
	u := shardURL(srv, d.id, fid, 0)
	if code, b := do(t, "PUT", u, stream); code != http.StatusCreated {
		t.Fatalf("PUT: %d %s", code, b)
	}

	// hold the full read budget to simulate saturated concurrent downloads
	if !d.readBufs.acquire(context.Background(), 128<<10, time.Second) {
		t.Fatal("acquire full read budget failed")
	}
	if code, _ := do(t, "GET", u, nil); code != http.StatusServiceUnavailable {
		t.Errorf("GET while read budget full: %d, want 503", code)
	}
	if got := metric(s.Metrics, "filescale_disk_read_busy_total"+diskLabels(d)); got != 1 {
		t.Errorf("read_busy_total = %v, want 1", got)
	}
	// HEAD doesn't hold a read buffer and still succeeds
	if code, _ := do(t, "HEAD", u, nil); code != http.StatusOK {
		t.Errorf("HEAD while read budget full: %d, want 200", code)
	}
	d.readBufs.release(128 << 10)

	if code, got := do(t, "GET", u, nil); code != http.StatusOK || !bytes.Equal(got, stream) {
		t.Fatalf("GET after release: %d len=%d", code, len(got))
	}
	if got := metric(s.Metrics, "filescale_disk_read_buf_bytes"+diskLabels(d)); got != 0 {
		t.Errorf("read_buf_bytes after GET = %v, want 0", got)
	}
}

func TestWritebackParallelBatch(t *testing.T) {
	oldIdle := wbIdle
	wbIdle = 10 * time.Second
	t.Cleanup(func() { wbIdle = oldIdle })

	wb := newWriteback(t.TempDir(), 4<<20, 10, DefaultMaxFlush, nil)
	var active, peak, flushed atomic.Int64
	ready := make(chan struct{})
	var readyOnce sync.Once
	wb.flushFn = func(item wbItem) {
		cur := active.Add(1)
		for {
			old := peak.Load()
			if cur <= old || peak.CompareAndSwap(old, cur) {
				break
			}
		}
		if cur >= 2 {
			readyOnce.Do(func() { close(ready) })
		}
		select {
		case <-ready:
		case <-time.After(time.Second):
		}
		active.Add(-1)
		flushed.Add(1)
	}
	t.Cleanup(wb.drain)

	// 4 items sit below lowFiles (5); the 5th triggers an async parallel batch flush
	for range 4 {
		wb.add(nil, 0, 16<<10)
	}
	if flushed.Load() != 0 {
		t.Fatalf("flushed %d items before hitting lowFiles", flushed.Load())
	}
	wb.add(nil, 0, 16<<10)
	waitFor(t, "low-watermark parallel batch flush", func() bool { return flushed.Load() >= 2 })
	if peak.Load() < 2 {
		t.Errorf("peak concurrent flushes = %d, want >= 2", peak.Load())
	}
	waitFor(t, "batch drained below lowFiles", func() bool { return wb.dirtyFiles.Load() < 5 })

	// maxFlush=1 must strictly serialize flushFn calls even when maxDirtyFiles > 1
	wb1 := newWriteback(t.TempDir(), 4<<20, 4, 1, nil)
	var act1, peak1, flushed1 atomic.Int64
	wb1.flushFn = func(item wbItem) {
		cur := act1.Add(1)
		for {
			old := peak1.Load()
			if cur <= old || peak1.CompareAndSwap(old, cur) {
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
		act1.Add(-1)
		flushed1.Add(1)
	}
	t.Cleanup(wb1.drain)
	for range 6 {
		wb1.add(nil, 0, 16<<10)
	}
	wb1.drain()
	if peak1.Load() != 1 || flushed1.Load() != 6 {
		t.Errorf("maxFlush=1: peak=%d flushed=%d, want peak=1 flushed=6", peak1.Load(), flushed1.Load())
	}

	// writeLimit must also serialize flushFn calls even when maxFlush > 1
	wbRate := newWriteback(t.TempDir(), 4<<20, 8, DefaultMaxFlush, shard.NewRateLimiter(1<<20))
	var actR, peakR, flushedR atomic.Int64
	wbRate.flushFn = func(item wbItem) {
		cur := actR.Add(1)
		for {
			old := peakR.Load()
			if cur <= old || peakR.CompareAndSwap(old, cur) {
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
		actR.Add(-1)
		flushedR.Add(1)
	}
	t.Cleanup(wbRate.drain)
	for range 4 {
		wbRate.add(nil, 0, 16<<10)
	}
	wbRate.drain()
	if peakR.Load() != 1 || flushedR.Load() != 4 {
		t.Errorf("rate-limited writeback: peak=%d flushed=%d, want peak=1 flushed=4", peakR.Load(), flushedR.Load())
	}
}

func TestWritebackDecoupledFromWriteSem(t *testing.T) {
	oldIdle := wbIdle
	wbIdle = 10 * time.Second
	t.Cleanup(func() { wbIdle = oldIdle })

	m := db.NewMem()
	s, err := New(Config{
		Dirs:          []string{t.TempDir()},
		MinFree:       5,
		Token:         token,
		DB:            m,
		Client:        shard.NewClient(token),
		MaxWrites:     1,
		WriteBuf:      128 << 10,
		MaxWriteMem:   512 << 10,
		MaxDirty:      256 << 10,
		MaxDirtyFiles: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	started, release := make(chan struct{}), make(chan struct{})
	var hooked atomic.Bool
	origFlush := d.wb.flushFn
	d.wb.flushFn = func(item wbItem) {
		if hooked.CompareAndSwap(false, true) {
			close(started)
			<-release
		}
		origFlush(item)
	}

	stream := blocks(random(8 << 10))
	if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), stream); code != http.StatusCreated {
		t.Fatalf("first PUT: %d %s", code, b)
	}
	// second PUT exceeds MaxDirtyFiles=1 and blocks inside wb.add
	done := make(chan int, 1)
	go func() {
		code, _ := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), stream)
		done <- code
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("second PUT never entered wb.flushFn")
	}

	// d.writeSem must be free while wb.add is blocked flushing
	actx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := acquireSem(actx, d.writeSem); err != nil {
		close(release)
		t.Fatalf("writeSem blocked while wb.add was flushing: %v", err)
	}
	<-d.writeSem
	close(release)
	if code := <-done; code != http.StatusCreated {
		t.Fatalf("second PUT: %d, want 201", code)
	}
}

func TestWriteShardMultiByteAwareDrain(t *testing.T) {
	oldIdle := wbIdle
	wbIdle = 10 * time.Second
	t.Cleanup(func() { wbIdle = oldIdle })

	m := db.NewMem()
	s, err := New(Config{
		Dirs:          []string{t.TempDir()},
		MinFree:       5,
		Token:         token,
		DB:            m,
		Client:        shard.NewClient(token),
		WriteBuf:      128 << 10,
		MaxWriteMem:   1 << 20,
		MaxDirty:      512 << 10,
		MaxDirtyFiles: 256,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	var flushed atomic.Int64
	origFlush := d.wb.flushFn
	d.wb.flushFn = func(item wbItem) {
		flushed.Add(1)
		origFlush(item)
	}

	// drainTarget = MaxDirty (512 KiB) - WriteBuf (128 KiB) = 384 KiB, lowBytes = 256 KiB.
	// 4 x 20 KiB (~80 KiB) is below both: multi-chunk PUT must not trigger any drain.
	small := blocks(random(20 << 10))
	for range 4 {
		if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), small); code != http.StatusCreated {
			t.Fatalf("small PUT: %d %s", code, b)
		}
	}
	large := blocks(random(240 << 10))
	if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), large); code != http.StatusCreated {
		t.Fatalf("multi PUT under budget: %d %s", code, b)
	}
	if got := flushed.Load(); got != 0 {
		t.Errorf("multi PUT drained %d small files when wb was under budget, want 0", got)
	}

	// WriteBuf (256 KiB) > MaxDirty/2 (192 KiB): drainTarget = 128 KiB < lowBytes = 192 KiB.
	// 5 x 32 KiB (~160 KiB) sits between drainTarget and lowBytes, so multi PUT partially drains down to <= 128 KiB.
	s2, err := New(Config{
		Dirs:          []string{t.TempDir()},
		MinFree:       5,
		Token:         token,
		DB:            db.NewMem(),
		Client:        shard.NewClient(token),
		WriteBuf:      256 << 10,
		MaxWriteMem:   1 << 20,
		MaxDirty:      384 << 10,
		MaxDirtyFiles: 256,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s2.Close)
	srv2 := newServer(t, s2)
	t.Cleanup(srv2.Close)

	d2 := s2.list[0]
	var flushed2 atomic.Int64
	origFlush2 := d2.wb.flushFn
	d2.wb.flushFn = func(item wbItem) {
		flushed2.Add(1)
		origFlush2(item)
	}
	med := blocks(random(32 << 10))
	for range 5 {
		if code, b := do(t, "PUT", shardURL(srv2, d2.id, newID(t), 0), med); code != http.StatusCreated {
			t.Fatalf("med PUT: %d %s", code, b)
		}
	}
	if flushed2.Load() != 0 {
		t.Fatalf("med PUTs unexpectedly flushed %d items", flushed2.Load())
	}
	big := blocks(random(330 << 10))
	if code, b := do(t, "PUT", shardURL(srv2, d2.id, newID(t), 0), big); code != http.StatusCreated {
		t.Fatalf("multi PUT over budget: %d %s", code, b)
	}
	if got := flushed2.Load(); got == 0 || got >= 5 {
		t.Errorf("byte-aware drain flushed %d of 5 small files, want partial drain (1..4)", got)
	}
}

func TestEvictReads(t *testing.T) {
	orig := fadviseDontNeed
	t.Cleanup(func() { fadviseDontNeed = orig })

	type evictCall struct{ off, n int64 }
	var mu sync.Mutex
	var calls []evictCall
	fadviseDontNeed = func(f *os.File, off, n int64) {
		mu.Lock()
		calls = append(calls, evictCall{off, n})
		mu.Unlock()
		orig(f, off, n)
	}
	reset := func() {
		mu.Lock()
		calls = nil
		mu.Unlock()
	}
	got := func() []evictCall {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(calls)
	}

	m := db.NewMem()
	s, err := New(Config{
		Dirs:        []string{t.TempDir()},
		MinFree:     5,
		Token:       token,
		DB:          m,
		Client:      shard.NewClient(token),
		WriteBuf:    256 << 10,
		ReadBuf:     128 << 10,
		MaxWriteMem: 512 << 10,
		MaxReadMem:  512 << 10,
		MaxDirty:    512 << 10,
		EvictReads:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	fid := newID(t)
	stream := blocks(random(200 << 10))
	u := shardURL(srv, d.id, fid, 0)
	if code, b := do(t, "PUT", u, stream); code != http.StatusCreated {
		t.Fatalf("PUT: %d %s", code, b)
	}
	s.Close() // drain writeback before recording read evictions

	// coalesced offset-0 GET must trigger dontNeed(f) (0, 0) on close
	reset()
	if code, body := do(t, "GET", u, nil, "Range", "bytes=0-4095"); code != http.StatusPartialContent || !bytes.Equal(body, stream[:4096]) {
		t.Fatalf("offset-0 GET 206: %d len=%d", code, len(body))
	}
	if !slices.Contains(got(), evictCall{0, 0}) {
		t.Errorf("offset-0 GET with EvictReads=true did not call dontNeed(0,0): %v", got())
	}

	// mid-file partial GET 206 must also trigger dontNeed(f) (0, 0) on close
	reset()
	if code, body := do(t, "GET", u, nil, "Range", "bytes=10000-19999"); code != http.StatusPartialContent || !bytes.Equal(body, stream[10000:20000]) {
		t.Fatalf("mid-file GET 206: %d len=%d", code, len(body))
	}
	if !slices.Contains(got(), evictCall{0, 0}) {
		t.Errorf("mid-file GET 206 with EvictReads=true did not call dontNeed(0,0): %v", got())
	}

	// EvictReads=false: partial GET > WriteBuf still evicts on close without reaching EOF
	s2, err := New(Config{
		Dirs:        []string{t.TempDir()},
		MinFree:     5,
		Token:       token,
		DB:          db.NewMem(),
		Client:      shard.NewClient(token),
		WriteBuf:    128 << 10,
		ReadBuf:     128 << 10,
		MaxWriteMem: 512 << 10,
		MaxReadMem:  512 << 10,
		MaxDirty:    256 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s2.Close)
	srv2 := newServer(t, s2)
	t.Cleanup(srv2.Close)
	d2 := s2.list[0]
	fid2 := newID(t)
	big := blocks(random(400 << 10))
	u2 := shardURL(srv2, d2.id, fid2, 0)
	if code, b := do(t, "PUT", u2, big); code != http.StatusCreated {
		t.Fatalf("PUT big: %d %s", code, b)
	}
	s2.Close()

	reset()
	if code, body := do(t, "GET", u2, nil, "Range", "bytes=0-199999"); code != http.StatusPartialContent || !bytes.Equal(body, big[:200000]) {
		t.Fatalf("partial > WriteBuf GET: %d len=%d", code, len(body))
	}
	if len(got()) == 0 {
		t.Error("partial GET > WriteBuf with EvictReads=false did not evict")
	}
}

func TestMidFileGetSkipsOffset0Magic(t *testing.T) {
	s, srv, _ := newStore(t, 5)
	d := s.list[0]
	fid := newID(t)
	stream := blocks(random(200 << 10))
	u := shardURL(srv, d.id, fid, 0)
	if code, b := do(t, "PUT", u, stream); code != http.StatusCreated {
		t.Fatalf("PUT: %d %s", code, b)
	}
	s.Close()

	// corrupt only the 5-byte magic at offset 0; payload bytes remain intact
	p := d.path(fid, 0)
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("XXXXX"), 0); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()

	// offset-0 GET and HEAD still verify magic and return 500
	if code, _ := do(t, "GET", u, nil); code != http.StatusInternalServerError {
		t.Errorf("offset-0 GET on corrupt magic: %d, want 500", code)
	}
	if code, _ := do(t, "HEAD", u, nil); code != http.StatusInternalServerError {
		t.Errorf("HEAD on corrupt magic: %d, want 500", code)
	}
	// mid-file Range GETs skip offset-0 magic and return exact bytes in a single seek
	for _, tc := range []struct {
		hdr        string
		start, end int
	}{
		{"bytes=10-10", 10, 11},
		{"bytes=10-99", 10, 100},
		{"bytes=65540-131079", 65540, 131080},
		{"bytes=-50", len(stream) - 50, len(stream)},
	} {
		code, body := do(t, "GET", u, nil, "Range", tc.hdr)
		if code != http.StatusPartialContent || !bytes.Equal(body, stream[tc.start:tc.end]) {
			t.Errorf("mid-file %q: %d len=%d, want 206 len=%d", tc.hdr, code, len(body), tc.end-tc.start)
		}
	}
	if code, _ := do(t, "GET", u, nil, "Range", "bytes=99999999-"); code != http.StatusRequestedRangeNotSatisfiable {
		t.Errorf("out-of-range GET: %d, want 416", code)
	}
}

func TestWriteOpsFast503(t *testing.T) {
	oldWait := busyWait
	busyWait = 50 * time.Millisecond
	t.Cleanup(func() { busyWait = oldWait })

	m := db.NewMem()
	s, err := New(Config{
		Dirs:        []string{t.TempDir()},
		MinFree:     5,
		Token:       token,
		DB:          m,
		Client:      shard.NewClient(token),
		MaxWriteOps: 1, // 1s per op; second PUT projects ~1s > 50ms busyWait
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	stream := blocks(random(1024))
	if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), stream); code != http.StatusCreated {
		t.Fatalf("first PUT: %d %s", code, b)
	}
	// second PUT exceeds busyWait and is rejected with 503 before 100 Continue
	if code := expectPut(t, shardURL(srv, d.id, newID(t), 0), int64(len(stream)), "Authorization", "Bearer "+token); code != http.StatusServiceUnavailable {
		t.Errorf("burst PUT under MaxWriteOps=1: %d, want 503", code)
	}
	if got := metric(s.Metrics, "filescale_disk_busy_total"+diskLabels(d)); got != 1 {
		t.Errorf("disk_busy_total = %v, want 1", got)
	}
}

func TestDisableBackgroundLoops(t *testing.T) {
	m := db.NewMem()
	s, err := New(Config{
		Dirs:           []string{t.TempDir()},
		MinFree:        5,
		Token:          token,
		DB:             m,
		Client:         shard.NewClient(token),
		DisableScrub:   true,
		DisableCleanup: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	d := s.list[0]
	old := time.Now().Add(-25 * time.Hour)
	orphan := writeShardFile(t, d, newID(t), 0, old)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.Run(ctx, "10.0.0.1:8081")
		close(done)
	}()
	waitFor(t, "heartbeat with background scans disabled", func() bool {
		stores, _ := m.Stores(context.Background())
		return len(stores) == 1
	})
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done

	if !exists(orphan) {
		t.Error("DisableCleanup removed orphan shard")
	}
	if got := metric(s.Metrics, "filescale_scrub_last_pass_timestamp_seconds"+diskLabels(d)); got != 0 {
		t.Errorf("scrub ran while disabled: %v", got)
	}
	if got := metric(s.Metrics, "filescale_cleanup_last_pass_timestamp_seconds"+diskLabels(d)); got != 0 {
		t.Errorf("cleanup ran while disabled: %v", got)
	}
}

func TestNoEagerSyncFileRangeWrite(t *testing.T) {
	oldIdle := wbIdle
	wbIdle = 10 * time.Second
	t.Cleanup(func() { wbIdle = oldIdle })

	origWrite, origWait := syncRangeWrite, syncRangeWait
	t.Cleanup(func() {
		syncRangeWrite = origWrite
		syncRangeWait = origWait
	})
	var writes, waits atomic.Int64
	syncRangeWrite = func(f *os.File, off, n int64) {
		writes.Add(1)
		origWrite(f, off, n)
	}
	syncRangeWait = func(f *os.File, off, n int64) error {
		waits.Add(1)
		return origWait(f, off, n)
	}

	s, srv, _ := newStore(t, 5)
	d := s.list[0]
	small := blocks(random(16 << 10))
	for range 3 {
		if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), small); code != http.StatusCreated {
			t.Fatalf("PUT: %d %s", code, b)
		}
	}
	if writes.Load() != 0 || waits.Load() != 0 {
		t.Fatalf("eager sync_file_range before writeback flush: writes=%d waits=%d, want 0, 0", writes.Load(), waits.Load())
	}
	s.Close()
	if waits.Load() != 3 || writes.Load() != 0 {
		t.Errorf("after drain: writes=%d waits=%d, want 0, 3", writes.Load(), waits.Load())
	}
}

func TestMaxFlush1SerializesAndSlices(t *testing.T) {
	oldSlice := flushSlice
	flushSlice = 64 << 10
	t.Cleanup(func() { flushSlice = oldSlice })

	origWrite, origWait := syncRangeWrite, syncRangeWait
	t.Cleanup(func() {
		syncRangeWrite = origWrite
		syncRangeWait = origWait
	})

	var active, peak, writes, waits, overSlice atomic.Int64
	track := func(n int64) {
		if n > flushSlice {
			overSlice.Add(1)
		}
		cur := active.Add(1)
		for {
			old := peak.Load()
			if cur <= old || peak.CompareAndSwap(old, cur) {
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
		active.Add(-1)
	}
	syncRangeWrite = func(f *os.File, off, n int64) {
		writes.Add(1)
		track(n)
		origWrite(f, off, n)
	}
	syncRangeWait = func(f *os.File, off, n int64) error {
		waits.Add(1)
		track(n)
		return origWait(f, off, n)
	}

	m := db.NewMem()
	s, err := New(Config{
		Dirs:         []string{t.TempDir()},
		MinFree:      5,
		Token:        token,
		DB:           m,
		Client:       shard.NewClient(token),
		MaxFlush:     1,
		WriteBuf:     128 << 10,
		MaxWriteMem:  2 << 20,
		MaxDirty:     512 << 10,
		MaxWriteRate: 32 << 20, // paced: strictly 1 slice in flight (no WRITE overlap)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	single := blocks(random(100 << 10))
	multi := blocks(random(300 << 10))
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body := single
			if i%2 == 0 {
				body = multi
			}
			c := &http.Client{Transport: &http.Transport{}}
			defer c.CloseIdleConnections()
			req, _ := http.NewRequest("PUT", shardURL(srv, d.id, newID(t), 0), bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+token)
			resp, err := c.Do(req)
			if err != nil {
				t.Errorf("PUT %d: %v", i, err)
				return
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusCreated {
				t.Errorf("PUT %d: status %d, want 201", i, resp.StatusCode)
			}
		}()
	}
	wg.Wait()
	s.Close()

	if peak.Load() != 1 {
		t.Errorf("peak concurrent sync_file_range = %d, want 1", peak.Load())
	}
	if writes.Load() != 0 {
		t.Errorf("rate-limited syncFileRangeWrite calls = %d, want 0", writes.Load())
	}
	if waits.Load() < 10 || overSlice.Load() != 0 {
		t.Errorf("waits=%d overSlice=%d, want >=10 and 0", waits.Load(), overSlice.Load())
	}
}

func TestSlicedFlushUnthrottledRollingWindow(t *testing.T) {
	oldSlice := flushSlice
	flushSlice = 64 << 10
	t.Cleanup(func() { flushSlice = oldSlice })

	origWrite, origWait := syncRangeWrite, syncRangeWait
	t.Cleanup(func() {
		syncRangeWrite = origWrite
		syncRangeWait = origWait
	})

	var mu sync.Mutex
	var writeSizes, waitSizes []int64
	syncRangeWrite = func(f *os.File, off, n int64) {
		mu.Lock()
		writeSizes = append(writeSizes, n)
		mu.Unlock()
		origWrite(f, off, n)
	}
	syncRangeWait = func(f *os.File, off, n int64) error {
		mu.Lock()
		waitSizes = append(waitSizes, n)
		mu.Unlock()
		return origWait(f, off, n)
	}

	m := db.NewMem()
	s, err := New(Config{
		Dirs:        []string{t.TempDir()},
		MinFree:     5,
		Token:       token,
		DB:          m,
		Client:      shard.NewClient(token),
		MaxFlush:    1,
		WriteBuf:    256 << 10,
		MaxWriteMem: 1 << 20,
		MaxDirty:    512 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	stream := blocks(random(200 << 10))
	if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), stream); code != http.StatusCreated {
		t.Fatalf("PUT: %d %s", code, b)
	}
	s.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(writeSizes) < 4 || len(waitSizes) < 4 {
		t.Fatalf("rolling slices: writes=%v waits=%v, want >= 4 each", writeSizes, waitSizes)
	}
	var sum int64
	for _, n := range writeSizes {
		if n > flushSlice {
			t.Errorf("write slice %d > flushSlice %d", n, flushSlice)
		}
	}
	for _, n := range waitSizes {
		if n > flushSlice {
			t.Errorf("wait slice %d > flushSlice %d", n, flushSlice)
		}
		sum += n
	}
	if want := int64(len(shard.Magic) + len(stream)); sum != want {
		t.Errorf("total waited bytes = %d, want %d", sum, want)
	}
}

func TestWritebackBackgroundDrainAndIdleAge(t *testing.T) {
	// low-watermark drain runs asynchronously without waiting for wbIdle
	oldIdle := wbIdle
	wbIdle = 10 * time.Second
	t.Cleanup(func() { wbIdle = oldIdle })

	m := db.NewMem()
	s, err := New(Config{
		Dirs:          []string{t.TempDir()},
		MinFree:       5,
		Token:         token,
		DB:            m,
		Client:        shard.NewClient(token),
		MaxDirtyFiles: 8, // lowFiles = 4
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	small := blocks(random(8 << 10))
	for range 3 {
		if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), small); code != http.StatusCreated {
			t.Fatalf("PUT: %d %s", code, b)
		}
	}
	if got := metric(s.Metrics, "filescale_disk_dirty_files"+diskLabels(d)); got != 3 {
		t.Fatalf("dirty_files below low watermark = %v, want 3", got)
	}
	if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), small); code != http.StatusCreated {
		t.Fatalf("4th PUT: %d %s", code, b)
	}
	waitFor(t, "background low-watermark drain", func() bool {
		return metric(s.Metrics, "filescale_disk_dirty_files"+diskLabels(d)) == 0
	})
	srv.Close()
	s.Close()

	// steady trickle below lowFiles must not starve the idle timer
	wbIdle = 60 * time.Millisecond
	s2, err := New(Config{
		Dirs:          []string{t.TempDir()},
		MinFree:       5,
		Token:         token,
		DB:            db.NewMem(),
		Client:        shard.NewClient(token),
		MaxDirtyFiles: 256,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s2.Close)
	srv2 := newServer(t, s2)
	t.Cleanup(srv2.Close)

	d2 := s2.list[0]
	var flushed atomic.Int64
	origFlush := d2.wb.flushFn
	d2.wb.flushFn = func(item wbItem) {
		flushed.Add(1)
		origFlush(item)
	}
	for range 20 {
		if code, b := do(t, "PUT", shardURL(srv2, d2.id, newID(t), 0), small); code != http.StatusCreated {
			t.Fatalf("trickle PUT: %d %s", code, b)
		}
		if flushed.Load() > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if flushed.Load() == 0 {
		t.Error("steady trickle starved idle timer; expected background flush")
	}
}

func TestPutBackpressureWritebackAndRateBeforeContinue(t *testing.T) {
	oldWait := busyWait
	busyWait = 60 * time.Millisecond
	t.Cleanup(func() { busyWait = oldWait })

	// 1. Saturated writeback rejects before 100 Continue
	m := db.NewMem()
	s, err := New(Config{
		Dirs:          []string{t.TempDir()},
		MinFree:       5,
		Token:         token,
		DB:            m,
		Client:        shard.NewClient(token),
		MaxDirtyFiles: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	srv := newServer(t, s)
	t.Cleanup(srv.Close)

	d := s.list[0]
	started, release := make(chan struct{}), make(chan struct{})
	var hooked atomic.Bool
	origFlush := d.wb.flushFn
	d.wb.flushFn = func(item wbItem) {
		if hooked.CompareAndSwap(false, true) {
			close(started)
			<-release
		}
		origFlush(item)
	}
	small := blocks(random(8 << 10))
	if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), small); code != http.StatusCreated {
		t.Fatalf("first PUT: %d %s", code, b)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("background flush never started")
	}
	if code := expectPut(t, shardURL(srv, d.id, newID(t), 0), int64(len(small)), "Authorization", "Bearer "+token); code != http.StatusServiceUnavailable {
		t.Errorf("PUT while writeback full: %d, want 503", code)
	}
	if got := metric(s.Metrics, "filescale_disk_busy_total"+diskLabels(d)); got != 1 {
		t.Errorf("disk_busy_total = %v, want 1", got)
	}
	close(release)
	waitFor(t, "writeback drained after release", func() bool {
		return metric(s.Metrics, "filescale_disk_dirty_files"+diskLabels(d)) == 0
	})
	if code, b := do(t, "PUT", shardURL(srv, d.id, newID(t), 0), small); code != http.StatusCreated {
		t.Fatalf("PUT after writeback release: %d %s", code, b)
	}
	srv.Close()
	s.Close()

	// 2. Projected writeLimit backlog > busyWait rejects immediately before 100 Continue
	busyWait = 100 * time.Millisecond
	oldSlice := flushSlice
	flushSlice = 64 << 10
	t.Cleanup(func() { flushSlice = oldSlice })

	s2, err := New(Config{
		Dirs:         []string{t.TempDir()},
		MinFree:      5,
		Token:        token,
		DB:           db.NewMem(),
		Client:       shard.NewClient(token),
		MaxWriteRate: 256 << 10, // 128 KiB takes ~500ms > 100ms busyWait
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s2.Close)
	srv2 := newServer(t, s2)
	t.Cleanup(srv2.Close)

	d2 := s2.list[0]
	med := blocks(random(128 << 10))
	if code, b := do(t, "PUT", shardURL(srv2, d2.id, newID(t), 0), med); code != http.StatusCreated {
		t.Fatalf("rate-limited PUT 1: %d %s", code, b)
	}
	start := time.Now()
	if code := expectPut(t, shardURL(srv2, d2.id, newID(t), 0), int64(len(med)), "Authorization", "Bearer "+token); code != http.StatusServiceUnavailable {
		t.Errorf("burst PUT under MaxWriteRate: %d, want 503", code)
	}
	if took := time.Since(start); took > 70*time.Millisecond {
		t.Errorf("rate-limit 503 took %v, want immediate reject", took)
	}
	if got := metric(s2.Metrics, "filescale_disk_busy_total"+diskLabels(d2)); got != 1 {
		t.Errorf("rate-limit disk_busy_total = %v, want 1", got)
	}
	waitFor(t, "rate backlog cleared", func() bool { return d2.wb.projectedDelay() == 0 })
	if code, b := do(t, "PUT", shardURL(srv2, d2.id, newID(t), 0), med); code != http.StatusCreated {
		t.Fatalf("PUT after rate backlog cleared: %d %s", code, b)
	}
	srv2.Close()
	s2.Close()

	// 3. Shared busyWait deadline: bufs + wb waits do not stack past one busyWait
	busyWait = 150 * time.Millisecond
	s3, err := New(Config{
		Dirs:          []string{t.TempDir()},
		MinFree:       5,
		Token:         token,
		DB:            db.NewMem(),
		Client:        shard.NewClient(token),
		WriteBuf:      128 << 10,
		MaxWriteMem:   128 << 10,
		MaxDirty:      128 << 10,
		MaxDirtyFiles: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s3.Close)
	srv3 := newServer(t, s3)
	t.Cleanup(srv3.Close)

	d3 := s3.list[0]
	started3, release3 := make(chan struct{}), make(chan struct{})
	var hooked3 atomic.Bool
	origFlush3 := d3.wb.flushFn
	d3.wb.flushFn = func(item wbItem) {
		if hooked3.CompareAndSwap(false, true) {
			close(started3)
			<-release3
		}
		origFlush3(item)
	}
	var releaseOnce sync.Once
	releaseFlush3 := func() { releaseOnce.Do(func() { close(release3) }) }
	t.Cleanup(releaseFlush3)
	if code, b := do(t, "PUT", shardURL(srv3, d3.id, newID(t), 0), small); code != http.StatusCreated {
		t.Fatalf("seed PUT: %d %s", code, b)
	}
	<-started3
	if !d3.bufs.acquire(context.Background(), 128<<10, time.Second) {
		t.Fatal("acquire full write budget failed")
	}
	go func() {
		time.Sleep(80 * time.Millisecond)
		d3.bufs.release(128 << 10)
	}()
	start3 := time.Now()
	if code := expectPut(t, shardURL(srv3, d3.id, newID(t), 0), int64(len(small)), "Authorization", "Bearer "+token); code != http.StatusServiceUnavailable {
		t.Errorf("shared-deadline PUT: %d, want 503", code)
	}
	releaseFlush3()
	if took := time.Since(start3); took > 260*time.Millisecond {
		t.Errorf("shared-deadline 503 took %v, want ~150ms (not stacked 300ms)", took)
	}
}
