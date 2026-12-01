package store

import (
	"errors"
	"os"
	"runtime"
	"time"

	"golang.org/x/sys/unix"
)

func bootTime() (time.Time, error) {
	var si unix.Sysinfo_t
	if err := unix.Sysinfo(&si); err != nil {
		return time.Time{}, err
	}
	return time.Now().Add(-time.Duration(si.Uptime) * time.Second), nil
}

func diskSpace(dir string) (free, total int64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), int64(st.Blocks) * int64(st.Bsize), nil
}

// Go's async preemption can interrupt blocking unix syscalls with EINTR.
func ignoringEINTR(fn func() error) error {
	for {
		err := fn()
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func openNoAtime(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOATIME, 0)
	if errors.Is(err, unix.EPERM) {
		return os.Open(path)
	}
	return f, err
}

func openDirNoAtime(dir string) (*os.File, error) {
	f, err := os.OpenFile(dir, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOATIME, 0)
	if errors.Is(err, unix.EPERM) {
		return os.OpenFile(dir, os.O_RDONLY|unix.O_DIRECTORY, 0)
	}
	return f, err
}

// preallocate reserves a shard's full size up front so multi-chunk writes land in one extent.
func preallocate(f *os.File, n int64) {
	_ = ignoringEINTR(func() error { return unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, n) })
	runtime.KeepAlive(f)
}

// sequential tells the kernel a shard is read front to back: twice the readahead.
func sequential(f *os.File) {
	_ = ignoringEINTR(func() error { return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_SEQUENTIAL) })
	runtime.KeepAlive(f)
}

func randomAccess(f *os.File) {
	_ = ignoringEINTR(func() error { return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_RANDOM) })
	runtime.KeepAlive(f)
}

var fadviseDontNeed = func(f *os.File, off, n int64) {
	_ = ignoringEINTR(func() error { return unix.Fadvise(int(f.Fd()), off, n, unix.FADV_DONTNEED) })
	runtime.KeepAlive(f)
}

func dontNeed(f *os.File) { dontNeedRange(f, 0, 0) }

func dontNeedRange(f *os.File, off, n int64) { fadviseDontNeed(f, off, n) }

var syncRangeWrite = func(f *os.File, off, n int64) {
	_ = ignoringEINTR(func() error { return unix.SyncFileRange(int(f.Fd()), off, n, unix.SYNC_FILE_RANGE_WRITE) })
	runtime.KeepAlive(f)
}

var syncRangeWait = func(f *os.File, off, n int64) error {
	err := ignoringEINTR(func() error {
		return unix.SyncFileRange(int(f.Fd()), off, n,
			unix.SYNC_FILE_RANGE_WAIT_BEFORE|unix.SYNC_FILE_RANGE_WRITE|unix.SYNC_FILE_RANGE_WAIT_AFTER)
	})
	runtime.KeepAlive(f)
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
		return nil
	}
	return err
}

func syncFileRangeWrite(f *os.File, off, n int64) {
	if n <= 0 {
		return
	}
	syncRangeWrite(f, off, n)
}

func syncFileRangeWait(f *os.File, off, n int64) error {
	if n <= 0 {
		return nil
	}
	return syncRangeWait(f, off, n)
}

func fdatasync(f *os.File) error {
	err := ignoringEINTR(func() error { return unix.Fdatasync(int(f.Fd())) })
	runtime.KeepAlive(f)
	return err
}
