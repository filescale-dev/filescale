package shard

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func TestCheck(t *testing.T) {
	data := []byte("hello")
	block := binary.LittleEndian.AppendUint32(bytes.Clone(data), CRC(data))
	if got, ok := Check(block); !ok || !bytes.Equal(got, data) {
		t.Errorf("good block: %q, %v", got, ok)
	}
	block[0] ^= 1
	if _, ok := Check(block); ok {
		t.Error("flipped bit passed the CRC")
	}
	if _, ok := Check([]byte{1, 2, 3}); ok {
		t.Error("3-byte block passed")
	}
	if got, ok := Check(binary.LittleEndian.AppendUint32(nil, CRC(nil))); !ok || len(got) != 0 {
		t.Error("empty block (size 0 file) should pass")
	}
}

// Any intact block passes, a flipped bit in the data or the CRC fails, nothing panics.
func FuzzCheck(f *testing.F) {
	f.Add([]byte("hello"), uint32(0), uint8(0))
	f.Add([]byte{}, uint32(0), uint8(7))
	f.Add([]byte{1, 2, 3}, uint32(5), uint8(3))
	f.Fuzz(func(t *testing.T, b []byte, at uint32, bit uint8) {
		Check(b)
		block := binary.LittleEndian.AppendUint32(bytes.Clone(b), CRC(b))
		if got, ok := Check(block); !ok || !bytes.Equal(got, b) {
			t.Fatalf("intact block failed: %x", b)
		}
		i := int(at % uint32(len(block))) // one flip per input, not one per byte
		block[i] ^= 1 << (bit % 8)
		if _, ok := Check(block); ok {
			t.Fatalf("bit %d of byte %d flipped and passed: %x", bit%8, i, b)
		}
	})
}

func TestWait(t *testing.T) {
	c := NewClient("")
	if got := c.Wait(2*time.Second, "10.0.0.7:8081"); got != 2*time.Second {
		t.Errorf("no RTT known: %v", got)
	}
	c.RTT = func(string) time.Duration { return 150 * time.Millisecond } // far DC
	if got := c.Wait(2*time.Second, "10.0.0.7:8081"); got != 2600*time.Millisecond {
		t.Errorf("150ms away: %v, want 2.6s", got)
	}
}

func TestListen(t *testing.T) {
	ln, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		if c, err := ln.Accept(); err == nil {
			c.Write([]byte("ok"))
			c.Close()
		}
	}()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	b, _ := io.ReadAll(c)
	if string(b) != "ok" {
		t.Errorf("read %q", b)
	}
}

func TestRateLimiter(t *testing.T) {
	var nilRL *RateLimiter
	if err := nilRL.Wait(context.Background(), 1<<20); err != nil {
		t.Fatalf("nil limiter: %v", err)
	}
	rl := NewRateLimiter(1 << 20) // 1 MiB/s
	start := time.Now()
	for range 3 {
		if err := rl.Wait(context.Background(), 128<<10); err != nil {
			t.Fatal(err)
		}
	}
	// first is immediate, next two wait ~125ms each
	if took := time.Since(start); took < 200*time.Millisecond {
		t.Errorf("3x128KiB at 1MiB/s took %v, want >= 200ms", took)
	}
	// cancelled wait refunds its reservation
	cctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := rl.Wait(cctx, 2<<20); err == nil {
		t.Error("cancelled wait succeeded")
	}
	time.Sleep(150 * time.Millisecond)
	s2 := time.Now()
	if err := rl.Wait(context.Background(), 64<<10); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(s2); took > 100*time.Millisecond {
		t.Errorf("after cancelled wait refund, took %v", took)
	}
}

func TestRateLimiterTryWait(t *testing.T) {
	var nilRL *RateLimiter
	if ok, err := nilRL.TryWait(context.Background(), 1, 0); !ok || err != nil {
		t.Fatalf("nil TryWait = (%v, %v)", ok, err)
	}
	rl := NewRateLimiter(5) // 200ms per op
	// first op is immediate and schedules next at +200ms
	if ok, err := rl.TryWait(context.Background(), 1, 100*time.Millisecond); !ok || err != nil {
		t.Fatalf("first TryWait = (%v, %v)", ok, err)
	}
	// projected wait (~200ms) > maxWait (50ms): must reject immediately without advancing next
	start := time.Now()
	if ok, err := rl.TryWait(context.Background(), 1, 50*time.Millisecond); ok || err != nil {
		t.Fatalf("over-budget TryWait = (%v, %v), want (false, nil)", ok, err)
	}
	if took := time.Since(start); took > 30*time.Millisecond {
		t.Errorf("rejected TryWait blocked for %v", took)
	}
	// burst of rejected calls must not push next forward
	for range 10 {
		if ok, err := rl.TryWait(context.Background(), 1, 50*time.Millisecond); ok || err != nil {
			t.Fatalf("repeat rejected TryWait = (%v, %v)", ok, err)
		}
	}
	// after original 200ms window passes, TryWait succeeds immediately
	time.Sleep(220 * time.Millisecond)
	s2 := time.Now()
	if ok, err := rl.TryWait(context.Background(), 1, 50*time.Millisecond); !ok || err != nil {
		t.Fatalf("post-window TryWait = (%v, %v), want (true, nil)", ok, err)
	}
	if took := time.Since(s2); took > 30*time.Millisecond {
		t.Errorf("rejected calls advanced next: waited %v", took)
	}
}

func TestRateLimiterDelayAndDuration(t *testing.T) {
	var nilRL *RateLimiter
	if d := nilRL.Delay(); d != 0 {
		t.Errorf("nil Delay = %v, want 0", d)
	}
	if d := nilRL.Duration(1 << 20); d != 0 {
		t.Errorf("nil Duration = %v, want 0", d)
	}
	rl := NewRateLimiter(1 << 20) // 1 MiB/s
	if d := rl.Duration(0); d != 0 {
		t.Errorf("Duration(0) = %v, want 0", d)
	}
	if d := rl.Duration(256 << 10); d != 250*time.Millisecond {
		t.Errorf("Duration(256KiB) = %v, want 250ms", d)
	}
	if d := rl.Delay(); d != 0 {
		t.Errorf("idle Delay = %v, want 0", d)
	}
	if err := rl.Wait(context.Background(), 256<<10); err != nil {
		t.Fatal(err)
	}
	// Delay reports the reserved window without advancing next
	d1 := rl.Delay()
	d2 := rl.Delay()
	if d1 < 150*time.Millisecond || d1 > 300*time.Millisecond {
		t.Errorf("post-Wait Delay = %v, want ~250ms", d1)
	}
	if d2 > d1 {
		t.Errorf("second Delay %v > first %v", d2, d1)
	}
	time.Sleep(270 * time.Millisecond)
	if d := rl.Delay(); d != 0 {
		t.Errorf("decayed Delay = %v, want 0", d)
	}
}
