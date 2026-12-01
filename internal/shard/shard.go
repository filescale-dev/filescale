package shard

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"net"
	"net/http"
	"sync"
	"time"

	"filescale/internal/db"
)

const Magic = "FSHD\x01"

// Stall is how long a stream may go without moving a block before it's dropped.
const Stall = 30 * time.Second

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func CRC(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

// Check splits a wire block (data + 4-byte little-endian CRC32C) and reports whether it's intact.
func Check(block []byte) ([]byte, bool) {
	n := len(block) - 4
	if n < 0 {
		return nil, false
	}
	return block[:n], CRC(block[:n]) == binary.LittleEndian.Uint32(block[n:])
}

func URL(addr string, store, file db.UUID, shard int) string {
	return fmt.Sprintf("http://%s/v1/%s/%s/%d", addr, store, file, shard)
}

// Client talks to the store API.
type Client struct {
	HTTP  *http.Client
	Token string
	RTT   func(addr string) time.Duration // round trip to a store, nil = LAN
}

func NewClient(token string) *Client {
	c := &Client{Token: token}
	var d net.Dialer
	c.HTTP = &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, c.Wait(2*time.Second, addr))
			defer cancel()
			return d.DialContext(ctx, network, addr)
		},
		MaxIdleConnsPerHost: 256,
		IdleConnTimeout:     60 * time.Second, // below the store's IdleTimeout
		// the serve's own 100 Continue timer decides, Go never sends a body unasked
		ExpectContinueTimeout: Stall,
	}}
	return c
}

// Wait is a LAN wait stretched for a far store: base + 4 round trips.
func (c *Client) Wait(base time.Duration, addr string) time.Duration {
	if c.RTT == nil {
		return base
	}
	return base + 4*c.RTT(addr)
}

func (c *Client) Do(req *http.Request) (*http.Response, error) {
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	return c.HTTP.Do(req)
}

// RateLimiter paces byte operations with GCRA virtual scheduling; nil is unlimited.
type RateLimiter struct {
	mu   sync.Mutex
	rate int64 // bytes/s
	next time.Time
}

func NewRateLimiter(bytesPerSec int64) *RateLimiter {
	if bytesPerSec <= 0 {
		return nil
	}
	return &RateLimiter{rate: bytesPerSec}
}

// Delay returns how long before the next unit can proceed without advancing next.
func (r *RateLimiter) Delay() time.Duration {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	d := time.Until(r.next)
	r.mu.Unlock()
	return max(0, d)
}

// Duration returns how long n units take at r's rate, 0 when unlimited.
func (r *RateLimiter) Duration(n int64) time.Duration {
	if r == nil || n <= 0 {
		return 0
	}
	return time.Duration(float64(n) * float64(time.Second) / float64(r.rate))
}

// TryWait waits up to maxWait for n units; if the projected wait exceeds
// maxWait, it returns (false, nil) immediately without advancing next.
func (r *RateLimiter) TryWait(ctx context.Context, n int64, maxWait time.Duration) (bool, error) {
	if r == nil || n <= 0 {
		return true, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	dur := time.Duration(float64(n) * float64(time.Second) / float64(r.rate))
	if dur <= 0 {
		return true, nil
	}
	r.mu.Lock()
	now := time.Now()
	base := r.next
	if base.Before(now) {
		base = now
	}
	wait := base.Sub(now)
	if wait > maxWait {
		r.mu.Unlock()
		return false, nil
	}
	r.next = base.Add(dur)
	r.mu.Unlock()
	if wait <= 0 {
		return true, nil
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C:
		return true, nil
	case <-ctx.Done():
		r.mu.Lock()
		r.next = r.next.Add(-dur)
		r.mu.Unlock()
		return false, ctx.Err()
	}
}

func (r *RateLimiter) Wait(ctx context.Context, n int64) error {
	if r == nil || n <= 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	dur := time.Duration(float64(n) * float64(time.Second) / float64(r.rate))
	if dur <= 0 {
		return nil
	}
	r.mu.Lock()
	now := time.Now()
	if r.next.Before(now) {
		r.next = now
	}
	wait := r.next.Sub(now)
	r.next = r.next.Add(dur)
	r.mu.Unlock()
	if wait <= 0 {
		return nil
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		r.mu.Lock()
		r.next = r.next.Add(-dur)
		r.mu.Unlock()
		return ctx.Err()
	}
}
