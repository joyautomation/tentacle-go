package redis

import (
    "context"
    "testing"
    "time"

    "github.com/alicebob/miniredis/v2"
)

func newTestClient(t *testing.T) *Client {
    t.Helper()

    // Start in-memory Redis
    s, err := miniredis.Run()
    if err != nil {
        t.Fatalf("failed to start miniredis: %v", err)
    }

    t.Cleanup(s.Close)

    cfg := Config{
        Addr: s.Addr(), // host:port from miniredis
        DB:   0,
        // Timeout: 0 is fine here
    }

    c, err := NewClient(cfg)
    if err != nil {
        t.Fatalf("NewClient failed: %v", err)
    }

    t.Cleanup(func() {
        _ = c.Close()
    })

    return c
}

func TestNewClient_Success(t *testing.T) {
    c := newTestClient(t)
    if c == nil || c.rdb == nil {
        t.Fatalf("expected non-nil client and rdb")
    }
}

func TestSetAndGet(t *testing.T) {
    c := newTestClient(t)

    ctx := context.Background()
    key := "foo"
    val := "bar"

    if err := c.Set(ctx, key, val, 5*time.Minute); err != nil {
        t.Fatalf("Set failed: %v", err)
    }

    got, err := c.Get(ctx, key)
    if err != nil {
        t.Fatalf("Get failed: %v", err)
    }
    if got != val {
        t.Fatalf("expected %q, got %q", val, got)
    }
}

func TestNewClient_FailsOnBadAddress(t *testing.T) {
    cfg := Config{
        Addr: "127.0.0.1:0", // invalid port, no server listening
        DB:   0,
    }

    c, err := NewClient(cfg)
    if err == nil {
        c.Close()
        t.Fatalf("expected error for unreachable Redis, got nil")
    }
}