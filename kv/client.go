package redis

import (
    "context"
    "time"
    "github.com/redis/go-redis/v9"
)

// Client wraps the underlying go-redis client so you can control your public API.
type Client struct {
    rdb *redis.Client
}

// Config holds connection options.
// Let the final application decide what to pass here.
type Config struct {
    Addr     string        // e.g. "localhost:6379"
    Password string        // e.g. "mysecret", or "" for no auth
    DB       int           // 0 by default
    Timeout  time.Duration // optional, e.g. 5 * time.Second
}

// NewClient initializes and pings Redis to ensure it's reachable.
func NewClient(cfg Config) (*Client, error) {
    opt := &redis.Options{
        Addr:     cfg.Addr,
        Password: cfg.Password,
        DB:       cfg.DB,
    }
    if cfg.Timeout > 0 {
        opt.DialTimeout = cfg.Timeout
        opt.ReadTimeout = cfg.Timeout
        opt.WriteTimeout = cfg.Timeout
    }

    rdb := redis.NewClient(opt)

    // Check connectivity
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()

    if err := rdb.Ping(ctx).Err(); err != nil {
        return nil, err
    }

    return &Client{rdb: rdb}, nil
}

// Close should be called by the application when done.
func (c *Client) Close() error {
    if c == nil || c.rdb == nil {
        return nil
    }
    return c.rdb.Close()
}

// Example helper methods you might expose:
func (c *Client) Set(ctx context.Context, key string, value any, ttl time.Duration) error {
    return c.rdb.Set(ctx, key, value, ttl).Err()
}

func (c *Client) Get(ctx context.Context, key string) (string, error) {
    return c.rdb.Get(ctx, key).Result()
}
