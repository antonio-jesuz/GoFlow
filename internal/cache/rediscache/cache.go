// Package rediscache implements service.Cache on top of Redis.
package rediscache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/antonio-jesuz/goflow/internal/domain"
)

// Cache is a thin wrapper around a go-redis client.
type Cache struct {
	client *redis.Client
}

// New creates a Cache connected (lazily) to addr (host:port).
func New(addr string) *Cache {
	return &Cache{client: redis.NewClient(&redis.Options{Addr: addr})}
}

// Get returns the value for key or domain.ErrCacheMiss.
func (c *Cache) Get(ctx context.Context, key string) ([]byte, error) {
	b, err := c.client.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, domain.ErrCacheMiss
	}
	return b, err
}

// Set stores a value with a TTL.
func (c *Cache) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	return c.client.Set(ctx, key, val, ttl).Err()
}

// Delete removes a key.
func (c *Cache) Delete(ctx context.Context, key string) error {
	return c.client.Del(ctx, key).Err()
}

// SetNX stores a value only if the key does not exist and reports whether it did.
func (c *Cache) SetNX(ctx context.Context, key string, val []byte, ttl time.Duration) (bool, error) {
	return c.client.SetNX(ctx, key, val, ttl).Result()
}

// Ping checks Redis connectivity.
func (c *Cache) Ping(ctx context.Context) error { return c.client.Ping(ctx).Err() }

// Close releases the connection pool.
func (c *Cache) Close() error { return c.client.Close() }
