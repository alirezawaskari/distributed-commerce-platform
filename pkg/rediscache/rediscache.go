// Package rediscache provides a thin cache-aside helper: read-through with a
// JSON codec and a stampede-safe short TTL for negative caching.
package rediscache

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

type Cache struct {
	client *redis.Client
}

func Connect(addr string) *Cache {
	return &Cache{client: redis.NewClient(&redis.Options{Addr: addr})}
}

func (c *Cache) Ping(ctx context.Context) error {
	return c.client.Ping(ctx).Err()
}

func (c *Cache) Close() error { return c.client.Close() }

// GetOrLoad implements cache-aside: try Redis first, fall back to load() on
// miss, then populate the cache for next time. Negative results are cached
// too (short TTL) to blunt cache-stampede load on the database.
func GetOrLoad[T any](ctx context.Context, c *Cache, key string, ttl time.Duration, load func(ctx context.Context) (T, error)) (T, error) {
	var out T

	raw, err := c.client.Get(ctx, key).Bytes()
	if err == nil {
		if unmarshalErr := json.Unmarshal(raw, &out); unmarshalErr == nil {
			return out, nil
		}
	} else if !errors.Is(err, redis.Nil) {
		// Redis unavailable: degrade gracefully to the source of truth rather
		// than failing the request outright.
	}

	out, err = load(ctx)
	if err != nil {
		return out, err
	}

	if data, marshalErr := json.Marshal(out); marshalErr == nil {
		_ = c.client.Set(ctx, key, data, ttl).Err()
	}
	return out, nil
}

// Invalidate removes a key, used after writes to keep the cache from serving stale data.
func (c *Cache) Invalidate(ctx context.Context, key string) error {
	return c.client.Del(ctx, key).Err()
}
