package utils

import (
	"context"
	"sync"
	"time"
)

// Cache caches values by string key.
type Cache[V any] struct {
	sync.Mutex
	generation uint64
	ttl        time.Duration
	entries    map[string]CacheEntry[V]
}

type CacheEntry[V any] struct {
	value   V
	expires time.Time
}

func NewCache[V any](ttl time.Duration) *Cache[V] {
	return &Cache[V]{
		ttl:     ttl,
		entries: make(map[string]CacheEntry[V]),
	}
}

func (c *Cache[V]) Clear() {
	c.Lock()
	defer c.Unlock()

	c.generation++
	c.entries = make(map[string]CacheEntry[V])
}

func (c *Cache[V]) Load(ctx context.Context, key string, load func() (V, error)) (V, error) {
	for {
		if err := ctx.Err(); err != nil {
			var null V
			return null, err
		}

		c.Lock()
		entry, ok := c.entries[key]
		if ok && time.Now().Before(entry.expires) {
			c.Unlock()
			return entry.value, nil
		}
		delete(c.entries, key)
		generation := c.generation
		c.Unlock()

		value, err := load()
		c.Lock()
		if generation != c.generation {
			c.Unlock()
			continue
		}
		if err == nil {
			c.entries[key] = CacheEntry[V]{value: value, expires: time.Now().Add(c.ttl)}
		}
		c.Unlock()

		return value, err
	}
}
