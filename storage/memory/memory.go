package memory

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/XTrau/ratelimiter/storage"
)

var ErrClosed = errors.New("cache closed")

type cacheItem struct {
	Value      string
	Expiration int64 // Unix-timestamp in nanoseconds
}

// Implements storage.Storage.
type InMemoryStorage struct {
	items map[string]cacheItem
	mu    sync.RWMutex
	close chan struct{}
}

// NewStorage - returns InMemoryStorage.
//
// cleanupInterval - cache cleanup interval, set 0 to disable cleanup.
// Cleanup is blocking the cache, so don't set too small interval.
// Cleanup is running in gorutine, call Close() method to prevent gorutine leak.
func NewStorage(cleanupInterval time.Duration) *InMemoryStorage {
	cache := &InMemoryStorage{
		items: make(map[string]cacheItem),
		close: make(chan struct{}),
	}
	go cache.loop(cleanupInterval)
	return cache
}

func (c *InMemoryStorage) loop(cleanupInterval time.Duration) {
	if cleanupInterval == 0 {
		return
	}

	ticker := time.NewTicker(cleanupInterval)
	for {
		select {
		case <-ticker.C:
			c.cleanup()
		case <-c.close:
			return
		}
	}
}

func (c *InMemoryStorage) cleanup() {
	c.mu.Lock()
	for k, item := range c.items {
		if item.Expiration > 0 && time.Now().UnixNano() > item.Expiration {
			delete(c.items, k)
		}
	}
	c.mu.Unlock()
}

func (c *InMemoryStorage) Close() error {
	select {
	case <-c.close:
		return ErrClosed
	default:
	}

	close(c.close)
	c.mu.Lock()
	c.items = nil // free memory by garbage collector
	c.mu.Unlock()
	return nil
}

func (c *InMemoryStorage) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	select {
	case <-c.close:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	var expiration int64
	if ttl > 0 {
		expiration = time.Now().Add(ttl).UnixNano()
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.items[key] = cacheItem{Value: value, Expiration: expiration}
	return nil
}

func (c *InMemoryStorage) Get(ctx context.Context, key string) (string, error) {
	select {
	case <-c.close:
		return "", ErrClosed
	case <-ctx.Done():
		return "", ctx.Err()
	default:
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	item, ok := c.items[key]
	if !ok {
		return "", storage.ErrKeyNotExists
	}

	if item.Expiration > 0 && time.Now().UnixNano() > item.Expiration {
		return "", storage.ErrKeyNotExists
	}

	return item.Value, nil
}

func (c *InMemoryStorage) Lock(ctx context.Context, key string, ttl time.Duration) (string, error) {
	select {
	case <-c.close:
		return "", ErrClosed
	case <-ctx.Done():
		return "", ctx.Err()
	default:
	}

	return "", nil
}

func (c *InMemoryStorage) Unlock(ctx context.Context, key, token string) error {
	select {
	case <-c.close:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	return nil
}
