package memory

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/XTrau/go-ratelimiter/storage"
)

var ErrClosed = errors.New("storage closed")

type item struct {
	Value      string
	Expiration int64 // Unix-timestamp in microseconds
}

type lockValue struct {
	token      string
	expiration int64 // Unix-timestamp in microseconds
}

// inMemoryStorage Implements storage.Storage.
type inMemoryStorage struct {
	items   map[string]*item
	muItems sync.RWMutex
	close   chan struct{}

	lock   map[string]*lockValue
	muLock sync.Mutex
}

// NewStorage - returns InMemoryStorage.
//
// cleanupInterval - storage cleanup interval, set 0 to disable cleanup.
// Cleanup is cleaning expired keys in storage.
// Cleanup is blocking the storage, so don't set too small interval.
// Cleanup is running in gorutine, call Close() method to close storage and prevent gorutine leak.
func NewStorage(cleanupInterval time.Duration) *inMemoryStorage {
	store := &inMemoryStorage{
		items: make(map[string]*item),
		lock:  make(map[string]*lockValue),
		close: make(chan struct{}),
	}
	go store.loop(cleanupInterval)
	return store
}

func (c *inMemoryStorage) loop(cleanupInterval time.Duration) {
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

func (c *inMemoryStorage) cleanup() {
	c.muItems.Lock()
	for k, item := range c.items {
		if item.Expiration > 0 && time.Now().UnixMicro() > item.Expiration {
			delete(c.items, k)
		}
	}
	c.muItems.Unlock()

	c.muLock.Lock()
	for k, lock := range c.lock {
		if time.Now().UnixMicro() > lock.expiration {
			delete(c.lock, k)
		}
	}
	c.muLock.Unlock()
}

func (c *inMemoryStorage) Close() error {
	select {
	case <-c.close:
		return ErrClosed
	default:
	}

	close(c.close)
	c.muItems.Lock()
	c.items = nil // free memory by garbage collector
	c.muItems.Unlock()
	return nil
}

func (c *inMemoryStorage) Get(ctx context.Context, key string) (string, error) {
	select {
	case <-c.close:
		return "", ErrClosed
	case <-ctx.Done():
		return "", ctx.Err()
	default:
	}

	if c.isLockKey(key) {
		return "", storage.ErrLockKey
	}

	c.muItems.RLock()
	defer c.muItems.RUnlock()

	item, ok := c.items[key]
	if !ok {
		return "", storage.ErrKeyNotExists
	}

	if item.Expiration > 0 && time.Now().UnixMicro() > item.Expiration {
		return "", storage.ErrKeyNotExists
	}

	return item.Value, nil
}

func (c *inMemoryStorage) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	select {
	case <-c.close:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if c.isLockKey(key) {
		return storage.ErrLockKey
	}

	var expiration int64
	if ttl > 0 {
		expiration = time.Now().Add(ttl).UnixMicro()
	}

	c.muItems.Lock()
	defer c.muItems.Unlock()
	c.items[key] = &item{Value: value, Expiration: expiration}
	return nil
}

func (c *inMemoryStorage) Delete(ctx context.Context, key string) error {
	select {
	case <-c.close:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if c.isLockKey(key) {
		return storage.ErrLockKey
	}

	c.muItems.Lock()
	defer c.muItems.Unlock()
	if _, ok := c.items[key]; !ok {
		return storage.ErrKeyNotExists
	}
	delete(c.items, key)

	return nil
}

func (c *inMemoryStorage) lockKey(key string) string {
	return fmt.Sprintf("lock:%s", key)
}

func (c *inMemoryStorage) isLockKey(key string) bool {
	return strings.HasPrefix(key, "lock:")
}

func (c *inMemoryStorage) Lock(ctx context.Context, key string, ttl time.Duration) (string, error) {
	select {
	case <-c.close:
		return "", ErrClosed
	case <-ctx.Done():
		return "", ctx.Err()
	default:
	}

	if ttl == 0 {
		return "", storage.ErrZeroLockTTL
	}

	token := uuid.New().String()
	lockKey := c.lockKey(key)

	ticker := time.NewTicker(time.Millisecond + time.Microsecond*time.Duration(rand.Intn(1000)))

	for {
		now := time.Now()
		t := now.UnixMicro()

		c.muLock.Lock()

		v, ok := c.lock[lockKey]

		if !ok {
			v = &lockValue{}
			c.lock[lockKey] = v
		}

		var acquired bool
		if v.expiration < t {
			v.expiration = now.Add(ttl).UnixMicro()
			v.token = token
			acquired = true
		}

		c.muLock.Unlock()

		if acquired {
			return token, nil
		}

		select {
		case <-c.close:
			return "", ErrClosed
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
		}
	}
}

func (c *inMemoryStorage) Unlock(ctx context.Context, key, token string) error {
	select {
	case <-c.close:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	lockKey := c.lockKey(key)

	c.muLock.Lock()
	defer c.muLock.Unlock()

	v, ok := c.lock[lockKey]
	if !ok {
		return storage.ErrLockOwner
	}

	t := time.Now().UnixMicro()

	if v.token != token || (v.token == token && v.expiration < t) {
		return storage.ErrLockOwner
	}

	delete(c.lock, lockKey)

	return nil
}
