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

// ErrClosed returned if storage closed.
var ErrClosed = errors.New("storage closed")

type item struct {
	Value      string
	Expiration int64 // Unix-timestamp in microseconds
}

type lockValue struct {
	token      string
	expiration int64 // Unix-timestamp in microseconds
}

// ticker - Custom ticker interface
type ticker interface {
	C() <-chan time.Time
}

// timeTicker - ticker implementation with Time.Ticker
type timeTicker struct {
	t time.Ticker
}

// C the channel on which the ticks are delivered
func (t *timeTicker) C() <-chan time.Time {
	return t.t.C
}

// Clock interface for in memory storage.
type Clock interface {
	Now() time.Time
	NewTicker(d time.Duration) ticker
}

// realClock - Clock implementation with time package.
type realClock struct{}

func (c *realClock) Now() time.Time {
	return time.Now()
}

func (c *realClock) NewTicker(d time.Duration) ticker {
	return &timeTicker{t: *time.NewTicker(d)}
}

// inMemoryStorage Implements storage.Storage.
type inMemoryStorage struct {
	items           map[string]*item
	muItems         sync.RWMutex
	close           chan struct{}
	stopped         chan struct{}
	clock           Clock
	cleanupInterval time.Duration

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
		items:           make(map[string]*item),
		lock:            make(map[string]*lockValue),
		clock:           &realClock{},
		cleanupInterval: cleanupInterval,
		close:           make(chan struct{}),
		stopped:         make(chan struct{}),
	}
	go store.loop()
	return store
}

func (c *inMemoryStorage) loop() {
	if c.cleanupInterval == 0 {
		return
	}

	ticker := c.clock.NewTicker(c.cleanupInterval)
	for {
		select {
		case <-ticker.C():
			c.cleanup()
		case <-c.close:
			close(c.stopped)
			return
		}
	}
}

func (c *inMemoryStorage) cleanup() {
	c.muItems.Lock()
	for k, item := range c.items {
		if item.Expiration > 0 && c.clock.Now().UnixMicro() > item.Expiration {
			delete(c.items, k)
		}
	}
	c.muItems.Unlock()

	c.muLock.Lock()
	for k, lock := range c.lock {
		if c.clock.Now().UnixMicro() > lock.expiration {
			delete(c.lock, k)
		}
	}
	c.muLock.Unlock()
}

func (c *inMemoryStorage) Close(ctx context.Context) error {
	select {
	case <-c.close:
		return ErrClosed
	default:
	}

	close(c.close)
	c.muItems.Lock()
	c.items = nil // free memory by garbage collector
	c.muItems.Unlock()

	if c.cleanupInterval == 0 {
		close(c.stopped)
		return nil
	}

	select {
	case <-c.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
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

	if item.Expiration > 0 && c.clock.Now().UnixMicro() > item.Expiration {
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
		expiration = c.clock.Now().Add(ttl).UnixMicro()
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

	ticker := c.clock.NewTicker(time.Millisecond + time.Microsecond*time.Duration(rand.Intn(1000)))

	for {
		now := c.clock.Now()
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
		case <-ticker.C():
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

	t := c.clock.Now().UnixMicro()

	if v.token != token || (v.token == token && v.expiration < t) {
		return storage.ErrLockOwner
	}

	delete(c.lock, lockKey)

	return nil
}
