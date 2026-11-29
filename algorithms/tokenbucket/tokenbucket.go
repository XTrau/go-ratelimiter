package tokenbucket

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/XTrau/ratelimiter"
	"github.com/XTrau/ratelimiter/storage"
)

const LockTTL = time.Second * 30

// TODO: Calculate max key ttl by refill rate and capacity
const KeyTTL = time.Minute * 15

var (
	ErrCapacity   = errors.New("capacity must be greater than zero")
	ErrRefillRate = errors.New("refill rate must be non-negative")
)

type Config struct {
	// Max tokens per key.
	Capacity int
	// Refill tokens per second
	RefillRate float64
}

func (c *Config) validate() error {
	if c.Capacity <= 0 {
		return ErrCapacity
	}

	if c.RefillRate < 0 {
		return ErrRefillRate
	}

	return nil
}

func New(store storage.Storage, config Config) (ratelimiter.Limiter, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}

	if optimized, ok := store.(optimizedStorage); ok {
		return newOptimized(optimized, config), nil
	}

	return newGeneric(store, config), nil
}

type optimizedStorage interface {
	storage.Storage
	storage.TokenBucketCapability
}

// Version of token bucket if storage have more optimized method.
type optimizedTokenBucket struct {
	capacity   int
	refillRate float64
	store      optimizedStorage
}

func newOptimized(store optimizedStorage, config Config) *optimizedTokenBucket {
	return &optimizedTokenBucket{
		capacity:   config.Capacity,
		refillRate: config.RefillRate,
		store:      store,
	}
}

func (limiter *optimizedTokenBucket) Allow(ctx context.Context, key string, cost int) (bool, error) {
	if cost < 0 {
		return false, ratelimiter.ErrNegCost
	}

	if cost > limiter.capacity {
		return false, nil
	}

	return limiter.store.AllowTokenBucket(ctx, key, cost, limiter.capacity, limiter.refillRate, time.Now())
}

type genericTokenBucket struct {
	capacity   int
	refillRate float64
	store      storage.Storage
}

func newGeneric(store storage.Storage, config Config) *genericTokenBucket {
	return &genericTokenBucket{
		capacity:   config.Capacity,
		refillRate: config.RefillRate,
		store:      store,
	}
}

type value struct {
	Tokens  float64 `json:"t"`
	LastUse int64   `json:"u"` // Unix-timestamp in milliseconds
}

func (limiter *genericTokenBucket) Allow(ctx context.Context, key string, cost int) (bool, error) {
	if cost < 0 {
		return false, ratelimiter.ErrNegCost
	}

	if cost > limiter.capacity {
		return false, nil
	}

	token, err := limiter.store.Lock(ctx, key, LockTTL)
	if err != nil {
		return false, err
	}
	defer limiter.store.Unlock(ctx, key, token)

	lockCtx, cancel := context.WithTimeout(ctx, LockTTL)
	defer cancel()

	v, err := limiter.store.Get(lockCtx, key)

	if errors.Is(err, storage.ErrKeyNotExists) {
		val := value{
			Tokens:  float64(limiter.capacity - cost),
			LastUse: time.Now().UnixMilli(),
		}

		b, err := json.Marshal(val)
		if err != nil {
			return false, err
		}

		err = limiter.store.Set(lockCtx, key, string(b), KeyTTL)
		if err != nil {
			return false, err
		}

		return true, nil
	}

	if err != nil {
		return false, err
	}

	var val value
	if err := json.Unmarshal([]byte(v), &val); err != nil {
		return false, err
	}

	nowUnix := time.Now().UnixMilli()
	delta := nowUnix - val.LastUse
	add := limiter.refillRate * float64(delta) / 1000

	val.Tokens = min(val.Tokens+add, float64(limiter.capacity))
	val.LastUse = nowUnix
	allow := false

	if val.Tokens >= float64(cost) {
		val.Tokens -= float64(cost)
		allow = true
	}

	b, err := json.Marshal(val)
	if err != nil {
		return false, err
	}

	err = limiter.store.Set(lockCtx, key, string(b), KeyTTL)
	if err != nil {
		return false, err
	}

	return allow, nil
}
