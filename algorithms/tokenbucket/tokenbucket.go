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

var (
	ErrCapacity      = errors.New("capacity must be greater than zero")
	ErrSmallCapacity = errors.New("capacity is too small for that cost")
	ErrRefillRate    = errors.New("refill rate must be greater than zero")
)

type Config struct {
	// Max tokens per key.
	Capacity int64
	// Tokens refill per second.
	RefillRate float32
}

func (c *Config) keyTTL() time.Duration {
	return time.Duration(1.0+float32(c.Capacity)/c.RefillRate) * time.Second
}

func (c *Config) validate() error {
	if c.Capacity <= 0 {
		return ErrCapacity
	}

	if c.RefillRate <= 0 {
		return ErrRefillRate
	}

	return nil
}

// Returns Token Bucket Limiter.
//
// Possibly errors on incorrect config: ErrCapacity, ErrRefillRate.
func New(store storage.LockerStorage, config Config) (ratelimiter.Limiter, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}

	if optimized, ok := store.(optimizedStorage); ok {
		return newOptimized(optimized, config), nil
	}

	return newGeneric(store, config), nil
}

type optimizedStorage interface {
	storage.LockerStorage
	storage.TokenBucketCapability
}

// Version of token bucket where storage have optimized method.
type optimizedTokenBucket struct {
	capacity   int64
	refillRate float32
	keyTTL     time.Duration
	store      optimizedStorage
}

func newOptimized(store optimizedStorage, config Config) *optimizedTokenBucket {
	return &optimizedTokenBucket{
		capacity:   config.Capacity,
		refillRate: config.RefillRate,
		keyTTL:     config.keyTTL(),
		store:      store,
	}
}

func (limiter *optimizedTokenBucket) Allow(ctx context.Context, key string, cost int64) (bool, error) {
	if cost < 0 {
		return false, ratelimiter.ErrNegCost
	}

	if cost > limiter.capacity {
		return false, ErrSmallCapacity
	}

	return limiter.store.AllowTokenBucket(ctx, key, cost, limiter.capacity, limiter.refillRate, limiter.keyTTL)
}

type genericTokenBucket struct {
	capacity   int64
	refillRate float32
	keyTTL     time.Duration
	store      storage.LockerStorage
}

func newGeneric(store storage.LockerStorage, config Config) *genericTokenBucket {
	return &genericTokenBucket{
		capacity:   config.Capacity,
		refillRate: config.RefillRate,
		keyTTL:     config.keyTTL(),
		store:      store,
	}
}

type value struct {
	Tokens  float32 `json:"t"`
	LastUse int64   `json:"u"` // Unix-timestamp in milliseconds
}

func (limiter *genericTokenBucket) Allow(ctx context.Context, key string, cost int64) (bool, error) {
	if cost < 0 {
		return false, ratelimiter.ErrNegCost
	}

	if cost > limiter.capacity {
		return false, ErrSmallCapacity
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
			Tokens:  float32(limiter.capacity - cost),
			LastUse: time.Now().UnixMilli(),
		}

		b, err := json.Marshal(val)
		if err != nil {
			return false, err
		}

		err = limiter.store.Set(lockCtx, key, string(b), limiter.keyTTL)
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
	add := limiter.refillRate * float32(delta) / 1000

	val.Tokens = min(val.Tokens+add, float32(limiter.capacity))
	val.LastUse = nowUnix
	allow := false

	if val.Tokens >= float32(cost) {
		val.Tokens -= float32(cost)
		allow = true
	}

	b, err := json.Marshal(val)
	if err != nil {
		return false, err
	}

	err = limiter.store.Set(lockCtx, key, string(b), limiter.keyTTL)
	if err != nil {
		return false, err
	}

	return allow, nil
}
