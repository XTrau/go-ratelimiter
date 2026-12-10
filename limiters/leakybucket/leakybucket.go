package leakybucket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/XTrau/go-ratelimiter"
	"github.com/XTrau/go-ratelimiter/storage"
)

var (
	ErrCapacity = errors.New("capacity must be greater than zero")
	ErrLeakRate = errors.New("leak rate must be greater than zero")
)

const LockTTL = time.Minute

type Config struct {
	// Max water in bucket.
	Capacity float64
	// Water leak rate.
	LeakRate float64
}

func (c *Config) validate() error {
	if c.Capacity <= 0 {
		return ErrCapacity
	}

	if c.LeakRate <= 0 {
		return ErrLeakRate
	}

	return nil
}

type leakyBucket struct {
	store    storage.Storage
	capacity float64
	leakRate float64
}

// Returns Limiter with Leaky Bucket strategy.
//
// Limiter creates gorutines to lock parallel requests from key.
func New(store storage.Storage, config Config) (ratelimiter.Limiter, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}

	return &leakyBucket{
		store:    store,
		capacity: config.Capacity,
		leakRate: config.LeakRate,
	}, nil
}

type value struct {
	Water    float64   `json:"w"`
	LastLeak time.Time `json:"t"`
}

// get value from store
func (limiter *leakyBucket) getValue(ctx context.Context, key string) (value, error) {
	s, err := limiter.store.Get(ctx, key)
	if err != nil {
		return value{}, err
	}

	var v value
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return value{}, err
	}

	return v, nil
}

// set value in store
func (limiter *leakyBucket) setValue(ctx context.Context, key string, v value) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}

	err = limiter.store.Set(ctx, key, string(b), 0)
	if err != nil {
		return err
	}

	return nil
}

// returns Leak Lock Key to block other allows from key.
func (limiter *leakyBucket) leakLockKey(key string) string {
	return fmt.Sprintf("leak:%s", key)
}

func (limiter *leakyBucket) Allow(ctx context.Context, key string, cost int64) (bool, error) {
	if cost < 0 {
		return false, ratelimiter.ErrNegCost
	}

	if float64(cost) > limiter.capacity {
		return false, ratelimiter.ErrSmallCapacity
	}

	now := time.Now()

	token, err := limiter.store.Lock(ctx, key, LockTTL)
	if err != nil {
		return false, err
	}
	defer limiter.store.Unlock(ctx, key, token)

	v, err := limiter.getValue(ctx, key)
	switch {
	case errors.Is(err, storage.ErrKeyNotExists):
	case err != nil:
		return false, err
	default:
		// Calculate how much "water" has leaked since the last check
		elapsed := now.Sub(v.LastLeak).Seconds()
		v.Water -= elapsed * limiter.leakRate
		if v.Water < 0 {
			v.Water = 0
		}
		v.LastLeak = now
	}

	var allowed bool
	if v.Water+float64(cost) <= limiter.capacity {
		allowed = true
		v.Water += float64(cost)
	}

	err = limiter.setValue(ctx, key, v)
	if err != nil {
		return false, err
	}
	limiter.store.Unlock(ctx, key, token)

	if !allowed {
		return false, nil
	}

	leakLockKey := limiter.leakLockKey(key)
	token, err = limiter.store.Lock(ctx, leakLockKey, LockTTL)
	if err != nil {
		return false, err
	}

	go func() {
		defer limiter.store.Unlock(context.Background(), leakLockKey, token)
		sleepTime := time.Duration(time.Second * time.Duration(float64(cost)/limiter.leakRate))
		time.Sleep(sleepTime)
	}()

	return true, nil
}
