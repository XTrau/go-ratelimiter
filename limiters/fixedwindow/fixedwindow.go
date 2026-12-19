package fixedwindow

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/XTrau/go-ratelimiter"
	"github.com/XTrau/go-ratelimiter/storage"
)

var (
	ErrCapacity = errors.New("Capacity must be greater than zero")
	ErrWindow   = errors.New("WindowDuration must be greater than zero")
)

const LockTTL = time.Minute

type Config struct {
	// Window duration
	Window time.Duration
	// Capacity (max tokens per window)
	Capacity int64
}

func (c *Config) validate() error {
	if c.Capacity <= 0 {
		return ErrCapacity
	}

	if c.Window <= 0 {
		return ErrWindow
	}

	return nil
}

type fixedWindow struct {
	store    storage.Storage
	capacity int64
	window   time.Duration
}

// Returns Limiter with Fixed Window strategy.
func New(store storage.Storage, config Config) (ratelimiter.Limiter, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}

	return &fixedWindow{
		store:    store,
		capacity: config.Capacity,
		window:   config.Window,
	}, nil
}

func (limiter *fixedWindow) Allow(ctx context.Context, key string, cost int64) (bool, error) {
	if cost <= 0 {
		return false, ratelimiter.ErrBadCost
	}

	if cost > limiter.capacity {
		return false, ratelimiter.ErrSmallCapacity
	}

	token, err := limiter.store.Lock(ctx, key, LockTTL)
	if err != nil {
		return false, err
	}
	defer limiter.store.Unlock(ctx, key, token)

	s, err := limiter.store.Get(ctx, key)
	if errors.Is(err, storage.ErrKeyNotExists) {
		v := strconv.FormatInt(limiter.capacity-cost, 10)
		limiter.store.Set(ctx, key, v, limiter.window)
		return true, nil
	}

	if err != nil {
		return false, err
	}

	tokens, err := strconv.ParseInt(s, 10, 0)
	if err != nil {
		return false, err
	}

	if tokens < cost {
		return false, nil
	}

	v := strconv.FormatInt(tokens-cost, 10)
	limiter.store.Set(ctx, key, v, limiter.window)
	return true, nil
}
