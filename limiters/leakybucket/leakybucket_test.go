package leakybucket_test

import (
	"sync"
	"testing"
	"time"

	"github.com/XTrau/go-ratelimiter"
	"github.com/XTrau/go-ratelimiter/limiters/leakybucket"
	"github.com/XTrau/go-ratelimiter/storage/memory"
	"github.com/stretchr/testify/require"
)

func TestCreateLeakyBucket(t *testing.T) {
	store := memory.NewStorage(0)

	// Zero Capacity
	_, err := leakybucket.New(store, leakybucket.Config{Capacity: 0, LeakRate: 10})
	require.ErrorIs(t, err, leakybucket.ErrCapacity)

	// Zero LeakRate
	_, err = leakybucket.New(store, leakybucket.Config{Capacity: 10, LeakRate: 0})
	require.ErrorIs(t, err, leakybucket.ErrLeakRate)

	limiter, err := leakybucket.New(store, leakybucket.Config{Capacity: 10, LeakRate: 10})
	require.NoError(t, err)
	require.NotNil(t, limiter)
}

func TestLeakyBucketCostAllow(t *testing.T) {
	store := memory.NewStorage(0)
	limiter, err := leakybucket.New(
		store,
		leakybucket.Config{Capacity: 10, LeakRate: 100}, // 0.01 sec per request
	)
	require.NoError(t, err)

	testKey := "key"
	_, err = limiter.Allow(t.Context(), testKey, 0)
	require.ErrorIs(t, err, ratelimiter.ErrBadCost)

	_, err = limiter.Allow(t.Context(), testKey, 11)
	require.ErrorIs(t, err, ratelimiter.ErrSmallCapacity)
}

// Non parallel Allow()
func TestLeakyBucketAllow(t *testing.T) {
	store := memory.NewStorage(0)
	limiter, err := leakybucket.New(
		store,
		leakybucket.Config{Capacity: 10, LeakRate: 100}, // 0.01 sec per request
	)
	require.NoError(t, err)

	testKey := "key"

	start := time.Now()

	for i := 1; i <= 11; i++ {
		allowed, err := limiter.Allow(t.Context(), testKey, 1)
		require.NoError(t, err)
		require.True(t, allowed)
	}

	elapsed := time.Since(start)

	// first request not wait
	// 10 requests wait (0.1 sec total)
	require.Greater(t, elapsed, time.Millisecond*100)
}

// Parallel Allow()
func TestLeakyBucketConcurencyAllow(t *testing.T) {
	store := memory.NewStorage(0)
	limiter, err := leakybucket.New(
		store,
		leakybucket.Config{Capacity: 10, LeakRate: 100}, // 0.01 sec per request
	)
	require.NoError(t, err)

	testKey := "key"

	start := time.Now()

	var wg sync.WaitGroup
	var allowedCount int
	var mu sync.Mutex

	for i := 1; i <= 11; i++ {
		wg.Go(func() {
			allowed, err := limiter.Allow(t.Context(), testKey, 1)
			require.NoError(t, err)

			if allowed {
				mu.Lock()
				allowedCount++
				mu.Unlock()
			}
		})
	}

	wg.Wait()

	elapsed := time.Since(start)

	// first request not wait
	// 9 requests wait (0.09 sec total)
	// 1 request not allowed (not enought tokens)
	require.Equal(t, allowedCount, 10)
	require.Greater(t, elapsed, time.Millisecond*90)
}
