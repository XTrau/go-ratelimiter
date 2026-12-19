package fixedwindow_test

import (
	"sync"
	"testing"
	"time"

	"github.com/XTrau/go-ratelimiter"
	"github.com/XTrau/go-ratelimiter/limiters/fixedwindow"
	"github.com/XTrau/go-ratelimiter/storage/memory"
	"github.com/stretchr/testify/require"
)

func TestCreateFixedWindow(t *testing.T) {
	store := memory.NewStorage(0)
	_, err := fixedwindow.New(store, fixedwindow.Config{Window: time.Minute, Capacity: 0})
	require.ErrorIs(t, err, fixedwindow.ErrCapacity)
	_, err = fixedwindow.New(store, fixedwindow.Config{Window: 0, Capacity: 10})
	require.ErrorIs(t, err, fixedwindow.ErrWindow)
	limiter, err := fixedwindow.New(store, fixedwindow.Config{Window: time.Minute, Capacity: 10})
	require.NoError(t, err)
	require.NotNil(t, limiter)
}

func TestFixedWindowCostAllow(t *testing.T) {
	store := memory.NewStorage(0)
	limiter, err := fixedwindow.New(store, fixedwindow.Config{Window: time.Minute, Capacity: 10})
	require.NoError(t, err)

	testKey := "key"
	_, err = limiter.Allow(t.Context(), testKey, 0)
	require.ErrorIs(t, err, ratelimiter.ErrBadCost)

	_, err = limiter.Allow(t.Context(), testKey, 11)
	require.ErrorIs(t, err, ratelimiter.ErrSmallCapacity)

}

func TestFixedWindowAllow(t *testing.T) {
	store := memory.NewStorage(0)

	config := fixedwindow.Config{Window: time.Millisecond * 25, Capacity: 10}
	limiter, err := fixedwindow.New(store, config)
	require.NoError(t, err)

	testKey := "key"
	for range config.Capacity {
		allowed, err := limiter.Allow(t.Context(), testKey, 1)
		require.NoError(t, err)
		require.True(t, allowed)
	}

	for range config.Capacity {
		allowed, err := limiter.Allow(t.Context(), testKey, 1)
		require.NoError(t, err)
		require.False(t, allowed)
	}

	time.Sleep(time.Millisecond * 25)

	for range config.Capacity {
		allowed, err := limiter.Allow(t.Context(), testKey, 1)
		require.NoError(t, err)
		require.True(t, allowed)
	}

	for range config.Capacity {
		allowed, err := limiter.Allow(t.Context(), testKey, 1)
		require.NoError(t, err)
		require.False(t, allowed)
	}
}

func TestFixedWindowConcurentAllow(t *testing.T) {
	store := memory.NewStorage(0)
	config := fixedwindow.Config{Window: time.Millisecond * 25, Capacity: 10}
	limiter, err := fixedwindow.New(store, config)
	require.NoError(t, err)

	testKey := "key"
	var wg sync.WaitGroup

	var allowCount int64
	var mu sync.Mutex

	for range 20 {
		wg.Go(func() {
			allowed, err := limiter.Allow(t.Context(), testKey, 1)
			require.NoError(t, err)

			if allowed {
				mu.Lock()
				allowCount++
				mu.Unlock()
			}
		})
	}

	wg.Wait()

	require.Equal(t, allowCount, config.Capacity)

	time.Sleep(time.Millisecond * 25)

	for range 20 {
		wg.Go(func() {
			allowed, err := limiter.Allow(t.Context(), testKey, 1)
			require.NoError(t, err)

			if allowed {
				mu.Lock()
				allowCount++
				mu.Unlock()
			}
		})
	}

	wg.Wait()
	require.Equal(t, allowCount, config.Capacity*2)
}
