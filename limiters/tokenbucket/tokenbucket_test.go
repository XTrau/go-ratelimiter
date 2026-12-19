package tokenbucket_test

import (
	"testing"

	"github.com/XTrau/go-ratelimiter"
	"github.com/XTrau/go-ratelimiter/limiters/tokenbucket"
	"github.com/XTrau/go-ratelimiter/storage/memory"
	"github.com/stretchr/testify/require"
)

func TestTokenBucketCreate(t *testing.T) {
	store := memory.NewStorage(0)

	_, err := tokenbucket.New(store, tokenbucket.Config{
		Capacity:   -10,
		RefillRate: 0,
	})
	require.ErrorIs(t, err, tokenbucket.ErrCapacity)

	_, err = tokenbucket.New(store, tokenbucket.Config{
		Capacity:   0,
		RefillRate: 0,
	})
	require.ErrorIs(t, err, tokenbucket.ErrCapacity)

	_, err = tokenbucket.New(store, tokenbucket.Config{
		Capacity:   10,
		RefillRate: -1,
	})
	require.ErrorIs(t, err, tokenbucket.ErrRefillRate)

	_, err = tokenbucket.New(store, tokenbucket.Config{
		Capacity:   10,
		RefillRate: 0,
	})
	require.NoError(t, err)
}

func TestTokenBucketCostAllow(t *testing.T) {
	store := memory.NewStorage(0)
	limiter, err := tokenbucket.New(store, tokenbucket.Config{
		Capacity:   10,
		RefillRate: 0,
	})
	require.NoError(t, err)

	testKey := "key"
	_, err = limiter.Allow(t.Context(), testKey, 0)
	require.ErrorIs(t, err, ratelimiter.ErrBadCost)

	_, err = limiter.Allow(t.Context(), testKey, 11)
	require.ErrorIs(t, err, ratelimiter.ErrSmallCapacity)
}

func TestTokenBucket(t *testing.T) {
	store := memory.NewStorage(0)
	limiter, err := tokenbucket.New(store, tokenbucket.Config{
		Capacity:   10,
		RefillRate: 0,
	})
	require.NoError(t, err)

	testKey := "user-1"

	for range 10 {
		allowed, err := limiter.Allow(t.Context(), testKey, 1)
		require.NoError(t, err)
		require.True(t, allowed)
	}

	allowed, err := limiter.Allow(t.Context(), testKey, 1)
	require.NoError(t, err)
	require.False(t, allowed)
}
