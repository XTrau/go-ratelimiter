package tokenbucket_test

import (
	"testing"

	"github.com/XTrau/go-ratelimiter/limiters/tokenbucket"
	"github.com/XTrau/go-ratelimiter/storage/memory"
	"github.com/stretchr/testify/require"
)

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
