package redis_test

import (
	"sync"
	"testing"

	"github.com/XTrau/go-ratelimiter/storage/redis"
	"github.com/stretchr/testify/require"
)

func TestRedisStorageAllowTokenBucket(t *testing.T) {
	redisClient, err := getClearedRedis(t.Context())
	if err != nil {
		t.Skipf("Error on getting redis: %v. Test skipped.", err.Error())
		return
	}

	s := redis.NewStorage(redisClient)

	testKey := "test-allow-token-bucket"
	var cost, capacity int64
	var refillRate float32

	cost = 1
	capacity = 100
	refillRate = 0.1

	for range capacity {
		allowed, err := s.AllowTokenBucket(t.Context(), testKey, cost, capacity, refillRate)
		require.NoError(t, err)
		require.True(t, allowed)
	}

	for range capacity {
		allowed, err := s.AllowTokenBucket(t.Context(), testKey, cost, capacity, refillRate)
		require.NoError(t, err)
		require.False(t, allowed)
	}
}

func TestRedisStorageConcurencyAllowTokenBucket(t *testing.T) {
	redisClient, err := getClearedRedis(t.Context())
	if err != nil {
		t.Skipf("Error on getting redis: %v. Test skipped.", err.Error())
		return
	}

	s := redis.NewStorage(redisClient)

	testKeys := []string{
		"test-allow-token-bucket-1",
		"test-allow-token-bucket-2",
		"test-allow-token-bucket-3",
		"test-allow-token-bucket-4",
		"test-allow-token-bucket-5",
	}
	var cost, capacity int64
	var refillRate float32

	cost = 1
	capacity = 100
	refillRate = 0.001

	var wg sync.WaitGroup

	for range capacity {
		for _, testKey := range testKeys {
			wg.Go(func() {
				allowed, err := s.AllowTokenBucket(t.Context(), testKey, cost, capacity, refillRate)
				require.NoError(t, err)
				require.True(t, allowed)
			})
		}
	}

	wg.Wait()

	for range capacity {
		for _, testKey := range testKeys {
			wg.Go(func() {
				allowed, err := s.AllowTokenBucket(t.Context(), testKey, cost, capacity, refillRate)
				require.NoError(t, err)
				require.False(t, allowed)
			})
		}
	}

	wg.Wait()
}
