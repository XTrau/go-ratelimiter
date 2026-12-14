package redis

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type redisConfig struct {
	Host     string
	Port     int
	Username string
	Password string
	DB       int
}

func getAddress(host string, port int) string {
	return fmt.Sprintf("%v:%v", host, port)
}

func connectRedis(cfg redisConfig) (*goredis.Client, error) {
	client := goredis.NewClient(&goredis.Options{
		Addr:     getAddress(cfg.Host, cfg.Port),
		Username: cfg.Username,
		Password: cfg.Password,
		DB:       cfg.DB,
	})

	pingCtx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()

	if err := client.Ping(pingCtx).Err(); err != nil {
		return nil, err
	}

	return client, nil
}

func getClearedRedis(ctx context.Context) (*goredis.Client, error) {
	redisClient, err := connectRedis(redisConfig{
		Host:     "localhost",
		Port:     6379,
		Username: "default",
		Password: "",
		DB:       7,
	})

	if err != nil {
		return nil, err
	}

	err = redisClient.FlushDB(ctx).Err()
	if err != nil {
		return nil, err
	}
	return redisClient, nil
}

func TestAllowTokenBucket(t *testing.T) {
	redisClient, err := getClearedRedis(t.Context())
	if err != nil {
		t.Skipf("Error on getting redis: %v. Test skipped.", err.Error())
		return
	}

	s := NewStorage(redisClient)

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

func TestAllowTokenBucketContextDone(t *testing.T) {
	redisClient, err := getClearedRedis(t.Context())
	if err != nil {
		t.Skipf("Error on getting redis: %v. Test skipped.", err.Error())
		return
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	s := NewStorage(redisClient)

	testKey := "test-allow-token-bucket"
	var cost, capacity int64
	var refillRate float32

	cost = 1
	capacity = 100
	refillRate = 0.1

	for range capacity {
		_, err := s.AllowTokenBucket(ctx, testKey, cost, capacity, refillRate)
		require.ErrorIs(t, err, context.Canceled)
	}
}

func TestConcurencyAllowTokenBucket(t *testing.T) {
	redisClient, err := getClearedRedis(t.Context())
	if err != nil {
		t.Skipf("Error on getting redis: %v. Test skipped.", err.Error())
		return
	}

	s := NewStorage(redisClient)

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
