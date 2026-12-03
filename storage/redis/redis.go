package redis

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"time"
	"uuid"

	"github.com/XTrau/go-ratelimiter/storage"
	goredis "github.com/redis/go-redis/v9"
)

// RedisStorage using Redis client.
//
// Implements storage.Storage.
type RedisStorage struct {
	client *goredis.Client
}

// NewStorage - returns RedisStorage.
//
// Minimal ttl for Redis Storage is time.Millisecond
func NewStorage(client *goredis.Client) *RedisStorage {
	return &RedisStorage{
		client: client,
	}
}

func (c *RedisStorage) Get(ctx context.Context, key string) (string, error) {
	if c.isLockKey(key) {
		return "", storage.ErrLockKey
	}

	v, err := c.client.Get(ctx, key).Result()

	if err != nil && errors.Is(err, goredis.Nil) {
		return "", storage.ErrKeyNotExists
	}

	return v, err
}

func (c *RedisStorage) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	if c.isLockKey(key) {
		return storage.ErrLockKey
	}

	err := c.client.Set(ctx, key, value, ttl).Err()

	return err
}

func (c *RedisStorage) Delete(ctx context.Context, key string) error {
	if c.isLockKey(key) {
		return storage.ErrLockKey
	}

	v, err := c.client.Exists(ctx, key).Result()
	if err != nil {
		return err
	}

	if v == 0 {
		return storage.ErrKeyNotExists
	}

	err = c.client.Del(ctx, key).Err()

	return err
}

func (c *RedisStorage) lockKey(key string) string {
	return fmt.Sprintf("lock:%s", key)
}

func (c *RedisStorage) isLockKey(key string) bool {
	return strings.HasPrefix(key, "lock:")
}

func (c *RedisStorage) Lock(ctx context.Context, key string, ttl time.Duration) (string, error) {
	if ttl == 0 {
		return "", storage.ErrZeroLockTTL
	}

	token := uuid.New().String()
	ticker := time.NewTicker(time.Millisecond*25 + time.Millisecond*time.Duration(rand.Intn(25)))

	for {
		acquired, err := c.client.SetNX(
			ctx,
			c.lockKey(key),
			token,
			ttl,
		).Result()

		if err != nil {
			return "", err
		}

		if acquired {
			return token, nil
		}

		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
		}
	}
}

func (c *RedisStorage) Unlock(ctx context.Context, key, token string) error {
	script := goredis.NewScript(`
        if redis.call("GET", KEYS[1]) == ARGV[1] then
            return redis.call("DEL", KEYS[1])
        end

        return 0
    `)

	result, err := script.Run(
		ctx,
		c.client,
		[]string{c.lockKey(key)},
		token,
	).Int()

	if err != nil {
		return err
	}

	if result == 0 {
		return storage.ErrLockOwner
	}

	return nil
}
