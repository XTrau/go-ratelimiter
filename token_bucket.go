package ratelimiter

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/XTrau/ratelimiter/cache"
)

const LockTTL = time.Second * 30
const KeyTTL = time.Minute * 15

type Cache interface {
	Lock(ctx context.Context, key string, ttl time.Duration) (string, error)
	Unlock(ctx context.Context, key, token string) error
	Get(ctx context.Context, key string) (string, error)
	Set(ctx context.Context, key, value string, ttl time.Duration) error
}

type TokenBucketLimiter struct {
	maxTokens int
	refill    float64
	cache     Cache
}

// Создает TokenBucketLimiter. Параметры:
//
// - maxTokens - максимальное количество токенов у одного ключа.
//
// - refill - скорость восстановления (токенов в секунду).
func NewTokenBucketLimiter(maxTokens int, refill float64, c Cache) *TokenBucketLimiter {
	return &TokenBucketLimiter{
		maxTokens: maxTokens,
		refill:    refill,
		cache:     c,
	}
}

type value struct {
	Tokens  int       `json:"t"`
	LastUse time.Time `json:"u"`
}

// Проверяет есть ли у ключа cost токенов.
//
// Если есть то возвращает true и отнимает токены, иначе возвращает false.
// Если cost отрицательный возвращает ошибку - ErrNegCost
func (limiter *TokenBucketLimiter) Allow(ctx context.Context, key string, cost int) (bool, error) {
	if cost < 0 {
		return false, ErrNegCost
	}

	token, err := limiter.cache.Lock(ctx, key, LockTTL)
	if err != nil {
		return false, err
	}
	defer limiter.cache.Unlock(ctx, key, token)

	lockCtx, cancel := context.WithTimeout(ctx, LockTTL)
	defer cancel()

	v, err := limiter.cache.Get(lockCtx, key)

	if errors.Is(err, cache.ErrKeyNotExists) {
		val := value{
			Tokens:  limiter.maxTokens - 1,
			LastUse: time.Now(),
		}

		b, err := json.Marshal(val)
		if err != nil {
			return false, err
		}

		err = limiter.cache.Set(lockCtx, key, string(b), KeyTTL)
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

	d := time.Since(val.LastUse)
	add := int(limiter.refill * d.Seconds())

	val.Tokens = min(val.Tokens+add, limiter.maxTokens)
	val.LastUse = time.Now()
	allow := false

	if val.Tokens >= cost {
		val.Tokens -= cost
		allow = true
	}

	b, err := json.Marshal(val)
	if err != nil {
		return false, err
	}

	err = limiter.cache.Set(lockCtx, key, string(b), KeyTTL)
	if err != nil {
		return false, err
	}

	return allow, nil
}
