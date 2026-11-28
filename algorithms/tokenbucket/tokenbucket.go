package tokenbucket

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/XTrau/ratelimiter"
	"github.com/XTrau/ratelimiter/storage"
)

const LockTTL = time.Second * 30
const KeyTTL = time.Minute * 15

type GenericTokenBucket struct {
	maxTokens int
	refill    float64
	storage   storage.Storage
}

// Создает TokenBucketLimiter. Параметры:
//
// - maxTokens - максимальное количество токенов у одного ключа.
//
// - refill - скорость восстановления (токенов в секунду).
func NewTokenBucketLimiter(maxTokens int, refill float64, c storage.Storage) ratelimiter.Limiter {
	return &GenericTokenBucket{
		maxTokens: maxTokens,
		refill:    refill,
		storage:   c,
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
func (limiter *GenericTokenBucket) Allow(ctx context.Context, key string, cost int) (bool, error) {
	if cost < 0 {
		return false, ratelimiter.ErrNegCost
	}

	token, err := limiter.storage.Lock(ctx, key, LockTTL)
	if err != nil {
		return false, err
	}
	defer limiter.storage.Unlock(ctx, key, token)

	lockCtx, cancel := context.WithTimeout(ctx, LockTTL)
	defer cancel()

	v, err := limiter.storage.Get(lockCtx, key)

	if errors.Is(err, storage.ErrKeyNotExists) {
		val := value{
			Tokens:  limiter.maxTokens - 1,
			LastUse: time.Now(),
		}

		b, err := json.Marshal(val)
		if err != nil {
			return false, err
		}

		err = limiter.storage.Set(lockCtx, key, string(b), KeyTTL)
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

	err = limiter.storage.Set(lockCtx, key, string(b), KeyTTL)
	if err != nil {
		return false, err
	}

	return allow, nil
}
