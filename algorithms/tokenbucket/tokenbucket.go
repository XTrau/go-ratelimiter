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

type genericTokenBucket struct {
	maxTokens int
	refill    float64
	storage   storage.Storage
}

// Returns TokenBucketLimiter.
// Params:
//
// - maxTokens - max tokens on key.
//
// - refill - refill rate (tokens per second).
func New(maxTokens int, refill float64, c storage.Storage) ratelimiter.Limiter {
	return &genericTokenBucket{
		maxTokens: maxTokens,
		refill:    refill,
		storage:   c,
	}
}

type value struct {
	Tokens  int   `json:"t"`
	LastUse int64 `json:"u"` // Unix-timestamp in milliseconds
}

func (limiter *genericTokenBucket) Allow(ctx context.Context, key string, cost int) (bool, error) {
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
			LastUse: time.Now().UnixMilli(),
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

	nowUnix := time.Now().UnixMilli()
	d := nowUnix - val.LastUse
	add := int(limiter.refill * float64(d) / 1000)

	val.Tokens = min(val.Tokens+add, limiter.maxTokens)
	val.LastUse = nowUnix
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
