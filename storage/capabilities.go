package storage

import (
	"context"
	"time"
)

type TokenBucketCapability interface {
	AllowTokenBucket(ctx context.Context, key string, cost, capacity int64, refillRate float32, ttl time.Duration) (bool, error)
}
