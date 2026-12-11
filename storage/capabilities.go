package storage

import (
	"context"
	"time"
)

// Interface for atomic token bucket strategy in storage.
type TokenBucketCapability interface {
	AllowTokenBucket(ctx context.Context, key string, cost, capacity int64, refillRate float32, ttl time.Duration) (bool, error)
}
