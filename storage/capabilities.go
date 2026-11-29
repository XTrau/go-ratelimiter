package storage

import (
	"context"
	"time"
)

type TokenBucketCapability interface {
	AllowTokenBucket(ctx context.Context, key string, cost, capacity int, refillRate float64, now time.Time) (bool, error)
}
