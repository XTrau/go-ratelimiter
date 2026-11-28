package ratelimiter

import (
	"context"
	"errors"
)

var ErrNegCost = errors.New("Negative cost on Allow limiter")

type Limiter interface {
	Allow(ctx context.Context, key string, cost int) (bool, error)
}
