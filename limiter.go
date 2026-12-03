package ratelimiter

import (
	"context"
	"errors"
)

var (
	ErrNegCost       = errors.New("Negative cost on Allow limiter")
	ErrSmallCapacity = errors.New("capacity is too small for that cost")
)

type Limiter interface {
	// Checks whether the key has the required number of tokens (cost).
	//
	// If there are enough tokens, it reduce the token count and returns true;
	// otherwise, it returns false.
	//
	// If cost is negative, it returns an error — ErrNegCost
	Allow(ctx context.Context, key string, cost int64) (bool, error)
}
