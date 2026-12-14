package ratelimiter

import (
	"context"
	"errors"
)

// ErrBadCost is returned if the cost of an event is not positive.
var ErrBadCost = errors.New("negative or zero cost of event")

// ErrBadCost is returned if cost of an event is more than Limiter's capacity.
var ErrSmallCapacity = errors.New("capacity is too small for that cost")

// Limiter provides a mechanism for limiting event frequency by keys, using some limiting strategy.
type Limiter interface {
	// Allow reports whether an event associated with a given key may happen now.
	//
	// If there are enough tokens in the key, it reduces their count and returns true,
	// otherwise it returns false.
	//
	// If cost is not positive, returns an error — ErrBadCost
	// If cost is more than Limiter's capacity, returns an error — ErrSmallCapacity
	Allow(ctx context.Context, key string, cost int64) (bool, error)
}
