package ratelimiter

import "errors"

var ErrNegCost = errors.New("Negative cost on Allow limiter")
