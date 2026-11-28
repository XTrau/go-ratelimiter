package storage

import (
	"context"
	"errors"
	"time"
)

var (
	ErrLockOwner    = errors.New("lock is not owned by this instance")
	ErrKeyNotExists = errors.New("key not exists")
)

type Storage interface {
	Lock(ctx context.Context, key string, ttl time.Duration) (string, error)
	Unlock(ctx context.Context, key, token string) error
	Get(ctx context.Context, key string) (string, error)
	Set(ctx context.Context, key, value string, ttl time.Duration) error
}
