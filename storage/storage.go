package storage

import (
	"context"
	"errors"
	"time"
)

var (
	ErrLockOwner    = errors.New("lock is not owned by this instance")
	ErrKeyNotExists = errors.New("key not exists")
	ErrLockKey      = errors.New("key for lock not availiable for operations")
	ErrZeroLockTTL  = errors.New("zero ttl on lock")
)

type Storage interface {
	// Returns value by key.
	//
	// If key not found returns storage.ErrKeyNotExists.
	// if key uses for Lock, returns storage.ErrLockKey
	Get(ctx context.Context, key string) (string, error)

	// Set value by key. if the key already exists, it overwrites the existing value.
	//
	// ttl - key lifetime.
	// Zero ttl means the key has no expiration time.
	// if key uses for Lock, returns storage.ErrLockKey
	Set(ctx context.Context, key, value string, ttl time.Duration) error

	// Delete key from storage.
	//
	// If key not exists returns storage.ErrKeyNotExists.
	// if key uses for Lock, returns storage.ErrLockKey
	Delete(ctx context.Context, key string) error

	// Lock the key for TTL. If the key is locked,
	// the method will wait until the key becomes available.
	//
	// Returns token to unlock key.
	// Zero ttl means that the block is removed instantly and returns storage.ErrLockZeroTTL.
	Lock(ctx context.Context, key string, ttl time.Duration) (string, error)

	// Unlock locked key.
	//
	// Returns storage.LockOwnerErr if key not found or locked by another token.
	// It is possible that the blocked token lock key has expired and could not be found (ttl param on Lock);
	// in this case, storage.LockOwnerErr will also be returned.
	Unlock(ctx context.Context, key, token string) error
}
