package storage

import (
	"context"
	"errors"
	"time"
)

// ErrLockOwner is returned when attempting to Unlock that is not accessible.
var ErrLockOwner = errors.New("lock is not owned by this instance")

// ErrKeyNotExists is returned when key in storage not found.
var ErrKeyNotExists = errors.New("key not exists")

// ErrLockKey is returned when key have format for Lock method (like lock:{key}).
var ErrLockKey = errors.New("key for lock not availiable for operations")

// ErrZeroLockTTL is returned Lock ttl is zero.
var ErrZeroLockTTL = errors.New("zero ttl on lock")

// Storage provides the interface for store data and lock keys.
type Storage interface {
	// Get returns value by key.
	//
	// If key not found returns storage.ErrKeyNotExists.
	// If key uses for Lock returns storage.ErrLockKey.
	Get(ctx context.Context, key string) (string, error)

	// Set value by key. if the key already exists, it overwrites the existing value.
	//
	// ttl - key lifetime. Zero ttl means the key has no expiration time.
	//
	// If key uses for Lock, returns storage.ErrLockKey
	Set(ctx context.Context, key, value string, ttl time.Duration) error

	// Delete key from storage.
	//
	// If key not exists returns storage.ErrKeyNotExists.
	//
	// if key uses for Lock, returns storage.ErrLockKey
	Delete(ctx context.Context, key string) error

	// Lock the key for TTL. If the key is locked,
	// the method will wait until the key becomes available.
	//
	// Returns token to unlock key.
	//
	// Zero ttl means that the block is removed instantly and returns storage.ErrLockZeroTTL.
	Lock(ctx context.Context, key string, ttl time.Duration) (string, error)

	// Unlock locked key.
	//
	// If key not found or locked by another token Returns storage.LockOwnerErr.
	// It is possible that the blocked token lock key has expired and could not be found (ttl param on Lock),
	// in this case, storage.LockOwnerErr will also be returned.
	Unlock(ctx context.Context, key, token string) error
}
