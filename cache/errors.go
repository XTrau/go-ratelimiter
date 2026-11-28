package cache

import "errors"

var (
	ErrLockOwner    = errors.New("lock is not owned by this instance")
	ErrKeyNotExists = errors.New("key not exists")
)
