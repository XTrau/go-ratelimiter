package memory

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/XTrau/go-ratelimiter/storage"
	"github.com/stretchr/testify/require"
)

func TestInMemoryStorageClose(t *testing.T) {
	c := NewStorage(0)
	err := c.Close()
	require.NoError(t, err)
	err = c.Close()
	require.ErrorIs(t, err, ErrClosed)
}

// Work with lock keys
func TestInMemoryStorageLockKeys(t *testing.T) {
	c := NewStorage(0)
	defer c.Close()

	key := "lock:key"
	_, err := c.Get(t.Context(), key)
	require.ErrorIs(t, err, storage.ErrLockKey)

	err = c.Set(t.Context(), key, "", 0)
	require.ErrorIs(t, err, storage.ErrLockKey)

	err = c.Delete(t.Context(), key)
	require.ErrorIs(t, err, storage.ErrLockKey)
}

// Closed In Memory Storage
func TestInMemoryStorageClosed(t *testing.T) {
	c := NewStorage(0)
	err := c.Close()
	require.NoError(t, err)

	// Double close
	err = c.Close()
	require.ErrorIs(t, err, ErrClosed)

	key := "test"
	_, err = c.Get(t.Context(), key)
	require.ErrorIs(t, err, ErrClosed)

	err = c.Set(t.Context(), key, "", 0)
	require.ErrorIs(t, err, ErrClosed)

	err = c.Delete(t.Context(), key)
	require.ErrorIs(t, err, ErrClosed)

	_, err = c.Lock(t.Context(), key, time.Second)
	require.ErrorIs(t, err, ErrClosed)

	err = c.Unlock(t.Context(), key, "")
	require.ErrorIs(t, err, ErrClosed)
}

// Close while lock in memory storage
func TestInMemoryStorageCloseOnLock(t *testing.T) {
	s := NewStorage(0)

	key := "key"
	token, err := s.Lock(t.Context(), key, time.Minute)
	require.NoError(t, err)
	defer s.Unlock(t.Context(), key, token)

	var wg sync.WaitGroup

	for range 5 {
		wg.Go(func() {
			_, err := s.Lock(t.Context(), key, time.Minute)
			require.ErrorIs(t, err, ErrClosed)
		})
	}

	time.Sleep(time.Microsecond * 10)

	s.Close()
	wg.Wait()
}

// Cleanup items keys
func TestInMemoryStorageItemsCleanup(t *testing.T) {
	s := inMemoryStorage{
		items: map[string]*item{},
		lock:  map[string]*lockValue{},
		close: make(chan struct{}),
	}

	itemsCount := 10

	for i := range itemsCount {
		key := fmt.Sprintf("key %v", i)
		err := s.Set(t.Context(), key, "value", time.Microsecond)
		require.NoError(t, err)
	}

	require.Equal(t, len(s.items), itemsCount)
	time.Sleep(time.Microsecond * 2)
	s.cleanup()

	require.Equal(t, len(s.items), 0)
}

// Cleanup lock keys
func TestInMemoryStorageLocksCleanup(t *testing.T) {
	s := inMemoryStorage{
		items: map[string]*item{},
		lock:  map[string]*lockValue{},
		close: make(chan struct{}),
	}

	locksCount := 10
	for i := range locksCount {
		key := fmt.Sprintf("key %v", i)
		_, err := s.Lock(t.Context(), key, time.Microsecond)
		require.NoError(t, err)
	}

	require.Equal(t, len(s.lock), locksCount)
	time.Sleep(time.Microsecond * 2)
	s.cleanup()

	require.Equal(t, len(s.lock), 0)
}

// check that loop gourutine stops on close
func TestInMemoryStorageLoopClose(t *testing.T) {
	s := inMemoryStorage{
		items: map[string]*item{},
		lock:  map[string]*lockValue{},
		close: make(chan struct{}),
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		s.loop(time.Hour)
	})

	err := s.Close()
	require.NoError(t, err)
	wg.Wait()
}

func TestInMemoryStorageCleanupOnLoop(t *testing.T) {
	s := inMemoryStorage{
		items: map[string]*item{},
		lock:  map[string]*lockValue{},
		close: make(chan struct{}),
	}

	itemsCount := 10
	for i := range itemsCount {
		key := fmt.Sprintf("key %v", i)
		err := s.Set(t.Context(), key, "value", time.Millisecond)
		require.NoError(t, err)
	}
	require.Equal(t, len(s.items), itemsCount)

	time.Sleep(time.Millisecond * 2)

	require.Equal(t, len(s.items), itemsCount)

	var wg sync.WaitGroup
	wg.Go(func() {
		s.loop(time.Millisecond * 5)
	})

	time.Sleep(time.Millisecond * 6)

	require.Equal(t, len(s.items), 0)

	err := s.Close()
	require.NoError(t, err)
	wg.Wait()
}
