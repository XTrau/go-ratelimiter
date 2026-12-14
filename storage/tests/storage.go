package tests

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/XTrau/go-ratelimiter/storage"
	"github.com/stretchr/testify/require"
)

// Test the storage interface.
//
// Advisable to have a cleared storage to
// avoid unexpected errors during testing.
func TestStorage(t *testing.T, s storage.Storage) {
	t.Run("GetSetDelete", func(t *testing.T) {
		TestStorageGetSetDelete(t, s)
	})

	t.Run("ExpiredKeys", func(t *testing.T) {
		TestStorageExpiredKeys(t, s)
	})

	t.Run("LockKeys", func(t *testing.T) {
		TestLockKeys(t, s)
	})

	t.Run("ContextCanceled", func(t *testing.T) {
		TestStorageContextCanceled(t, s)
	})

	t.Run("MultipleSet", func(t *testing.T) {
		TestStorageMultipleSet(t, s)
	})

	t.Run("MultipleKeysSet", func(t *testing.T) {
		TestStorageMultipleKeysSet(t, s)
	})

	t.Run("Lock", func(t *testing.T) {
		TestStorageLock(t, s)
	})

	t.Run("ZeroLockTTL", func(t *testing.T) {
		TestStorageZeroLockTTL(t, s)
	})

	t.Run("ContextCanceledOnLock", func(t *testing.T) {
		TestStorageContextCanceledOnLock(t, s)
	})

	t.Run("LockCounter", func(t *testing.T) {
		TestStorageLockCounter(t, s)
	})

	t.Run("MultipleLock", func(t *testing.T) {
		TestStorageMultipleLock(t, s)
	})
}

func TestStorageGetSetDelete(t *testing.T, s storage.Storage) {
	testKey := "key-get-set-delete"
	testValue := "value"

	// Get not exists key
	_, err := s.Get(t.Context(), testKey)
	require.ErrorIs(t, err, storage.ErrKeyNotExists)

	// Delete not exists key
	err = s.Delete(t.Context(), testKey)
	require.ErrorIs(t, err, storage.ErrKeyNotExists)

	// Set key
	err = s.Set(t.Context(), testKey, testValue, 0)
	require.NoError(t, err)

	// Double Set key
	err = s.Set(t.Context(), testKey, testValue, 0)
	require.NoError(t, err)

	// Get Exists key
	v, err := s.Get(t.Context(), testKey)
	require.NoError(t, err)
	require.Equal(t, testValue, v)

	// Delete exists key
	err = s.Delete(t.Context(), testKey)
	require.NoError(t, err)
}

// Get expired values
func TestStorageExpiredKeys(t *testing.T, s storage.Storage) {
	testKey := "expired"
	value := "value"

	s.Set(context.Background(), testKey, value, time.Millisecond)
	time.Sleep(time.Millisecond * 2)

	_, err := s.Get(context.Background(), testKey)
	require.ErrorIs(t, err, storage.ErrKeyNotExists)
}

func TestStorageMultipleSet(t *testing.T, s storage.Storage) {
	testKey := "key-multiple-set"
	testValues := []string{"v1", "v2", "v3", "v4", "v5"}

	for _, value := range testValues {
		err := s.Set(t.Context(), testKey, value, 0)
		require.NoError(t, err)
	}

	v, err := s.Get(t.Context(), testKey)
	require.NoError(t, err)
	require.Equal(t, testValues[len(testValues)-1], v)

	err = s.Delete(t.Context(), testKey)
	require.NoError(t, err)
}

func TestStorageMultipleKeysSet(t *testing.T, s storage.Storage) {
	m := map[string]string{
		"key1": "value1",
		"key2": "value2",
		"key3": "value3",
		"key4": "value4",
		"key5": "value5",
	}

	for k, v := range m {
		err := s.Set(t.Context(), k, v, 0)
		require.NoError(t, err)
	}

	for k, expected := range m {
		v, err := s.Get(t.Context(), k)
		require.NoError(t, err)
		require.Equal(t, expected, v)

		err = s.Delete(t.Context(), k)
		require.NoError(t, err)
	}
}

// Lock and Unlock key
func TestStorageLock(t *testing.T, s storage.Storage) {
	testKey := "lock-key"

	token, err := s.Lock(t.Context(), testKey, time.Minute)
	require.NoError(t, err)

	// Trying to unlock with incorrect token
	err = s.Unlock(t.Context(), testKey, "token")
	require.ErrorIs(t, err, storage.ErrLockOwner)

	err = s.Unlock(t.Context(), testKey, token)
	require.NoError(t, err)

	// Double unlock check
	err = s.Unlock(t.Context(), testKey, token)
	require.ErrorIs(t, err, storage.ErrLockOwner)
}

// Lock with zero ttl
func TestStorageZeroLockTTL(t *testing.T, s storage.Storage) {
	testKey := "lock-key-zero-ttl"

	_, err := s.Lock(t.Context(), testKey, 0)
	require.ErrorIs(t, err, storage.ErrZeroLockTTL)
}

func TestStorageLockCounter(t *testing.T, s storage.Storage) {
	testKey := "lock-counter-key"
	testValue := 5

	err := s.Set(t.Context(), testKey, strconv.Itoa(testValue), 0)
	require.NoError(t, err)

	workers := 10

	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			token, err := s.Lock(t.Context(), testKey, time.Minute)
			require.NoError(t, err)

			v, err := s.Get(t.Context(), testKey)
			require.NoError(t, err)

			num, err := strconv.Atoi(v)
			require.NoError(t, err)

			num--

			err = s.Set(t.Context(), testKey, strconv.Itoa(num), 0)
			require.NoError(t, err)

			err = s.Unlock(t.Context(), testKey, token)
			require.NoError(t, err)
		})
	}
	wg.Wait()

	v, err := s.Get(t.Context(), testKey)
	expected := strconv.Itoa(testValue - workers)
	require.Equal(t, expected, v)

	err = s.Delete(t.Context(), testKey)
	require.NoError(t, err)
}

func TestStorageMultipleLock(t *testing.T, s storage.Storage) {
	m := map[string]int{
		"lock-key1": 5,
		"lock-key2": 15,
		"lock-key3": 31,
		"lock-key4": -5,
		"lock-key5": -6,
	}

	for k, v := range m {
		err := s.Set(t.Context(), k, strconv.Itoa(v), 0)
		require.NoError(t, err)
	}

	workersPerKey := 100
	var wg sync.WaitGroup
	for range workersPerKey {
		for k := range m {
			wg.Go(func() {
				token, err := s.Lock(t.Context(), k, time.Minute)
				require.NoError(t, err)

				v, err := s.Get(t.Context(), k)
				require.NoError(t, err)

				num, err := strconv.Atoi(v)
				require.NoError(t, err)

				num--

				err = s.Set(t.Context(), k, strconv.Itoa(num), 0)
				require.NoError(t, err)

				err = s.Unlock(t.Context(), k, token)
				require.NoError(t, err)
			})
		}
	}
	wg.Wait()

	for k, val := range m {
		v, err := s.Get(t.Context(), k)
		require.NoError(t, err)

		num, err := strconv.Atoi(v)
		require.NoError(t, err)

		expected := val - workersPerKey
		require.Equal(t, expected, num)
	}

	for k := range m {
		err := s.Delete(t.Context(), k)
		require.NoError(t, err)
	}
}

// Test methods with canceled context
func TestStorageContextCanceled(t *testing.T, s storage.Storage) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	key := "key"
	_, err := s.Get(ctx, key)
	require.ErrorIs(t, err, context.Canceled)

	err = s.Set(ctx, key, "", 0)
	require.ErrorIs(t, err, context.Canceled)

	err = s.Delete(ctx, key)
	require.ErrorIs(t, err, context.Canceled)

	_, err = s.Lock(ctx, key, time.Second)
	require.ErrorIs(t, err, context.Canceled)

	err = s.Unlock(ctx, key, "")
	require.ErrorIs(t, err, context.Canceled)
}

// Work with lock keys
func TestLockKeys(t *testing.T, s storage.Storage) {
	key := "lock:key"
	_, err := s.Get(t.Context(), key)
	require.ErrorIs(t, err, storage.ErrLockKey)

	err = s.Set(t.Context(), key, "", 0)
	require.ErrorIs(t, err, storage.ErrLockKey)

	err = s.Delete(t.Context(), key)
	require.ErrorIs(t, err, storage.ErrLockKey)
}

// Test context canceled while Lock
func TestStorageContextCanceledOnLock(t *testing.T, s storage.Storage) {
	key := "key"
	token, err := s.Lock(t.Context(), key, time.Minute)
	require.NoError(t, err)
	defer s.Unlock(t.Context(), key, token)

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup

	for range 5 {
		wg.Go(func() {
			_, err := s.Lock(ctx, key, time.Minute)
			require.ErrorIs(t, err, context.Canceled)
		})
	}

	time.Sleep(time.Microsecond * 10)

	cancel()
	wg.Wait()
}
