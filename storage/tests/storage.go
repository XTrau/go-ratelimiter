package tests

import (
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

	t.Run("MultipleSet", func(t *testing.T) {
		TestStorageMultipleSet(t, s)
	})

	t.Run("MultipleKeysSet", func(t *testing.T) {
		TestStorageMultipleKeysSet(t, s)
	})

	t.Run("Lock", func(t *testing.T) {
		TestStorageLock(t, s)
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

	_, err := s.Get(t.Context(), testKey)
	require.ErrorIs(t, err, storage.ErrKeyNotExists)

	err = s.Delete(t.Context(), testKey)
	require.ErrorIs(t, err, storage.ErrKeyNotExists)

	err = s.Set(t.Context(), testKey, testValue, 0)
	require.NoError(t, err)

	v, err := s.Get(t.Context(), testKey)
	require.NoError(t, err)
	require.Equal(t, testValue, v)

	err = s.Delete(t.Context(), testKey)
	require.NoError(t, err)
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

func TestStorageLock(t *testing.T, s storage.Storage) {
	testKey := "lock-key"

	token, err := s.Lock(t.Context(), testKey, 0)
	require.ErrorIs(t, err, storage.ErrZeroLockTTL)

	token, err = s.Lock(t.Context(), testKey, time.Minute)
	require.NoError(t, err)

	err = s.Unlock(t.Context(), testKey, token)
	require.NoError(t, err)

	err = s.Unlock(t.Context(), testKey, token)
	require.ErrorIs(t, err, storage.ErrLockOwner)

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
