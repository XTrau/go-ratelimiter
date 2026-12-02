package tests

import (
	"testing"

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
