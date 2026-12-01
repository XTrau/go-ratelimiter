package memory_test

import (
	"context"
	"testing"
	"time"

	"github.com/XTrau/ratelimiter/storage"
	"github.com/XTrau/ratelimiter/storage/memory"
	"github.com/stretchr/testify/require"
)

func TestInMemoryCache(t *testing.T) {
	c := memory.NewStorage(0)
	defer c.Close()

	testMap := map[string]string{
		"test":  "",
		"1":     "fs",
		"sidgj": "95894",
		"key":   "value",
	}

	for k, v := range testMap {
		err := c.Set(context.Background(), k, v, 0)
		require.NoError(t, err)
	}

	for k, expected := range testMap {
		v, err := c.Get(context.Background(), k)
		require.NoError(t, err)
		require.EqualValues(t, expected, v)
	}
}

func TestInMemoryCacheClose(t *testing.T) {
	c := memory.NewStorage(0)
	err := c.Close()
	require.NoError(t, err)
	err = c.Close()
	require.ErrorIs(t, err, memory.ErrClosed)
}

func TestInMemoryCacheExpiredValues(t *testing.T) {
	c := memory.NewStorage(0)
	defer c.Close()

	key := "test"
	value := "value"

	c.Set(context.Background(), key, value, time.Microsecond)
	time.Sleep(time.Microsecond * 2)

	_, err := c.Get(context.Background(), key)
	require.ErrorIs(t, err, storage.ErrKeyNotExists)
}

func TestInMemoryCacheLock(t *testing.T) {

}
