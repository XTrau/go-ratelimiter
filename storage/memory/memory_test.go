package memory_test

import (
	"context"
	"testing"
	"time"

	"github.com/XTrau/ratelimiter/storage"
	"github.com/XTrau/ratelimiter/storage/memory"
	"github.com/XTrau/ratelimiter/storage/tests"
	"github.com/stretchr/testify/require"
)

func TestInMemoryStorage(t *testing.T) {
	tests.TestStorage(t, memory.NewStorage(0))
}

func TestInMemoryStorageClose(t *testing.T) {
	c := memory.NewStorage(0)
	err := c.Close()
	require.NoError(t, err)
	err = c.Close()
	require.ErrorIs(t, err, memory.ErrClosed)
}

func TestInMemoryStorageExpiredValues(t *testing.T) {
	c := memory.NewStorage(0)
	defer c.Close()

	key := "test"
	value := "value"

	c.Set(context.Background(), key, value, time.Microsecond)
	time.Sleep(time.Microsecond * 2)

	_, err := c.Get(context.Background(), key)
	require.ErrorIs(t, err, storage.ErrKeyNotExists)
}
