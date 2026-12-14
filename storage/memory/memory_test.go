package memory

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/XTrau/go-ratelimiter/storage"
	"github.com/stretchr/testify/require"
)

func TestClose(t *testing.T) {
	s := NewStorage(0)
	err := s.Close(t.Context())
	require.NoError(t, err)

	err = s.Close(t.Context()) // Double close
	require.ErrorIs(t, err, ErrClosed)
}

func TestCtxDoneClose(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	// Zero clean up interval storage (insta close)
	s := NewStorage(0)
	err := s.Close(ctx)
	require.ErrorIs(t, err, nil)

	err = s.Close(ctx)
	require.ErrorIs(t, err, ErrClosed)

	// Non zero clean up interval storage
	s = NewStorage(time.Hour)
	err = s.Close(ctx)
	require.ErrorIs(t, err, context.Canceled)

	err = s.Close(ctx)
	require.ErrorIs(t, err, ErrClosed)
}

// Work with lock keys
func TestLockKeys(t *testing.T) {
	s := NewStorage(0)
	defer s.Close(t.Context())

	key := "lock:key"
	_, err := s.Get(t.Context(), key)
	require.ErrorIs(t, err, storage.ErrLockKey)

	err = s.Set(t.Context(), key, "", 0)
	require.ErrorIs(t, err, storage.ErrLockKey)

	err = s.Delete(t.Context(), key)
	require.ErrorIs(t, err, storage.ErrLockKey)
}

// Closed In Memory Storage
func TestWhenClosed(t *testing.T) {
	c := NewStorage(0)
	err := c.Close(t.Context())
	require.NoError(t, err)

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
func TestCloseWhileLock(t *testing.T) {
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

	err = s.Close(t.Context())
	require.NoError(t, err)

	wg.Wait()
}

type mockTicker struct {
	c chan time.Time
}

func (t *mockTicker) C() <-chan time.Time {
	return t.c
}

type mockClock struct {
	tm time.Time
	t  *mockTicker
}

func (c *mockClock) setNow(t time.Time) {
	c.tm = t
}

func (c *mockClock) Now() time.Time {
	return c.tm
}

func (c *mockClock) NewTicker(d time.Duration) ticker {
	return c.t
}

// Cleanup items keys
func TestItemsCleanup(t *testing.T) {
	testClock := &mockClock{
		tm: time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC),
		t: &mockTicker{
			c: make(chan time.Time),
		},
	}

	s := inMemoryStorage{
		items: map[string]*item{},
		lock:  map[string]*lockValue{},
		close: make(chan struct{}),
		clock: testClock,
	}

	itemsCount := 10
	for i := range itemsCount {
		key := fmt.Sprintf("key %v", i)
		err := s.Set(t.Context(), key, "value", time.Minute)
		require.NoError(t, err)
	}

	require.Equal(t, len(s.items), itemsCount)
	s.cleanup()
	require.Equal(t, len(s.items), itemsCount)

	testClock.setNow(testClock.tm.Add(time.Minute * 2))
	s.cleanup()
	require.Equal(t, len(s.items), 0)
}

// Cleanup lock keys
func TestLocksCleanup(t *testing.T) {
	testClock := &mockClock{
		tm: time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC),
		t: &mockTicker{
			c: make(chan time.Time),
		},
	}

	s := inMemoryStorage{
		items: map[string]*item{},
		lock:  map[string]*lockValue{},
		close: make(chan struct{}),
		clock: testClock,
	}

	locksCount := 10
	for i := range locksCount {
		key := fmt.Sprintf("key %v", i)
		_, err := s.Lock(t.Context(), key, time.Microsecond)
		require.NoError(t, err)
	}

	require.Equal(t, len(s.lock), locksCount)
	s.cleanup()
	require.Equal(t, len(s.lock), locksCount)

	testClock.setNow(testClock.tm.Add(time.Minute * 2))
	s.cleanup()
	require.Equal(t, len(s.lock), 0)
}

// check that loop gourutine stops on close
func TestLoopStoppedOnClose(t *testing.T) {
	testClock := &mockClock{
		tm: time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC),
		t: &mockTicker{
			c: make(chan time.Time),
		},
	}

	s := inMemoryStorage{
		items:           map[string]*item{},
		lock:            map[string]*lockValue{},
		close:           make(chan struct{}),
		stopped:         make(chan struct{}),
		cleanupInterval: time.Hour,
		clock:           testClock,
	}

	stopped := atomic.Bool{}
	var wg sync.WaitGroup
	wg.Go(func() {
		s.loop()
		stopped.Store(true)
	})

	require.False(t, stopped.Load())
	err := s.Close(t.Context()) // Stop loop
	require.NoError(t, err)

	wg.Wait()
	require.True(t, stopped.Load())
}

func TestCleanupOnLoop(t *testing.T) {
	testClock := &mockClock{
		tm: time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC),
		t:  &mockTicker{c: make(chan time.Time)},
	}

	s := inMemoryStorage{
		items:           map[string]*item{},
		lock:            map[string]*lockValue{},
		close:           make(chan struct{}),
		stopped:         make(chan struct{}),
		cleanupInterval: time.Hour,
		clock:           testClock,
	}

	itemsCount := 10
	for i := range itemsCount {
		key := fmt.Sprintf("key %v", i)
		err := s.Set(t.Context(), key, "value", time.Minute)
		require.NoError(t, err)
	}

	testClock.setNow(testClock.Now().Add(time.Minute * 2))

	stopped := atomic.Bool{}
	var wg sync.WaitGroup
	wg.Go(func() {
		s.loop()
		stopped.Store(true)
	})

	require.Equal(t, len(s.items), itemsCount)

	testClock.t.c <- time.Now() // run cleanup by loop

	require.False(t, stopped.Load())
	err := s.Close(t.Context()) // Stop loop
	require.NoError(t, err)

	require.Equal(t, len(s.items), 0)

	wg.Wait()
	require.True(t, stopped.Load())
}
