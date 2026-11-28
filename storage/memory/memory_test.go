package memory_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/XTrau/ratelimiter/storage"
	"github.com/XTrau/ratelimiter/storage/memory"
)

func TestInMemoryCache(t *testing.T) {
	c := memory.NewInMemoryCache(0)
	defer c.Close()

	testMap := map[string]string{
		"test":  "",
		"1":     "fs",
		"sidgj": "95894",
		"key":   "value",
	}

	for k, v := range testMap {
		err := c.Set(context.Background(), k, v, 0)
		if err != nil {
			t.Fatalf("Error on set: %v", err.Error())
		}
	}

	for k, expected := range testMap {
		v, err := c.Get(context.Background(), k)
		if err != nil {
			t.Fatalf("Error on get: %v", err.Error())
		}

		if v != expected {
			t.Fatalf("Bad value: %v, expected: %v", v, expected)
		}
	}
}

func TestInMemoryCacheClose(t *testing.T) {
	c := memory.NewInMemoryCache(0)
	err := c.Close()

	if err != nil {
		t.Fatalf("Error on close cache: %v", err.Error())
	}

	err = c.Close()
	if !errors.Is(err, memory.ErrClosed) {
		t.Fatalf("Incorrect error on double close: %v, expected: %v", err.Error(), memory.ErrClosed.Error())
	}
}

func TestInMemoryCacheConcurencySet(t *testing.T) {
	c := memory.NewInMemoryCache(0)
	defer c.Close()

	wg := sync.WaitGroup{}
	workers := 100
	key := "test"

	mu := sync.Mutex{}
	var lastValue string
	var setErr error

	for range workers {
		wg.Go(func() {
			v := uuid.New().String()
			err := c.Set(context.Background(), key, v, 0)
			if err != nil {
				t.Logf("Error on set: %v", err.Error())
				setErr = err
				return
			}

			mu.Lock()
			lastValue = v
			mu.Unlock()
		})
	}

	wg.Wait()

	if setErr != nil {
		t.Fatalf("Error on set value: %v", setErr)
	}

	v, _ := c.Get(context.Background(), key)

	if lastValue != v {
		t.Fatalf("Bad value: %v, expected: %v", v, lastValue)
	}
}

func TestInMemoryCacheExpiredValues(t *testing.T) {
	c := memory.NewInMemoryCache(0)
	defer c.Close()

	key := "test"
	value := "value"

	c.Set(context.Background(), key, value, time.Microsecond)
	time.Sleep(time.Microsecond * 2)

	_, err := c.Get(context.Background(), key)
	if !errors.Is(err, storage.ErrKeyNotExists) {
		t.Fatalf("Bad error: %v, expected: %v", err.Error(), storage.ErrKeyNotExists.Error())
	}
}
