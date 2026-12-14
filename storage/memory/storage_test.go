package memory_test

import (
	"testing"

	"github.com/XTrau/go-ratelimiter/storage/memory"
	"github.com/XTrau/go-ratelimiter/storage/tests"
)

func TestInMemoryStorage(t *testing.T) {
	tests.TestStorage(t, memory.NewStorage(0))
}
