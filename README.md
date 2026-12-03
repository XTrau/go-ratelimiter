# Go Rate Limiter

Go module for rate limiting in distributed systems.

The module provides a unified interface for various data storage backends and rate-limiting algorithms.
Simply choose and use the storage option and algorithm that your needs.

## Use Cases

- API request throttling.
- Per-user and per-IP rate limiting.
- Protecting services from excessive traffic.
- Controlling access to expensive operations.
- Distributed request quotas across application instances.

## Features 

Avaliable storage backends:

- [X] InMemory (local, not distributed)
- [x] Redis (>= 6.0, using module "github.com/redis/go-redis/v9")
- [ ] Memcached

Avaliable limiter strategies:

- [ ] Fixed Window
- [ ] Sliding Window
- [x] Token Bucket
- [ ] Leaky Bucket


## Installation

Install the package using go get:

```
go get github.com/XTrau/ratelimiter
```

## Quick Start

```go

import (
	"github.com/XTrau/go-ratelimiter/storage/memory"
	"github.com/XTrau/go-ratelimiter/limiters/tokenbucket"
)

func main() {
	// Create storage
	store := memory.NewStorage(0) 
	
	// Create limiter
	limiter, err := tokenbucket.New(store, tokenbucket.Config{
		Capacity: 10,
		RefillRate: 5,
	})
	if err != nil {
		// limiter creation error (bad config, no connection, etc.)
	}

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Use limiter
		allowed := limiter.Allow(ctx, r.RemoteAddr, 1)
		if !allowed {
			http.Error(w, http.StatusText(http.StatusTooManyRequests), http.StatusTooManyRequests)
			return
		}
		// ...
	})

	// ...
}
```

## Requirements

- Go (version according to go.mod).
- Redis >= 6.0 (when using Redis storage).

## Contributing

Contributions are welcome!
If you have an idea for a new storage backend, rate-limiting strategy, or improvement, feel free to open an issue or submit a pull request.

## License

MIT
