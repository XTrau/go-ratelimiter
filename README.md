# Distributed Rate Limiter

Go package for rate limiting in distributed systems.

## Features

The package provides a unified interface for different storage backends and rate-limiting algorithms.
Just choice and use required storage and algorithm.

Avaliable storage backends:

- [X] InMemory (local, not distributed)
- [x] Redis (>= 6.0)
- [ ] Memcached

Avaliable limiter strategies:

- [ ] Fixed Window
- [ ] Sliding Window
- [x] Token Bucket
- [ ] Leaky Bucket

## Use Cases

- API request throttling.
- Per-user and per-IP rate limiting.
- Protecting services from excessive traffic.
- Controlling access to expensive operations.
- Distributed request quotas across application instances.

## Installation

Install the package using go get:

```
go get github.com/XTrau/go-rate-limiter
```

## Quick Start

## Requirements

- Go (version according to go.mod).
- Redis >= 6.0 (when using Redis storage).

## Contributing

Contributions are welcome!
If you have an idea for a new storage backend, rate-limiting strategy, or improvement, feel free to open an issue or submit a pull request.

## License

MIT
