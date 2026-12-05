# avant-redis

A fast, type-safe Redis client for Avant backed by [hiredis](https://github.com/redis/hiredis) via Avant's native C FFI. All blocking network calls release the GC safepoint (`blocking`), so concurrent tasks and garbage collection never stall.

## Requirements

- Avant `>= 0.59.0`
- `libhiredis-dev` (`pkg-config` package `hiredis`)

## Installation

Add `redis` to your project's `avant.toml` and opt in to its C link:

```toml
[dependencies]
redis = { git = "https://github.com/avant-lang/avant-redis.git", tag = "v0.1.0" }

[link]
redis = "source"
```

Then run `avant fetch`.

## Usage

```avant
import redis

fn main {
  if c = redis.Client.connect("127.0.0.1", 6379) {
    defer c.close()
    _ = c.set("greeting", "hello")
    puts(c.get("greeting") ?? "(nil)")
  } else e {
    puts("redis error: ${e.message()}")
  }
}
```

## Testing & Coverage

```sh
avant test --coverage
```

The test suite runs an in-process RESP2 server over loopback TCP and Unix sockets so every `libhiredis` wire path and error path is verified deterministically with 100% coverage.

## License

MIT
