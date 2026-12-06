# avant-redis

A fast, type-safe Valkey and Redis client for Avant backed by vendored [libvalkey](https://github.com/valkey-io/libvalkey) (`0.5.0`) via Avant's native C FFI. Supports standalone connections (TCP and Unix domain sockets), full RESP2 and RESP3 reply decoding, pipelining, and native Valkey/Redis Cluster routing (`ClusterClient`). All blocking network calls release the GC safepoint (`blocking`), so concurrent tasks and garbage collection never stall.

## Requirements

- Avant `>= 0.59.0`
- No external system libraries required (`libvalkey 0.5.0` is vendored under `c/libvalkey/`)

## Installation

Add `redis` to your project's `avant.toml` and opt in to its C link:

```toml
[dependencies]
redis = { git = "https://github.com/avant-lang/avant-redis.git", tag = "v0.2.0" }

[link]
redis = "source"
```

Then run `avant fetch`.

## Usage

### Standalone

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

### Cluster

```avant
import redis

fn main {
  if cc = redis.connect_cluster("127.0.0.1:7000,127.0.0.1:7001") {
    defer cc.close()
    _ = cc.set("greeting", "hello cluster")
    puts(cc.get("greeting") ?? "(nil)")
  } else e {
    puts("cluster error: ${e.message()}")
  }
}
```

## Testing & Coverage

```sh
avant test --coverage
```

The test suite runs an in-process RESP2/RESP3 server over loopback TCP and Unix sockets plus a 2-node mock Valkey Cluster so every `libvalkey` standalone, RESP3, cluster routing, pipelining, and error path is verified deterministically with 100% coverage.

## License

MIT (vendored `libvalkey` is BSD-3-Clause; see `c/libvalkey/COPYING`).
