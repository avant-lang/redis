# avant-redis

A fast, binary-safe Redis and Valkey client for [Avant](https://github.com/avant-lang/avant), backed by vendored `libvalkey` (0.5.0) with zero external system dependencies. It supports standalone TCP and Unix-socket clients, thread-safe connection pools (`Pool`), Redis Cluster (`ClusterClient`), RESP2 and RESP3 replies, pipelining, and Pub/Sub—while releasing Avant's GC safepoint on every blocking network call.

## Table of Contents

- [Quick Start](#quick-start)
- [Installation](#installation)
- [Core Concepts](#core-concepts)
  - [Client (Standalone)](#client-standalone)
  - [Pool (Thread-Safe)](#pool-thread-safe)
  - [ClusterClient (Thread-Safe Cluster)](#clusterclient-thread-safe-cluster)
  - [Commands Trait](#commands-trait)
- [Pipelining](#pipelining)
- [Pub/Sub](#pubsub)
- [RESP3 and Reply Decoding](#resp3-and-reply-decoding)
- [Error Handling and Safety](#error-handling-and-safety)
- [Benchmarks](#benchmarks)
- [Testing and CI](#testing-and-ci)
- [License](#license)

## Quick Start

```avant
import redis

fn main {
  c = redis.connect("127.0.0.1", 6379) else e {
    panic(e.message())
  }
  defer c.close()

  _ = c.set("greeting", "hello")
  if val = c.get("greeting") {
    print("${val ?? ""}\n")
  }
}
```

## Installation

Add `avant-redis` to your project's `avant.toml` dependencies:

```toml
[dependencies]
redis = { git = "https://github.com/avant-lang/avant-redis" }
```

`libvalkey` (0.5.0) and the C shim (`c/avant_redis_shim.c`) are vendored and compiled automatically by Avant's `[c]` build step—no system `libhiredis` or `libvalkey` package is required.

## Core Concepts

### Client (Standalone)

`Client` holds a single TCP or Unix-domain socket connection. Create it with `redis.connect` (or `Client.connect`) or `redis.connect_unix` (or `Client.connect_unix`), and always close it with `defer c.close()`.

```avant
c = redis.connect("127.0.0.1", 6379, timeout_ms: 5000) else e { panic(e.message()) }
defer c.close()

_ = c.auth("my-secret")
_ = c.select(1)
_ = c.set_timeout(2000)
```

| Constructor / Method | Description |
| --- | --- |
| `redis.connect(host, port = 6379, timeout_ms = 5000)` | Connects over TCP with connect and command timeout. |
| `redis.connect_unix(path, timeout_ms = 5000)` | Connects over a Unix domain socket. |
| `c.set_timeout(timeout_ms)` | Updates the command socket timeout (`>= 0`). |
| `c.hello(proto_ver = 3)` | Sends `HELLO <proto_ver>` to negotiate RESP3. |
| `c.is_closed()` / `c.close()` | Inspects or closes the connection (also guarded by a GC finalizer). |

### Pool (Thread-Safe)

`Pool` is a `const class` backed by a mutex-protected C connection pool, so a single `Pool` instance can be captured directly by `spawn` tasks and shared across HTTP/WebSocket worker loops without extra locking.

```avant
p = redis.connect_pool(
  "127.0.0.1",
  port: 6379,
  timeout_ms: 5000,
  max_conns: 16,
  username: "",
  password: "secret",
  db: 0,
  proto_ver: 3
) else e { panic(e.message()) }
defer p.close()

t1 = spawn { p.incr("hits") }
t2 = spawn { p.incr("hits") }
```

Every newly dialed pooled connection automatically runs `HELLO 3` (with `AUTH` when credentials are supplied) or `AUTH`, followed by `SELECT <db>` when `db > 0`. Stale idle connections that encounter an I/O EOF on reuse are transparently redialed once; freshly dialed connections never auto-retry non-idempotent commands.

### ClusterClient (Thread-Safe Cluster)

`ClusterClient` is a `const class` backed by a mutex-serialized C cluster handle table, so a single `ClusterClient` can be shared across `spawn` tasks and HTTP/WebSocket workers. It connects to a Redis/Valkey Cluster seed list (`"host1:port1,host2:port2"`), routes commands automatically by CRC16 hash slot, and executes `pipeline` atomically without interleaving across tasks.

```avant
cc = redis.connect_cluster("127.0.0.1:7000,127.0.0.1:7001", timeout_ms: 5000) else e {
  panic(e.message())
}
defer cc.close()

_ = cc.set("{user:42}:name", "Ada")
slot = redis.slot_for_key("{user:42}:name")
```

| Helper / Method | Description |
| --- | --- |
| `redis.connect_cluster(initial_nodes, timeout_ms = 5000, username = "", password = "")` | Connects to a Redis/Valkey Cluster. |
| `cc.update_slotmap()` | Refreshes the cluster slot map from the cluster nodes. |
| `cc.set_timeout(timeout_ms)` | Updates per-node command timeout. |
| `redis.slot_for_key(key)` | Binary-safe CRC16-CCITT cluster slot (`0..16383`) honoring `{hash-tag}` braces. |

### Commands Trait

`Client`, `Pool`, and `ClusterClient` all implement the `Commands` trait, providing typed wrappers over `command(args: Array(String))`:

| Category | Methods |
| --- | --- |
| Connection | `ping()`, `auth(password)`, `select(db)` |
| Strings & Counters | `get(key)`, `get_bytes(key)`, `set(key, value)`, `set_bytes(key, value)`, `set_ex(key, seconds, value)`, `set_ex_nx(key, seconds, value)`, `set_px_bytes(key, ms, value)`, `set_px_nx_bytes(key, ms, value)`, `incr(key)`, `decr(key)` |
| Keys & TTL | `del(key)`, `exists(key)`, `expire(key, seconds)`, `ttl(key)`, `pttl(key)` |
| Hashes | `hset(key, field, value)`, `hget(key, field)`, `hgetall(key)`, `hdel(key, field)` |
| Lists | `lpush(key, value)`, `rpush(key, value)`, `lpop(key)`, `rpop(key)`, `lrange(key, start, stop)` |
| Sets | `sadd(key, member)`, `srem(key, member)`, `smembers(key)` |
| Scripting & Messaging | `eval(script, keys, args)`, `publish(channel, message)` |
| Generic | `command(args: Array(String)): Reply \| RedisError` |

Hot 1–3 argument commands (`get`, `set`, `del`, `incr`, and `command` with 1–3 args) on both `Client` and `Pool` pass arguments directly across FFI without allocating or packing a temporary buffer.

## Pipelining

`Client`, `Pool`, and `ClusterClient` all provide `pipeline(cmds: Array(Array(String))): Array(Reply) | RedisError` to batch multiple commands into a single network round-trip.

```avant
replies = p.pipeline([
  ["SET", "a", "1"],
  ["INCR", "a"],
  ["GET", "a"],
]) else e { panic(e.message()) }
```

On `Client`, buffered replies are drained via a non-blocking reader path before falling back to a blocking socket read. On `Pool` and `ClusterClient`, all commands are packed into a single contiguous buffer and executed atomically so replies never interleave across tasks.

## Pub/Sub

`Client` provides dedicated Pub/Sub methods that work on both RESP2 (`array`) and RESP3 (`push`) connections and preserve binary payloads (including embedded NUL bytes).

```avant
sub = redis.connect("127.0.0.1", 6379) else e { panic(e.message()) }
defer sub.close()

sub.subscribe(["events:orders"]) else e { panic(e.message()) }
if msg = sub.next_message(timeout_ms: 1000) {
  print("${msg.channel}: ${msg.payload}\n")
} else e {
  if err = e { panic(err.message()) }
  // nil error means timeout elapsed with no message
}
_ = sub.unsubscribe(["events:orders"])
```

| Method / Type | Description |
| --- | --- |
| `c.subscribe(channels)` / `c.unsubscribe(channels = [])` | Subscribes or unsubscribes exact channels. |
| `c.psubscribe(patterns)` / `c.punsubscribe(patterns = [])` | Subscribes or unsubscribes glob patterns. |
| `c.next_message(timeout_ms = 0): PubSubMessage? \| RedisError` | Waits for the next `message` or `pmessage` (`timeout_ms == 0` blocks indefinitely; returns `nil` on timeout, `RedisError` on disconnect/error). |
| `PubSubMessage` | Struct with `kind`, `pattern`, `channel`, and `payload` fields. |

## RESP3 and Reply Decoding

Generic `command` and `pipeline` calls return the `Reply` enum covering both RESP2 and RESP3 wire types:

| Variant | Accessor | Wire Type |
| --- | --- | --- |
| `Reply.str(String)` | `as_string()` | Bulk string |
| `Reply.status(String)` | `as_string()` | Simple string (`OK`, `PONG`, `QUEUED`, …) |
| `Reply.int_val(Int)` | `as_int()` | Integer |
| `Reply.float_val(Float64)` | `as_float()` | RESP3 double |
| `Reply.bool_val(Bool)` | `as_bool()` | RESP3 boolean |
| `Reply.nil_val` | `is_nil()` | Null / nil |
| `Reply.array(Array(Reply))` | `as_array()` | Array |
| `Reply.map(Array(Reply))` | `as_map()` | RESP3 map (`Hash(String, Reply)`) |
| `Reply.set_val(Array(Reply))` | `as_array()` | RESP3 set |
| `Reply.push(Array(Reply))` | `as_array()` | RESP3 push |
| `Reply.bignum(String)` | `as_string()` | RESP3 big number |
| `Reply.verbatim(String)` | `as_string()` | RESP3 verbatim string |

RESP3 out-of-band attribute frames (`|`) are automatically drained before returning the real reply on `Client`, `Pool`, and pipelined reads.

## Error Handling and Safety

- **Typed errors:** Every fallible operation returns `T | RedisError` (where `RedisError` implements `Error` with `message(): String`).
- **GC safepoint safety:** Every blocking C call is declared `fun blocking` so long-running network waits or Pub/Sub receives never stall stop-the-world GC collections in other tasks.
- **Boundary validation:** Hosts, Unix paths, cluster nodes, usernames, and passwords reject embedded NUL bytes; ports validate `1..65535`; timeouts and `db` reject negative values; `proto_ver` validates `2` or `3`.
- **SIGPIPE protection:** Connections suppress `SIGPIPE` on Linux so writes to a peer-closed socket return `RedisError` cleanly.
- **GC finalizers:** Unclosed `Client`, `ClusterClient`, and `Pool` handles are cleaned up by GC finalizers as a safety net (explicit `defer close()` is still recommended).

## Benchmarks

Measured against local Docker `redis:7-alpine` (`--save "" --appendonly no`) with Avant v0.85.0 (`avant compile --release --cpu=native`) against a direct C client using the same vendored `libvalkey` (`cc -O3 -march=native`), median of 3 rounds:

| Workload | C (`libvalkey -O3`) | Avant (`--release`) | Avant / C |
| --- | ---: | ---: | ---: |
| Single `SET+GET` (ops/s) | 10,846 | 10,992 | **1.01×** |
| Single `INCR` (ops/s) | 11,076 | 10,899 | **0.98×** |
| Pipeline-16 (ops/s) | 126,172 | 133,611 | **1.06×** |
| 8-thread Pool `SET+GET` (ops/s) | 37,866 | 37,620 | **0.99×** |
| Peak RSS (`VmHWM`) | 2.3 MiB | 6.1 MiB | 2.6× |

Binary `Bytes` commands (`get_bytes`, `set_bytes`, `set_px_bytes`, `set_px_nx_bytes`) run on the same zero-copy C FFI path without `Bytes <-> String` copies; paired with `alumna-redis` and Alumna's `:msgpack` + adaptive LZ4 (`compress_above: 256`) cache format, they reduce Redis dataset RAM by **76.2% (4.20×)** and improve 50-record `:find` cache hit throughput by **+26.7%** over JSON.

Reproduce locally against any running Redis/Valkey instance:

```sh
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 sh bench/run.sh
```

## Testing and CI

- **Offline unit & protocol suite (210 assertions, 99% line/statement/branch coverage of `redis.av`):**
  ```sh
  avant test --coverage
  ```
- **Live Redis 7 integration suite:**
  ```sh
  REDIS_HOST=127.0.0.1 REDIS_PORT=6379 avant run tests/live_redis.av
  ```
- **CI:** `.github/workflows/ci.yml` runs `avant format --check`, `avant test --coverage`, and `tests/live_redis.av` against a `redis:7-alpine` service container on every push and pull request.

## License

MIT
