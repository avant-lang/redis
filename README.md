# redis

A fast, type-safe Valkey and Redis client for [Avant](https://github.com/avant-lang/avant) backed by vendored [libvalkey](https://github.com/valkey-io/libvalkey) (`0.5.0`) via Avant's native C FFI. It requires no external system libraries and provides standalone connections (TCP and Unix domain sockets), a thread-safe `const class Pool`, native Valkey/Redis Cluster routing (`ClusterClient`), full RESP2 and RESP3 decoding, and pipelining. All blocking network and pool calls release the GC safepoint via `blocking`.

## Quick Example

```avant
import redis

fn main {
  if c = redis.connect("127.0.0.1", 6379) {
    defer c.close()
    _ = c.set("greeting", "hello")
    if val = c.get("greeting") {
      puts(val ?? "(nil)")
    } else e {
      puts("get error: ${e.message()}")
    }
  } else e {
    puts("redis error: ${e.message()}")
  }
}
```

---

## Table of Contents

- [Features](#features)
- [Requirements and Installation](#requirements-and-installation)
- [Connecting and Clients](#connecting-and-clients)
  - [Standalone `Client`](#standalone-client)
  - [Connection `Pool`](#connection-pool)
  - [`ClusterClient`](#clusterclient)
- [Running Commands](#running-commands)
  - [Generic `command`](#generic-command)
  - [Typed Helpers (`Commands` Interface)](#typed-helpers-commands-interface)
- [Replies and RESP3](#replies-and-resp3)
- [Pipelining](#pipelining)
- [Error Handling](#error-handling)
- [Concurrency, Lifetimes, and Safety](#concurrency-lifetimes-and-safety)
- [Testing and Coverage](#testing-and-coverage)
- [Contributing](#contributing)
- [License](#license)

---

## Features

- Zero external system dependencies (`libvalkey 0.5.0` is vendored under `c/libvalkey/`).
- Standalone TCP and Unix domain socket `Client` with `HELLO` RESP2/RESP3 negotiation and runtime `set_timeout`.
- Thread-safe `const class Pool` shareable directly across `spawn` tasks, with lazy scaling and automatic single retry on stale idle connections.
- Native `ClusterClient` with slot routing, `MOVED`/`ASK` redirection, `update_slotmap`, optional ACL username/password, and binary-safe `slot_for_key` (`{hash_tag}` support).
- Shared `Commands` interface implemented by `Client`, `Pool`, and `ClusterClient` (generic `command` plus 28 typed helpers).
- Full RESP2 and RESP3 `Reply` enum with typed extraction helpers (`as_string`, `as_int`, `as_float`, `as_bool`, `as_array`, `as_map`, `is_nil`).
- Batch pipelining on `Client` and `ClusterClient`.
- Binary-safe command arguments and replies; no `SIGPIPE` on peer-closed large writes.

*Note:* TLS is not currently built into the vendored `libvalkey` sources.

---

## Requirements and Installation

- **Avant** `>= 0.59.0`
- **No external system libraries** (`libvalkey 0.5.0` is compiled from source inside the package).

Add `redis` to your project's `avant.toml` and opt in to its C sources under `[link]`:

```toml
[dependencies]
redis = { git = "https://github.com/avant-lang/redis.git", rev = "v0.2.0" }

[link]
redis = "source"
```

Then fetch dependencies:

```sh
avant fetch
```

---

## Connecting and Clients

### Standalone `Client`

```avant
c = redis.connect("127.0.0.1", port: 6379, timeout_ms: 5000)
// or Unix domain socket:
u = redis.connect_unix("/var/run/valkey/valkey.sock", timeout_ms: 5000)
```

(Also available as `redis.Client.connect` and `redis.Client.connect_unix`.)

- `timeout_ms` (default `5000`) sets both the connect timeout and socket I/O timeout (`0` disables the timeout; `< 0` is rejected).
- `c.set_timeout(timeout_ms)` updates the socket I/O timeout after connecting.
- `c.hello(proto_ver: 3)` sends `HELLO <proto_ver>` to negotiate RESP2 or RESP3.
- `c.is_closed()` and `c.close()`.

### Connection `Pool`

`Pool` is a `const class` TCP connection pool safe to share across `spawn` tasks:

```avant
import redis

fn main {
  if pool = redis.connect_pool("127.0.0.1", port: 6379, timeout_ms: 5000, max_conns: 8) {
    defer pool.close()
    h = spawn { pool.set("k", "from-task") }
    _ = h.join()
  }
}
```

- Dials 1 initial connection eagerly and scales lazily up to `max_conns` (default `8`, range `1..2147483647`). Hostname max length is 255 bytes.
- Up to **63** concurrent pools may exist process-wide.
- `timeout_ms` applies to dialing, socket I/O, and waiting to acquire a connection from the pool.
- Automatically retries **once** when an **idle** connection fails with EOF or `ECONNRESET`/`EPIPE` (freshly dialed connections are never auto-retried). Unhealthy connections are discarded instead of returned to the pool.
- `pool.close()` is idempotent and blocks until all in-flight operations and waiters finish.
- `Pool` does not expose `pipeline`, `hello`, `set_timeout`, `is_closed`, or `connect_unix`.

### `ClusterClient`

```avant
if cc = redis.connect_cluster("127.0.0.1:7000,127.0.0.1:7001", timeout_ms: 5000, username: "", password: "") {
  defer cc.close()
  _ = cc.set("greeting", "hello cluster")
  if val = cc.get("greeting") {
    puts(val ?? "(nil)")
  }
}
```

- `initial_nodes` is a comma-separated list of `host:port` endpoints.
- Slot routing and `MOVED`/`ASK` redirection are handled by `libvalkey`.
- `cc.update_slotmap(): Void | RedisError` refreshes the cached slot map.
- `redis.slot_for_key(key: String): Int` computes the CRC16-CCITT cluster slot (`0..16383`) in pure Avant with `{hash_tag}` support and binary safety.
- `cc.set_timeout(timeout_ms)`, `cc.is_closed()`, and `cc.close()`. (Use `cc.command(["HELLO", "3"])` if you need RESP3 negotiation on a cluster client.)

---

## Running Commands

`Client`, `Pool`, and `ClusterClient` all implement the `Commands` interface, so helper functions can accept any of the three.

### Generic `command`

```avant
reply = c.command(["MGET", "a", "b"])
```

Empty `args` arrays return `RedisError` (`"empty command"`). Use `command` for anything without a dedicated typed helper (such as sorted sets, streams, `MULTI`/`EXEC` transactions, `MGET`/`MSET`, `SCAN`, `AUTH username password`, or `EVALSHA`).

### Typed Helpers (`Commands` Interface)

| Category | Methods |
| --- | --- |
| **Connection / Admin** | `ping(): String`, `auth(password): Void`, `select(db): Void` *(plus `Client.hello`)* |
| **Strings / Counters** | `get(key): String?`, `set(key, value): Void`, `set_ex(key, seconds, value): Void`, `set_ex_nx(key, seconds, value): Bool`, `incr(key): Int`, `decr(key): Int` |
| **Keys / TTL** | `del(key): Int`, `exists(key): Bool`, `expire(key, seconds): Bool`, `ttl(key): Int`, `pttl(key): Int` |
| **Hashes** | `hset(key, field, value): Int`, `hget(key, field): String?`, `hdel(key, field): Int`, `hgetall(key): Hash(String, String)` *(handles both RESP2 arrays and RESP3 maps)* |
| **Lists** | `lpush(key, value): Int`, `rpush(key, value): Int`, `lpop(key): String?`, `rpop(key): String?`, `lrange(key, start, stop): Array(String)` |
| **Sets** | `sadd(key, member): Int`, `srem(key, member): Int`, `smembers(key): Array(String)` |
| **Pub/Sub** | `publish(channel, payload): Int` *(no streaming `subscribe` helper)* |
| **Scripting** | `eval(script, keys, args): Reply` |

*(Every method above returns `T | RedisError`.)*

---

## Replies and RESP3

`Reply` covers both RESP2 and RESP3 reply types:

```avant
pub enum Reply {
  str(String)
  int_val(Int)
  float_val(Float64)
  bool_val(Bool)
  status(String)
  nil_val
  array(Array(Reply))
  map(Array(Reply))      // flat alternating [k0, v0, k1, v1, ...]
  set_val(Array(Reply))
  push(Array(Reply))
  bignum(String)
  verbatim(String)       // payload only (format prefix is not separated)
}
```

Extraction helpers on `Reply`:

- `is_nil(): Bool`
- `as_string(): String?` (matches `str`, `status`, `bignum`, `verbatim`)
- `as_int(): Int?`
- `as_float(): Float64?`
- `as_bool(): Bool?`
- `as_array(): Array(Reply)?` (matches `array`, `set_val`, `push`)
- `as_map(): Hash(String, Reply)?` (matches `map`; keys are coerced with `as_string() ?? ""`)

Server error replies (`VALKEY_REPLY_ERROR`) decode directly into `RedisError`. Push frames are returned as `Reply.push`. On `Client` and `Pool`, out-of-band RESP3 attribute frames (`VALKEY_REPLY_ATTR`) are drained silently (up to 64 consecutive frames; more returns `RedisError`). Note that `ClusterClient` does not drain `VALKEY_REPLY_ATTR`.

---

## Pipelining

Both `Client` and `ClusterClient` support batch pipelining via `pipeline(cmds: Array(Array(String))): Array(Reply) | RedisError` (not available on `Pool`):

```avant
if replies = c.pipeline([["SET", "a", "1"], ["INCR", "a"], ["GET", "a"]]) {
  puts(replies[2].as_string() ?? "(nil)")
} else e {
  puts("pipeline failed: ${e.message()}")
}
```

- All commands are validated as non-empty before anything is transmitted (`"empty command in pipeline"`).
- On `Client`, if appending or reading from the socket fails, the connection is closed to prevent stream desynchronization. If a server returns an error reply mid-pipeline, all remaining replies are drained so the connection stays synchronized, and the first `RedisError` is returned.
- On `ClusterClient`, `valkeyClusterReset` is always run on exit, and the first error reply or `nil` reply returns immediately.

---

## Error Handling

All fallible calls return `T | RedisError`:

```avant
pub struct RedisError: Error {
  pub msg: String
  pub fn message: String
}
```

Error messages are stored in a 256-byte thread-local buffer (truncated at 255 bytes). There is no numeric error code or kind enum. Calling methods after `close()` returns `"connection closed"`, `"cluster connection closed"`, or `"pool closed"`.

---

## Concurrency, Lifetimes, and Safety

- **Concurrency:** `Pool` is `const class` and safe to share across `spawn` tasks (each call checks out an exclusive `valkeyContext`). `Client` and `ClusterClient` are mutable `pub class` handles and are **not** safe for concurrent commands across threads.
- **GC safepoints:** All blocking network and pool calls use `fun blocking` FFI so concurrent Avant tasks and GC never stall.
- **Lifetimes and cleanup:** `Client`, `ClusterClient`, and `Pool` register `gc.finalize` callbacks and provide idempotent `close()`. Prefer `defer c.close()` for deterministic cleanup.
- **Binary safety and bounds:** Command arguments and replies are passed and decoded with explicit byte lengths (binary-safe, including embedded NUL bytes). C-string connection parameters (`host`, `path`, `initial_nodes`, `username`, `password`) reject embedded NUL bytes. TCP `port` must be `1..65535`, `timeout_ms >= 0` (clamped at `3,153,600,000,000` ms / ~100 years), and `max_conns` in `1..2147483647`.

---

## Testing and Coverage

```sh
avant test --coverage
```

The test suite (`tests/test_redis.av`, 15 test cases) runs in-process RESP2/RESP3 mock servers over loopback TCP and Unix sockets, a 2-node mock cluster, and fault-injection servers (stalling, dropping, RESP3 attribute frames, peer-closed large writes) with no external Redis or Valkey server required.

---

## Contributing

Contributions are welcome. Please open an issue before starting significant work.

```sh
git clone https://github.com/avant-lang/redis
cd redis
avant test --coverage
```

---

## License

MIT — see [LICENSE](LICENSE). Vendored `libvalkey` is licensed under BSD-3-Clause (see [c/libvalkey/COPYING](c/libvalkey/COPYING)).
