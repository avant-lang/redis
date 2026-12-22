# avant-redis Changelog

## 0.3.0 - 2026-12-22

### Added

* **Thread-safe `const class ClusterClient` (`redis.av`, `c/avant_redis_shim.c`):** migrated `ClusterClient` to an atomic-refcounted `const class` handle table so a single cluster client can be safely shared across `spawn` tasks, with atomic `avant_redis_cluster_pipeline_packed` pipelining.
* **Zero-copy `Bytes` commands (`redis.av`, `c/avant_redis_shim.c`):** added `get_bytes`, `set_bytes`, `set_px_bytes`, and `set_px_nx_bytes` on `Client`, `Pool`, and `ClusterClient` using Avant's first-class `Bytes` FFI with NULL/length guards and zero `Bytes <-> String` conversions.

### Changed

* Updated `README.md` with zero-copy `Bytes` documentation and cache-format efficiency notes, and upgraded `.github/workflows/ci.yml` to trigger on `master` with SHA-pinned `actions/checkout` `v7.0.1` and fixed Avant binary `PATH`.

## 0.2.0 - 2026-12-21

### Added

* Standalone TCP/Unix `Client`, thread-safe `Pool`, RESP2/RESP3 reply decoding, pipelining, Pub/Sub, vendored `libvalkey 0.5.0`, and full mock + live Redis 7 test suite.
