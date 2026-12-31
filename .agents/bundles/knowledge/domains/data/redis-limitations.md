---
type: Gotcha
title: Redis Native Driver Limitations
description: Operational boundaries for native Redis driver topologies, dedicated pub/sub sockets, Cluster hash-tag CROSSSLOT rules, RESP2/RESP3 CLIENT TRACKING push invalidations, and unix socket standalone constraints.
status: stable
tags: [redis, limitations, driver, cluster, streams]
generated:
  by: agent:flow-implement
  at: "2026-11-16T01:40:00Z"
verified:
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:executor
    at: "2026-12-19T18:45:00Z"
    commit: "48cc1425"
  - by: agent:executor
    at: "2026-12-17T01:45:00Z"
    commit: 5adf4c459
  - by: agent:flow-executor
    at: "2026-11-17T01:28:00Z"
    commit: 5a833832
  - by: agent:executor
    at: "2026-11-16T01:40:00Z"
    commit: 473e1f2e
sources:
  - id: redis-config-py
    resource: repo:python/vertebra/db/adapters/redis/config.py::RedisConfig
    title: Redis URL validation, memory rejection, Azure Entra scope, and cluster/sentinel topologies
  - id: redis-sync-py
    resource: repo:python/vertebra/db/adapters/redis/driver.py::SyncRedisDriver
    title: Sync/async Redis driver layout, slot_map, and Sentinel rediscovery
  - id: resp-py
    resource: repo:python/vertebra/db/driver/resp.py::ClusterRedirect
    title: Shared RESP3 cluster redirect, CRC16-XMODEM slot, and RESP3Error primitives
  - id: redis-client-core-rs
    resource: repo:crates/vertebra-resp/src/client/engine.rs::RespEngine
    title: Pure-Rust RESP3 client engine and EVALSHA-to-EVAL script fallback
  - id: redis-pubsub-rs
    resource: repo:crates/vertebra-redis/src/pubsub.rs::AsyncRedisListener
    title: Dedicated socket pub/sub listener and multiplexed push streaming
  - id: redis-queue-py
    resource: repo:python/vertebra/framework/queues/backends/redis.py::RedisQueueBackend
    title: Redis Streams consumer groups and sorted-set delayed task scheduling
  - id: redis-py-client-rs
    resource: repo:crates/vertebra-redis/src/py_client.rs::SyncRedisClient
    title: Native Redis PyO3 client forwarding read_from_replicas and enable_capa_redirect into RedisBuildOptions
---

# Redis Native Driver Limitations

<!-- truth: start -->
- Adapter layout and shared RESP3 primitives: `SyncRedisDriver` and `AsyncRedisDriver` live in `driver.py` and share `ClusterRedirect`, `PubSubMessage`, `NON_KEY_COMMANDS`, `crc16_xmodem`, `hash_slot`, `parse_cluster_redirect`, and `RESP3Error` (subclassing `DatabaseError`) from `vertebra.db.driver.resp` [^redis-sync-py] [^resp-py].
- Cluster `slot_map` snapshot semantics: `SyncRedisDriver.slot_map` and `AsyncRedisDriver.slot_map` delegate to `SyncRedisClient.slot_map()` / `AsyncRedisClient.slot_map()`, returning `dict[int, tuple[str, int]]` from `slot_map.snapshot()` (`{}` under standalone mode or before cluster slot topology discovery completes) [^redis-sync-py].
- Sentinel rediscovery settings preservation: `discover_sentinel_master` queries `sentinel_nodes` using `sentinel_cfg` (`rediss://` or `redis://`, `sentinel_username`, `sentinel_password`, `client_name`, `protocol`, `tls_profile`) and rebuilds the primary client preserving TLS (`uses_tls`), client tracking/caching, protocol, and `effective_database_token_provider` (`AzureEntraTokenProvider` normalized with `AZURE_REDIS_SCOPE` / `GcpTokenCache`), raising `ImproperConfigurationError` from the last exception when every Sentinel fails [^redis-sync-py] [^redis-config-py] [^resp-py]. Sentinel probe connections forward `sentinel_username` and `sentinel_password` (via `HELLO 3` on RESP3 or `AUTH` on RESP2) rather than primary auth or token credentials when querying `SENTINEL get-master-addr-by-name`, and both `_SyncRESPDriverBase.discover_sentinel_master` and `_AsyncRESPDriverBase.discover_sentinel_master` resolve `effective_database_token_provider` before passing `resolved_password=` directly to `_create_client` [^resp-py] [^redis-sync-py].
- Dedicated pub/sub listener sockets: Pub/Sub connections cannot interleave ordinary key-value data commands (`GET`, `SET`, `DEL`); `SyncRedisListener` and `AsyncRedisListener` allocate dedicated TCP or Unix socket connections isolated from command connection pools [^redis-pubsub-rs].
- Redis Cluster `{hash_tag}` and `CROSSSLOT` rules: Multi-key operations, multi-key scripts, and atomic pipelines (`SyncRedisPipeline(atomic=True)`) under Cluster topology require keys to hash to the same slot using `{...}` hash tags; un-tagged cross-slot multi-key commands raise `OperationalError` (`CROSSSLOT Keys in request don't hash to the same slot`) [^redis-client-core-rs].
- RESP2 and RESP3 `CLIENT TRACKING` behavior: On RESP3 (`HELLO 3`), primary connections negotiate `CLIENT TRACKING ON` inline and receive `>invalidate` push frames directly [^redis-client-core-rs]. On RESP2 (`protocol=2`), `RespEngine` opens a dedicated side-channel redirect connection (`CLIENT ID` + `SUBSCRIBE __redis__:invalidate`) per primary target and enables `CLIENT TRACKING ON REDIRECT <client_id>` on pooled primary command connections; replica connections skip tracking, unsupported server responses fall back to direct network reads with `tracking_negotiated=False`, and dropping the redirect connection invalidates the local L1 cache [^redis-client-core-rs].
- `unix://` domain sockets: Unix domain socket paths (`unix:///path/to/redis.sock`) are supported exclusively for standalone single-instance Redis deployments; Cluster and Sentinel topologies require routable TCP/TLS endpoints (`redis://`, `rediss://`) [^redis-config-py].
- Google Cloud Memorystore IAM authentication: Cloud Memorystore instances require short-lived Google Cloud OAuth2 access tokens via `GcpTokenCacheCapsule` / `GcpTokenSnapshot`; instances without automatic token cache renewal disconnect when credentials expire [^redis-config-py].
- Rejection of `memory://` URLs: `RedisConfig` accepts `redis://`, `rediss://`, and `unix://` schemes and rejects `memory://`, `valkey://`, and `valkeys://` with `ImproperConfigurationError` during driver initialization [^redis-config-py].
- Redis Streams queue semantics: `RedisQueueBackend` relies on Redis `5.0+` consumer groups (`XREADGROUP`, `XACK`) and Redis `6.2+` stale-message recovery (`XAUTOCLAIM`); dead-letter promotion is bounded by `TaskRetryPolicy.max_retries` before relocation to the dead-letter stream [^redis-queue-py].
- Opt-in Cluster replica routing & `CLIENT CAPA redirect`: `RedisConfig` and native `SyncRedisClient` / `AsyncRedisClient` expose `read_from_replicas: bool = False` and `enable_capa_redirect: bool = False` (forwarded through `RedisBuildOptions` and included in `BaseRESPConfig.pool_key()`); both remain disabled by default on Redis (unlike Valkey Cluster, which enables `enable_capa_redirect=True`) [^redis-config-py] [^resp-py] [^redis-py-client-rs].
<!-- truth: end -->

## Operational Boundaries

- **Pub/Sub Channel Isolation**: [`SyncRedisListener`](../../../../../crates/vertebra-redis/src/pubsub.rs)[^redis-pubsub-rs] and `AsyncRedisListener` maintain a separate persistent stream connection dedicated to SUBSCRIBE, PSUBSCRIBE, and SSUBSCRIBE frames; applications should not share notification listeners with high-frequency request/response pools.
- **Cluster Shard Redirection & Replica Routing**: [`RespEngine`](../../../../../crates/vertebra-resp/src/client/engine.rs)[^redis-client-core-rs] automatically follows `MOVED` and `ASK` redirects up to the configured retry budget and updates the slot map surfaced through `slot_map()`; permanent node re-sharding requires updating the cluster slot map via topology refresh. `RedisConfig` keeps `read_from_replicas=False` and `enable_capa_redirect=False` by default and forwards explicit opt-in values into [`SyncRedisClient`](../../../../../crates/vertebra-redis/src/py_client.rs)[^redis-py-client-rs] / `AsyncRedisClient` via `RedisBuildOptions` without altering Valkey defaults.
- **Script Caching Discipline**: Lua scripts execute via `EVALSHA` and fall back to `EVAL` upon encountering `NOSCRIPT`; ephemeral servers or flushed script caches incur a one-round-trip script upload penalty.
- **`NOLOOP` and L1 tracking scope**: Both RESP3 and RESP2 `REDIRECT` handshakes enable `NOLOOP` on `CLIENT TRACKING ON` [^redis-client-core-rs]. When a caller shares one Redis driver with a cache store and writes directly through the driver, the server suppresses self-invalidation pushes on that connection. Writes from other connections still push, and driver-level writes silently evict the driver's own L1 cache. Running `SELECT` on a pooled connection silently flushes L1 once because `TrackingCache` is not scoped by database index. `RespEngine::evalsha_with_optional_fallback` also calls `evict_local_all()` after every execution (except `NOSCRIPT` without a fallback script), even on runtime errors, because Lua scripts do not roll back writes and can mutate undeclared keys under `NOLOOP`.

[^redis-config-py]: `python/vertebra/db/adapters/redis/config.py::RedisConfig` — Redis URL validation, memory rejection, Azure Entra scope, and cluster/sentinel topologies.
[^redis-sync-py]: `python/vertebra/db/adapters/redis/driver.py::SyncRedisDriver` — Sync/async Redis driver layout, `slot_map`, and Sentinel rediscovery.
[^resp-py]: `python/vertebra/db/driver/resp.py::ClusterRedirect` — Shared RESP3 cluster redirect, CRC16-XMODEM slot, and `RESP3Error` primitives.
[^redis-client-core-rs]: `crates/vertebra-resp/src/client/engine.rs::RespEngine` — Pure-Rust RESP3 client engine and EVALSHA-to-EVAL script fallback.
[^redis-pubsub-rs]: `crates/vertebra-redis/src/pubsub.rs::AsyncRedisListener` — Dedicated socket pub/sub listener and multiplexed push streaming.
[^redis-queue-py]: `python/vertebra/framework/queues/backends/redis.py::RedisQueueBackend` — Redis Streams consumer groups and sorted-set delayed task scheduling.
[^redis-py-client-rs]: `crates/vertebra-redis/src/py_client.rs::SyncRedisClient` — Native Redis PyO3 client forwarding `read_from_replicas` and `enable_capa_redirect` into `RedisBuildOptions`.
