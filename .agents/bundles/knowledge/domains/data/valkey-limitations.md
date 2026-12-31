---
type: Gotcha
title: Valkey Native Driver Limitations
description: Operational boundaries for native Valkey driver topologies, dedicated pub/sub sockets, Valkey 9.0 hash expiration constraints, Cluster hash-tag CROSSSLOT rules, and unix socket standalone constraints.
status: stable
tags: [valkey, limitations, driver, cluster, streams, hash-expiration]
generated:
  by: flow/0.30.1
  at: "2026-11-17T01:28:00Z"
verified:
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:flow-executor
    at: "2026-11-17T01:28:00Z"
    commit: 5a833832
sources:
  - id: valkey-config-py
    resource: repo:python/vertebra/db/adapters/valkey/config.py::ValkeyConfig
    title: Valkey URL validation, memory rejection, Azure Entra scope, and cluster/sentinel topologies
  - id: valkey-sync-py
    resource: repo:python/vertebra/db/adapters/valkey/driver.py::SyncValkeyDriver
    title: Sync/async Valkey driver layout, slot_map, and Sentinel rediscovery
  - id: resp-driver-py
    resource: repo:python/vertebra/db/driver/resp.py::BaseRESPConfig
    title: Shared BaseRESPConfig, Sentinel credential forwarding, and discover_sentinel_master
  - id: resp-py
    resource: repo:python/vertebra/db/driver/resp.py::ClusterRedirect
    title: Shared RESP3 cluster redirect, CRC16-XMODEM slot, and RESP3Error primitives
  - id: resp-config-rs
    resource: repo:crates/vertebra-resp/src/config.rs::RespConfig
    title: Shared RespConfig validation, TLS profiles, Sentinel options, and shared_pubsub_socket
  - id: resp-client-rs
    resource: repo:crates/vertebra-resp/src/client/engine.rs::RespEngine
    title: RespEngine checkout semaphore, Sentinel probing, and RESP2 CLIENT TRACKING redirect
  - id: valkey-client-rs
    resource: repo:crates/vertebra-valkey/src/client.rs::AsyncValkeyClient
    title: Pure-Rust RESP3 client engine, cluster slot_map, Valkey 9.0 hash expiration, and CLIENT CAPA
  - id: valkey-config-rs
    resource: repo:crates/vertebra-valkey/src/config.rs::ValkeyClientConfig
    title: ValkeyClientConfig PyO3 forwarding into RespConfig
  - id: valkey-pubsub-rs
    resource: repo:crates/vertebra-valkey/src/pubsub.rs::AsyncValkeyListener
    title: Dedicated or shared-socket pub/sub listener and multiplexed push streaming
  - id: valkey-queue-py
    resource: repo:python/vertebra/framework/queues/backends/valkey.py::ValkeyQueueBackend
    title: Valkey Streams consumer groups and sorted-set delayed task scheduling
---

# Valkey Native Driver Limitations

<!-- truth: start -->
- Adapter layout and shared RESP3 primitives: `SyncValkeyDriver` and `AsyncValkeyDriver` live in `driver.py` and share `ClusterRedirect`, `PubSubMessage`, `NON_KEY_COMMANDS`, `crc16_xmodem`, `hash_slot`, `parse_cluster_redirect`, and `RESP3Error` (subclassing `DatabaseError`) from `vertebra.db.driver.resp` [^valkey-sync-py] [^resp-py].
- Cluster `slot_map` snapshot semantics: `SyncValkeyDriver.slot_map` and `AsyncValkeyDriver.slot_map` delegate to `SyncValkeyClient.slot_map()` / `AsyncValkeyClient.slot_map()`, returning `dict[int, tuple[str, int]]` from the Rust topology state (`{}` under standalone mode or before cluster slot topology discovery completes) [^valkey-sync-py] [^valkey-client-rs].
- Sentinel credential forwarding and rediscovery: `BaseRESPConfig` and `ValkeyConfig` accept `sentinel_username` and `sentinel_password` (requiring `sentinel_password` whenever `sentinel_username` is set); `discover_sentinel_master` forwards `sentinel_username`/`sentinel_password` onto Sentinel probe connections (without forwarding primary `username`/`password` or token providers and with client-side caching/tracking disabled) and rebuilds the primary client via `_create_client(...)` clearing `sentinel_*` fields while preserving `uses_tls`, `tls_profile`, `client_name`, `protocol`, `enable_client_side_caching`, `enable_client_tracking`, `shared_pubsub_socket`, and `effective_database_token_provider` (`AzureEntraTokenProvider` normalized with `AZURE_REDIS_SCOPE` / `GcpTokenCache`), raising `ImproperConfigurationError` when every Sentinel fails [^valkey-sync-py] [^valkey-config-py] [^resp-driver-py] [^resp-client-rs].
- Dedicated vs. shared RESP3 pub/sub sockets: By default (`shared_pubsub_socket=False`) and always under Cluster mode (`cluster_enabled=True`), `SyncValkeyListener` and `AsyncValkeyListener` allocate dedicated TCP or Unix socket connections isolated from command pools. Under non-clustered RESP3 (`protocol=3`, `shared_pubsub_socket=True`), `client.listener()` (`from_engine`) multiplexes `SUBSCRIBE`/`PSUBSCRIBE`/`SSUBSCRIBE` push frames and ordinary commands over a shared RESP3 socket (`pubsub_mux`); enabling `shared_pubsub_socket=True` with RESP2 (`protocol=2`) raises `ImproperConfigurationError` [^valkey-pubsub-rs] [^resp-config-rs].
- Valkey Cluster `{hash_tag}` and `CROSSSLOT` rules: Multi-key operations, multi-key scripts, and atomic pipelines (`SyncValkeyPipeline(transaction=True)`) under Cluster topology require keys to hash to the same slot using `{...}` hash tags; un-tagged cross-slot multi-key commands raise `OperationalError` (`CROSSSLOT Keys in request don't hash to the same slot`) [^valkey-client-rs].
- Valkey 9.0 hash-field expiration availability: Hash-field expiration commands (`HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`, `HPERSIST`) require Valkey 9.0+ server support; invoking them on older engines returns an `OperationalError` or `ProgrammingError` (`ERR unknown command`) [^valkey-client-rs].
- RESP3 & RESP2 `CLIENT TRACKING` support: `ValkeyConfig` turns tracking on only when `enable_client_side_caching` and `enable_client_tracking` are both true (the default). Local L1 invalidation caching supports both RESP3 (`HELLO 3` inline `CLIENT TRACKING ON` push invalidations) and RESP2 (`CLIENT TRACKING ON REDIRECT <client_id>` paired with a dedicated RESP2 `SUBSCRIBE __redis__:invalidate` redirect connection when `client_tracking_enabled=True`); servers rejecting `CLIENT TRACKING` disable tracking and fall back to direct network reads [^valkey-client-rs] [^resp-client-rs].
- `RespConfig` limit forwarding & checkout bounds: `ValkeyClientConfig` forwards `pool_max_size` (`max_connections`), `max_redirections`, `client_tracking_capacity`, `client_tracking_ttl_ms`, `sentinel_username`/`sentinel_password`, `tls_profile`, and `shared_pubsub_socket` into `RespConfig` (while `connect_timeout_ms`/`command_timeout_ms` default to `5000` ms on `ValkeyClientConfig`); `RespEngine` enforces active connection checkouts via a `tokio::sync::Semaphore` sized to `pool_max_size`, and the RESP codec caps nesting at `MAX_RESP_DEPTH = 128` [^valkey-config-rs] [^resp-config-rs] [^resp-client-rs].
- `unix://` domain sockets and unsupported URL schemes: Unix domain socket paths (`unix:///path/to/valkey.sock`) are supported exclusively for standalone single-instance Valkey deployments (Cluster and Sentinel require `valkey://`/`valkeys://`); `ValkeyConfig` rejects `memory://`, `redis://`, and `rediss://` with `ImproperConfigurationError` during driver initialization [^valkey-config-py].
- Valkey Streams queue semantics: `ValkeyQueueBackend` relies on Valkey consumer groups (`XAUTOCLAIM` visibility recovery before `XREADGROUP`, plus `XACK`); dead-letter promotion is bounded by `TaskRetryPolicy.max_retries` before relocation to the dead-letter stream (`dead_letter`) [^valkey-queue-py].
<!-- truth: end -->

## Operational Boundaries

- **Pub/Sub Channel Isolation vs. Shared RESP3 Multiplexing**: [`SyncValkeyListener`](../../../../../crates/vertebra-valkey/src/pubsub.rs)[^valkey-pubsub-rs] and `AsyncValkeyListener` allocate dedicated persistent sockets by default (`shared_pubsub_socket=False`) and under Cluster mode; enabling `shared_pubsub_socket=True` with non-clustered RESP3 (`protocol=3`) allows `client.listener()` (`from_engine`) to multiplex `SUBSCRIBE`, `PSUBSCRIBE`, and `SSUBSCRIBE` push frames alongside ordinary commands on one socket.
- **Cluster Shard Redirection**: [`AsyncValkeyClient`](../../../../../crates/vertebra-valkey/src/client.rs)[^valkey-client-rs] automatically follows `MOVED` and `ASK` redirects up to `max_redirections`, negotiates `CLIENT CAPA redirect` for cluster routing, and exposes the active slot table via `slot_map()`.
- **Script Caching Discipline**: Lua scripts execute via `EVALSHA` and fall back to `EVAL` upon encountering `NOSCRIPT`; ephemeral servers or flushed script caches incur a one-round-trip script upload penalty.
- **`NOLOOP` and L1 tracking scope**: Both RESP3 and RESP2 `REDIRECT` handshakes enable `NOLOOP` on `CLIENT TRACKING ON` [^resp-client-rs]. When a caller shares one Valkey driver with a cache store and writes directly through the driver, the server suppresses self-invalidation pushes on that connection. Writes from other connections still push, and driver-level writes silently evict the driver's own L1 cache. Running `SELECT` on a pooled connection silently flushes L1 once because `TrackingCache` is not scoped by database index. `RespEngine::evalsha_with_optional_fallback` also calls `evict_local_all()` after every execution (except `NOSCRIPT` without a fallback script), even on runtime errors, because Lua scripts do not roll back writes and can mutate undeclared keys under `NOLOOP`.

[^valkey-config-py]: `python/vertebra/db/adapters/valkey/config.py::ValkeyConfig` — Valkey URL validation, memory rejection, Azure Entra scope, and cluster/sentinel topologies.
[^valkey-sync-py]: `python/vertebra/db/adapters/valkey/driver.py::SyncValkeyDriver` — Sync/async Valkey driver layout, `slot_map`, and Sentinel rediscovery.
[^resp-driver-py]: `python/vertebra/db/driver/resp.py::BaseRESPConfig` — Shared `BaseRESPConfig`, Sentinel credential forwarding, and `discover_sentinel_master`.
[^resp-py]: `python/vertebra/db/driver/resp.py::ClusterRedirect` — Shared RESP3 cluster redirect, CRC16-XMODEM slot, and `RESP3Error` primitives.
[^resp-config-rs]: `crates/vertebra-resp/src/config.rs::RespConfig` — Shared `RespConfig` validation, TLS profiles, Sentinel options, and `shared_pubsub_socket`.
[^resp-client-rs]: `crates/vertebra-resp/src/client/engine.rs::RespEngine` — `RespEngine` checkout semaphore, Sentinel probing, and RESP2 `CLIENT TRACKING` redirect.
[^valkey-client-rs]: `crates/vertebra-valkey/src/client.rs::AsyncValkeyClient` — Pure-Rust RESP3 client engine, cluster `slot_map`, Valkey 9.0 hash expiration, and CLIENT CAPA.
[^valkey-config-rs]: `crates/vertebra-valkey/src/config.rs::ValkeyClientConfig` — `ValkeyClientConfig` PyO3 forwarding into `RespConfig`.
[^valkey-pubsub-rs]: `crates/vertebra-valkey/src/pubsub.rs::AsyncValkeyListener` — Dedicated or shared-socket pub/sub listener and multiplexed push streaming.
[^valkey-queue-py]: `python/vertebra/framework/queues/backends/valkey.py::ValkeyQueueBackend` — Valkey Streams consumer groups (`XAUTOCLAIM`/`XREADGROUP`) and sorted-set delayed task scheduling.
