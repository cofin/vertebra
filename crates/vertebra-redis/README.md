# vertebra-redis

Standalone Redis 7.2+ / 8.0+ client for Python with GIL-free sync and async RESP3 multiplexing, Sentinel and Cluster routing, pipelines, Pub/Sub, Streams, and distributed caching without `redis-py` or any web server runtime.

## Installation

Install `vertebra-redis` directly for standalone services, workers, and caching layers:

```bash
uv add vertebra-redis
```

```bash
pip install vertebra-redis
```

Installing `vertebra-redis` pulls in only three packages: `vertebra-redis`, its pinned `vertebra-core` runtime, and `msgspec`. It installs no web framework, HTTP server, `click`, C client libraries, or `redis-py`.

`uv add "vertebra-core[redis]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So do `RedisQueueBackend` from `vertebra.framework.queues` and `ChannelsBackend` from `vertebra.framework.realtime`. `SyncRedisQueueStore`, `AsyncRedisQueueStore`, and the cache stores work without it.

## Features

- **Native RESP3 client and connection pool**: Speaks `HELLO 3` with GIL-free I/O on both standard and free-threaded CPython, supporting `redis://` and TLS `rediss://` (including `tls_profile="strict"` for TLS 1.3).
- **Standalone, Sentinel, and Cluster topologies**: Supports `topology="standalone"`, `topology="sentinel"` (`discover_sentinel_master()`, Sentinel ACL auth), and `topology="cluster"` with CRC16-XMODEM `hash_slot()` routing and automatic `MOVED` / `ASK` redirection handling.
- **Opt-in replica reads and redirect capabilities**: Enables read-only Cluster replica routing via `read_from_replicas=True` and `CLIENT CAPA redirect` negotiation via `enable_capa_redirect=True`.
- **Pipelining, Lua scripting, and client-side caching**: Supports batched pipelines (`execute_pipeline()`, which is never atomic), atomic `MULTI` / `EXEC` pipelines (`pipeline(atomic=True)`), `eval_script()` (`EVALSHA` with automatic `EVAL` fallback), and `CLIENT TRACKING` local L1 caching with invalidation push callbacks.
- **Pub/Sub and Streams**: Provides `publish()`, `spublish()`, `shared_pubsub_socket=True`, and notification sources (`notification_source()`). `SyncRedisDriver` also has `subscribe()`, `psubscribe()`, and `ssubscribe()`; `AsyncRedisDriver` subscribes through `notification_source()`. Run Redis Streams commands (`XADD`, `XGROUP`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`, `XRANGE`, `XDEL`) with `execute_command()`.
- **Cloud IAM authentication**: Signs in to Google Cloud Memorystore with `enable_gcp_iam_auth=True`, or to Azure with `token_provider=AzureEntraTokenProvider(...)` from `vertebra.db.cloud`.
- **Distributed cache and queue/channel backends**: Backs standalone `SyncCacheStore("redis://...")` and `AsyncCacheStore("redis://...")` (including L1 memory/SHM tiering via `l1_url`), standalone `SyncRedisQueueStore` / `AsyncRedisQueueStore`, and Vertebra server queue and channel backends.

## Quickstart

### Synchronous Native Driver

```python
from vertebra.db.adapters.redis import RedisConfig, SyncRedisDriver

config = RedisConfig(
    url="redis://localhost:6379/0",
    enable_client_side_caching=True,
)
driver = SyncRedisDriver(config)
try:
    driver.set("session:42", b'{"role":"admin"}', ex=300)
    value = driver.get("session:42")
    results = driver.execute_pipeline(
        [
            ["INCR", "hits:home"],
            ["EXPIRE", "hits:home", 60],
            ["GET", "hits:home"],
        ]
    )
    delivered = driver.publish("events:users", b'{"id":42}')
finally:
    driver.close()
```

### Asynchronous Native Driver

```python
import asyncio
from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig


async def main() -> None:
    config = RedisConfig.from_url(
        "redis://localhost:6379/0",
        read_from_replicas=False,
        enable_capa_redirect=True,
    )
    driver = AsyncRedisDriver(config)
    try:
        await driver.set("user:42", b'{"name":"Ada"}', ex=300)
        payload = await driver.get("user:42")
        stream_id = await driver.execute_command(
            "XADD", "orders:stream", "*", "order_id", "101", "status", "paid"
        )
        async with driver.notification_source() as notifications:
            await notifications.publish("events:users", b'{"id":42}')
    finally:
        await driver.close()


asyncio.run(main())
```

### Standalone Distributed Cache (`SyncCacheStore` and `AsyncCacheStore`)

```python
import asyncio
from vertebra.cache import AsyncCacheStore, SyncCacheStore

sync_cache = SyncCacheStore("redis://localhost:6379/0", key_prefix="app:", default_ttl=60.0)
try:
    sync_cache.set("greeting", b"hello")
    cached = sync_cache.get("greeting")
finally:
    sync_cache.close()


async def run_async_cache() -> None:
    cache = AsyncCacheStore(
        "redis://localhost:6379/0",
        l1_url="memory://",
        key_prefix="app:",
        default_ttl=60.0,
    )
    try:
        await cache.set("greeting", b"hello")
        cached_async = await cache.get("greeting")
    finally:
        await cache.aclose()


asyncio.run(run_async_cache())
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+ or musl 1.2+), macOS x86_64 and arm64, and Windows x64 and ARM64.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Redis and Valkey guide](https://cofin.github.io/vertebra/usage/databases/#redis-and-valkey)
- [Queues, channels, and key-value stores](https://cofin.github.io/vertebra/usage/queues-and-realtime/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-redis)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
