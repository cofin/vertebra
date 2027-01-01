# vertebra-valkey

Standalone Valkey 8.0+ / 9.0+ client for Python with GIL-free sync and async RESP3 execution, Cluster and Sentinel routing, hash-field expiration, Memorystore IAM auth, Pub/Sub, Streams, and distributed caching without `valkey-py` or any web server runtime.

## Installation

Install `vertebra-valkey` directly for standalone services, workers, and caching layers:

```bash
uv add vertebra-valkey
```

```bash
pip install vertebra-valkey
```

Installing `vertebra-valkey` pulls in only three packages: `vertebra-valkey`, its pinned `vertebra-core` runtime, and `msgspec`. It installs no web framework, HTTP server, `click`, C client libraries, or `valkey-py`.

`uv add "vertebra-core[valkey]"` installs the same three packages.

### Add the server later

To add the Vertebra web server to the same project, run:

```bash
uv add vertebra-server
```

`uv add "vertebra-core[server]"` does the same.

The web framework, the `vtb` command, and the Litestar, FastAPI, Flask, Django, and Starlette integrations need `vertebra-server`. So do `ValkeyQueueBackend` from `vertebra.framework.queues` and `ChannelsBackend` from `vertebra.framework.realtime`. `SyncValkeyQueueStore`, `AsyncValkeyQueueStore`, and the cache stores work without it.

## Features

- **Valkey-native RESP3 client**: Defaults to `valkey://` / `valkeys://` URL schemes, `HELLO 3`, `CLIENT TRACKING` client-side caching (`enable_client_side_caching=True`, `enable_client_tracking=True`). Set either flag to `False` to turn tracking off. Cluster connections also negotiate `CLIENT CAPA redirect`.
- **Valkey 9.0 hash-field expiration**: Driver and pipeline methods for per-field hash TTLs (`hexpire`, `hpexpire`, `hexpireat`, `hpexpireat`, `httl`, `hpttl`, `hpersist`).
- **Standalone, Sentinel, and Cluster topologies**: Supports `topology="standalone"`, `topology="sentinel"` (`discover_sentinel_master()`, Sentinel ACL auth), and `topology="cluster"` with CRC16-XMODEM `hash_slot()` routing and `MOVED` / `ASK` redirection handling.
- **Pipelining, Pub/Sub, and Streams**: Supports batched pipelines (`execute_pipeline()`, which is never atomic), atomic `MULTI` / `EXEC` pipelines (`pipeline(atomic=True)`), Lua scripting (`eval_script()`), Pub/Sub (`publish()`, `spublish()`, `subscribe()`, `psubscribe()`, `ssubscribe()`, `notification_source()`), and Valkey Streams (`XADD`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`) through `execute_command()`.
- **TLS and Google Cloud Memorystore IAM**: Uses `rustls` over `valkeys://` with `tls_profile="strict"` (TLS 1.3), Google Cloud Memorystore for Valkey IAM authentication (`enable_gcp_memorystore_iam=True`), and automatic token rotation. `memorystore_instance_id` only keeps connection pools for different instances separate; it does not select a server.
- **Distributed cache and queue/channel backends**: Backs standalone `SyncCacheStore("valkey://...")` and `AsyncCacheStore("valkey://...")` (including L1 memory/SHM tiering via `l1_url`), standalone `SyncValkeyQueueStore` / `AsyncValkeyQueueStore`, and Vertebra server queue and channel backends.

## Quickstart

### Synchronous Native Driver

```python
from vertebra.db.adapters.valkey import SyncValkeyDriver, ValkeyConfig

config = ValkeyConfig.from_url("valkey://localhost:6379/0")
driver = SyncValkeyDriver(config)
try:
    driver.set("session:42", b'{"role":"admin"}', ex=300)
    value = driver.get("session:42")

    pipe = driver.pipeline(atomic=True)
    pipe.hset("session:meta:42", {"token": "abc", "ip": "127.0.0.1"})
    pipe.hexpire("session:meta:42", 3600, "token")
    pipe.httl("session:meta:42", "token")
    results = pipe.execute()
finally:
    driver.close()
```

### Asynchronous Native Driver

```python
import asyncio
from vertebra.db.adapters.valkey import AsyncValkeyDriver, ValkeyConfig


async def main() -> None:
    config = ValkeyConfig.from_url("valkey://localhost:6379/0")
    driver = AsyncValkeyDriver(config)
    try:
        await driver.set("user:42", b'{"name":"Ada"}', ex=300)
        payload = await driver.get("user:42")
        await driver.execute_command("HSET", "session:42", "token", "xyz", "ip", "127.0.0.1")
        ttl_status = await driver.hexpire("session:42", 3600, "token")
        remaining = await driver.httl("session:42", "token")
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

sync_cache = SyncCacheStore("valkey://localhost:6379/0", key_prefix="app:", default_ttl=60.0)
try:
    sync_cache.set("greeting", b"hello")
    cached = sync_cache.get("greeting")
finally:
    sync_cache.close()


async def run_async_cache() -> None:
    cache = AsyncCacheStore(
        "valkey://localhost:6379/0",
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
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-valkey)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
