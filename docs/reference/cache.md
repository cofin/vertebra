# Cache stores (`vertebra.cache`)

`vertebra.cache` ships inside `vertebra-core` with framework-neutral synchronous and asynchronous cache stores across in-memory, shared-memory, Redis, Valkey, SQL, and object storage backends, plus revision-leased compare-and-swap helpers shared across sessions, checkpoints, and `LiveState` snapshots.

::: vertebra.cache.SyncCacheStore
    options:
      heading_level: 3
      members: false

::: vertebra.cache.AsyncCacheStore
    options:
      heading_level: 3
      members: false

::: vertebra.cache.CacheStats
    options:
      heading_level: 4
      members: false
      show_bases: false

::: vertebra.cache.AsyncLeaseStore
    options:
      heading_level: 4
      members: false

::: vertebra.cache.claim_revision
    options:
      heading_level: 4
