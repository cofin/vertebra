# Planner Notes: ch03-data-plane

## Files Written

- `chapters/ch03-data-plane/spec.md`
- `chapters/ch03-data-plane/tasks/t01-remove-dead-lease-shapes.md`
- `chapters/ch03-data-plane/tasks/t02-drop-transport-native-probes.md`
- `chapters/ch03-data-plane/tasks/t03-dedupe-transport-guards.md`
- `chapters/ch03-data-plane/tasks/t04-type-dbapi-driver-protocol.md`
- `chapters/ch03-data-plane/tasks/t05-pin-dbapi-driver-ownership.md`
- `chapters/ch03-data-plane/tasks/t06-simplify-dialect-base.md`
- `chapters/ch03-data-plane/tasks/t07-deguard-arrow-cursor.md`
- `chapters/ch03-data-plane/tasks/t08-type-registry-shared-cache.md`
- `chapters/ch03-data-plane/tasks/t09-dedupe-object-store-results.md`
- `chapters/ch03-data-plane/tasks/t10-split-storage-signing.md`
- `chapters/ch03-data-plane/tasks/t11-single-cloud-auth-validation.md`
- `chapters/ch03-data-plane/tasks/t12-split-cloud-auth-module.md`
- `chapters/ch03-data-plane/tasks/t13-move-cache-helpers.md`
- `chapters/ch03-data-plane/tasks/t14-split-sync-cache-backends.md`
- `chapters/ch03-data-plane/tasks/t15-split-async-cache-backends.md`
- `chapters/ch03-data-plane/tasks/t16-audit-sqlalchemy-extension.md`
- `chapters/ch03-data-plane/tasks/t17-audit-alchemy-extension.md`
- `chapters/ch03-data-plane/tasks/t18-audit-storage-modules.md`
- `chapters/ch03-data-plane/tasks/t19-audit-dialers-and-driver-base.md`
- `chapters/ch03-data-plane/tasks/t20-audit-db-root-modules.md`
- `chapters/ch03-data-plane/tasks/t21-audit-resp-queue-and-broker-host.md`
- `chapters/ch03-data-plane/tasks/t22-split-broker-transport.md`
- `chapters/ch03-data-plane/tasks/t23-move-resp-queue-scripts.md`
- `chapters/ch03-data-plane/tasks/t24-reorder-db-modules.md`
- `chapters/ch03-data-plane/tasks/t25-reorder-extension-and-cache-modules.md`
- `chapters/ch03-data-plane/tasks/t26-type-lease-seam-pa09.md`
- `chapters/ch03-data-plane/tasks/t27-require-native-core-pa10.md`
- `chapters/ch03-data-plane/tasks/t28-sync-data-plane-docs.md`

## Task Summaries

- `t01`: Delete `lease_table`, `slot_idx`, tuple and string lease forms, transport `release_lease(slot, gen, in_tx=)`, and `lease_releases_itself`.
- `t02`: Call `LeaseBroker` methods directly, delete the `SyncPool` fallback acquire path, and stop leases probing their transport. Hot path.
- `t03`: One quarantine check in `begin` and inline single-caller `_impl` methods.
- `t04`: Declare `cursor()` on `SyncSQLDriverProtocol`/`AsyncSQLDriverProtocol`, type `self._driver` by them, and drop the protocol casts. The `cursor` and `build_sync_driver` `InterfaceError` checks and the `hasattr` probes on `driver=` objects stay.
- `t05`: Regression tests decide whether DBAPI `close()` closes a caller-supplied driver; docstrings then state the rule.
- `t06`: `exc.__cause__` reads, one `except` in `is_disconnect`, inline `_is_disconnect_common`, merge twin `__init_subclass__`.
- `t07`: Drop `hasattr` probes on the internally built native IPC cursor and pyarrow readers. Probes on `_shm_cursor` stay because `read_arrow_shm` and `ArrowCursor(buffer)` accept caller regions.
- `t08`: Generic `_get_or_create_shared[T]` removes registry casts.
- `t09`: Fallback etag computed once in `_native_to_put_result`; `_native` typed with `_storage.pyi` classes.
- `t10`: Move `SigningConfig` and sign and verify methods to `storage/_signing.py`; ten asserts go.
- `t11`: Token checks stay at user callables; re-checks in `_resolve_snapshot_*` go; one `_reject_awaitable` helper.
- `t12`: Pure move of `_cloud_auth.py` into `_auth_http.py`, `_aws_auth.py`, `_entra_auth.py`.
- `t13`: Pure move of cache helpers to `cache/_keys.py` and memory state to `cache/_memory.py`; `_parse_url_scheme` becomes `_keys.py::parse_url_scheme` and the two agent imports move to it under R10.
- `t14`: Sync cache backend classes replace 35 dispatch chains. Hot path.
- `t15`: Async cache backend classes share non-I/O bases with sync ones. Hot path.
- `t16` to `t21`: Audit-and-cut tasks for the six file groups the scout did not read.
- `t22`: Pure move of broker config, lease, and stream classes into private modules; `transport.py` keeps its `__all__`.
- `t23`: Pure move of 19 Lua scripts to `_resp_queue_scripts.py`.
- `t24`, `t25`: Layout reorder for db, extension, and cache modules.
- `t26` (blocked, PA-09): Type the lease seam, delete `_BrokerLeasePlan` and `quarantine_sync`. Hot path.
- `t27` (blocked, PA-10): Import `vertebra._vertebra` directly in `db/arrow.py` and dialers; delete Python CRC16, redirect, RSA, and protobuf fallbacks.
- `t28`: Changelog, docs reference, and knowledge chapter sync.

## Root Spec Issues

- PA-10 scope: `db/driver/_resp.py` helpers take a required `native_module`. Chapter 4 adapter wrappers in `db/adapters/{redis,valkey}/core.py` already pass it, so chapter 4 needs no matching change. The CRC16 natives live in `vertebra._redis`/`vertebra._valkey`, not `vertebra._vertebra`; PA-10's text could say "native companion modules".
- PA-09 scope: `quarantine_sync` moves from scout finding 2 into `t26`. `sqlalchemy/pool.py` error messages tell users to "implement quarantine_sync", so it is an advertised duck-type shape.
- Possible new register row: if `t05` finds that callers expect to keep their driver after `close()`, the fix needs a row "DBAPI stops closing caller-supplied drivers". The task then blocks itself.
- Compatibility rule: `t22` moves classes out of the public module `vertebra.extensions.broker.transport` and keeps its `__all__` by importing them back. This treats a public module's own `__all__` as surface, not an alias. Confirm the root rule allows it.
- Ordering rule: root says layout tasks run last. Blocked `t26` and `t27` depend on layout tasks instead, so approvals do not stall layout work.
- Section 3 lacks data, storage, and extension knowledge chapters. `t28` updates `domains/data/broker-and-shm-leases.md`, `database-drivers-and-dialers.md`, `shm-broker-limitations.md`, `domains/storage/object-storage.md`, and `domains/extensions/{sqlspec-alchemy-and-dialects,alchemy-limitations}.md`.
- Baseline: stale extension builds fail 57 tests in this chapter's gate set at `83450587` (`ShmCache`, `SyncObjectStore.put`, and `ValkeyClientConfig` keyword errors). Root section 5 could require `make dev` before any chapter gate.

## Open Questions

- `t05`: the ownership decision depends on what the tests and `creator=` call sites show.
- `t14` and `t15`: the cache backend split may add a call frame on `get`/`set`. The worksheet allows bound-method caching if `make bench-micro` regresses.
- Deleting the `hasattr(self._driver, "begin" | "commit" | "rollback" | "close")` probes would make `driver=` require the full driver protocol. That needs a new register row; `t04` keeps them.
- `t11`: whether any `fetch_fn` passed to `_resolve_snapshot_sync` is user-supplied.
