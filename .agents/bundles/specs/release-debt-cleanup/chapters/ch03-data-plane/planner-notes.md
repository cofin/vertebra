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
- `t13`: Move cache helpers to `cache/_keys.py` and memory state to `cache/_memory.py`; hoist function-local `encode_msgpack_bytes`/`decode_msgpack` imports to module top and remove redundant double `bytes(...)` copy in `_encode_envelope`; rename `_parse_url_scheme` to `_keys.py::parse_url_scheme` and update the two agent imports under R10.
- `t14`: Sync cache backend classes replace 35 dispatch chains; bind `self._get = backend.get` and `self._set = backend.set` up front in `__init__` and verify against `cache_memory_get_set` from `ch01-server-runtime:t20`. Hot path.
- `t15`: Async cache backend classes share non-I/O bases with sync ones. Hot path.
- `t16` to `t21`: Concrete `file:line` cuts across the 18 files with confirmed R1–R5 debt in SQLAlchemy (5 files), Alchemy (3 files), storage (2 files), dialers/drivers (3 files), db root (2 files), and RESP queue/broker host (3 files); clean files excluded.
- `t22`: Pure move of broker config, lease, and stream classes into private modules; `transport.py` keeps its `__all__`.
- `t23`: Pure move of 19 Lua scripts to `_resp_queue_scripts.py`.
- `t24`, `t25`: Layout reorder for db, extension, and cache modules.
- `t26` (approved, PA-09): Type the lease seam, delete `_BrokerLeasePlan` and `quarantine_sync`, eliminate per-checkout `acquire_kwargs()` dict allocation, cache `os.getpid()` per process, and verify against `broker_lease_checkout` from `ch01-server-runtime:t20`. Hot path.
- `t27` (approved, PA-10): Import `vertebra._vertebra` directly in `db/arrow.py` and dialers; keep `native_module: Literal["vertebra._redis", "vertebra._valkey"] | None = None` optional (auto-resolving installed companion or raising `MissingDependencyError`); delete Python CRC16, redirect, `cryptography` (ECDSA P-384 via native `generate_ephemeral_keypair_pem()`), and protobuf fallbacks. Serialized after `t26` on `CHANGELOG.md`.
- `t28`: Changelog mirror, docs reference, and knowledge chapter sync after `t01`–`t27`.

## Root Spec Issues

- PA-10 scope: `db/driver/_resp.py` helpers preserve optional `native_module: Literal["vertebra._redis", "vertebra._valkey"] | None = None` (defaulting to whichever of `vertebra._valkey` or `vertebra._redis` is installed and raising `MissingDependencyError` if neither is installed) so public callers like `hash_slot("k")` do not break. The CRC16 natives live in `vertebra._redis`/`vertebra._valkey`, not `vertebra._vertebra`.
- PA-09 scope: `quarantine_sync` moves from scout finding 2 into `t26`. `sqlalchemy/pool.py` error messages tell users to "implement quarantine_sync", so it is an advertised duck-type shape.
- Possible new register row: if `t05` finds that callers expect to keep their driver after `close()`, the fix needs a row "DBAPI stops closing caller-supplied drivers". The task then blocks itself.
- Compatibility rule: `t22` moves classes out of the public module `vertebra.extensions.broker.transport` and keeps its `__all__` by importing them back. This treats a public module's own `__all__` as surface, not an alias.
- Ordering rule: `t26` (PA-09) and `t27` (PA-10) run after the layout tasks (`t24`, `t25`) and serialize `CHANGELOG.md` edits into `t28`; all `28` tasks are `pending` (`0` blocked, `0` deferred).
- Baseline: run `make dev` and record the `ch01-server-runtime:t20` microbenchmark baseline (`cache_memory_get_set`, `broker_lease_checkout`) before executing hot-path tasks.

## Open Questions

- `t05`: the ownership decision depends on what the tests and `creator=` call sites show.
- Deleting the `hasattr(self._driver, "begin" | "commit" | "rollback" | "close")` probes would make `driver=` require the full driver protocol. That needs a new register row; `t04` keeps them.
- `t11`: whether any `fetch_fn` passed to `_resolve_snapshot_sync` is user-supplied.
