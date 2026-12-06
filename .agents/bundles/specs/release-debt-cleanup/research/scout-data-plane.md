---
type: Research
title: "Cleanup Scout: Data-Plane Python"
description: "Read-only scout audit of Data-Plane Python for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: Data-Plane Python

## 1. Scope stats

Root: `src/py/vertebra/`. 65 files, 30,040 LOC (not 27K). `db/adapters/**` excluded.

Grep counts: `isinstance(` 371 · 3-arg `getattr` 253 · `callable(` 92 · `hasattr(` 71 · `cast(` 71 · `Any` 812 · `suppress(` 45 · `except Exception` 35 · `except BaseException` 19 · `assert` 31 · `isawaitable`/`iscoroutinefunction` 49 · `isinstance(x, bool)` 30 · `_ = (...)` discards 80 · module-level `def _` 143.

Already clean: 0 inline `#` comments, 0 `noqa`/`type: ignore`, only 7 function-local imports (all in cache backend selection), no phase/ticket history in docstrings.

Coverage: read in full or large part: `alchemy/broker.py`, `sqlalchemy/pool.py`, `dialects/_base.py`, `dialects/oracle.py`, `db/driver/_common.py`, `db/arrow.py`, `broker/transport.py`, `storage/_store.py`, `dbapi/_sync.py`, `_cloud_auth.py`, `_resp.py`.

**Not audited (grep/outline only)**: `sqlalchemy/types.py`, `alchemy/{storage,cache,plugin}.py` bodies, `storage/{_files,_arrow,_streaming,_config}.py`, `dialer/{aws,azure,cloudsql}.py`, `_resp_queue.py` method bodies, `capabilities.py`, `cdc.py`. No tests were run.

## 2. Findings

| # | Cat | Pattern | Count | Evidence | Class | Est. net LOC |
|---|---|---|---|---|---|---|
| 1 | Over-check | Broker and lease treated as `Any` and probed with `getattr`/`callable`/`iscoroutinefunction`, though the real types are our own `Sync/AsyncSHMBrokerTransport`, `Sync/AsyncConnectionLease`, native `LeaseBroker` | about 95 guards in 3 files | `extensions/alchemy/broker.py:105,160-169,200-230,438-474`; `extensions/sqlalchemy/pool.py:337-363,391-494`; `db/driver/_common.py:228-231,340-380,396-405` | behavior_change: drops duck-typed third-party brokers beyond the `SyncBrokerLeaseSource` Protocol | -350 |
| 2 | Dead | Branches for API shapes that exist nowhere in `src/py/vertebra` or stubs: transport `release_lease(slot, gen, in_tx=)`, `quarantine_sync`, lease `slot_idx` (real attr is `slot_index`), `broker.lease_table`, tuple/`"a:b"`/int leases | 6 shapes | `alchemy/broker.py:163-183,219-222`; `pool.py:457-466`; `_common.py:193-199,402-405`. `git grep 'def quarantine_sync'` returns nothing; `lease_table` appears only in test doubles (`tests/unit/db/test_db_unified_driver_contracts.py:1298-1360`, `test_enterprise_olap_drivers.py:244`) | behavior_change, test doubles only | -90 |
| 3 | Over-check | Feature probes on our own native classes, plus Python fallbacks | 14 `getattr(native…)`, 6 `import_optional("vertebra._vertebra")` | `broker/transport.py:678,938,1576-1579,1792-1812` (all five methods are in `_vertebra.pyi:1175-1179`); `db/driver/_resp.py:104-107,122-129,147-165`; `db/arrow.py:35-38,489-492,557-563`; `db/dialer/_base.py:332-362`; `dialer/alloydb.py:176-197` | behavior_change: loses pure-Python CRC16, RSA keypair, AlloyDB protobuf fallbacks. `_vertebra` is imported unconditionally in the same packages (`_common.py:13`, `_resp.py:12`, `dialer/aws.py:11`) | -160 |
| 4 | Over-check | `hasattr(self._shm_cursor, …)` on native `ArrowCursor`, where every probed attribute is in `_vertebra.pyi`; `hasattr(tbl, "to_pylist")` on a `pyarrow.Table`; bool/int checks on native `row_count` | 27 `hasattr` in `db/arrow.py` | `db/arrow.py:93-95,110-117,181-183,201,227,265,308,315,333,368,388,392,429-434,543` | equivalent, unless tests pass fake cursors | -60 |
| 5 | Over-check | Re-validation across layers and narrowing asserts | 31 asserts, 9 `close_coro` lines | `_cloud_auth.py:214-219,709-714` then re-checked at `1590-1598,1627-1629`; `transport.py:1409` duplicated at `1418`; `storage/_store.py:842-1127` (10x `assert self._signing is not None`); `cache/_sync.py:1236-1394` (8), `cache/_async.py:580-738` (7); `_store.py:254` (`target is None` on non-optional) | equivalent | -70 |
| 6 | Over-check | `hasattr(self._driver, "begin"/"commit"/"rollback"/"close")` on `SyncSQLDriverProtocol`, plus casts back to that protocol | 9 `hasattr`, 10 casts | `db/dbapi/_sync.py:613-620,708-711,828,896,904,913,929`; `_async.py:126,137,145,154,170` | behavior_change: partial driver doubles fail loudly | -40 |
| 7 | Over-check | `getattr(exc, "__cause__", None)` (always present); doubled `try/except Exception: return False` | 5 + 2 | `sqlalchemy/dialects/_base.py:64,80,92,127,219,235` | equivalent | -15 |
| 8 | Indirection | Single-caller module helper duplicating its caller; pass-throughs; repeated raise blocks | several | `_base.py:104-129` (only caller is `:234`); `_base.py:244-254` same as `272-282`; `_common.py:258-264,278-284`; `transport.py` 9 `return self._x_impl(...)` and 13 identical `raise LeaseQuarantinedError`; `fallback_etag` computed 5x (`_store.py:1456,1582,2056,2186`, `_files.py:608`) | equivalent | -120 |
| 9 | Dead | `_BrokerLeasePlan.lease_releases_itself` | 1 | `_common.py:382`; `git grep -F lease_releases_itself` returns only the definition | equivalent | -4 |
| 10 | Types | `cast()` around our own generic helper; `_native: Any` where stubs exist | 5 + many | `db/registry.py:342,364,386,431,439`; `storage/_store.py:297` | equivalent | -20 |
| 11 | Layout | Private module functions ahead of public API | 18 files | `cache/_sync.py:67` (21 funcs before `:746`); `dbapi/_sync.py:488`; `_resp_queue.py:633`; `dialects/_base.py:63`; `db/arrow.py:33,132-173` | equivalent | 0 |

## 3. File organization

- **`storage/_store.py` (2,545)**: move `SigningConfig` and the sign/verify methods (`:787-1155`) into `storage/_signing.py` as a signer class holding a non-optional config. This removes the 10 asserts.
- **`db/driver/_cloud_auth.py` (1,771)**: split into `_auth_http.py` (URL validation, credential fetch, `:818-1130`), `_aws_auth.py` (SigV4 providers and resolvers), `_entra_auth.py`, with `_cloud_auth.py` keeping `TokenSnapshot`, `DatabaseTokenProvider`, `_TokenCacheSlot`.
- **`cache/_sync.py` (1,407) and `_async.py` (751)**: one class dispatches four backends through 35 and 33 `if self._shm/_driver/_store is not None` chains, and `_async.py:7-32` imports 25 private names. Split to `cache/_keys.py` (helpers `:67-290`), `_memory.py` (`_MemoryState`), and per-backend classes.
- **`db/driver/_resp_queue.py` (1,560)**: move the 19 Lua scripts (`:28-632`) to `_resp_queue_scripts.py`.
- **`extensions/broker/transport.py` (2,141)**: split into `config.py` (structs, `:114-192`), `lease.py`, `stream.py`, and `transport.py`; reorder the 7 private-before-public methods.
- **`db/arrow.py`**: move helpers below the class and private methods after public ones.

## 4. Keep list

- `extensions/broker/plugin.py:130-149`: duck-typed host-framework `app_config`.
- `db/_staging.py` `hasattr(store, "write_*_sync")`: upstream SQLSpec `ObjectStoreBackend` protocol.
- `_cloud_auth.py:1531` `_invoke_custom_signer` and the bool/int range checks: user-supplied callables and config.
- `sqlalchemy/pool.py:52-55`, `SyncBrokerPool.__init__` config errors: user input.
- `dialects/oracle.py:109,144` `_oracle_returning` and SQLAlchemy internals; `dialects/_base.py:187` `terminate`: third-party objects.
- `except BaseException` cleanup in `storage/_files.py`, `dialer/*`, `transport.py:1842`: rollback paths the layout rule allows.
- `broker/host.py` `except Exception` (6): operational callbacks.
- `alchemy/plugin.py` and `alchemy/cache.py` guarded imports and casts: optional third-party types.
- Sync/Async twin classes: required by the product naming rule.
- `SyncBrokerLeaseSource`/`AsyncBrokerLeaseSource`: public seam, tested at `test_shm_lease_broker.py:326`.

## 5. Proposed tasks

Every check is `uv run --no-sync pytest <files> -q --tb=short`; none were timed.

| # | Title | Files | Est. LOC touched | Canonical tests |
|---|---|---|---|---|
| T1 | Type the lease seam (findings 1, 2, 9) | `extensions/alchemy/broker.py`, `extensions/sqlalchemy/pool.py`, `db/driver/_common.py`, `extensions/broker/transport.py:266-347` | 700 | `tests/unit/extensions/test_shm_lease_broker.py`, `test_broker_transport.py`, `test_sqlalchemy_and_sqlspec_broker_proxy.py`, `tests/unit/db/test_db_unified_driver_contracts.py` |
| T2 | Remove native probes and fallbacks (3) | `transport.py`, `db/driver/_resp.py`, `db/dialer/{_base,alloydb}.py` | 300 | `test_shm_lease_broker.py` (delete `:691` fallback test), `tests/unit/db/test_redis_valkey_resp3.py`, `test_cloud_dialers.py` |
| T3 | `ArrowCursor` de-guard and reorder (4) | `db/arrow.py` | 250 | `tests/unit/db/test_postgres_native_arrow_streams.py`, `test_enterprise_olap_drivers.py` |
| T4 | DBAPI and dialect cleanup (6, 7, 8) | `db/dbapi/*.py`, `extensions/sqlalchemy/dialects/*.py` | 300 | `tests/unit/db/test_dbapi_standalone.py`, `tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py` |
| T5 | Transport dedupe and split (5, 8) | `extensions/broker/*.py` | 600, mostly moves | `test_broker_transport.py`, `test_shm_broker.py` |
| T6 | Storage signing split (5, 8, 10) | `storage/_store.py`, new `_signing.py`, `_files.py` | 500 | `tests/unit/storage/test_signing.py`, `test_storage_core_and_ranges.py` |
| T7 | Cloud-auth split and single validation layer (5) | `db/driver/_cloud_auth.py`, `db/driver/__init__.py` lazy map | 1,800 moved | `tests/unit/db/test_cloud_dialers.py`, `test_db_drivers_channels_and_dialers.py` |
| T8 | Cache backend split | `cache/*.py` | 2,100 moved | `tests/unit/framework/test_cache_store.py`, `tests/unit/extensions/test_alchemy_cache_backend.py` |
| T9 | Layout pass: helpers below public, generic `_get_or_create_shared`, Lua scripts module (10, 11) | `db/registry.py`, `_resp_queue.py`, `dialects/*`, `alembic/*` | 400 | `tests/unit/db/test_registry_shared_broker.py`, `tests/unit/framework/test_queue_backends_and_channels.py` |

## 6. Risks

- **Owner sign-off, T1**: are duck-typed brokers (objects with only `acquire`/`release`) a supported public contract? Tests exercise them with doubles (`test_shm_lease_broker.py:326-345`).
- **Owner sign-off, T2**: is `vertebra._vertebra` mandatory for `vertebra.db` and the dialers? Source says yes. If so, the Python CRC16, RSA and protobuf fallbacks go, along with the tests at `test_redis_valkey_resp3.py:849-851`.
- **Hot paths**: `_common.py` lease acquire/release runs per checkout; `SyncObjectStore.put/get` (`_store.py:1404-1592`) has deliberate fast paths (`type(data) is bytes`), so do not "simplify" those.
- **Public API**: `ArrowCursor.to_pyarrow`/`num_rows` duplicates have 16 and 106 call sites, so keep them. File splits must preserve the `db/driver/__init__.py` lazy-export map and `__all__`; `test_drop_in_names_and_generics.py` pins the alchemy names.
- **Possible bug, not slop**: `dbapi/_sync.py:696` sets `_owns_driver = driver is not None`, so a caller-supplied driver gets closed at `:929`. Worth confirming intent.
- LOC figures are estimates; confidence is high for findings 1-5 and 9, medium for 6-8 and 10.
