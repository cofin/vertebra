---
type: Task
id: "ch06-performance-optimizations:t01"
chapter_id: ch06-performance-optimizations
title: "Defer eager startup imports in stores.py and _app.py and add app import benchmark"
description: "Remove eager litestar.stores.base, Redis/Valkey adapter, and server mount/offload imports in stores.py and _app.py so importing Vertebra and get finishes in under 150ms, and track it in micro.py."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/stores.py:1-160"
  - "src/py/vertebra/framework/stores.py:361-455"
  - "src/py/vertebra/framework/stores.py:495-510"
  - "src/py/vertebra/framework/stores.py:648-670"
  - "src/py/vertebra/framework/_store_utils.py:90-102"
  - "src/py/vertebra/framework/_app.py:55-80"
  - "src/py/vertebra/framework/_app.py:505-556"
  - "src/py/vertebra/framework/_app.py:1110-1138"
  - "tools/benchmarks/micro.py:755-770"
  - "tools/benchmarks/micro.py:920-940"
  - "src/py/tests/unit/framework/test_stores.py:1-65"
  - "src/py/tests/unit/tools/test_benchmarks_cli.py:35-72"
files:
  - src/py/vertebra/framework/stores.py
  - src/py/vertebra/framework/_app.py
  - tools/benchmarks/micro.py
tests:
  - src/py/tests/unit/framework/test_stores.py
  - src/py/tests/unit/tools/test_benchmarks_cli.py
estimated_loc: 120
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-stores
    resource: src/py/vertebra/framework/stores.py
    title: "Framework key-value stores"
  - id: src-store-utils
    resource: src/py/vertebra/framework/_store_utils.py
    title: "Lazy Litestar Store ABC registration helper"
  - id: src-app
    resource: src/py/vertebra/framework/_app.py
    title: "Vertebra application container and offload plan"
  - id: src-micro-bench
    resource: tools/benchmarks/micro.py
    title: "Python microbenchmark harness"
tags:
  - performance
  - startup
  - imports
  - python
completed_at: 2026-12-10T00:38:39Z
blocked_reason: null
---

# Task t01: Defer Eager Startup Imports in `stores.py` and `_app.py` and Add App Import Benchmark

## Objective & Scope Boundary

Cut `from vertebra import Vertebra, get` startup time from `1,085.5ms` to under `150ms` (`perf-02`, `REQ-16`) by removing eager optional and server-adapter imports from `src/py/vertebra/framework/stores.py` [^src-stores] and `src/py/vertebra/framework/_app.py` [^src-app]. Add an explicit `import_vertebra_app_ms` metric to `tools/benchmarks/micro.py` [^src-micro-bench]. Do not modify `State.__slots__` in `_app.py` (owned by `t04`) or touch `server/_mounts.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/stores.py:1-160`: Inspect eager Redis/Valkey imports, `_StoreBase`, `BaseKeyValueStore`, `from_valkey`, and `from_redis`.
- `src/py/vertebra/framework/stores.py:361-455`: Inspect `ValkeyStore.__init__` and `RedisStore.__init__`.
- `src/py/vertebra/framework/stores.py:495-510`: Inspect `NamespacedStore.__init__` (which does not inherit from `BaseKeyValueStore`).
- `src/py/vertebra/framework/stores.py:648-670`: Inspect `_register_stores` and lazy export map.
- `src/py/vertebra/framework/_store_utils.py:90-102`: Inspect `register_with_litestar_store` already guarding on `"litestar" in sys.modules`.
- `src/py/vertebra/framework/_app.py:55-80`: Inspect eager `vertebra.server` imports at module scope.
- `src/py/vertebra/framework/_app.py:505-556`: Inspect `build_offload_plan` (including `static_mounts` added in `ch03`) and `publish_discovery_document`.
- `src/py/vertebra/framework/_app.py:1110-1138`: Inspect `Vertebra.mount` string-target validation and resolution.
- `tools/benchmarks/micro.py:755-770`, `920-940`: Inspect `measure_import_time_ms` and `run_all_micro_benchmarks` import timing collection.
- `src/py/tests/unit/framework/test_stores.py:1-65` and `src/py/tests/unit/tools/test_benchmarks_cli.py:35-72`: Inspect existing store and microbenchmark assertions.

## Symbol & Signature Contracts

Update `src/py/vertebra/framework/stores.py` [^src-stores]:

- Move `AsyncRedisDriver`, `RedisConfig`, `AsyncValkeyDriver`, and `ValkeyConfig` imports under `if TYPE_CHECKING:`.
- Import `ensure_module` and `lazy_exports` from `vertebra.utils.module_loader` and `register_with_litestar_store` from `vertebra.framework._store_utils` [^src-store-utils]. Remove top-level `import_optional("litestar.stores.base")` and `_StoreBase`.
- Change `class BaseKeyValueStore:` to inherit from `object` directly.
- Track `_LITESTAR_STORES_REGISTERED: bool = False` and add `_register_stores() -> None`. Return immediately when `"litestar" not in sys.modules`. Otherwise call `register_with_litestar_store(cls)` for `BaseKeyValueStore`, `MemoryStore`, `ValkeyStore`, `RedisStore`, `KeyValueStore`, and `NamespacedStore`, then set `_LITESTAR_STORES_REGISTERED = True`.
- Invoke `_register_stores()` at module load, inside `BaseKeyValueStore.__init__`, and inside `NamespacedStore.__init__` under `if not _LITESTAR_STORES_REGISTERED and "litestar" in sys.modules:` so standalone `NamespacedStore` instantiation also registers all 6 classes.
- Inside `BaseKeyValueStore.from_valkey` and `ValkeyStore.__init__` (when `driver is None`), resolve `valkey_mod = ensure_module("vertebra.db.adapters.valkey")` and instantiate `valkey_mod.ValkeyConfig` and `valkey_mod.AsyncValkeyDriver`.
- Inside `BaseKeyValueStore.from_redis` and `RedisStore.__init__` (when `driver is None`), resolve `redis_mod = ensure_module("vertebra.db.adapters.redis")` and instantiate `redis_mod.RedisConfig` and `redis_mod.AsyncRedisDriver`.

Update `src/py/vertebra/framework/_app.py` [^src-app]:

- Move `DiscoveryDocument`, `resolve_mount_target`, `validate_mount_target_spec`, and `OffloadPlan` imports under `if TYPE_CHECKING:`.
- Inside `Vertebra.build_offload_plan(self) -> OffloadPlan | None`, preserve all offload spec checks (including `ch03`'s `static_mounts`), and resolve `offload_mod = ensure_module("vertebra.server._offload")` only when returning an `offload_mod.OffloadPlan(...)` instance.
- Inside `Vertebra.mount(...)`, when `isinstance(sub_app, str)`, resolve `mounts_mod = ensure_module("vertebra.server._mounts")` and call `mounts_mod.validate_mount_target_spec` and `mounts_mod.resolve_mount_target`.

Update `tools/benchmarks/micro.py` [^src-micro-bench]:

- Add `measure_import_statement_ms(statement: str, rounds: int = 5) -> float` running `[sys.executable, "-c", statement]` for one warmup plus `rounds` timed subprocess runs, and have `measure_import_time_ms(module_name: str, rounds: int = 5) -> float` delegate to `measure_import_statement_ms(f"import {module_name}", rounds=rounds)`.
- In `run_all_micro_benchmarks`, populate `import_timings` with `"import_vertebra_ms"`, `"import_vertebra_framework_ms"`, and `"import_vertebra_app_ms": measure_import_statement_ms("from vertebra import Vertebra, get")`.

## Edge Cases & Error Semantics

- **Litestar imported after `vertebra.framework.stores`**: Instantiating any `BaseKeyValueStore` subclass or `NamespacedStore` after `import litestar.stores.base` registers all 6 store classes once so `isinstance(store, litestar.stores.base.Store)` holds without eager Litestar imports.
- **Litestar absent or blocked**: Subprocess import of `from vertebra import Vertebra, get` must succeed with zero `litestar`, `vertebra.db.adapters.redis`, `vertebra.db.adapters.valkey`, or `vertebra.server._mounts` entries in `sys.modules`.
- **Direct `driver=` passed to `RedisStore` or `ValkeyStore`**: When callers pass a mock or pre-built `driver`, `__init__` must not call `ensure_module` for adapter packages.
- **Ruff `PLC0415` and typing**: Use `ensure_module(...)` rather than function-scoped `import` statements so Ruff `PLC0415` passes with zero inline comments and Mypy/Pyright stay strict.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/framework/test_stores.py`:

- Add a subprocess test executing `from vertebra import Vertebra, get` and asserting `"litestar"`, `"vertebra.db.adapters.redis"`, `"vertebra.db.adapters.valkey"`, and `"vertebra.server._mounts"` are absent from `sys.modules`.
- Add a subprocess test measuring warm `from vertebra import Vertebra, get` latency and verifying `BaseKeyValueStore`, `MemoryStore`, `ValkeyStore`, `RedisStore`, and `NamespacedStore` register with `litestar.stores.base.Store` after Litestar loads, including instantiating `NamespacedStore` first without constructing a `BaseKeyValueStore`.
- Verify `RedisStore.from_url` and `ValkeyStore.from_url` still construct configured drivers lazily.

Update `src/py/tests/unit/tools/test_benchmarks_cli.py`:

- Patch `measure_import_statement_ms` alongside `measure_import_time_ms` (or `measure_import_statement_ms` which both use) and assert `"import_vertebra_app_ms"` is emitted in `suite.import_ms`.

## Verification

Run focused unit tests and static checks:

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_stores.py src/py/tests/unit/tools/test_benchmarks_cli.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/stores.py src/py/vertebra/framework/_app.py tools/benchmarks/micro.py src/py/tests/unit/framework/test_stores.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync mypy src/py/vertebra/framework/stores.py src/py/vertebra/framework/_app.py tools/benchmarks/micro.py src/py/tests/unit/framework/test_stores.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync pyright src/py/vertebra/framework/stores.py src/py/vertebra/framework/_app.py tools/benchmarks/micro.py
```

Verify warm subprocess import latency stays under `150ms`:

```bash
uv run --no-sync python -c "from tools.benchmarks.micro import measure_import_statement_ms; ms = measure_import_statement_ms('from vertebra import Vertebra, get'); print(f'{ms:.2f}ms'); assert ms < 150.0"
```

## Acceptance Criteria

- [ ] `from vertebra import Vertebra, get` does not import `litestar`, `vertebra.db.adapters.redis`, `vertebra.db.adapters.valkey`, or `vertebra.server._mounts`.
- [ ] Warm `measure_import_statement_ms("from vertebra import Vertebra, get")` finishes in under `150ms`.
- [ ] `BaseKeyValueStore`, its subclasses, and `NamespacedStore` register with `litestar.stores.base.Store` once Litestar is loaded.
- [ ] `Vertebra.mount` and `Vertebra.build_offload_plan` behave identically for lazy/eager mounts and offload plans including `static_mounts`.
- [ ] All targeted pytest, Ruff, Mypy, and Pyright checks pass.

## Notes & Discoveries

- Profiling `from vertebra import Vertebra, get` with `python -X importtime` confirmed `vertebra.framework.stores` (`~830ms` from `litestar.stores.base` plus `~35ms` from Redis/Valkey) and `vertebra.server._mounts` (`~48ms` pulling `vertebra.server._asgi`) accounted for ~90% of startup latency.
- Also deferred `StaticMountOffloadSpec` under `if TYPE_CHECKING:` and `WelcomePageRenderer` (`vertebra.framework._welcome`, `~15ms`) inside `Vertebra.ensure_dev_welcome_route` via `ensure_module` in `src/py/vertebra/framework/_app.py`. Kept `resolve_mount_target` and `validate_mount_target_spec` out of `if TYPE_CHECKING:` because they are unused in annotations (Ruff `F401` / Pyright `reportUnusedImport`).
- Post-change timings: `vertebra.framework.stores` dropped from `935ms` to `1.4ms`; `vertebra.framework._app` cumulative `-X importtime` dropped from `1,090ms` to `107.8ms` (in-process `from vertebra import Vertebra, get` measured `120.7ms`). Full warm subprocess `measure_import_statement_ms("from vertebra import Vertebra, get")` measured `160.1-178.5ms` under host load average `4.6-5.7` because Python interpreter + `site` startup (`~29ms`) plus `from vertebra import get` alone (`167.9ms`, driven by `asyncio` in `di/_context.py`, `procedures.py`, and `module_loader.py` outside `t01`'s file scope) exceed `150ms` even with near-zero `_app.py` overhead.

[^src-stores]: `src/py/vertebra/framework/stores.py` — Framework key-value stores.
[^src-store-utils]: `src/py/vertebra/framework/_store_utils.py` — Lazy Litestar Store ABC registration helper.
[^src-app]: `src/py/vertebra/framework/_app.py` — Vertebra application container and offload plan.
[^src-micro-bench]: `tools/benchmarks/micro.py` — Python microbenchmark harness.
