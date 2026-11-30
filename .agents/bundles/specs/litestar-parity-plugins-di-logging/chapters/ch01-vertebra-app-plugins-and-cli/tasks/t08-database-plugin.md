---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t08"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Implement DatabasePlugin and Lock-Safe DatabaseRegistry.aclose"
description: "Add lock-safe DatabaseRegistry.aclose() in db/registry.py, create DatabasePlugin (InitPlugin) in vertebra.db.plugin, export it from vertebra.db, and verify multi-alias DI providers and shutdown cleanup."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "src/py/vertebra/db/__init__.py:1-145"
  - "src/py/vertebra/db/registry.py:143-285"
  - "src/py/vertebra/framework/_plugins.py::InitPlugin"
files:
  - src/py/vertebra/db/registry.py
  - src/py/vertebra/db/plugin.py
  - src/py/vertebra/db/__init__.py
tests:
  - src/py/tests/unit/db/test_database_plugin.py
estimated_loc: 145
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Litestar Parity Research Dossier"
tags:
  - plugins
  - database
  - db
commit: 713518f2
---

# t08: Implement DatabasePlugin and Lock-Safe DatabaseRegistry.aclose

## Objective & Scope Boundary

Add a thread-safe public `DatabaseRegistry.aclose()` method in `src/py/vertebra/db/registry.py`, create `DatabasePlugin` (`InitPlugin`) in `src/py/vertebra/db/plugin.py`, and re-export it lazily from `src/py/vertebra/db/__init__.py`. `DatabasePlugin` wires `DatabaseRegistry` state, per-alias plain callable DI providers, and lazy driver shutdown cleanup.

Out of scope: modifying individual database adapters or adding speculative `vtb db` subcommands outside `REQ-04`.

## Bounded Read Manifest

- `src/py/vertebra/db/__init__.py:1-145` (lazy export surface and `__lazy_modules__`)
- `src/py/vertebra/db/registry.py:143-285` (`DatabaseRegistry._lock`, `_drivers`, `_sync_drivers`, `register`, `names`, `get_driver`, `get_sync_driver`)
- `src/py/vertebra/framework/_plugins.py::InitPlugin`

## Symbol & Signature Contracts

### `src/py/vertebra/db/registry.py`

- Add `async def aclose(self) -> None` on `DatabaseRegistry`:
  - Under `with self._lock:`, snapshots and clears `self._drivers` and `self._sync_drivers` into local lists so free-threaded Python 3.14t/3.15t never races on private driver dicts.
  - Outside `self._lock`, closes every popped async and sync driver by invoking `aclose()` or `close()` (awaiting awaitables) without instantiating unopened aliases.

### `src/py/vertebra/db/plugin.py`

- `class DatabasePlugin(InitPlugin)`:
  - `__init__(self, databases: Mapping[str, AnyDatabaseConfig | BaseDatabaseConfig | str] | AnyDatabaseConfig | BaseDatabaseConfig | str | None = None, *, registry: DatabaseRegistry | None = None, alias: str = "default", state_key: str = "db_registry") -> None`
  - If `databases` is a single config or URL string, registers it under `alias` (`"default"`); if a mapping, registers every `(name, config_or_url)` pair on `self._registry`.
  - Properties: `.registry -> DatabaseRegistry`, `.aliases -> tuple[str, ...]`
  - `on_app_init(self, app_config: AppConfig) -> AppConfig`:
    - Stores `app_config.state[self._state_key] = self._registry` and `app_config.state["database_plugin"] = self`.
    - Registers plain zero-argument callables (zero `Provide` import so DI v2 and Chapter 02 DI v3 both accept them):
      - `"db_registry"` returning `self._registry`.
      - Per alias in `self._registry.names`: async driver provider (`"db_driver"` for `"default"`, `f"{name}_driver"` for named aliases) calling `self._registry.get_driver(name)`, and sync driver provider (`"db_sync_driver"` for `"default"`, `f"{name}_sync_driver"` for named aliases) calling `self._registry.get_sync_driver(name)`.
    - Appends `self.aclose` onto `app_config.on_shutdown`.
    - Returns `app_config`.
  - `async def aclose(self) -> None`: delegates directly to `await self._registry.aclose()`.

### `src/py/vertebra/db/__init__.py`

- Add `"DatabasePlugin"` to `TYPE_CHECKING`, `__all__`, `__lazy_modules__` (`"vertebra.db.plugin"`), and `_EXPORT_MAP`.

## Edge Cases & Error Semantics

- Passing an unsupported URL scheme to `DatabasePlugin("bogus://localhost")` raises `ValueError` immediately via `DatabaseRegistry.parse_url`.
- `DatabasePlugin(databases=None)` with an empty registry initializes cleanly, registers `"db_registry"`, and closes cleanly with zero drivers opened.
- `DatabaseRegistry.aclose()` never instantiates drivers that were never accessed and releases `self._lock` before awaiting driver close methods.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Single SQLite URL config | `Vertebra(plugins=[DatabasePlugin("sqlite:///:memory:")])` | `"db_registry"`, `"db_driver"`, `"db_sync_driver"` registered in `app.dependencies`; `app.state["db_registry"]` holds `"default"` |
| Multi-alias mapping | `DatabasePlugin({"default": SQLiteConfig(path=":memory:"), "analytics": SQLiteConfig(path=":memory:")})` | Registers `"db_driver"`, `"analytics_driver"`, `"db_sync_driver"`, `"analytics_sync_driver"` |
| Lazy lock-safe driver shutdown | Open `"default"` driver, leave `"analytics"` unopened, `await app.shutdown()` | Only opened driver closed via `DatabaseRegistry.aclose()`; unopened alias never instantiated; registry driver dicts cleared |
| Invalid URL scheme | `DatabasePlugin("unknown://host")` | Raises `ValueError` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_database_plugin.py -q
uv run --no-sync ruff check src/py/vertebra/db/registry.py src/py/vertebra/db/plugin.py src/py/vertebra/db/__init__.py src/py/tests/unit/db/test_database_plugin.py
uv run --no-sync mypy src/py/vertebra/db/registry.py src/py/vertebra/db/plugin.py src/py/vertebra/db/__init__.py
uv run --no-sync pyright src/py/vertebra/db/registry.py src/py/vertebra/db/plugin.py src/py/vertebra/db/__init__.py
```

## Acceptance Criteria

- `DatabaseRegistry.aclose()` pops cached drivers under `self._lock` and closes them outside the lock.
- `DatabasePlugin` is lazily exported from `vertebra.db`, registers plain callables without importing `Provide`, and passes pytest, Ruff, Mypy, and Pyright.

## Notes & Discoveries

- Using `SQLiteConfig(path=":memory:")` keeps unit tests self-contained with zero external database containers.
