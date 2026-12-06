---
type: Research
title: "Cleanup Scout: SQLSpec Extension"
description: "Read-only scout audit of SQLSpec Extension for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: SQLSpec Extension

## Audit: `src/py/vertebra/extensions/sqlspec/` (read-only; nothing edited, no tests run)

Note: this is a re-send; an earlier handback of the same report returned success, so discard one copy if you received both. Investigation was stopped on the coordinator's instruction. Every section of the brief was reached; none is "not audited". Depth limits are listed at the end.

Root for all paths below: `src/py/vertebra/extensions/sqlspec/`

### 1. Scope stats
- 91 files, 54,958 LOC. Largest: `_driver.py` 3,231; `adapters/spanner/adk.py` 2,661; `provider.py` 2,200; `proxy.py` 1,891; `_adk.py` 1,575; 8 engine `adk.py` files total 15,728.
- Grep counts: `isinstance(` 831, 3-arg `getattr` 655, `callable(` 321, `hasattr(` 79, `cast(` 387, `Any` 3,387, `except Exception` 163, `suppress(` 116, `is None` 455, `raise ValueError` 74, `raise TypeError` 11, `assert` 3.
- Clean: 0 inline `#`, 0 `type: ignore`/`noqa`, 0 function-local imports, no phase/ticket/history wording found.
- Sync/async twins, measured by a line diff after normalising `async`/`await`/`Async` names: 3,188 identical lines in ADK files, 6,368 in other class/function twins, 774 in `_sync`/`_async` method pairs. That is about 10,300 lines, 19% of the scope.

### 2. Findings

| # | category | pattern | count | representative sites | class | est. net LOC removed |
|---|---|---|---|---|---|---|
| 1 | duplication | ADK Sync/Async store twins, 92-100% identical | 28 class pairs, 3,188 lines | `_adk.py:240`/`:476`, `_adk.py:942`/`:1160`, `adapters/duckdb/adk.py` `DuckDBSyncADKStore` (257/257 identical), `adapters/oracle/adk.py` `OracleSyncADKStore` (243/249) | equivalent | 2,000-2,500 |
| 2 | duplication | Session orchestration hand-written per engine instead of in `_adk.py`: `create_session`, `get_session`, `append_event_and_update_state`, `get_app_state`, `get_user_state` | 16 copies each, 2,142 lines | `adapters/postgres/adk.py:784+`, `adapters/sqlite/adk.py` and `adapters/mysql/adk.py` `append_event_and_update_state` (same shape; differ in `begin()`, RETURNING vs re-select, timestamp encoding) | behavior_change (error text, transaction boundaries) | 900-1,200 |
| 3 | duplication | `adk_settings` re-implemented verbatim under four names; only postgres imports the shared one | 7 copies, plus 5 `_resolve_json_codecs`, 4 `_decode_json_dict`, 2 `_item_embedding`, 2 `_ensure_utc` | `_adk.py:69` vs `adapters/sqlite/adk.py:91`, `adapters/mysql/adk.py:130`, `adapters/duckdb/adk.py:175`, `adapters/oracle/adk.py:208` | equivalent (codec defaults differ in mysql; keep that one hook) | 150 |
| 4 | type dodge | Template hooks declared `if TYPE_CHECKING: _x: Any`, then wrapped in `cast("str", ...)` pass-throughs; signature mismatch papered over by a flag | 80 hook declarations, 10 pass-throughs | `_adk.py:245-256`, `:949-967`, `:974-987`, `:299-319` (`_include_ref_cols_kwarg`, only duckdb sets False at `adapters/duckdb/adk.py:1998`) | equivalent | 120 |
| 5 | indirection | Eight `exec/select/select_one/select_value_adk_{sync,async}` helpers that differ only in the driver method | 8 functions | `_adk.py:113-182` | equivalent | 50 |
| 6 | over-check | Duck-typing our own native drivers (stubs in `vertebra/_mysql.pyi:125-143` declare `in_transaction`, `rollback`, `begin`, `commit`): `getattr` + `callable` + `inspect.isawaitable`; `begin/commit/rollback` silently no-op if the method is missing | 198 `getattr(self...)`/`hasattr(self...)` probes | `_driver.py:1044-1060`, `:1541-1558`, `:1689-1704`; `adapters/mysql/_typing.py:143-206`; `adapters/mssql/_typing.py:180-243` (same body, different SQL string) | behavior_change (missing method would raise instead of no-op) | 400 |
| 7 | duplication | Per-engine rollback/reset helper quartets and context subclasses whose `__init__` only calls super and whose `__enter__` only casts | 27 pass-through `__init__`, 34 cast-only overrides | `adapters/mysql/_typing.py:209-270`, `adapters/mssql/_typing.py:256-280`, `adapters/bigquery/_typing.py:228-286`, `adapters/duckdb/_typing.py:513-552` | equivalent | 350 |
| 8 | duplication | Engine `SyncConfig`/`AsyncConfig` twins, 87-99% identical; `mysql/config.py` vs `mssql/config.py` share 465 of 582 non-blank lines | 8 pairs, about 1,227 identical lines | `adapters/postgres/config.py` (129/130), `adapters/oracle/config.py` (106/107), `adapters/mysql/config.py:345`/`:492` | equivalent | 800 |
| 9 | flag sprawl | Two cleanup regimes behind `_strict_cleanup` (True only in duckdb, mssql, mysql); the others swallow rollback/reset errors | 4 context classes | `_driver.py:1643`, `:1759-1812`, `:2127-2181` | behavior_change (errors surface on five engines) | 150 |
| 10 | dead | `_prefer_row_arrow_fallback` is never set True. `git grep -F` returned 6 hits, all in `_driver.py`: 2 definitions, 4 reads | 1 flag | `_driver.py:386`, `:818`, `:869`, `:1139` | equivalent | 10 |
| 11 | duplication | Broker lease acquire/quarantine/release written four times | 4 copies | `provider.py:797-829`, `:1060-1098`; `proxy.py:891-960`, `:1574-1640` | equivalent | 150 |
| 12 | over-check / layout | `_BaseSQLSpecProvider` is a 1,912-line class holding 49 `_x_sync`/`_x_async` pairs; the public Sync/Async classes are 18-line shells. `upstream: Any` accepts config, factory, driver, raw DB-API connection or cursor, so every operation probes `execute_many`/`executemany`, `fetchall`, `rowcount`/`rows_affected` | 205 dynamic checks in file | `provider.py:277`, `:851-899`, `:1100-1175`, `:1184-1220`, `:2051-2104`, `:2167-2200` | behavior_change if upstream is narrowed | 400-600 |
| 13 | plumbing | Ten hand-rolled `__getattr__` blocks; `lazy_exports` (`vertebra/utils/module_loader.py:244`) has 41 callers elsewhere and none here. Each name is listed three times at three package levels; root `__init__` repeats 205 of the 238 names in `adapters/__init__` | 2,625 lines | `__init__.py:530`, `adapters/__init__.py:748`, `adapters/mysql/__init__.py:127` | equivalent with `lazy_exports`; behavior_change if a level is dropped | 300-1,000 |
| 14 | duplication | Pure-Python FarmHash Fingerprint64 implemented twice | about 180 lines | `adapters/spanner/core.py:38-41`, `:451-600`; `vertebra/db/adapters/spanner/queue.py:222-323` | equivalent | 170 |
| 15 | repetition | "table missing returns default" try/except blocks and rollback-then-reraise blocks | 118 and 30 | `_adk.py:333-341`, `:1028-1036`; `_litestar.py:221`; `adapters/sqlite/adk.py:733` | equivalent | 200 |
| 16 | layout | Public definitions after private ones; class attributes declared after methods; unused-argument `_ = x` lines; module-level private functions referenced once in their file | 46 files; 26; 71; 150 of 382 | `_adk.py:393-394`, `:1052`; `_adk.py:202`; `adapters/sqlite/adk.py:91-238` (helpers above `SQLiteADKConfig`) | equivalent | 70 |

### 3. File organization
- `adapters/<engine>/adk.py` (1.6-2.7K each) → `adk/__init__.py`, `adk/session.py`, `adk/memory.py`, `adk/artifact.py`. Every file already has exactly those three sections plus DDL and row helpers.
- `_adk.py` → `_adk/session.py`, `memory.py`, `artifact.py`, `_exec.py`. Drop the private `_Base*` names from `__all__` (`_adk.py:48-51`).
- `_driver.py` → `_driver/base.py` (drivers), `_driver/contexts.py` (four context classes, lines 1628-2400), `_driver/config.py` (lifecycle mixin and adapter configs).
- `provider.py` → `provider/rpc.py` (structs), `arrow.py`, `leases.py`, `sync.py`, `aio.py`.
- 28 functions exceed 80 lines; worst are `adapters/mssql/core.py:419` (174), `provider.py:546` (145), `provider.py:404` (141), `adapters/spanner/config.py:181` (138).

### 4. Keep list
- SQL/DDL text per engine: genuinely dialect-specific (cross-engine line similarity is under 0.5 for most hooks).
- `adapters/<engine>/litestar.py` and `reconcile.py`: already thin hook subclasses over `_litestar.py` / `_reconcile.py`; this is the model for ADK.
- `ensure_module(..., package="google-adk")` block at `_adk.py:23-35`: optional third-party import.
- `_row_field` at `_adk.py:223`: row shape varies by driver (mapping, tuple, case).
- `except BaseException` + rollback + re-raise: sanctioned by the layout chapter.
- `_build_companion_index` at `_driver.py:119`: optional litestar import.
- Sync*/Async* class names: upstream SQLSpec convention, exempted in `product-guidelines.md` section 1.

### 5. Proposed tasks
Check commands are untimed; I did not run them.
1. **Share ADK helpers and type the hooks** (findings 3, 4, 5, 10). Files: `_adk.py`, `adapters/*/adk.py`, `_driver.py`. About 600 LOC touched. Tests: `test_extensions_cache_adk_and_events.py`. Check: `uv run --no-sync pytest src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py -q --tb=short`.
2. **Hoist session orchestration into `_adk.py`** (finding 2). About 3,000 LOC touched. Tests: the file above plus `test_sqlspec_sqlite_mysql_mssql_duckdb.py`, `test_sqlspec_spanner.py`, `test_sqlspec_bigquery.py`.
3. **Collapse ADK Sync/Async twins** (finding 1), after the decision below. About 6,000 LOC touched. Same tests.
4. **Split `adk.py` and `_adk.py` into packages** (section 3). Moves only.
5. **Native connection cleanup: one typed helper, one regime** (findings 6, 7, 9). Files: `_driver.py`, `adapters/*/_typing.py`. Tests: `test_sqlspec_driver_dispatch.py`, `test_sqlspec_vtb_stacks.py`.
6. **Config twin mixins** (finding 8). Files: `adapters/*/config.py`. Tests: `test_sqlspec_sqlite_mysql_mssql_duckdb.py`, `test_sqlspec_*_adapter.py`.
7. **Provider/proxy: shared lease module, split sync/async, narrow upstream** (findings 11, 12). Tests: `test_sqlspec_shm_proxy.py`, `test_sqlalchemy_and_sqlspec_broker_proxy.py`.
8. **Exports via `lazy_exports`** (finding 13). Ten `__init__.py` files. Tests: `test_drop_in_names_and_generics.py`.
9. **Single FarmHash** (finding 14). Tests: `test_sqlspec_spanner.py`, `src/py/tests/unit/db/test_spanner_queue_and_cdc.py`.
10. **Layout pass** (finding 16), last, across all 46 files.

All test files are under `src/py/tests/unit/extensions/` unless a path is given.

### 6. Risks and owner decisions
- **How to merge sync/async (tasks 3, 6)**: the options are a shared statement-plan core with thin sync and async executors, generating the sync file from the async one, or the `_litestar.py` approach of one class that offloads sync work to a thread pool. The third changes threading behaviour.
- **Provider upstream contract**: tests construct providers from factories, raw drivers and fake cursors (`test_sqlalchemy_and_sqlspec_broker_proxy.py:247`, `:511`, `:1615`); no production code constructs one directly except through `plugin.py`. Narrowing to SQLSpec configs and drivers removes the most code but is a public API change and will delete tests.
- **Strict cleanup everywhere** makes rollback/reset failures visible on postgres, oracle, sqlite, bigquery and spanner.
- **Public surface**: 238 exported names, documented in `docs/reference/extensions.md` and `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md`; dropping the duplicate root re-exports needs sign-off.
- **Hot paths**: `_driver.py` row sources and cache-hit dispatch, and `proxy.py` chunk row sources, are per-query; keep changes there to removals.

### Evidence limits
- **Depth**: `storage.py`, `events.py`, `plugin.py`, `_reconcile.py`, and the per-engine `events.py`, `driver.py`, `core.py` and `data_dictionary.py` files were covered by grep counts and duplication measurements only, not line-by-line reading.
- **Check commands**: none were run or timed, so the under-60s target is unverified.
- **Estimates**: LOC-removed figures are my judgement. "Referenced once" is a same-file regex count and twin percentages are after name normalisation, so both are approximate.
