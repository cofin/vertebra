---
type: Research
title: "Cleanup Scout: Database Adapters"
description: "Read-only scout audit of Database Adapters for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: Database Adapters

Audit of `src/py/vertebra/db/adapters/` (read-only; stopped early on coordinator instruction, so unreached areas are marked "not audited"). All paths below are relative to that directory.

## 1. Scope stats
- 96 files, 40,976 LOC, 11 engine packages.
- Grep counts: `isinstance(` 535, `getattr(x, "n", default)` 282, `hasattr(` 63, `callable(` 101, `except Exception` 104, `except BaseException` 122, `suppress(` 112 (107 are `suppress(Exception)`), `cast(` 44, `raise TypeError` 67, `raise ValueError` 150, `_ = kwargs` 90, `inspect.isawaitable` 18, `bool(getattr(` 31, module-level `def _` 139, runtime `assert` 5.
- Zero `type: ignore`, `noqa`, or function-local imports (AST-checked).
- Twins (AST, docstrings stripped): across the 10 `_sync.py`/`_async.py` pairs, 935 lines sit in methods that are identical and contain no I/O, and 2,047 more are identical except for `await`. Same-file twins (queue, pipeline, notify, transactions) add about 345 and 1,438.
- Function bodies of 6+ lines duplicated verbatim (engine name normalised): 91 groups, 1,040 redundant lines. Modulo `await`: 329 groups, 4,952 lines, of which 838 are cross-engine.

## 2. Findings

| # | category | pattern | count | representative sites | class | est. net LOC removed |
|---|---|---|---|---|---|---|
| 1 | twins | Identical no-I/O methods copied into both Sync and Async classes (`__init__`, properties, planners) | 935 lines drivers + ~345 others | `mysql/_sync.py:46` = `mysql/_async.py:48`; `postgres/_sync.py:85` = `_async.py:90`; `oracle/_sync.py:415,255,1022`; `bigquery/_sync.py:734,764` | equivalent | ~1,100 |
| 2 | per-engine dup | Redis and Valkey are parallel copies | 397 identical lines + 630 same-name near-copies | `_hydrate_payload` at `redis/notify.py:207,650` and `valkey/notify.py:207,446`; `redis/notify.py:67` = `valkey/notify.py:67`; `scan`/`set` at `redis/_sync.py:271,240` and `valkey/_sync.py:303,274` | equivalent | ~600-800 |
| 3 | per-engine dup | SQL queue row helpers copied per engine | 6 helpers x 2-3 | `_parse_headers` at `postgres/queue.py:54`, `oracle/queue.py:92`, `spanner/queue.py:2057`; `_to_optional_bytes` at `postgres/queue.py:67`, `oracle/queue.py:105`; `_parse_table_identifier` at `:128` / `:132`; `release` at `oracle/queue.py:1030` = `postgres/queue.py:825` | equivalent | ~150 |
| 4 | per-engine dup | BigQuery and Spanner shared code; `build_*_driver` x3; `normalize_tls_profile` x4 | ~12 groups | `hydrate_query_rows` at `bigquery/core.py:142` = `spanner/core.py:141`; `bigquery/embeddings.py:161,190` = `spanner/embeddings.py:185,214`; `mysql/config.py:657`, `mssql/config.py:333`, `postgres/config.py:418`; `oracle/core.py:71`, `mysql/core.py:121`, `mssql/core.py:30`, `postgres/options.py:191` | equivalent | ~250 |
| 5 | dead fallback | Pure-Python reimplementation behind `getattr(_vertebra_mod, "fn", None)`, where `_vertebra` is a hard import and the stub exports the function | 13 of 15 in `oracle/core.py`; 8 `import_optional("vertebra._vertebra")` | `oracle/core.py:377,388,630,641`; `mssql/core.py:195-323` (129-line placeholder state machine; `rewrite_mssql_placeholders` is in `_mssql.pyi:25` and `_vertebra.pyi:1633`); `postgres/core.py:79`; `postgres/config.py:241`; `mysql/config.py:42` | behavior_change (loses pure-Python path if the extension lacks the symbol) | ~350 |
| 6 | over-check | `getattr`/`hasattr`/`callable` probes on our own native clients typed `Any`; every probed name I checked is in the `.pyi` (postgres `in_transaction` is the one exception) | ~150 of 282 | `mysql/_sync.py:127,147-151,544-549`; `oracle/_sync.py:170,189,967,987`; `mssql/_sync.py:75,181,407` | equivalent in production; behavior_change for minimal test fakes | ~200 |
| 7 | over-check | DuckDB wraps every call in the same refresh-secrets plus `except Exception: self._on_native_error(exc); raise` block | 34 + 14 | `duckdb/_sync.py:236-243,252-259,318-331,342-361` | equivalent | ~150 |
| 8 | over-check | `cast()` around `run_in_transaction`, which returns `Any` | 20 | `spanner/queue.py:741,767,811,841`; signature at `spanner/_sync.py:717-726` | equivalent | ~0 (20 casts gone) |
| 9 | over-check | Coercing already-typed config fields; `isinstance(sql, str)` on a typed parameter; `_ = kwargs` | 40 / 1 / 90 | `duckdb/_sync.py:99-106`; `postgres/pipeline.py:434`; `duckdb/_sync.py:235` | equivalent (dropping unused `**kwargs` is behavior_change) | ~100 |
| 10 | over-check | Swallow-and-retry hydration; double `except Exception: pass` | 17 `except Exception:` then pass/return | `bigquery/core.py:155-165`; `spanner/core.py:154-164`; `redis/notify.py:211-222` | behavior_change (hides the hydration error) | ~30 |
| 11 | dead / alias | Unused or alias symbols | 5 | `valkey/config.py:71` `to_redis_config` (repo-wide `git grep -F`: definition only); `redis/core.py:76` and `valkey/core.py:279,284` (`.redis_hash_slot(` / `.valkey_hash_slot(`: 0 callers); `valkey/config.py:76` pass-through `is_valkey_auth_rejection`; `postgres/config.py:65` `pgbouncer_mode` alias | first three equivalent; `pgbouncer_mode` behavior_change (public field) | ~40 |
| 12 | naming | Mixed `*_sync`/`*_async` method names, against the guideline | 33 | `postgres/config.py:228,249`; `mysql/config.py:560,627,642`; `bigquery/object_tables.py:113-290`; `postgres/arrow.py:129,287`; `oracle/_async.py:786` | behavior_change where public | 0 |
| 13 | layout | Public methods after private ones; module privates before public | 29 classes; 17 files (73 defs) | `valkey/_sync.py::SyncValkeyDriver` (40); `oracle/_sync.py::SyncOracleDriver` (37); `postgres/queue.py` (18); `oracle/queue.py` (15) | equivalent | 0 |
| 14 | size | Functions over 80 lines | 13 | `postgres/options.py:436` (502 lines); `mysql/config.py:192` `__post_init__` (149); `postgres/options.py:1136` (140); `valkey/core.py:126` (125) | equivalent | 0 |
| 15 | Rust-first | Pure-Python FarmHash runs on every Spanner enqueue; no Rust counterpart found | 180 lines | `spanner/queue.py:222-398` | owner decision | not sized |

Removing the "identical except `await`" twin code (about 3,500 lines) needs code generation from the async source. That is a design decision, not a cleanup.

## 3. File organization
- `spanner/queue.py` (2,736): split into `queue_schema.py` (DDL, lines 43-220), `_farmhash.py` (222-398), `_queue_sql.py` (the `_build_*` and render helpers, 1989-2736), leaving the stores in `queue.py`.
- `oracle/queue.py` and `postgres/queue.py`: move shared row helpers to one module (candidate: `framework/queues/_sql.py`, which already holds shared queue helpers); put the stores first.
- `postgres/options.py` (1,275): break `build_native_client_options` into per-concern steps (TLS, targets, auth, pool); consider `options_dsn.py` for the parsers.
- `redis/` and `valkey/`: lift shared driver and notify bodies into `db/driver/_resp*.py`, as `queue.py` already does (`redis/queue.py` is 52 lines).
- Reorder the 29 driver classes to public-then-private.

## 4. Keep list
- `suppress(Exception)` inside `except BaseException:` cleanup (`postgres/_sync.py:176-180,469-473`): protects the original error.
- `except BaseException` for rollback/evict: sanctioned by the layout chapter.
- `isinstance(channels, (str, bytes))` guards (24 in redis/valkey notify): real user footgun; dedupe to one helper, keep the check.
- `postgres/types.py` (51 isinstance, 33 TypeError) and `postgres/binds.py`: user bind values at the wire boundary.
- `datafusion/core.py:36-37` getattr on the third-party `datafusion` module.
- `inspect.isawaitable` on user callbacks and token providers.
- `encode_pgcopy_rows` Python path (`postgres/core.py:113`): the native call covers only `flags == 0` with no extension bytes.
- `driver.py` re-export modules: targets of the `driver_module` class variable.
- `Sync*`/`Async*` class twins and `XCore` static namespaces: project convention.

## 5. Proposed tasks
Suggested check per task: `uv run --no-sync pytest <files> -q --tb=short` from the repo root, with `<files>` under `src/py/tests/unit/db/`. I did not time or run any of them.

1. **Per-engine driver base for no-I/O members** — `*/_sync.py`, `*/_async.py`; ~2,000 touched, ~1,100 removed. Tests: `test_db_unified_driver_contracts.py` plus the per-engine driver test.
2. **Unify Redis and Valkey on RESP bases** — `redis/*`, `valkey/*`, `db/driver/_resp*.py`; ~1,500 touched. Tests: `test_redis_valkey_driver.py`, `test_redis_valkey_resp3.py`.
3. **Shared SQL queue helpers and spanner/queue split; make `run_in_transaction` generic** — `{postgres,oracle,spanner}/queue.py`, `spanner/_sync.py`, `spanner/_async.py`. Tests: `test_spanner_queue_and_cdc.py`, `test_oracle_context_notify_and_queues.py`.
4. **Delete Python fallbacks for native codecs** — `oracle/core.py`, `mssql/core.py`, `postgres/core.py`, `postgres/config.py`, `mysql/config.py`, `duckdb/config.py`. Tests: `test_vector_wire_codecs.py`, `test_mssql_driver.py`, `test_oracle_adapter.py`.
5. **Type native clients and drop duck probes** — mysql, mssql, oracle drivers; test doubles in `oracle_test_doubles.py` will need the full surface. Tests: `test_mysql_driver.py`, `test_mssql_driver.py`, `test_oracle_adapter.py`.
6. **DuckDB/SQLite call wrapper and config coercion cleanup** — `duckdb/_*.py`, `sqlite/_*.py`. Tests: `test_duckdb_driver.py`, `test_sqlite_driver.py`.
7. **BigQuery/Spanner shared hydration, embeddings, tools; single `normalize_tls_profile`; single dialer-aware `build_*_driver`** — Tests: `test_bigquery.py`, `test_spanner.py`, `test_cloud_dialers.py`.
8. **Naming and layout pass** — `*_sync`/`*_async` renames, `PostgreSQL` (4 classes) vs `Postgres` (35), dead aliases, method reorder. Check: `make lint`.

## 6. Risks
- **Hot paths**: DuckDB and SQLite bind client methods directly (`duckdb/_sync.py:122-132`); a shared wrapper must not add a call frame per query. Benchmark tasks 1 and 6.
- **Public API**: `pgbouncer_mode`, the `*_sync`/`*_async` config methods, `Resp3Parser` (32 test references), `farm_fingerprint64` (exported, tested) and the `PostgreSQL*` class names need owner sign-off.
- **Cross-language parity**: task 4 assumes every wheel build exports the probed symbols. I confirmed stubs and the `vertebra-db` Rust source, not feature gating. `encode_tns_connect_packet` and `encode_tns_data_packet` are absent from `_vertebra.pyi`, so their Python body is the only implementation; drop only the probe there.
- **Test doubles**: tasks 4 and 5 will break fakes that implement a partial client.

**Not audited**: `postgres/{types,arrow,change_stream,notify,pipeline,events}.py` internals, `spanner/{transactions,change_stream,mutations}.py`, `oracle/{notify,embeddings}.py`, `bigquery/object_tables.py`, `datafusion/*`, docstring-restating and puffery wording, the 150 `raise ValueError` sites, test-quality review, and timing of the check commands.
