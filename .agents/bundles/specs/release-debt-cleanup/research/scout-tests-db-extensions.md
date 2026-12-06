---
type: Research
title: "Cleanup Scout: Database and Extension Tests"
description: "Read-only scout audit of Database and Extension Tests for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: Database and Extension Tests

## Test-scope audit: `src/py/tests/unit/db/` and `src/py/tests/unit/extensions/`

(Resent on harness request; if an earlier copy arrived, this is the same report.) All paths are relative to `src/py/tests/unit/`. Nothing was edited and no tests were run, so the check commands in section 5 are untimed. All six sections were reached; none is "not audited".

### 1. Scope stats

| | db | extensions |
|---|---|---|
| files / LOC | 49 / ~68K | 36 / ~54K |
| `def test_` functions | 1173 | 952 |
| LOC inside test bodies | 40.2K (59%) | 37.4K (69%) |
| classes defined (mostly fakes) | 317 | 448 |
| tests over 80 lines / over 150 | 94 / 12 | 100 / 23 |
| test names containing `_and_` | 542 | 476 |
| `assert not hasattr(` | 83 | 192 |
| `__slots__` mentions | 41 | 96 |
| `assert issubclass(` | 30 | 70 |
| `assert ... is not None` | 197 | 346 |
| `ast.parse` / `ast.walk` | 24 | 27 |
| `subprocess.run(` | 10 | 34 |
| function-local imports | 13 | 110 |
| `Mock(` family / `assert_called*` | 6 / 5 | 46 / 1 |

Classic mock-echo is rare: both directories use hand-written fakes and loopback servers, not `Mock`. The low-signal mass is structural and tombstone assertions.

**Low-signal estimate: 20–25% of tests by count, 10–13% of LOC (roughly 8–10K lines).**
- **Heuristic pass:** an AST classifier over all 2125 tests flagged 300 (14.1%; db 13.5%, extensions 14.9%; 6.7K LOC). After removing false positives (legitimate boundary `raises`, PEM `read_text`), about 11% holds.
- **Sampled pass:** I read a seeded random sample of 36 tests the classifier called "behavior". Five were low-signal (about 14%, wide error bar): private-detail or defensive-branch.
- **Cross-check:** 72 "behavior" tests touch a hand-picked list of production privates (`_cache_hit_state`, `_cache_hit_executor`, `_stmt_cache_enabled`, `_BrokerLeasePlan`, `_pending_session_attrs`).
- **Duplicates are counted separately:** 229 sync/async or per-engine twin tests, 8.8K LOC. They carry signal but should be parametrized.

### 2. Findings

| # | category | pattern | count | representative sites | class | est. net LOC |
|---|---|---|---|---|---|---|
| 1 | tombstone | Tests asserting deleted symbols stay deleted (`not hasattr`, `raises(ImportError)`, directory absent) | ~50 tests, 275 asserts; one table expands to 43 cases | `db/test_db_capabilities_and_purity_gates.py:772,781,800-853`; `db/test_enterprise_olap_drivers.py:1328,1344`; `db/test_sqlite_driver.py:182,1983`; `db/test_pg_dataplane_and_datafusion.py:914,932,1069`; `db/test_dbapi_standalone.py:1100,1155`; `extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py:869,1905,3477,4772` | equivalent | -900 |
| 2 | private-detail | `"__slots__" in cls.__dict__`, `issubclass` on upstream bases, TypedDict key pins, PEP 562 `is not None` export checks | ~60 tests (137 slots, 100 issubclass asserts) | `extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py:550,917,2140,3691,4856,1108,2643`; `extensions/test_sqlspec_vtb_stacks.py:1085,1710`; `extensions/test_sqlspec_spanner_adapter.py:1234`; `extensions/test_extensions_cache_adk_and_events.py:1615` | equivalent | -1200 |
| 3 | source-scanner | AST or text scans of repo source: import bans, "zero comments", no `to_thread`, no `inspect.signature`, Rust crate grep, Cargo manifests | ~34 tests | `extensions/test_sqlspec_driver_dispatch.py:917,964,1366,1438,3648`; `db/test_db_capabilities_and_purity_gates.py:975,1346,1492-1571`; `db/test_dbapi_standalone.py:89`; `db/test_postgres_native_adapters.py:176`; `db/test_oracle_adapter.py:2261`; `extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py:820` | behavior_change (loses import-boundary gates; see Keep) | -700 |
| 4 | private-detail | Pins executor identity and state-tuple length instead of observable call counts | 72 tests touch privates; ~20 are pure pins | `extensions/test_sqlspec_driver_dispatch.py:2804,3237,3720,3749`; `extensions/test_sqlspec_vtb_stacks.py:2395`; `extensions/test_sqlspec_bigquery_adapter.py:1234`; `extensions/test_shm_lease_broker.py:479`; `db/test_db_unified_driver_contracts.py:1340` | equivalent (sibling `*_makes_one_driver_call` tests cover behavior) | -500 |
| 5 | defensive-branch | Tests for bool/negative/None rowcount normalization and impossible argument types | ~25 tests | `extensions/test_sqlspec_driver_dispatch.py:4040,4091,3815,3850`; `extensions/test_sqlspec_shm_proxy.py:1543`; `db/test_postgres_native_arrow_streams.py:182` | behavior_change (drop only with the matching production guard) | -350 |
| 6 | duplicate | Sync/async twins with near-identical bodies; per-engine copies | 229 tests, 8.8K LOC | `db/test_mysql_driver.py:592` vs `:654` (differs only in `with` nesting); 12 `*_pipeline_exit_contract` copies across `test_mysql_driver.py`, `test_mssql_driver.py`, `test_enterprise_olap_drivers.py:1353,1414`; `extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py:2643` vs `:4176` (16 differing lines after engine rename); `extensions/test_sqlspec_driver_dispatch.py:2804-3234` vs `:3237-3632` | equivalent | -3500 |
| 7 | duplicate fakes | Same test double redefined across files | `_RecordingBroker` x5, `_AsyncRecordingBroker` x3, `_CountingAwaitable` x3, `_FakeValkeyClientConfig` x4 (nested), 20+ pairs | `grep -hoE '^class \w+' db/*.py extensions/*.py \| sort \| uniq -c` | equivalent | -600 |
| 8 | stale labels | Ticket and version labels in test names and docstrings | ~60 | `extensions/test_drop_in_names_and_generics.py:859-1072` (`r209_*`), `:1726,1783` (`1130b3`); `extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py:6235` (`sqlspec_0722`); "R1.14" in six db files | equivalent | 0 |
| 9 | giant catch-all | Kitchen-sink tests (`_and_` in 48% of names) and grab-bag files | 194 tests over 80 lines; 8 grab-bag files | `db/test_enterprise_olap_drivers.py`; `db/test_db_drivers_channels_and_dialers.py`; `extensions/test_gcp_adapters_and_sqlalchemy.py`; `extensions/test_drop_in_names_and_generics.py` | equivalent | 0 (moves) |
| 10 | resource / timing | Fixed SHM name; wall-clock sleeps | 1; 4 `time.sleep`, 31 `asyncio.sleep(0.x)` | `extensions/test_gcp_adapters_and_sqlalchemy.py:190` (`"/vtb-test-fastpath"`); `db/test_postgres_native_queries.py:1240,2311,2642` | equivalent | 0 |

### 3. File organization (canonical layout)

The rule is `tests/unit/<pkg>/test_<module>.py`. Proposed layout: one directory per engine mirroring `vertebra/db/adapters/<engine>/`, with a `conftest.py` holding that engine's doubles.

**db/**
- **`db/postgres/`**: move the 22 `test_postgres_*` and `test_pg_*` files here and drop the `postgres_native_` prefix.
  - `postgres_ports.py`, `postgres_data_peers.py`, `postgres_notification_harness.py` become `db/postgres/_doubles/`. `postgres_ports` is imported by 11 files, three of them in extensions, so keep it importable.
  - Merge `test_postgres_native_adapter_arrow.py` (209 lines) into `test_arrow_streams.py`.
  - Merge `test_postgres_native_adapter_pipeline.py` (212) into `test_pipeline.py`.
  - Merge `test_postgres_native_copy_cancel_and_buffers.py` into `test_copy.py`.
  - Merge `test_postgres_event_hooks.py` (140) into `test_notify.py`, together with listener and notification source.
  - Split `test_postgres_native_queries.py` (2894) into `test_cursor.py`, `test_single_call.py`, `test_queue.py`.
  - Split `test_postgres_driver.py`: cloud-auth and TLS tests (lines 1051-1719) go to `test_config_cloud_auth.py`.
- **`db/oracle/`**: split `test_oracle_adapter.py` (4190) into `test_config.py`, `test_binds_codecs.py`, `test_cursor.py`, `test_driver_pool_lease.py`, `test_pipeline.py`. Split `test_oracle_context_notify_and_queues.py` into `test_notify.py` and `test_queue.py`. `oracle_test_doubles.py` becomes `conftest.py` or `_doubles.py`.
- **`db/spanner/`**: `test_spanner.py` (3710) becomes `test_config.py`, `test_driver.py`, `test_cursor.py`, `test_transactions_mutations.py`. `test_spanner_queue_and_cdc.py` becomes `test_queue.py` and `test_change_stream.py`.
- **`db/{mysql,mssql,duckdb,sqlite,bigquery}/`**: each becomes `test_config.py`, `test_driver.py`, `test_cursor.py`, `test_pipeline.py`.
- **`db/redis_valkey/`**: `test_driver.py`, `test_resp3.py`, `test_queue.py`.
- **`db/dialer/`**: `test_cloud_dialers.py` (3025) becomes `test_cloudsql_alloydb.py`, `test_aws.py`, `test_azure.py`, `test_retry.py`. Move the AWS, Azure, and token-provider tests at `test_db_drivers_channels_and_dialers.py:1210-2246` here.
- **Dissolve `test_db_drivers_channels_and_dialers.py`**: channel bus (lines 588-918) to `db/test_cdc_channel_bus.py`; arrow cursor to `db/test_arrow.py`; errors to `db/driver/test_errors.py`.
- **Dissolve `test_enterprise_olap_drivers.py`**: every test goes to its engine directory; the arrow SHM tests (729-928) go to `db/test_arrow.py`; tenant predicates (947-1071) go to `db/test_rls.py`.
- **Dissolve `test_pg_dataplane_and_datafusion.py`**: `db/test_rls.py`, `db/test_arrow.py`, `db/datafusion/test_datafusion.py`, `db/postgres/test_notify.py`, `db/postgres/test_embeddings.py`.
- **`test_db_capabilities_and_purity_gates.py`**: becomes `db/driver/test_capabilities.py`, `db/test_registry.py` (merge the 90-line `test_registry_shared_broker.py`), and one `db/test_import_boundaries.py` that collects the scanners worth keeping.
- **`test_db_unified_driver_contracts.py`**: becomes `db/driver/test_contracts.py`. The lease tests (1340-1440) go to `db/driver/test_lease.py`, merged with `test_async_broker_lease.py` (66 lines).
- **`test_dbapi_standalone.py`** becomes `db/dbapi/test_dbapi.py`.
- **Keep as is:** `test_conformance_gate.py`, `test_postgres_zero_skip_gate.py`, `test_optional_driver_wheels.py`, `test_vector_wire_codecs.py`.

**extensions/**
- **`extensions/sqlspec/adapters/test_<engine>.py`**: split `test_sqlspec_sqlite_mysql_mssql_duckdb.py` (6356) into four engine files plus `test_adapter_contract.py`. The contract file holds one engine-parametrized test each for adapter registration, ADK store resolution, reconcile hooks, migrations discovery, and exception mapping. That replaces 4-6 copies of each and fixes the interleaved order (MSSQL and DuckDB reconcile tests sit at 5699-6226, after DuckDB ADK). Fold in `test_sqlspec_bigquery.py` with `test_sqlspec_bigquery_adapter.py`, `test_sqlspec_spanner.py` with `test_sqlspec_spanner_adapter.py`, and the Postgres and Oracle halves of `test_sqlspec_vtb_stacks.py` (1085-2613) and `test_extensions_cache_adk_and_events.py` (658-2006).
- **`extensions/sqlspec/`**: split `test_sqlspec_driver_dispatch.py` (4422) into `test_driver_dispatch.py`, `test_cache_hit.py` (lines 2804-3900, with sync/async parametrized), `test_data_dictionary.py`, `test_events_changefeed.py`, `test_config_pool.py`, `test_select_to_arrow.py`. Add `test_stacks.py` (`test_sqlspec_vtb_stacks.py:168-1004`), `test_proxy.py`, and `test_provider.py` (from `test_sqlspec_shm_proxy.py` and the sqlspec half of `test_sqlalchemy_and_sqlspec_broker_proxy.py`).
- **`extensions/sqlalchemy/`**: `test_dialects.py`, `test_dbapi.py`, `test_pool.py` (broker pool, from `test_sqlalchemy_and_sqlspec_broker_proxy.py:378-1865`), `test_alembic.py`, `test_gcp_dialects.py` (from `test_gcp_adapters_and_sqlalchemy.py:1275-2409`).
- **Dissolve `test_gcp_adapters_and_sqlalchemy.py`**: the agent and provider tool tests (969-1854) do not test extensions code; they belong under `tests/unit/agent/` or `db/{bigquery,spanner}/test_tools.py`.
- **Dissolve `test_drop_in_names_and_generics.py`**: `extensions/alchemy/test_exports_and_services.py` (rename the `r209_*` and `1130b3` tests), `extensions/sqlspec/test_config_generics.py`, and the cloud-auth tests into the engine files.
- **`extensions/alchemy/`**: `test_cache.py` (merge `test_alchemy_cache_backend.py` with `test_extensions_cache_adk_and_events.py:95`), `test_storage.py`.
- **`extensions/broker/`**: `test_transport.py`, `test_shm_broker.py`, `test_lease_broker.py`, `test_worker_lanes.py`, `test_postgres_compiler_transport.py`.
- **`test_data_storage_integrations.py`** (2682): split by host into `alchemy/test_storage.py`, `sqlspec/test_storage.py`, `django/test_storage.py`, and so on.
- **Framework plugin files:** `extensions/{django,fastapi,flask,starlette,grpc,apex}/test_plugin.py`. Split only Django (2632) by module (cache, storage, tasks, orm). Move `test_litestar_ecosystem_*` to `extensions/litestar/test_{queues,mcp,security,email,frontend,autowire}.py`; merge `autowire` (54 lines) and `frontend` (176) into `test_plugin.py`.

### 4. Keep list

- **`raises(ValueError/TypeError)` on config, DSN, identifier, TLS, and credential URIs** (most of the 287 sites): user-input and security boundaries.
- **`MissingDependencyError` tests using `sys.modules[...] = None`:** optional-wheel boundary.
- **Subprocess lazy-import tests** (for example `db/test_cloud_dialers.py:2183`): they enforce the import-time budget. Consolidate them, do not delete.
- **Import-boundary scanners:** keep `test_vertebra_db_ast_upward_import_boundary_gate`, the engine purity gate, and "dbapi has no sqlalchemy import". Collapse them into one file per package. Delete the style scanners (`:964` zero-comments and `__all__` duplicate ruff) and the tombstone scanners.
- **`test_conformance_gate.py`, `test_postgres_zero_skip_gate.py`, `test_optional_driver_wheels.py`:** CI and packaging contracts read from TOML; 54 OKF references point at the last one.
- **Fakes in `postgres_ports.py` and `oracle_test_doubles.py`:** these are the ports-and-adapters doubles. `cluster._conn` access is to the double, not production code.
- **Runtime-protocol `isinstance` tests** (`db/test_db_capabilities_and_purity_gates.py:745`): capability protocols are public API.
- **Real multi-process SHM tests** (`extensions/test_shm_lease_broker.py:757`): strong by the test-strength criteria.
- **`pytest.skip` and `importorskip`** (6 + 19): all carry a dependency reason.

### 5. Proposed tasks

Common check: `uv run --no-sync pytest <files> -q --tb=short -n auto`.

1. **Delete tombstone tests** (finding 1). Files: about 25 across both directories. About -900 LOC. Check: the touched files.
2. **Delete slots, bases, and typed-surface pins and style scanners; consolidate boundary scanners** (findings 2 and 3). Target: `db/test_import_boundaries.py` and `extensions/sqlspec/test_import_boundaries.py`. About -1900 LOC.
3. **Split the sqlspec adapter suite per engine with a shared contract file** (finding 6). Files: `extensions/test_sqlspec_*{sqlite_mysql_mssql_duckdb,bigquery*,spanner*,vtb_stacks}.py` and `test_extensions_cache_adk_and_events.py`. About 17K LOC moved, -2000 net. Check: `pytest src/py/tests/unit/extensions/sqlspec/adapters`.
4. **Split `test_sqlspec_driver_dispatch.py`; parametrize the sync/async cache-hit twins; drop executor-identity pins** (findings 4, 5, 6). 4.4K touched, -900.
5. **Restructure Postgres tests into `db/postgres/`.** 22 files, about 28K LOC moved, -400.
6. **Per-engine directories for Oracle, Spanner, MySQL, MSSQL, DuckDB, SQLite, BigQuery, Redis/Valkey; dissolve `test_enterprise_olap_drivers.py`; one parametrized `pipeline_exit_contract`.** About 25K moved, -1500. Check: one `pytest src/py/tests/unit/db/<engine>` per engine.
7. **`db/dialer/`, `db/driver/`, `db/dbapi/`, and `db/test_{arrow,rls,cdc_channel_bus,registry}.py`; dissolve the three `test_db_*` grab-bags and `test_pg_dataplane_and_datafusion.py`.** About 11K moved.
8. **Extensions: sqlalchemy, alchemy, broker, and framework directories; relocate agent-tool tests; rename labelled tests** (finding 8). About 20K moved.
9. **Hoist duplicated doubles into per-directory `conftest.py` or `_doubles.py`; fix the fixed SHM name and the `time.sleep(0.3)` sites** (findings 7 and 10). -600.
10. **Update references after the moves:** Makefile lines 283-387; `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` (about 25 source ids in scope); 241 references across 53 `.agents` files.

### 6. Risks

- **Makefile targets name files directly.** `sqlite-test`, `duckdb-test`, `mysql-test`, `mssql-test`, `oracle-test`, `redis-test`, and `valkey-test` hard-code `db/test_<engine>_driver.py` and `test_optional_driver_wheels.py`. Moves must land atomically with the Makefile edits (task 10 belongs with tasks 5-8).
- **xdist grouping changes.** CI runs `--dist loadscope`. Splitting files changes worker grouping, and tests sharing module-level servers or SHM state may reorder.
- **Finding 3 needs owner sign-off.** The purity and upward-import gates encode architecture rules that lint does not replicate. I recommend keeping about 12 and deleting about 22.
- **Finding 5 depends on production cleanup.** Delete those tests only in the same task that removes the corresponding guards, or coverage will hide a live branch.
- **Deleting tombstones removes the only guard against re-adding removed aliases.** That is acceptable under the clean-break rule, but it is a deliberate choice.
- **Stale OKF references.** `.agents/bundles/specs/native-drivers-expansion/**` cites `db/test_{mongodb,db2,sybase,databricks}_*.py`, which do not exist. That spec should adopt the new per-engine layout (`db/<engine>/test_*.py`) before it is implemented.
- **Confidence.** High on counts and cited sites. Medium on the 20–25% figure: the hidden share rests on a 36-test sample and the classifier is heuristic.
