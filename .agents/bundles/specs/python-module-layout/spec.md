---
type: Spec
flow_id: python-module-layout
kind: Spec
parent_prd: null
title: "Python Package Layout Reorganization"
description: "Reorganize src/py/vertebra on branch feat/dunder-stuff into directory-scoped private modules, domain subpackages, and SQLSpec-aligned database adapters without behavior changes or compatibility aliases."
status: draft
state: completed
has_chapters: true
chapters:
  - ch01-server
  - ch02-framework
  - ch03-data
  - ch04-support
  - ch05-extensions-agent
  - ch06-checks-docs
current_chapter: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
last_reviewed_commit: c2662fbd
created_at: "2026-12-15T01:39:37Z"
tags:
  - python-layout
  - module-structure
  - db-adapters
  - import-boundaries
  - okf-docs
sources:
  - id: import-boundaries
    resource: "repo:src/py/tests/unit/test_import_boundaries.py::_iter_imported_targets"
    title: "Existing AST import-boundary test helpers and checks"
  - id: dbapi-sync
    resource: "repo:src/py/vertebra/db/dbapi/_sync.py::_apply_dialect_metadata"
    title: "DB-API dialect metadata helper promoted to apply_dialect_metadata"
  - id: driver-common
    resource: "repo:src/py/vertebra/db/driver/_common.py::_cached_pid"
    title: "Cached PID helper promoted to cached_pid"
  - id: driver-gcp
    resource: "repo:src/py/vertebra/db/driver/_gcp.py"
    title: "Shared GCP query, Arrow capsule, and Vertex helpers split across db layers"
  - id: driver-resp
    resource: "repo:src/py/vertebra/db/driver/_resp_driver.py"
    title: "RESP driver base and engine-specific helper extractions"
  - id: dialer-init
    resource: "repo:src/py/vertebra/db/dialer/__init__.py"
    title: "Current db/dialer package root becoming db/cloud"
  - id: db-driver-init
    resource: "repo:src/py/vertebra/db/driver/__init__.py"
    title: "Database driver root lazy-export table"
  - id: storage-init
    resource: "repo:src/py/vertebra/storage/__init__.py"
    title: "Storage root package exports consolidating storage/_store"
  - id: serializers-init
    resource: "repo:src/py/vertebra/utils/serializers/__init__.py"
    title: "Serializers root package exports"
  - id: rust-asgi-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs"
    title: "Rust ASGI finalizer importing vertebra.server._dispatch"
  - id: rust-wsgi-mount
    resource: "repo:src/rs/vertebra-py/src/wsgi/runner/mount.rs"
    title: "Rust WSGI mount importing vertebra.server._wsgi._adapter"
  - id: rust-http-main
    resource: "repo:src/rs/vertebra-http/src/main.rs"
    title: "Rust HTTP entrypoint importing vertebra.cli._logging"
  - id: rust-msgspec-bridge
    resource: "repo:src/rs/vertebra-py/src/msgspec_bridge.rs"
    title: "Rust msgspec bridge importing vertebra.utils.serializers._pydantic"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Python package metadata, maturin includes, and per-file lint ignores"
  - id: layout-pattern
    resource: "repo:.agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
    title: "Python module structure and PEP 695/810 layout chapter"
  - id: areas-toml
    resource: "repo:.agents/skills/review-core/references/areas.toml"
    title: "Agentic review area path manifest"
  - id: changelog-root
    resource: "repo:CHANGELOG.md"
    title: "Root package changelog"
  - id: changelog-docs
    resource: "repo:docs/changelog/index.md"
    title: "Documentation changelog page"
  - id: makefile
    resource: "repo:Makefile"
    title: "Canonical polyglot build, lint, test, and docs targets"
---

# Python Package Layout Reorganization

<!-- truth: start -->
- Reorganizes `src/py/vertebra` on branch `feat/dunder-stuff` in one pull request following the approved layout plan: file moves and merges only, with zero behavior changes, compatibility aliases, or re-export modules.
- Leading underscore means private to its containing directory (imports are allowed from the same directory or inside that underscore package itself). `_sync.py`, `_async.py`, `_common.py`, and `_typing.py` may also be imported from anywhere in the same top-level package or same extension under `extensions/` (`vertebra._typing` stays restricted to `vertebra/typing.py`). Outside importers go to the package root. New package `__init__.py` files contain a docstring only.
- Symbols keep their names except `apply_dialect_metadata` (exported from `vertebra.db.dbapi`) and `cached_pid` (exported from `vertebra.db.driver`); cloud token providers (`AWSRDSIAMTokenProvider`, `AzureEntraTokenProvider`, `DatabaseTokenProvider`, `AZURE_*_SCOPE`) move export from `vertebra.db.driver` to `vertebra.db.cloud`.
- One worker executes Chapters `ch01-server` through `ch06-checks-docs` in sequence because the rewrite script updates shared files across `src/`, `tools/`, `docs/`, `examples/`, `.agents/`, `.github/`, and `pyproject.toml` in every chapter, ending each chapter with zero remaining old paths.
- `ch06-checks-docs` adds two AST boundary tests to `src/py/tests/unit/test_import_boundaries.py`, adds the old-to-new import table under `## Unreleased` in both `CHANGELOG.md` and `docs/changelog/index.md`, updates `module-and-class-layout.md` and `areas.toml`, and adds `unreviewed-limitations.md` linked from all OKF indexes.
<!-- truth: end -->

## 1. Specification, Context & Provenance

`src/py/vertebra` spans 976 modules and about 377,000 lines. Today, 123 of 248 underscore-prefixed modules and packages are imported across directory boundaries, `server/` and `framework/` are flat, `db/` splits execution modes and cloud helpers inconsistently, and small fragments sit in separate files.

Every source path in the approved layout plan was checked against the working tree and confirmed present. Executing all moves in one pull request on `feat/dunder-stuff` gives every package one privacy rule and aligns `db/` and `extensions/sqlspec/` with SQLSpec naming conventions. The work also groups `server/` and `framework/` into domain subpackages, updates Rust module strings and `pyproject.toml` paths, and locks the boundaries with permanent AST checks[^import-boundaries].

### Baseline & Execution Invariants

- Target branch: `feat/dunder-stuff`, delivered as one pull request with signed conventional commits.
- Authority: the move tables in the approved layout plan dictate every old and new path.
- Existing root exports (`from vertebra import ...`, `from vertebra.framework import ...`, `from vertebra.storage import ...`) remain working; deep module paths change without compatibility aliases or re-export modules.
- Test files stay at their current paths; only their import lines change, plus two new test functions added to `src/py/tests/unit/test_import_boundaries.py`[^import-boundaries].
- Do not edit `.agents/bundles/log.md` by hand; closeout and archive flows maintain it.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`R1`–`R10`)

- **`R1` Move Map & AST Rewrite Tooling (`ch01-server`)**:
  - Maintain a move map data file inside `.agents/bundles/specs/python-module-layout/` (removed when the spec is archived) with two entry kinds: per-file module entries (old dotted path to new dotted path, with no directory-level `git mv`; merges map multiple old files to one new file) and symbol entries (old module and name to new module and name).
  - Build a local, uncommitted rewrite script outside tracked repository files. It runs per-file `git mv` and removes empty old directories afterwards. It applies symbol entries via Python `ast` to `from M import ...` statements (splitting statements when names move to different modules) and `M.name` string references. The script rewrites dotted paths and file paths in `*.py`, `*.pyi`, `*.rs`, `*.md`, `*.toml`, `*.yml`, and `Makefile` across `src/`, `tools/`, `docs/`, `examples/`, `.agents/`, `.github/`, and `pyproject.toml`. It skips `.agents/bundles/log.md`, `CHANGELOG.md`, `docs/changelog/index.md`, `.agents/scratch/`, `.agents/bundles/specs/python-module-layout/`, `.venv`, `node_modules`, `site`, `src/rs/target*`, and `__pycache__`.
  - Dotted-path matching runs longest-path-first when not preceded by an identifier character or dot and not followed by an identifier character, keeping a trailing `.Symbol`. It skips matches where the old path plus the next dotted component is a module in the new tree.
  - After each chapter, the script checks for remaining old paths using the same exclusions and fails if any remain. It lists `__file__`-relative path computations in moved files whose directory depth changed so the chapter fixes each one. It also reports cross-directory underscore imports for finished packages; exposed leaks are fixed in that chapter by dropping the underscore while keeping the stem, or recorded as an open decision on a name clash.
- **`R2` `server/`, `cli/`, `supervisor/`, and Rust Module Strings (`ch01-server`)**:
  - Reorganize `server/` into domain subpackages (`protocols/detect.py`, `protocols/{asgi,rsgi,wsgi}/`, `routing/{paths,compiled,direct}.py`, `dispatch/{batch,handlers,arguments,guards,exceptions,websocket}.py`, `mounts/{spec,middleware,nested,runners}.py`, `realtime/{sessions,webtransport}.py`) and plain top-level modules (`offload.py`, `discovery.py`, `channels.py`, `loops.py`, `gil_audit.py`), keeping `platform.py`, `lanes.py`, `responses/`, `worker/{lifespan,runner,runtime}.py`, `protocols/asgi/{_sse,_websocket,_wire}.py`, and `protocols/wsgi/_frameworks.py` intact.
  - Move `cli/_launch.py` to `cli/launch.py` and `cli/_logging.py` to `cli/logging_setup.py`; keep `supervisor/_worker.py` unchanged (`-m vertebra.supervisor._worker`) while switching external `supervisor._supervisor` importers (`cli.dev`, `cli.run`, `extensions.litestar.cli`) to `vertebra.supervisor`.
  - Update Rust Python-import strings in `src/rs/vertebra-py/src/asgi/finalize.rs`[^rust-asgi-finalize] (`vertebra.server._dispatch` -> `vertebra.server.dispatch.batch`), `src/rs/vertebra-py/src/wsgi/runner/mount.rs`[^rust-wsgi-mount] (`vertebra.server._wsgi._adapter` -> `vertebra.server.protocols.wsgi.adapter`), and `src/rs/vertebra-http/src/main.rs`[^rust-http-main] (`vertebra.cli._logging` -> `vertebra.cli.logging_setup`), and rebuild native extensions via `make dev`. Update `pyproject.toml`[^pyproject] per-file lint entries for `server/_dispatch.py` and `server/_vertebra_mount.py`.
- **`R3` `framework/` Domain Subpackages & Leak Cleanup (`ch02-framework`)**:
  - Rename `_config.py`, `_exceptions.py`, `_plugins.py`, `_store_utils.py`, and `_expiry.py` (`expiring_store.py`), move routing (`_router.py`, `_websocket.py`, `procedures.py`, `_negotiation.py`, `_cache.py`) under `framework/routing/`, frontend modules (`vite.py`, `static.py`, `htmx.py`, `fragments.py`, `dev.py`, `inertia/`, `ssr/`) under `framework/frontend/`, realtime (`live.py`, `channels.py`, `realtime_auth.py`) under `framework/realtime/`, and queues (`backends.py`, backends, `_resp.py`, `_sql.py`, `_shm_ops.py`) under `framework/queues/backends/` with `_identity.py` -> `identity.py`. Keep `framework/assets/` at its current path for `framework/_welcome.py`.
  - Remove directory-escaping underscores in `di/`, `params/`, `middleware/` (merging `_pipeline.py` + `_types.py` -> `pipeline.py`), and `security/` (including `_plugin/` -> `plugin/`), while leaving directory-private files (`_welcome.py`, `_openapi_pydantic.py`, `di/_context.py`, `params/{_layers,_multipart}.py`, `queues/_asgi.py`, `security/_refresh_stores.py`, `auth/_common.py`, `inertia/_*.py`, `ssr/_*.py`) and `stores.py` untouched. Update `__file__`-relative parent depth in `framework/frontend/vite.py` (`get_vertebra_client_path`) and `framework/frontend/dev.py` (`_CLIENT_SRC`) with unit test coverage, update `pyproject.toml`[^pyproject] for `framework/di/core.py`, and update `test_import_boundaries.py`[^import-boundaries] Valkey queue path.
- **`R4` `db/` Consolidation, Adapter Driver Merges & `db/cloud/` (`ch03-data`)**:
  - In `db/driver/`, merge `_resp.py` + `_resp_driver.py` -> `resp.py` (moving `_build_valkey_client_config`, `_reject_valkey_url`, `_decode_pubsub_item` to `valkey/core.py` and `_reject_memory_url` to `redis/core.py` when unused by the base)[^driver-resp], rename `_resp_notify.py` -> `resp_notify.py`, merge `_resp_queue.py` + `_resp_queue_scripts.py` -> `resp_queue.py`, merge `_sql_queue.py` + `_queue_rows.py` -> `sql_queue.py`, and split `_gcp.py`[^driver-gcp] across `driver/_common.py` (`hydrate_query_rows`, `leading_verb`, `MUTATING_VERBS`), `driver/_async.py` (`select_rows`), `db/arrow.py` (`ArrowStreamView`, `ArrowArrayView`), and copies in `bigquery/embeddings.py` and `spanner/embeddings.py` (`extract_vector`, `VERTEX_TASK_TYPES`).
  - Move `db/dialer/`[^dialer-init] plus cloud auth modules (`_cloud_auth.py`, `_auth_http.py`, `_aws_auth.py`, `_entra_auth.py`) into `db/cloud/` (`_common.py`, `aws.py`, `azure.py`, `gcp.py` merging `alloydb.py` + `cloudsql.py`), relocating token provider and `AZURE_*_SCOPE` exports from `vertebra.db.driver`[^db-driver-init] to `vertebra.db.cloud`.
  - In `db/adapters/<engine>/`, merge `_base.py`, `_sync.py`, and `_async.py` into `driver.py` in dependency order (base, sync, async) across the 14 non-DataFusion engines (resolving symbol collisions in Postgres, Db2, and DuckDB; leaving `datafusion/driver.py` unchanged; renaming `spanner/_farmhash.py` -> `spanner/farmhash.py`). Rename `db/_staging.py` -> `db/staging.py`, merge `db/_rows.py` into `db/arrow.py`, switch outside `_sync`/`_async` and `dialer._base` callers to package roots, and promote `apply_dialect_metadata` on `vertebra.db.dbapi`[^dbapi-sync] and `cached_pid` on `vertebra.db.driver`[^driver-common].
- **`R5` Support Packages & `msgspec_bridge.rs` (`ch04-support`)**:
  - Consolidate `storage/_store/{sync,async_store,base}.py` into `storage/{_sync,_async,_common}.py`, delete `storage/_store/__init__.py`, ensure `vertebra.storage`[^storage-init] exports every required symbol, and remove leading underscores from `_config.py`, `_files.py`, `_signing.py`, `_streaming.py`, and `_arrow.py`.
  - Rename `testing/_base.py` -> `testing/_common.py`; rename `cache/{_backends,_keys}.py` and merge `cache/_prefix.py` into `cache/keys.py`; rename `utils/serializers/_pydantic.py` -> `utils/serializers/pydantic.py` (updating `src/rs/vertebra-py/src/msgspec_bridge.rs` lines 122, 135, 149[^rust-msgspec-bridge] and running `make dev`); rename `build/_assets.py`, `_config.py`, `_executor.py`, `_import_map.py`, `_npm.py`, `_typecheck.py`, `_test_runner.py` (`testrunner.py`), and `build/codegen/{_metadata,_typescript,_watch}.py`; and switch single external callers (`agent.mcp._cache_index`, `cache`, `cli.ai.models`, `extensions.alchemy.native`) to package roots (`vertebra.cache`, `vertebra.storage`, `vertebra.embeddings`, `vertebra.utils.serializers`[^serializers-init]).
- **`R6` `extensions/` and `agent/` Alignment (`ch05-extensions-agent`)**:
  - Rename `extensions/_web/` -> `extensions/web/`, `extensions/_storage_common.py` -> `extensions/storage_common.py`, `extensions/sqlspec/_adk/` -> `adk/` (with `_adk/_exec.py` -> `adk/_common.py`, a reserved name inside the `sqlspec` extension), `extensions/sqlspec/_driver/` -> `driver/`, `extensions/sqlspec/{_leases,_litestar,_reconcile,_statement}.py` without underscores, `extensions/sqlspec/proxy/{sync,async_driver,base}.py` -> `{_sync,_async,_common}.py`, and `extensions/sqlspec/provider/_base.py` -> `_common.py`. Update `src/py/tests/unit/extensions/test_import_boundaries.py` to match `vertebra.extensions.sqlspec.driver`.
  - Rename `agent/_lazy.py` -> `agent/lazy.py`, `agent/core/_async.py` -> `agent/core/awaitables.py`, `agent/core/{_validation,_stream_host}.py` without underscores, and `agent/mcp/{_catalog_pages,_sse_text}.py` without underscores while keeping `agent/mcp/_core/` (imported only from `agent/mcp/*.py` and its own members) and the rest of `agent/mcp/` flat.
- **`R7` Permanent Import-Boundary AST Tests (`ch06-checks-docs`)**:
  - Add two test functions to `src/py/tests/unit/test_import_boundaries.py`[^import-boundaries] reusing `_iter_imported_targets`:
    1. Underscore-privacy check: scans every import statement (module level, nested, and `TYPE_CHECKING`) in every `.py` file under `src/py/vertebra`. It resolves each imported dotted name that is a module or package in the tree (`from M import n` counts `M` and also `M.n` when `M.n` is a module). For each single-underscore component that resolves to a module or package, the importer must be in that same directory or inside that underscore package itself. `_sync.py`, `_async.py`, `_common.py`, and `_typing.py` may also be imported from anywhere in the same top-level package or same extension under `extensions/`, with `vertebra._typing` restricted to `vertebra/typing.py`.
    2. Upward-import check: skips `src/py/vertebra/__init__.py` and `src/py/vertebra/__main__.py`. It fails on any top-level package importing upward against the layer order (`cli, supervisor` -> `extensions` -> `agent, build, testing` -> `framework, server` -> `cache, embeddings` -> `db` -> `storage, telemetry` -> `utils` -> `typing` and native stubs). Exceptions come from the `(importing module, imported top-level package)` allowlist in the approved layout plan plus `extensions.{alchemy,litestar,sqlspec}.cli` importing `cli` and `supervisor`. It also enforces the neutral `server` boundary (`protocols/`, `routing/`, `offload`, `discovery`, `channels`, `loops`, `gil_audit` never import `framework`, and `framework` imports only those from `server`).
- **`R8` Changelog Old-to-New Import Table (`ch06-checks-docs`)**:
  - Add the complete old-to-new dotted import table under `## Unreleased` in both `CHANGELOG.md`[^changelog-root] and `docs/changelog/index.md`[^changelog-docs], derived directly from the Chapter 01–05 move map.
- **`R9` OKF Knowledge & Review Manifest Updates (`ch06-checks-docs`)**:
  - Update `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`[^layout-pattern] and `.agents/skills/review-core/references/areas.toml`[^areas-toml] to reflect the new module paths.
  - Add `.agents/bundles/knowledge/domains/unreviewed-limitations.md` listing the areas with no limitation review yet (TypeScript client; Rust driver crates; agent provider, UI, and workflow packages; codegen, gRPC, APEX, and the broker extension), linked from `.agents/bundles/knowledge/domains/index.md`, `.agents/bundles/knowledge/index.md`, and `.agents/bundles/index.md`, and linking issues `https://github.com/cofin/vertebra/issues/427`, `https://github.com/cofin/vertebra/issues/428`, `https://github.com/cofin/vertebra/issues/429`, and `https://github.com/cofin/vertebra/issues/430`.
- **`R10` Per-Chapter & Full Verification (`ch01-server`–`ch06-checks-docs`)**:
  - Each chapter ends with zero remaining old paths reported by the rewrite script, `uv run --no-sync ruff check src/py tools`, `uv run --no-sync mypy src/py/vertebra tools`, `uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short`, and the touched package unit test directory (plus `make dev` after Rust string edits in `ch01-server` and `ch04-support`).
  - `ch06-checks-docs` finishes with `make dev`, `make lint`, `make py-test`, `make rs-test`, `make docs`, `make review-check`, and `bb okf validate --strict`.

### Alternatives Considered

| Option | Module Depth | Locality of Change | Adapter / File Count | Verdict |
| --- | --- | --- | --- | --- |
| Directory-scoped underscores + 4 reserved names (`_sync`, `_async`, `_common`, `_typing`), domain subpackages, merged `db/adapters/<engine>/driver.py`, and `db/cloud/`[^dialer-init][^driver-gcp] | High: each package exposes one lazy root (`__init__.py`), adapter `driver.py` encapsulates sync+async, and `db/cloud/` unifies vendor dialers with token providers | Local to moved/merged files, AST-rewritten imports, and 4 Rust string sites[^rust-asgi-finalize][^rust-msgspec-bridge] | 15 uniform adapter packages, 4 `db/cloud/` modules, zero shim files | Selected |
| Keep `_base.py`/`_sync.py`/`_async.py` split in adapters, rename `_base.py` -> `_common.py`, delete `driver.py` re-exports, and create separate `db/auth/` beside `db/dialer/` | Medium: splits vendor credential HTTP helpers from vendor dialers and separates sync/async driver classes across 3 files per adapter | Touches same import graph but preserves separate auth/dialer packages and split adapter files | +39 split driver files and +1 extra `db/auth/` package | Rejected |
| Retain current cross-directory underscore imports and add compatibility re-export shims during staged moves | Low: dual public/private paths obscure module ownership and defeat AST boundary checks[^import-boundaries] | Touches callers twice and doubles export-table surface across package roots | 50+ temporary re-export shims | Rejected |

### Non-Goals

- Behavior changes, performance tuning, or Part B limitation removals (those land in separate follow-up PRs after this layout PR merges).
- Compatibility aliases, deprecated re-export modules, or renaming existing private base classes (`_SyncRESPDriverBase`, `_BaseSqlQueueStore`, `_BaseGCPDialer`).
- Resolving the pre-existing upward-import allowlist entries, reorganizing test directories, splitting `agent/mcp/` beyond its two leaks, splitting `framework/security/` beyond in-place underscore removal, merging Starlette/FastAPI host files, or moving `extensions/grpc` and `extensions/broker`.
- Editing `.agents/bundles/log.md` manually.

### Failure Modes

- **Greedy substring replacement**: Short paths like `_fastpath` or `_resp` matching prefixes of `_fastpath_core` or `_resp_driver` -> mitigated by longest-path-first whole-identifier matching, AST rewriting of `from pkg import _mod` imports, and a zero-old-path assertion after every chapter.
- **Startup regressions or import cycles**: Eager imports inside new subpackages pulling sibling modules -> mitigated by docstring-only `__init__.py` files in new packages and preserving PEP 810/562 lazy exports on existing package roots.
- **Rust PyO3 runtime `ImportError`**: Stale Python module strings inside Rust extensions -> mitigated by editing `finalize.rs`[^rust-asgi-finalize], `mount.rs`[^rust-wsgi-mount], and `main.rs`[^rust-http-main] in `ch01-server` (with `make dev`), and `msgspec_bridge.rs`[^rust-msgspec-bridge] in `ch04-support` alongside `utils/serializers/_pydantic.py` (with `make dev`).
- **Merged driver symbol collisions**: Duplicate definitions in Postgres (`_EXECUTE_DML`, `_FETCH_*`), Db2 (`_wrap_arrow_cursor`), and DuckDB (`_logger`) -> mitigated by dependency-ordered manual merges (`base` -> `sync` -> `async`) that collapse identical definitions and disambiguate differing ones.
- **Stale spec or metadata references**: References in `pyproject.toml`[^pyproject], `Makefile`[^makefile], `external-benchmarks-suite/spec.md`, docs, and `.agents/` -> mitigated by including those directories in the rewrite script pass.

## 3. Documentation & OKF Knowledge Plan

| Target File | Planned Update | Owning Chapter |
| --- | --- | --- |
| `CHANGELOG.md`[^changelog-root] | Add full old-to-new import path table under `## Unreleased` | `ch06-checks-docs` |
| `docs/changelog/index.md`[^changelog-docs] | Add matching old-to-new import path table under `## Unreleased` | `ch06-checks-docs` |
| `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`[^layout-pattern] | Update module layout examples, `sources:` paths, and directory rules to match the reorganized layout | `ch06-checks-docs` |
| `.agents/skills/review-core/references/areas.toml`[^areas-toml] | Update Python review area glob paths to match moved subpackages and `db/cloud/` | `ch06-checks-docs` |
| `.agents/bundles/knowledge/domains/unreviewed-limitations.md` | Create knowledge chapter listing areas without a limitation review and linking issues `#427`–`#430` | `ch06-checks-docs` |
| `.agents/bundles/knowledge/domains/index.md` | Link `unreviewed-limitations.md` | `ch06-checks-docs` |
| `.agents/bundles/knowledge/index.md` | Link `domains/unreviewed-limitations.md` | `ch06-checks-docs` |
| `.agents/bundles/index.md` | Link `knowledge/domains/unreviewed-limitations.md` | `ch06-checks-docs` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter | Expected Task Scope | Verification |
| --- | --- | --- | --- |
| `R1` Move map & AST rewrite script | `ch01-server` | `ch01:t01` | Script dry-run & zero-old-path report |
| `R2` `server/`, `cli/`, `supervisor/`, Rust strings & `make dev` | `ch01-server` | `ch01:t02`–`ch01:t04` | `make dev`, Ruff, Mypy, `test_import_boundaries.py`, `tests/unit/{server,cli,supervisor}` |
| `R3` `framework/` domain subpackages & `pyproject.toml` paths | `ch02-framework` | `ch02:t01`–`ch02:t04` | Ruff, Mypy, `test_import_boundaries.py`, `tests/unit/framework` |
| `R4` `db/driver/`, `db/cloud/`, adapter merges, `apply_dialect_metadata`, `cached_pid` | `ch03-data` | `ch03:t01`–`ch03:t04` | Ruff, Mypy, `test_import_boundaries.py`, `tests/unit/db` |
| `R5` `storage/`, `cache/`, `testing/`, `embeddings/`, `utils/`, `build/`, `msgspec_bridge.rs` | `ch04-support` | `ch04:t01`–`ch04:t02` | `make dev`, Ruff, Mypy, `test_import_boundaries.py`, touched unit suites |
| `R6` `extensions/` and `agent/` moves & merges | `ch05-extensions-agent` | `ch05:t01`–`ch05:t02` | Ruff, Mypy, `test_import_boundaries.py`, `tests/unit/{extensions,agent}` |
| `R7` Underscore-privacy & upward-import AST tests | `ch06-checks-docs` | `ch06:t01` | `uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short` |
| `R8` Changelog old-to-new import table | `ch06-checks-docs` | `ch06:t02` | `make docs` |
| `R9` OKF layout chapter, `unreviewed-limitations.md`, `areas.toml`, index links | `ch06-checks-docs` | `ch06:t03`–`ch06:t04` | `make review-check`, `bb okf validate --strict` |
| `R10` Full verification suite | `ch06-checks-docs` | `ch06:t04` | `make dev`, `make lint`, `make py-test`, `make rs-test`, `make docs`, `make review-check`, `bb okf validate --strict` |

## 5. Implementation Plan

One worker executes the six chapters sequentially on `feat/dunder-stuff` because the rewrite script updates shared files (`src/`, `tools/`, `docs/`, `examples/`, `.agents/`, `.github/`, `pyproject.toml`) in every chapter. Size tasks by hand-written edits (`<= 300` LOC per task, two to four tasks per chapter), not by automated rewrite diffs.

### Chapters

- [x] [c2662fb] `ch01-server` — Create move map and AST rewrite script, move `server/`, `cli/`, and `supervisor/` callers, update `finalize.rs`, `mount.rs`, `main.rs`, and `pyproject.toml`, and rebuild with `make dev` ([`chapters/ch01-server/spec.md`](chapters/ch01-server/spec.md))
- [x] [c2662fb] `ch02-framework` — Reorganize `framework/` into `routing/`, `frontend/`, `realtime/`, and `queues/backends/`, remove leak underscores, merge `middleware/pipeline.py`, and update `__file__`-relative depths in `vite.py` and `dev.py` ([`chapters/ch02-framework/spec.md`](chapters/ch02-framework/spec.md))
- [x] [c2662fb] `ch03-data` — Consolidate `db/driver/` (`resp*`, `sql_queue.py`, split `_gcp.py`), create `db/cloud/` with token providers, merge 14 `db/adapters/<engine>/driver.py` files, and expose `apply_dialect_metadata` and `cached_pid` ([`chapters/ch03-data/spec.md`](chapters/ch03-data/spec.md))
- [x] [c2662fb] `ch04-support` — Consolidate `storage/` (`_sync`, `_async`, `_common`), `cache/` (`keys.py` merge), `testing/_common.py`, `embeddings/`, `utils/serializers/pydantic.py` (with `msgspec_bridge.rs` + `make dev`), and `build/` ([`chapters/ch04-support/spec.md`](chapters/ch04-support/spec.md))
- [x] [c2662fb] `ch05-extensions-agent` — Reorganize `extensions/` (`web/`, `storage_common.py`, `sqlspec/{adk,driver,proxy,_common}`) and `agent/` (`lazy.py`, `core/awaitables.py`, `core/{validation,stream_host}.py`, `mcp/{catalog_pages,sse_text}.py`) ([`chapters/ch05-extensions-agent/spec.md`](chapters/ch05-extensions-agent/spec.md))
- [x] [c2662fb] `ch06-checks-docs` — Add AST boundary tests to `test_import_boundaries.py`, update `CHANGELOG.md` and `docs/changelog/index.md`, update OKF knowledge and `areas.toml`, add `unreviewed-limitations.md`, and run full verification ([`chapters/ch06-checks-docs/spec.md`](chapters/ch06-checks-docs/spec.md))

### Per-Chapter Verification Command

```bash
uv run --no-sync ruff check src/py tools && uv run --no-sync mypy src/py/vertebra tools && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short
```

Add the touched package unit test directory per chapter, run `make dev` in `ch01-server` and `ch04-support`, and run `make dev`, `make lint`, `make py-test`, `make rs-test`, `make docs`, `make review-check`, and `bb okf validate --strict` at the end of `ch06-checks-docs`.

## 6. Current State & Remaining Plan Snapshot

`python-module-layout` is in `status: draft` and `state: planned` (`plan_revision: 2`, `plan_commit: "85a6ab7"`). Root `spec.md`, `chapters/index.md`, all six chapter specs (`ch01-server` through `ch06-checks-docs`, all `planning_status: complete`), and all 20 task worksheets are ready for sequential single-worker execution on `feat/dunder-stuff`.
