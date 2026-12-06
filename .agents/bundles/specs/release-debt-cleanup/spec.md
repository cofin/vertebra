---
type: Spec
flow_id: release-debt-cleanup
title: "Pre-Release Debt Cleanup Across Python, Rust, and TypeScript"
description: "Remove internal over-checking, duplication, dead paths, and low-signal tests, and reorganize every module for readability before the next release."
status: stable
state: planned
has_chapters: true
chapters:
  - ch01-server-runtime
  - ch02-framework
  - ch03-data-plane
  - ch04-db-adapters
  - ch05-sqlspec
  - ch06-host-frameworks
  - ch07-agent
  - ch08-rust-runtime
  - ch09-rust-drivers
  - ch10-tests-data
  - ch11-tests-core
  - ch12-tooling-enforcement
current_chapter: ch01-server-runtime
current_task: "ch01-server-runtime:t20"
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: a75234db
state_revision: 1
last_verified_checkpoint: null
last_reviewed_chapter: null
last_reviewed_commit: null
created_at: "2026-12-06T02:05:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:05:00Z" }
verified: []
tags:
  - cleanup
  - debloat
  - readability
  - python
  - rust
  - typescript
  - tests
sources:
  - id: product-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Naming, layout, and hot-path rules"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
  - id: workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Fast Chapter Gate and Makefile targets"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
  - id: makefile
    resource: Makefile
    title: "Lint and test targets"
  - id: scout-server-cli-utils
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout audit: Server Dispatch, CLI, Build, and Utilities"
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: scout-data-plane
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: scout-sqlspec
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: scout-host-frameworks
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates"
  - id: scout-rust-drivers
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: scout-tests-db-extensions
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit: Database and Extension Tests"
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: scout-ts-tools-checks
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
---

# Pre-Release Debt Cleanup Across Python, Rust, and TypeScript

<!-- truth: start -->
- Validation stays only where untrusted data enters: public API arguments, wire and protocol decode, FFI, optional imports, and host-framework objects. Every internal re-check is deleted.
- Documented public imports and package-level `__all__` names keep working. Private modules and helpers move, merge, and rename freely with no compatibility aliases.
- Every public-surface change is listed in the Owner Approval Register. Its task stays `blocked` until the owner marks that register row approved.
- Low-signal tests are deleted, repeated tests are parametrized, and test files mirror the source package layout.
- Each chapter owns one subsystem and commits behind a fast check under 60 seconds. Hot-path chapters also compare `make bench-micro` before and after.
- The last chapter turns the cleanup into lint rules so the removed patterns cannot return.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Features landed quickly through AI agents and left three kinds of debt. Internal code re-checks values it already owns, the same logic exists in several copies, and many files are too large or badly ordered to read. The objective is a codebase a person can read top to bottom, with less code and unchanged supported behavior.

### 1.2 Upstream Execution Baseline

The baseline is branch `feat/cleanup-v2` at `83450587`. Production Python holds about 261K lines, Python tests 238K, and Rust 320K. Production Python already has zero inline comments, `noqa`, and `type: ignore` markers.

| Signal in `src/py/vertebra` | Count |
| --- | --- |
| `isinstance(` | 3,942 |
| `getattr(` | 2,824 |
| `callable(` | 877 |
| `hasattr(` | 573 |
| `except Exception` | 812 |
| `suppress(` | 495 |
| `cast(` | 791 |
| Module-level private functions | 1,528 |
| Pyright "unnecessary" rule errors when enabled | 320 |

### 1.3 Code Analysis & Interface Summary

Twelve read-only scouts audited one subsystem each. Their reports under `research/` hold the evidence, file and line sites, keep lists, and proposed tasks for each chapter.

| Chapter | Scope | Largest themes | Scout report |
| --- | --- | --- | --- |
| `ch01-server-runtime` | `src/py/vertebra/{server,supervisor,cli,build,utils,telemetry,wasm}/` and root modules | Test-only buffered dispatch path, `vr_cls` threading, probes on native `Request`, 3,657-line `_dispatch.py`, unused utils | [`scout-server-cli-utils.md`](research/scout-server-cli-utils.md)[^scout-server-cli-utils] |
| `ch02-framework` | `src/py/vertebra/framework/` | Request readers typed `Any`, queue `_executor` twin path, security and DI twins, `security.py` and `params.py` splits | [`scout-framework.md`](research/scout-framework.md)[^scout-framework] |
| `ch03-data-plane` | `src/py/vertebra/{cache,storage}/`, `db/{driver,dialer,dbapi}/`, `db/*.py`, `extensions/{broker,sqlalchemy,alchemy}/` | Lease and broker typed `Any`, native-symbol probes with Python fallbacks, cache, storage signing, and cloud-auth splits | [`scout-data-plane.md`](research/scout-data-plane.md)[^scout-data-plane] |
| `ch04-db-adapters` | `src/py/vertebra/db/adapters/` | Sync and async driver twins, Redis and Valkey copies, Python fallbacks behind native codecs, queue helper copies | [`scout-db-adapters.md`](research/scout-db-adapters.md)[^scout-db-adapters] |
| `ch05-sqlspec` | `src/py/vertebra/extensions/sqlspec/` | ADK store twins and per-engine session orchestration, config twins, provider probing, hand-rolled lazy exports | [`scout-sqlspec.md`](research/scout-sqlspec.md)[^scout-sqlspec] |
| `ch06-host-frameworks` | `src/py/vertebra/extensions/{litestar,django,flask,fastapi,starlette,_web,grpc,apex}/` | Unreachable ASGI scope guards, repeated `FastPath` skeletons, lazy host-base binding, host-missing stand-ins | [`scout-host-frameworks.md`](research/scout-host-frameworks.md)[^scout-host-frameworks] |
| `ch07-agent` | `src/py/vertebra/{agent,embeddings}/` | 4,337-line `MCPCore`, untyped handler signatures, `a2a/service.py`, `runtime.py`, and `core/sse.py` splits, repeated await idiom | [`scout-agent.md`](research/scout-agent.md)[^scout-agent] |
| `ch08-rust-runtime` | `src/rs/vertebra-{core,http,py,bundler,storage}/` | Dead `pub` items, wrapper ladders, duplicated crypto helpers, double response encode, oversize `broker.rs`, `gcp_auth.rs`, `db.rs`, `asgi.rs` | [`scout-rust-runtime.md`](research/scout-rust-runtime.md)[^scout-rust-runtime] |
| `ch09-rust-drivers` | `src/rs/vertebra-{postgres,oracle,mysql,spanner,db,resp,mssql,bigquery,sqlite,duckdb,valkey,redis}/` | Postgres response-loop copies and `mark_closed` boilerplate, cross-crate Arrow and cursor glue, Redis and Valkey bindings, oversize files | [`scout-rust-drivers.md`](research/scout-rust-drivers.md)[^scout-rust-drivers] |
| `ch10-tests-data` | `src/py/tests/unit/{db,extensions}/` | Tombstone and structure-pin tests, sync and async twin tests, repeated doubles, per-engine directory layout | [`scout-tests-db-extensions.md`](research/scout-tests-db-extensions.md)[^scout-tests-db-extensions] |
| `ch11-tests-core` | all other directories under `src/py/tests/` | Source scanners and config-pin tests, catch-all files, misplaced files, private coupling | [`scout-tests-other.md`](research/scout-tests-other.md)[^scout-tests-other] |
| `ch12-tooling-enforcement` | `src/ts/vertebra-client/`, `tools/`, `Makefile`, `pyproject.toml`, `.github/workflows/` | Makefile and CI recipe copies, four wheel verifiers, `review_setup.py`, TypeScript `agent/index.ts`, new lint rules | [`scout-ts-tools-checks.md`](research/scout-ts-tools-checks.md)[^scout-ts-tools-checks] |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- [Product and Engineering Guidelines](../../product/product-guidelines.md)[^product-guidelines] define naming, layout, and hot-path rules.
- [Python Module and Class Layout](../../knowledge/patterns/python/module-and-class-layout.md)[^layout-pattern] defines file and class ordering.
- [Project Workflow](../../knowledge/workflow.md)[^workflow] defines the Fast Chapter Gate.
- Project skills `python-framework`, `runtime-ipc`, `http-ingress`, `pyo3-bridge`, `typescript-client`, and the matching `review-*` skills apply per chapter. Their false-positive suppressions stay in force.

### Settled Decisions

| Decision | Outcome |
| --- | --- |
| Check policy | Boundary-only validation. Internal misuse fails with a natural Python or Rust error. |
| Restructuring | Public surface stable, private surface free. No compatibility aliases. |
| Public changes | Each one needs explicit owner approval through the register in section 2. |
| End-user utilities | Preserve documented and user-facing utilities (`vertebra.utils` toolkits, plugin hooks, `EmailService.send`, `RateLimitGuard` introspection, `PlanTree`/`WorkflowEngine`/`ToolAnnotations`/`MCPSkillsConfig`/`SkillController`, `ModelProvider`) even when internal code does not call them. |
| Sync/async naming | Sync-only and async-only classes use regular unsuffixed names; classes exposing both variants suffix both (`_sync` and `_async`) with no unsuffixed alias. |
| Tests | Prune low-signal tests and reorganize files while preserving import-boundary and release-security gates. Line coverage may drop where only removed branches were covered. |
| Sync and async twins | Share members that perform no I/O through a common base. No code generation and no thread offload. |
| Spec ordering | `release-debt-cleanup` executes first; `native-drivers-expansion` (`plan_revision: 4`) targets the post-cleanup foundations. |

## 2. Requirements, Concrete Contracts & Architecture

### Shared Cross-Chapter Requirements

- **R1 Boundary-only checks.** Delete `isinstance`, `hasattr`, `getattr` with default, `callable`, and `inspect.isawaitable` guards on values whose type our own code produces or our own stubs declare. Replace `Any` annotations on our own types with the real type.
- **R2 No swallowed errors.** Remove `except Exception` and `suppress(Exception)` around our own code unless the block is cancellation-safe cleanup, a user-callback boundary, or an auth path that fails closed.
- **R3 One implementation.** Collapse verbatim and near-verbatim copies into one shared helper or base. Keep explicit duplication where merging needs flags or condition-heavy generics.
- **R4 Dead code removal.** Delete symbols, branches, flags, and modules with no production caller. Prove each with a repo-wide `git grep -n -F` plus `__all__`, config, docs, and dynamic-dispatch checks.
- **R5 Readable files.** Order every module as docstring, imports, `TYPE_CHECKING`, `__all__`, public, private. Order classes as slots, `__init__`, properties, public, private. Move single-class module helpers onto the class.
- **R6 File size.** Split files named in a scout report along the seams it lists. A split is a pure move in its own task, after the logic cuts for that file.
- **R7 Test signal.** Delete tombstone, structure-pin, existence-only, and config-pin tests. Parametrize twins. Mirror `src/py/vertebra/<pkg>/<module>.py` as `tests/unit/<pkg>/test_<module>.py`.
- **R8 Enforcement.** Enable the lint rules in chapter 12 so R1, R2, and R4 are checked by `make lint-all`.
- **R10 Scope ownership.** A chapter edits files outside its scope only for the callers of a change it makes. The worksheet names each such file, and the owning chapter leaves that edit alone.
- **R9 Docs in step.** Every moved path, removed name, and changed rule updates `docs/**`, `CHANGELOG.md`, `AGENTS.md`, and `.agents/bundles/knowledge/**` in the same chapter.

### Classification Contract

Every cut in a worksheet carries one class from the scout report.

| Class | Meaning | Execution rule |
| --- | --- | --- |
| `equivalent` | No observable change for supported callers | Apply when the chapter check passes. |
| `behavior_change`, internal | Changes only tests, doubles, or private callers | Apply; rewrite the affected tests onto real types. |
| `behavior_change`, public | Changes a documented name, argument, return value, error, or fallback | Own task in `state: blocked` citing its register row. |

### Owner Approval Register

A task that implements a row stays `blocked` until this table shows `approved`. A `declined` row turns its task into `deferred` with `deferred_by: "user"`.

| ID | Chapter | Public change | Recommendation | Status |
| --- | --- | --- | --- | --- |
| PA-01 | ch01 | Remove `dispatch_batch(async_mode=False)` and the `vr_cls` parameter in `server/`, `framework/_exceptions.py`, and `framework/problem_details.py` | Approve | approved |
| PA-02 | ch01 | Make `ExceptionDispatchContext` the only internal carrier of the error handler; the `Worker(error_handler=...)` and `run_worker(error_handler=...)` keywords stay | Approve | approved |
| PA-03 | ch01 | Delete `utils/deprecation.py` and 14 internal/port-over symbols (`config_tools`, `type_guards`, `type_converters`, `module_loader`); preserve all end-user utility toolkits (`uuids`, `correlation`, `dispatch`, `SingletonMeta`, `get_config_val*`, `is_schema*`, `is_readable`, `ensure_numpy`/`pandas`, `module_to_os_path`, live callers `find_pyproject_toml` and `extract_dataclass_fields`) | Approve (scoped) | approved |
| PA-04 | ch01, ch02 | Server protocol adapters (`AsgiRunner`, `RsgiAdapter`, `WsgiAdapter`), dispatch, and framework request readers accept only the native `Request`; drop `request.principal` and upload-hook attribute probes | Approve | approved |
| PA-05 | ch02 | Remove queue `executor=` argument and `*QueueExecutor` protocols | Approve | approved |
| PA-06 | ch02 | Remove `enable_iap`, `refill_rate_per_sec`, and `Native*` import aliases; keep `EmailService.send` (documented in `docs/usage/queues-and-realtime.md`) | Approve (scoped) | approved |
| PA-07 | ch02, ch08 | Remove the pure-Python `RateLimiter` (including Flask/Starlette re-exports) and the Python shadow bucket inside `RateLimitGuard`; `SecurityPlugin.rate_limiter` returns `RateLimitGuard`; keep `RateLimitGuard.remaining` and `reset_after` backed by native Rust `RateLimiter` methods added in `ch08:t25`; keys past `max_keys` follow the Rust limiter's eviction | Approve (scoped) | approved |
| PA-08 | ch02 | Corrupt queue payloads and native SigV4 failures raise instead of degrading | Approve | approved |
| PA-09 | ch03, ch05 | Lease sources must satisfy `SyncBrokerLeaseSource`/`AsyncBrokerLeaseSource`; other duck-typed brokers are rejected | Approve | approved |
| PA-10 | ch03, ch04 | Native extensions are mandatory for `vertebra.db`: delete the Python fallbacks behind native-symbol probes (RESP CRC16 and redirect parsing while keeping optional `native_module` default on `vertebra.db.driver`, dialer keypair and AlloyDB protobuf, Oracle, MSSQL, MySQL, and Postgres codecs, DuckDB `bootstrap_statements`, and the Postgres and MySQL GCP token-cache path) and the unused `bits` parameter of `generate_ephemeral_keypair` | Approve | approved |
| PA-11 | ch04 | Remove `pgbouncer_mode` and `to_redis_config`; apply the sync/async naming rule (sync-only and async-only classes use unsuffixed names; mixed classes use explicit `_sync` and `_async` with no unsuffixed alias), renaming `MySQLConfig.parse_dsn_params` to `parse_dsn_params_sync` and `AsyncOracleDriver.exec_returning_async` to `exec_returning`. The `PostgreSQL*` class spelling stays | Approve | approved |
| PA-12 | ch05 | Narrow `SQLSpec*Provider(upstream=...)` to SQLSpec configs and drivers | Approve | approved |
| PA-13 | ch05 | Strict rollback and reset cleanup on every engine | Approve | approved |
| PA-14 | ch05 | Drop duplicate root re-exports of adapter names in `extensions/sqlspec/__init__.py` | Decline; keep names, switch to `lazy_exports` | declined |
| PA-15 | ch06 | Remove host-not-installed stand-in classes from host-framework extensions and bind eager subclasses through `_web/host_bind.py` | Approve | approved |
| PA-16 | ch06 | Rename mixed `get_sync`/`aget` store and cache methods to the `Sync*`/`Async*` class split | Decline; avoids `starlette/store.py` `SyncCacheStore` collision and preserves Flask async views | declined |
| PA-17 | ch06 | Unify Flask fast-path status lines, query string, and headers with the Django path | Approve | approved |
| PA-18 | ch07 | Move `GoogleGenAIProvider`, `ConfirmationGate`, `ConfirmationTicket`, `ConfirmationCapacityError`, `A2AConfig`, `PushNotificationDispatcher`, and `CacheA2ATaskStore` to new modules with package-level names kept | Approve | approved |
| PA-19 | ch07 | Session stores take one typed backend each (async SQLSpec driver, `AsyncObjectStore`) and remove the broken `SQLSpecSessionStore(adk_store=...)` parameter; preserve all six end-user public methods (`PlanTree.mark_failed`/`mark_skipped`, `WorkflowEngine.to_checkpoint`, `ToolAnnotations.to_webmcp_dict`, `MCPSkillsConfig.resolved_paths`, `SkillController.get_guard_chain`) and wire `webmcp.py`/`skills.py` to use them | Approve (scoped) | approved |
| PA-20 | ch07 | Replace the `Embedder()` factory constructor and `*_sync` embedder twins | Decline for this release | declined |
| PA-21 | ch08 | `submit_raw_response` stops returning the second encoded frame and generalizes `encode_headers_compact` to avoid intermediate `Vec<u8>` allocations | Approve | approved |
| PA-22 | ch08, ch09 | One mutex-poison policy: recover everywhere with the inline `unwrap_or_else(PoisonError::into_inner)` form (runtime crates and `vertebra-postgres`) | Approve | approved |
| PA-23 | ch08 | Remove the header-v1 detection branch and rename `_NativeBatchLoopCallback` | Approve | approved |
| PA-24 | ch09 | Share Redis and Valkey binding bodies; keep each Python signature | Approve | approved |
| PA-25 | ch09 | Put `MySQLWireTestServer` behind a Cargo feature enabled in dev builds | Approve | approved |
| PA-26 | ch10, ch11 | Delete brittle source-text and config-pin tests (style/tombstone scanners, Makefile text pins, `pyproject.toml` and docs-config pins) while preserving import-boundary gates (`test_sqlspec_package_uses_public_driver_and_result_seams`) and release/relocatability/CI-semantics checks (`test_release_workflow_guards_sdist_pypi_and_git_pins`, `test_build_rs_and_maturin_wheel_include_for_relocatable_server`, `test_ci_jobs_behind_build_native_state_their_own_status_check`, `test_ci_matrix_jobs_restore_the_uv_cache_that_build_native_saves`) | Approve (scoped) | approved |
| PA-27 | ch12 | `make py-test` stops rebuilding extensions and running stubtest; `make check` runs `dev`, `lint` (single stubtest), `rs-test`, `ts-test`, and `coverage` (single pytest run) | Approve | approved |
| PA-28 | ch12 | Enable `BLE001`, complexity ratchets, and Pyright "unnecessary" rules repo-wide as errors (fixing `Makefile` `pyright` invocation to cover `tools/`) | Approve | approved |
| PA-29 | ch01 | Remove the `cli/theme.py` startup and shutdown block registry (`register_startup_block`, `register_shutdown_block`) | Decline; active third-party plugin hook rendered by `cli/banner/renderer.py` | declined |
| PA-30 | ch02 | Move documented `queues.base.QueueService` and `MemoryQueueBackend` to `queues.service` and `queues.memory`, with `vertebra.framework.queues` names kept | Approve | approved |
| PA-31 | ch04 | BigQuery and Spanner `hydrate_query_rows` and Redis and Valkey payload hydration raise instead of swallowing the first error | Approve | approved |
| PA-32 | ch04 | Remove the unused `redis_hash_slot` and `valkey_hash_slot` adapter exports (native stubs and `db/driver/_resp.py` keep them) | Approve | approved |
| PA-34 | ch07 | Declare `model`, `replay_key`, `provider_name`, and `operation` on the `ModelProvider` protocol | Decline; bundled providers omit `operation` and `ModelProvider` is a public user-extension protocol | declined |
| PA-35 | ch07 | Move `CacheSseStreamBroker` to `agent/core/sse_cache.py` and rename `agent/mcp/bridge.py` to `agent/mcp/stdio_bridge.py` | Approve | approved |
| PA-36 | ch08 | Delete crate-internal Rust `pub` items that have no caller but are named in knowledge chapters (`recv_view`, `recv_view_timeout`, `recv_timeout_with`, `run_with_collector`, `AsyncLogCore::spawn_stdout`, `SpanRecord`, `TieredRingSet::select_ring`) | Approve | approved |
| PA-37 | ch12 | Enable `TRY004`: type-check failures raise `TypeError` where they raise `ValueError` today | Decline; leave `TRY004` off | declined |

### Caller to Collaborator Map

`Worker._process_batch` -> `partition_batch` -> `HandlerSpec` invoker -> framework `params`, `di`, `security` -> native `Request` and `Response`. Chapters 1, 2, and 6 remove guards along this path, so they share one rule: the request object is the native `Request` from `vertebra._vertebra`.

Adapters and SQLSpec drivers -> `db/driver/_common.py` lease plan -> `SyncSHMBrokerTransport`/`AsyncSHMBrokerTransport` -> native `LeaseBroker`. Chapters 3, 4, and 5 remove guards along this path, so chapter 3 types the lease seam first.

### Edge Cases & Failure Modes

| Case | Required handling |
| --- | --- |
| A test passes a `SimpleNamespace` or partial fake where a guard is removed | Rewrite the test onto the real type or the chapter's shared double. Never keep the guard for the test. |
| A removed guard was the only caller of a fallback | Delete the fallback and its tests in the same task. |
| A "dead" symbol appears in docs or a knowledge chapter | Treat it as public; add a register row and block the task. |
| A split moves a class out of a documented module | The documented module imports the class back so its `__all__` is unchanged. That import is not a compatibility alias. |
| A register row is declined | Its task becomes `deferred` with `deferred_by: "user"`. A deferred dependency counts as satisfied for the tasks behind it. |
| Tests fail before any edit with keyword-argument `TypeError` from native classes | The installed extensions are stale. Run `make dev`, then record the baseline. |
| A split changes import order and creates a cycle | Keep the type import under `TYPE_CHECKING`; do not add function-local imports. |
| A shared helper would add a call frame on a per-request or per-query path | Keep the inline form and record it in the worksheet. |
| A hot-path benchmark regresses beyond the `make bench-check` threshold | Revert that task's commit and mark the task `blocked` with the measurement. |
| Rust route hashing or ring orderings look duplicated | Leave them; they are parity and safety invariants. |

### Acceptance Scenarios

- `make lint-all` passes with the chapter 12 rules enabled and zero inline ignores. Config `per-file-ignores` are allowed only for files that own a banned API or a flagged construct this spec keeps (such as the annotation `eval` in `framework/di/_core.py`), modules whose lazy `__getattr__` imports are their purpose, and test-wide or tools-wide exemptions that match the scope of the scanner a rule replaces.
- `make check` passes at `/flow:finish`.
- `make bench-check` against a baseline recorded before chapter 1 shows no regression beyond threshold.
- Every file listed for splitting in a scout report is below its listed size or has a recorded keep reason.
- `git grep` finds none of the removed names outside `CHANGELOG.md`.

### Alternatives Considered

- **One pass per pattern across the repo.** Rejected: every commit would touch every subsystem and no check would stay under 60 seconds.
- **Code generation for sync and async twins.** Rejected: it adds a build step and hides the code a reader opens.
- **Equivalent-only cuts.** Rejected by the owner: it leaves most of the over-checking in place.

### Non-Goals / Out-of-Scope

- New features, new public API (except exposing `remaining()`/`reset_after()` on native `RateLimiter` in `ch08:t25` to preserve `RateLimitGuard`'s existing public introspection without a Python shadow bucket), and speculative micro-optimizations outside hot paths already touched by cleanup tasks.
- Implementing `native-drivers-expansion`, which targets the post-cleanup codebase after this spec finishes.
- A Rust port of FarmHash for Spanner enqueue.
- Running `review_setup validate` in CI.
- Replacing `context.metadata["mcp_*"]` request state in `MCPCore`.
- A shared dialect-aware SQL lexer across Rust driver crates.
- Typed error enums replacing `Result<_, String>` in Rust.
- Splitting tests whose names contain `_and_` into single-subject tests.

### Failure Modes / Invariants

- FNV-1a route hashing stays identical in `routing.rs` and `_router.py`.
- SHM layout asserts, `SAFETY` comments, and ring orderings stay untouched.
- Exact-type fast paths such as `type(data) is bytes` stay.
- `except BaseException` blocks that roll back and re-raise stay.
- The 13-extension stubtest gate passes after every Rust or `.pyi` change.
- Wheel isolation holds: nothing moved into `vertebra-db` pulls Arrow into the Redis or Valkey wheels.

## 3. Documentation & OKF Knowledge Plan

`[0/12 files documented]`

| Target | Owner | Change |
| --- | --- | --- |
| `CHANGELOG.md` | Each chapter | One entry per approved register row and per moved public module. |
| `docs/reference/**` and `docs/usage/**` | ch01 to ch07 | Update mkdocstrings paths and remove deleted names. |
| `AGENTS.md` | ch12 | Sync Makefile target descriptions and add the boundary-only check rule. |
| `.agents/bundles/product/product-guidelines.md` | ch12 | Add the boundary-only validation rule and the approval rule for public changes. |
| `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` | ch01 | Remove references to deleted dispatch helpers. |
| `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md` | ch01 | Remove deleted utils. |
| `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` | ch10, ch11 | New test layout and paths. |
| `.agents/bundles/knowledge/workflow.md` | ch12 | New lint rules and Makefile composition. |
| `.agents/skills/review-core/references/checklist.md` | ch12 | Add over-check and swallowed-error items. |
| `.agents/bundles/knowledge/domains/{data,storage,extensions}/**` | ch03, ch04, ch05, ch06, ch09 | Repoint sources and names changed by splits and removals. |
| `.agents/bundles/knowledge/domains/{framework,agent,server}/**` | ch01, ch02, ch07 | Repoint sources and names changed by splits and removals. |
| `.agents/bundles/knowledge/architecture/**` and `patterns/rust/**` | ch08 | Repoint sources away from split Rust files. |

## 4. Requirement-to-Task Traceability Matrix

Chapter specs map each requirement to task ids. This table maps requirements to chapters.

| Requirement | Chapters |
| --- | --- |
| R1 | ch01 to ch07, ch12 (tools) |
| R2 | ch01 to ch07, ch12 (tools) |
| R3 | ch01 to ch09, ch12 |
| R4 | ch01 to ch09 |
| R5 | ch01 to ch07 |
| R6 | ch01 to ch09, ch12 |
| R7 | ch10, ch11, ch12 (TypeScript tests) |
| R8 | ch12 |
| R9 | every chapter |
| R10 | every chapter |

## 5. Implementation Plan

- [ ] ch01-server-runtime — Server Dispatch, CLI, Build, and Utilities ([chapters/ch01-server-runtime/spec.md](chapters/ch01-server-runtime/spec.md))
- [ ] ch02-framework — Framework Package ([chapters/ch02-framework/spec.md](chapters/ch02-framework/spec.md))
- [ ] ch03-data-plane — Broker, Drivers, Dialers, Cache, and Storage ([chapters/ch03-data-plane/spec.md](chapters/ch03-data-plane/spec.md))
- [ ] ch04-db-adapters — Database Adapters ([chapters/ch04-db-adapters/spec.md](chapters/ch04-db-adapters/spec.md))
- [ ] ch05-sqlspec — SQLSpec Extension ([chapters/ch05-sqlspec/spec.md](chapters/ch05-sqlspec/spec.md))
- [ ] ch06-host-frameworks — Host-Framework Extensions ([chapters/ch06-host-frameworks/spec.md](chapters/ch06-host-frameworks/spec.md))
- [ ] ch07-agent — Agent and Embeddings ([chapters/ch07-agent/spec.md](chapters/ch07-agent/spec.md))
- [ ] ch08-rust-runtime — Rust Runtime Crates ([chapters/ch08-rust-runtime/spec.md](chapters/ch08-rust-runtime/spec.md))
- [ ] ch09-rust-drivers — Rust Driver Crates ([chapters/ch09-rust-drivers/spec.md](chapters/ch09-rust-drivers/spec.md))
- [ ] ch10-tests-data — Database and Extension Tests ([chapters/ch10-tests-data/spec.md](chapters/ch10-tests-data/spec.md))
- [ ] ch11-tests-core — Core, Agent, and Integration Tests ([chapters/ch11-tests-core/spec.md](chapters/ch11-tests-core/spec.md))
- [ ] ch12-tooling-enforcement — TypeScript Client, Tools, and Lint Enforcement ([chapters/ch12-tooling-enforcement/spec.md](chapters/ch12-tooling-enforcement/spec.md))

### Cross-Chapter Ordering

| Shared surface | Owner | Rule for the other chapter |
| --- | --- | --- |
| `vr_cls` in `framework/_exceptions.py` and `framework/problem_details.py` | ch01 (PA-01) | ch02 leaves these parameters to ch01. |
| Rate-limit and compat-name callers in `extensions/{django,litestar,flask,starlette}` | ch02 (PA-06, PA-07) | ch06 runs after ch02 and does not plan the same edits. |
| `vertebra.cache._sync._parse_url_scheme` | ch03 | ch03 renames it to `parse_url_scheme` and updates the two agent imports; ch07 leaves them alone. |
| `farm_fingerprint64` | ch04 (`spanner/_farmhash.py`) | ch05 deletes its copy and imports this one. |
| `submit_raw_response` callers in `server/_asgi/_runner.py`, `_vertebra.pyi`, and their tests | ch08 (PA-21) | `ch08` depends on `ch01`, so `ch01:t18` lands before `ch08:t20` edits `_runner.py`. |
| Native `RateLimiter.remaining`/`reset_after` (`vertebra-py/src/telemetry.rs`, `_vertebra.pyi`) | ch08 (`t25`, PA-07) | `ch02` depends on `ch08` so `ch02:t11` delegates `RateLimitGuard.remaining`/`reset_after` to the native methods and deletes the Python shadow bucket. |
| `cli/ai.py` import of the MCP stdio bridge | ch07 (PA-35) | ch01 leaves that import alone. |
| `gcp_auth::current_unix_ms` import in `vertebra-postgres` | ch08 (`t07`) | `ch09` depends on `ch08`, so `ch08:t07` updates `cloud/material.rs` before `ch09:t02` runs. |
| MySQL `test-server` feature in `Makefile`, `tools/scripts/build_ci_wheels.py`, and the packaging test | ch09 (PA-25) | ch11 and ch12 keep the feature flag when they move or rewrite those files. |
| Test files moved between `unit/{db,extensions}` and other test directories | ch10 first, then ch11 | ch11 depends on ch10. |
| Scanner tests replaced by lint rules | ch11 collects them in `unit/test_import_boundaries.py` | ch12 deletes each one in the task that enables its rule. |
| Makefile engine test targets | ch10 points them at directories | ch12 keeps directory targets. |
| Files ch10 creates in ch11 directories (`framework/test_channels.py`, `framework/test_vite_and_docs_portal.py`, `server/test_lanes.py`, `build/codegen/test_codegen_suite.py`, `extensions/litestar/__init__.py`) | ch10 creates | ch11 appends to them and never recreates them. |
| Import-boundary gates (cross-package import bans, no thread offload in adapters, Cargo dependency isolation) | permanent tests | No chapter deletes them; only the `schema_components`, function-scoped-import, and `eval` scanners give way to lint rules. |
| ch12 worksheets | written against the post-ch10 and post-ch11 test layout | ch12 names moved test files by their new paths. |
| `native-drivers-expansion` test and tool paths | ch10, ch11, ch12 | Each updates the references its own moves break. |

### Blocked Tasks and Chapter Order

- Inside a chapter, tasks that need no approval run first. Blocked tasks sit at the end of each same-file chain.
- A chapter dependency is met when the earlier chapter's unblocked tasks are complete. Blocked tasks waiting on a register row do not hold later chapters.
- Underscore-prefixed names in a module `__all__` are private. Removing them needs no register row unless user docs name them.

### Chapter Authoring Rules

- Each task lists exact `files:` and `tests:` and keeps logic cuts separate from pure moves.
- Tasks in one chapter that touch the same file run in sequence through `depends_on`.
- A task that deletes a guard also deletes or rewrites the tests of that guard.
- Layout reorder tasks run last in each chapter.

### Verification Commands

Before the first task, run `make dev` so the installed extensions match the source, then run chapter 1 task `t20`, which adds the dispatch micro-benchmark cases and records `make bench-baseline NAME=pre-cleanup` as its last step. Chapter 12 keeps those cases. Rust hot-path tasks in chapters 8 and 9 also compare `make rs-bench` and `make postgres-bench-check` at finish.

```bash
make lint-py
uv run --no-sync pytest <chapter test files> -q --tb=short
cargo test --manifest-path src/rs/Cargo.toml -p <crate>
make ts-test
```

### Chapter / Phase Recovery Checkpoint

Each chapter spec names its own check under 60 seconds: `make lint-py` or `cargo check -p <crate>` plus the targeted test files for its tasks. Full suites run only at `/flow:finish`.

## 6. Current State & Remaining Plan Snapshot

All twelve chapters are planned (`plan_revision: 2`, `plan_commit: a75234db`) with 317 concrete task worksheets (311 `pending`, 0 `blocked`, 6 `deferred`), zero unaudited placeholder sweeps, and zero open Owner Approval Register rows. The owner approved 30 register rows (including scoped approvals for PA-03, PA-06, PA-07, PA-11, PA-19, PA-26, and full approval for PA-27) and declined 6 (PA-14, PA-16, PA-20, PA-29, PA-34, PA-37), leaving `ch01:t14`, `ch05:t33`, `ch06:t24`, `ch07:t09`, `ch07:t22`, and `ch12:t31` deferred with `deferred_by: "user"`. Execution begins with `ch01-server-runtime:t20` to record the `pre-cleanup` micro-benchmark and Criterion baseline before any chapter edits production code; after `t20`, `ch01-server-runtime`, `ch03-data-plane`, and `ch07-agent` proceed in parallel, followed by `ch08-rust-runtime` (after `ch01`), `ch02-framework` (after `ch01` and `ch08`), and `ch09-rust-drivers` (after `ch08`).

Provenance: [^pyproject], [^makefile].

[^product-guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Fast Chapter Gate and Makefile targets.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^makefile]: `Makefile` — Lint and test targets.
[^scout-server-cli-utils]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout audit: Server Dispatch, CLI, Build, and Utilities.
[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^scout-data-plane]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^scout-sqlspec]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^scout-host-frameworks]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates.
[^scout-rust-drivers]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^scout-tests-db-extensions]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit: Database and Extension Tests.
[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^scout-ts-tools-checks]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
