---
type: Guide
title: Vertebra Product and Engineering Guidelines
description: Engineering invariants, domain naming rules, deep-module seam design, zero-copy hot-path standards, and code quality conventions across Python, Rust, and TypeScript.
status: stable
tags: [guidelines, conventions, performance, naming, architecture]
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-learn
    at: "2026-12-10T22:36:00Z"
    commit: 045964f1
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: json-codec
    resource: repo:src/py/vertebra/utils/serializers/_json.py
    title: JSON encoding and typed decoding
  - id: gc-bases
    resource: repo:src/py/vertebra/_typing.py::BaseStruct
    title: Struct bases and garbage collection
  - id: wire-events
    resource: repo:src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge
    title: Embedded sinks and SHM discovery events
  - id: src-init-py
    resource: repo:src/py/vertebra/__init__.py
    title: "Python implementation module (src/py/vertebra/__init__.py)"
  - id: src-server-dispatch-py
    resource: repo:src/py/vertebra/server/dispatch/batch.py
    title: "Python implementation module (src/py/vertebra/server/dispatch/batch.py)"
  - id: src-server-asgi-runner-py
    resource: repo:src/py/vertebra/server/protocols/asgi/runner.py
    title: "Python implementation module (src/py/vertebra/server/protocols/asgi/runner.py)"
  - id: src-framework-router-py
    resource: repo:src/py/vertebra/framework/routing/router.py
    title: "Python implementation module (src/py/vertebra/framework/routing/router.py)"
  - id: src-utils-serializers-py
    resource: repo:src/py/vertebra/utils/serializers/__init__.py
    title: "Python implementation module (src/py/vertebra/utils/serializers/__init__.py)"
  - id: src-typing-py
    resource: repo:src/py/vertebra/typing.py
    title: "Python implementation module (src/py/vertebra/typing.py)"
  - id: src-typing-py-2
    resource: repo:src/py/vertebra/_typing.py
    title: "Python implementation module (src/py/vertebra/_typing.py)"
  - id: src-vertebra-core-src-channel-rs
    resource: repo:src/rs/vertebra-core/src/channel/mod.rs
    title: "Rust implementation module (src/rs/vertebra-core/src/channel/mod.rs)"
  - id: src-vertebra-http-src-lib-rs
    resource: repo:src/rs/vertebra-http/src/lib.rs
    title: "Rust implementation module (src/rs/vertebra-http/src/lib.rs)"
  - id: src-src-index-ts
    resource: repo:src/ts/vertebra-client/src/index.ts
    title: "TypeScript client module (src/ts/vertebra-client/src/index.ts)"
  - id: src-review-validator
    resource: repo:tools/scripts/review_setup/validator.py
    title: "PY-07 naming enforcement in make review-check"
---

# Vertebra Product and Engineering Guidelines

<!-- truth: start -->
- **Clean-Break Domain Naming (`PY-07`)**: Name symbols across Python, Rust, and TypeScript after their domain role (`App`, `Router`, `Request`, `LeaseBroker`, `SyncObjectStore`, `HttpClient`) without `Vertebra*` or `Native*` prefixes (`VertebraError`, host-framework `VertebraPlugin`/`VertebraConfig`/`VertebraAppConfig`, and CLI `VertebraEnv`/`VertebraGroup`/`VertebraExtensionGroup` are the sole exceptions) and with zero backward-compatibility `X = Y` aliases.
- **Deep Modules & Seam Classification**: Expose compact public interfaces that hide IPC, FFI, and wire-framing internals. Classify test dependencies into `In-process`, `Local-substitutable`, `Remote-owned`, and `External boundary`.
- Use `vertebra.utils.serializers` for JSON and `msgspec_bridge/` for native DTO hydration. Release the GIL with `py.detach` before blocking on I/O.
- **Python Layout & Zero Inline Comments (`PY-01`, `PY-02`, `PY-06`, `PY-08`)**: No inline `#` comments in Python files (use Google-style docstrings); top-level grouped imports; public `vertebra.typing` facade; cached `vertebra.utils.module_loader`; PEP 810 `__lazy_modules__` + PEP 562 `__getattr__`.
- **Public-Seam Vertical-Slice TDD & Cold-Reader Docs**: Ship vertical slices with observable public-seam tests in canonical test files; keep `docs/` conceptual (`4–6` node Mermaid diagrams, `pymdownx.tabbed` install blocks, zero contributor `make` commands in user docs).
- **Boundary-Only Validation & Public-Surface Approval (`PY-13`, `PY-14`)**: Validate only at untrusted boundaries (public API arguments, wire/protocol decode, FFI, optional imports, and host-framework objects); internal re-checks fail `make lint-all`. Public-surface changes require an approved register row before execution.
- **Compact CLI Surface (`PY-15`)**: Reuse top-level `vtb` verbs (`run`, `dev`, `build`, `doctor`, `routes`, `schema`, `shell`, `convert`) via flags before adding any new command; ban single-command subgroups and per-framework top-level groups.
- **Polyglot Router Parity & Git Discipline (`HTTP-10`)**: Keep FNV-1a route hashing identical between Rust (`vertebra-core/src/router.rs`) and Python (`_router.py`), and land all changes on dedicated branches via signed conventional commits (`commit.gpgsign=true`).
- Quote individual forward references. Python modules omit `from __future__ import annotations`.
<!-- truth: end -->

## 1. Domain Naming Without Aliases

Public and internal symbols across Python, Rust, and TypeScript name *what* the domain concept is, without brand prefixes or implementation suffixes:

- **Domain-Role Names**: Core framework (`App`, `Controller`, `Router`, `Route`, `Procedure`), server/FFI (`Request`, `Response`, `AsgiScope`, `RsgiAdapter`, `WsgiAdapter`, `EventLoopPool`), frontend (`Bundler`, `SourceWatcher`, `SSRPool`, `BuildOrchestrator`, `HttpClient`), storage/data (`SyncObjectStore`, `AsyncObjectStore`, `LeaseBroker`, `ArrowCursor`, `SyncPostgreSQLDialect`, `SyncCloudSQLDialer`), and platform (`WorkerRunner`, `LaneConfig`, `LogSink`, `TraceContext`, `ZPagesRegistry`).
- **Sync/Async Split Convention**: Classes split across execution modes use explicit leading `Sync*` and `Async*` prefixes with un-suffixed method names (`put`, `get`, `execute`, `render`, `connect`) and zero mixed `*_async` methods. The only exceptions are upstream-imposed SQLSpec naming (`<Engine>SyncConfig`/`<Engine>AsyncConfig`, `<Engine>SyncDriver`/`<Engine>AsyncDriver`, `SQLSpecSyncProvider`/`SQLSpecAsyncProvider`) and upstream Advanced Alchemy / SQLSpec `ObjectStoreBackend` protocol adapters.
- **No Compatibility Shims**: Do not reintroduce removed `Vertebra*`, `Native*`, or host-prefixed aliases (`VertebraApp`, `NativeRouter`, `VertebraClient`, `LitestarPlugin`, `PostgresVtbDialect`, `NativeLeaseBroker`, etc.). [`tools/scripts/review_setup/validator.py`](../../../tools/scripts/review_setup/validator.py) (`make review-check`) is the sole `PY-07` naming enforcer, while [`alchemy/test_exports.py`](../../../src/py/tests/unit/extensions/alchemy/test_exports.py) verifies canonical public exports.
- **Implementation-Free Names**: Name the role, not the library, technique, or binding layer behind it. Avoid codec names (`Msgspec*`), optimization techniques (`FastPath`, `Pushdown*`, `ZeroCopy*`), public shared-memory prefixes (`Shm*`/`SHM*`), `*Shim`, binding markers (`_Rust*`, `Py*`, `py_*`), and brand suffixes (`*_vtb`, `AsyncAdapt_vertebra_*`); current names include `DirectRouteDispatcher`, `DatabaseEmbedder`, `SharedCache`, `StructuredView`, and `JSONRenderer`. The validator rejects `Vertebra*`, `*Vtb*`, `Native*`, public `Shm*`/`SHM*`, `ZeroCopy*`, `*_vtb`, and `AsyncAdapt_vertebra_*` classes, top-level `py_*` functions in `.pyi` stubs, and aliases of forbidden names; `SHMAllocationPolicy` and `ZeroCopySendResponse` (the ASGI `http.response.zerocopysend` extension) are its only allowlisted exceptions [^src-review-validator].
- **Backing Kind First**: Store and backend classes lead with the backing kind (`MemoryPasskeyStore`, `KVRateLimitStore`, `KVSessionStore`, `MemoryRefreshTokenStore`, `KVRefreshTokenStore`).
- **Cross-SDK Acronyms**: Public protocol acronyms stay upper case in Python, PyO3 stubs, and TypeScript (`MCPClient`, `A2AClient`, `MCPCallOptions`, `SyncDB2Client`, `RESP3Error`, `ParsedPostgresDSN`), while `Http` stays camel case (`HttpClient`, `ProviderHttpError`). Internal Rust structs follow Rust casing (`Db2Connection`).
- **Permitted `Vertebra*` Exceptions**: [`VertebraError`](../../../src/py/vertebra/_typing.py)[^src-typing-py-2] (root exception), `VertebraPlugin` / `VertebraConfig` / `VertebraAppConfig` (inside host-framework extension packages `vertebra.extensions.{litestar,starlette,fastapi,flask,django}`), and `VertebraEnv` / `VertebraGroup` / `VertebraExtensionGroup` (for `vtb` CLI extension groups).

## 2. Zero-Copy and Allocation-Minimal Hot Paths

Per-request and per-batch paths minimize heap allocations, copies, and cross-thread wakeups:

- Write directly into reserved ring slots with `SpscRing::try_send_with` or `MpmcRing::try_send_with`. Read with `SlotView` or `MpmcRing::try_recv_with` [^src-vertebra-core-src-channel-rs]. Embedded workers share an `Arc<BatchSnapshot>` [^wire-events].
- **PyO3 FFI & C-API `msgspec` Bridge**: Release the GIL with `py.detach(|| ...)` around blocking polls, batch response submits on full rings, RSGI file I/O, Oxc builds, QuickJS renders, and `_storage` calls. Decode request bodies and hydrate rows over borrowed `Py_buffer` slices via `Request.decode_msgspec`, `WsgiInput.decode_msgspec`, and `hydrate_rows_vectorcall` ([`msgspec_bridge/`](../../../src/rs/vertebra-py/src/msgspec_bridge/mod.rs)).
- **Python Dispatch**: Partition each batch once into [`BatchDispatchPlan`](../../../src/py/vertebra/server/dispatch/batch.py)[^src-server-dispatch-py], pre-compile handler signatures at startup (`compile_handler_table`), run default sync routes inline in one `submit_batch_raw` flush, wake `EventLoopPool` once per shard, and drive ASGI/RSGI/WSGI batches in Rust (`drive_asgi_batch`, `drive_rsgi_batch`, `drive_wsgi_batch`).
- **Lazy Package Startup**: Keep [`vertebra/__init__.py`](../../../src/py/vertebra/__init__.py)[^src-init-py] and [`vertebra/framework/__init__.py`](../../../src/py/vertebra/framework/__init__.py) free of eager submodule imports by pairing PEP 810 `__lazy_modules__` with PEP 562 `__getattr__`.

## 3. Python Module Organization

- Use PEP 585 collections, PEP 604 unions and PEP 695 generics. For PEP 747 decoder targets, import `TypeForm` from `typing_extensions` under `TYPE_CHECKING` and quote `"TypeForm[T]"`. The import adds no runtime dependency [^json-codec].
- `BaseStruct` and `FrozenBaseStruct` inherit `gc=True`. Set `gc=False` only after checking that all fields hold primitives or acyclic values. A frozen struct can still contain a mutable container that points back to it [^gc-bases]. Reserve `array_like=True` for internal frames. Use named fields in public JSON schemas.
- **JSON Serialization**: Route JSON and zero-copy arena framing through [`vertebra.utils.serializers`](../../../src/py/vertebra/utils/serializers/__init__.py)[^src-utils-serializers-py] rather than calling `msgspec.json` or `json` directly.
- **No Inline `#` Comments**: Never add inline `#` comments in Python implementation or test files; document intent, invariants, and edge cases in Google-style docstrings.
- **Module & Class Layout**:
  1. Module docstring.
  2. Top-level imports grouped by stdlib, third-party, and first-party (`if TYPE_CHECKING:` at top level for type-only or optional imports).
  3. Explicit `__all__` tuple.
  4. Public classes and functions before private `_...` helpers.
  5. Within classes: `__slots__` / class attributes, `__init__`, `@property`, public methods, then private `_...` helpers.

## 4. Deep Modules, Seam Classification & Documentation Standards

- **Deep Modules**: Keep public interfaces narrow (`App`, `Router`, `SyncObjectStore`, `LeaseBroker`, `ChannelBus`, `HttpClient`) so wire protocols, ring layouts, and C-API slot offsets stay encapsulated.
- **Dependency Seam Classification**:
  - `In-process`: Pure computation, `msgspec` codecs, route compilation, and wire parsers — test directly without doubles.
  - `Local-substitutable`: Shared-memory rings, SQLite, in-memory object stores (`MemoryConfig`), and local emulators — test against real local backends.
  - `Remote-owned`: External cloud control planes and database servers — isolate behind adapter/driver protocols (`SyncAdapterConfig`, `AsyncAdapterConfig`, `QueueBackend`).
  - `External boundary`: Third-party webhook/HTTP endpoints — mock only at the outer transport edge and assert observable bytes, headers, and state transitions.
- **User Documentation (`docs/`)**:
  - Write for a cold reader without contributor commands (`make dev`, `make build-pgo`, `make test`).
  - Keep `docs/` Mermaid diagrams conceptual (`4–6` nodes); put detailed implementation diagrams in `.agents/bundles/knowledge/architecture/`.
  - Format installation blocks with linked `pymdownx.tabbed` tabs (`=== "uv"`, `=== "pip"`, `=== "pdm"`, `=== "poetry"`).

## 5. Polyglot Boundary & Git Discipline

- **Single FNV-1a Route Identity**: Rust ([`router.rs`](../../../src/rs/vertebra-core/src/router.rs), re-exported as `vertebra_http::routing`) matches routes and passes a `u64` handler ID to Python workers. Any path normalization or FNV-1a change must keep Rust and [`_router.py`](../../../src/py/vertebra/framework/routing/router.py)[^src-framework-router-py] identical.
- **Dependency Hygiene**: Keep benchmark-only packages (`duckdb`, `granian`, `uvicorn[standard]`, `asyncpg`, `psycopg[binary,pool]`, and comparator drivers) in `[dependency-groups].bench` / `bench-*` and documentation tools (`click`, `msgspec>=0.23.0`, `zensical`, `mkdocstrings-python`, `pymdown-extensions`, `ruff`) in `[dependency-groups].doc` in [`pyproject.toml`](../../../pyproject.toml), never in `dev`.
- **Boundary-Only Validation**: Validate only at untrusted boundaries (public API arguments, wire and protocol decode, FFI, optional imports, and host-framework objects). Do not add redundant `isinstance`, `hasattr`, `getattr`-with-default, `callable`, or `inspect.isawaitable` re-checks on values produced by Vertebra code or declared in its stubs; internal re-checks fail `make lint-all`.
- **Public-Surface Change Approval**: Any change to a documented public name, argument, return value, error contract, or fallback requires an approved register row in the governing spec before implementation proceeds.
- **CLI Design and Anti-Sprawl (`PY-15`)**: Keep `vtb` shallow, verb-oriented, and predictable. Extend existing top-level commands with flags before creating a new command (`vtb run` / `vtb dev` for runtime modes such as `--worker-only`, `--oneshot-job`, `--stdio`, `--bots-only`, and `--no-bots`; `vtb doctor` for readiness checks; `vtb routes` for route and `--security` inspection; `vtb schema` for OpenAPI, AsyncAPI, and MCP exports; `vtb build` for frontend, static, Tauri, and packaging builds; `vtb shell` for interactive shells; `vtb convert` for code migrations). Never create single-command subgroups, never add framework-named top-level groups (integrate host frameworks through `VertebraEnv` and `VertebraExtensionGroup`), and avoid nested subgroups beyond two levels unless a cohesive resource requires three or more distinct operations.
- **Branch & PR Discipline**: Never commit or push directly to `main`. Use dedicated branches with signed commits, verify with `make lint-all` and focused test targets, and submit via pull request.

## Related Context

- [Product Definition](product.md)
- [Tech Stack](tech-stack.md)
- [Python Module & Class Layout](../knowledge/patterns/python/module-and-class-layout.md)
- [PyO3 FFI & GIL Discipline](../knowledge/patterns/rust/ffi-and-gil-discipline.md)

Provenance sources: [^src-server-asgi-runner-py], [^src-vertebra-http-src-lib-rs], [^src-src-index-ts].

[^src-init-py]: `src/py/vertebra/__init__.py` — Python implementation module (src/py/vertebra/__init__.py).
[^src-server-dispatch-py]: `src/py/vertebra/server/dispatch/batch.py` — Python implementation module (src/py/vertebra/server/dispatch/batch.py).
[^src-server-asgi-runner-py]: `src/py/vertebra/server/protocols/asgi/runner.py` — Python implementation module (src/py/vertebra/server/protocols/asgi/runner.py).
[^src-framework-router-py]: `src/py/vertebra/framework/routing/router.py` — Python implementation module (src/py/vertebra/framework/routing/router.py).
[^src-utils-serializers-py]: `src/py/vertebra/utils/serializers/__init__.py` — Python implementation module (src/py/vertebra/utils/serializers/__init__.py).
[^src-typing-py]: `src/py/vertebra/typing.py` — Python implementation module (src/py/vertebra/typing.py).
[^src-typing-py-2]: `src/py/vertebra/_typing.py` — Python implementation module (src/py/vertebra/_typing.py).
[^src-vertebra-core-src-channel-rs]: `src/rs/vertebra-core/src/channel/mod.rs` — Rust implementation module (src/rs/vertebra-core/src/channel/mod.rs).
[^src-vertebra-http-src-lib-rs]: `src/rs/vertebra-http/src/lib.rs` — Rust implementation module (src/rs/vertebra-http/src/lib.rs).
[^src-src-index-ts]: `src/ts/vertebra-client/src/index.ts` — TypeScript client module (src/ts/vertebra-client/src/index.ts).
[^src-review-validator]: `tools/scripts/review_setup/validator.py` — `PY-07` naming enforcement run by `make review-check`.
[^json-codec]: `src/py/vertebra/utils/serializers/_json.py` — JSON encoding and typed decoding.
[^gc-bases]: `src/py/vertebra/_typing.py::BaseStruct` — Struct bases and garbage collection.
[^wire-events]: `src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge` — Embedded sinks and SHM discovery events.
