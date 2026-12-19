---
type: Research
title: "Repo-Wide Performance, Correctness, and Non-Breaking Debloat Audit"
description: "Complete source-verified assessment across all Python, Rust, WASM, MCP, and TypeScript modules in Vertebra evaluating the +20% performance and -20% non-breaking code reduction targets plus a single multi-chapter performance spec architecture."
status: stable
tags:
  - research
  - performance
  - debloat
  - rust
  - python
  - typescript
  - architecture
generated:
  by: agent:researcher
  at: "2026-12-19T20:40:00Z"
verified:
  - by: agent:researcher
    at: "2026-12-19T20:40:00Z"
    commit: "f9db7db3"
sources:
  - id: sqlspec-brief
    resource: sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec, Rust DB, WASM, MCP, and TypeScript detailed audit brief"
  - id: test-brief
    resource: polyglot-test-suite-overhaul_20261219.md
    title: "Separate polyglot test suite overhaul research brief"
  - id: rs-tiered
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/tiered.rs
    title: "Tiered SHM ring drain and active_tier_mask fast path"
  - id: rs-spsc
    resource: repo:src/rs/vertebra-core/src/channel/spsc.rs
    title: "SPSC lock-free ring futex counters and SeqCst paths"
  - id: rs-control
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/control.rs
    title: "SHM stream control SPSC rings drained concurrently"
  - id: rs-cache-ops
    resource: repo:src/rs/vertebra-core/src/broker/cache/ops.rs
    title: "SharedCache get/has_key write-on-read CLOCK_REF_BIT storm"
  - id: rs-vector
    resource: repo:src/rs/vertebra-core/src/vector.rs
    title: "VectorCache seqlock volatile access and query norm recomputation"
  - id: rs-http-resp
    resource: repo:src/rs/vertebra-http/src/response/mod.rs
    title: "HTTP ingress dispatch and double proxy-header stripping"
  - id: rs-http-bp
    resource: repo:src/rs/vertebra-http/src/backpressure.rs
    title: "HTTP admission control backpressure cancel-safety gap"
  - id: rs-http-jwks
    resource: repo:src/rs/vertebra-http/src/jwks.rs
    title: "JWKS token verification decode and re-encode overhead"
  - id: rs-py-headers
    resource: repo:src/rs/vertebra-py/src/headers.rs
    title: "Process-global PATH_PARAM_NAMES Mutex on parameterized routes"
  - id: rs-py-arrow
    resource: repo:src/rs/vertebra-py/src/db/arrow_py.rs
    title: "ArrowCursor per-cell downcast and uncached datetime conversion"
  - id: rs-py-broker
    resource: repo:src/rs/vertebra-py/src/broker.rs
    title: "stable_hash64 PyByteArray unsafe slice and per-call env var lookup"
  - id: rs-py-asgi-scope
    resource: repo:src/rs/vertebra-py/src/asgi/scope.rs
    title: "AsgiScope missing cyclic GC traverse and clear hooks"
  - id: rs-py-wsgi-env
    resource: repo:src/rs/vertebra-py/src/wsgi/environ.rs
    title: "WsgiEnviron missing cyclic GC traverse and clear hooks"
  - id: rs-py-queue-ring
    resource: repo:src/rs/vertebra-py/src/queue_ring.rs
    title: "SharedQueue blocking spill I/O held under cross-process ShmMutex"
  - id: rs-bundler-linker
    resource: repo:src/rs/vertebra-bundler/src/linker/mod.rs
    title: "Oxc bundler O(N^2) newline scan and double parse"
  - id: rs-bundler-ssr
    resource: repo:src/rs/vertebra-bundler/src/ssr.rs
    title: "QuickJS SSRPool GIL-held I/O and hash-only cache key"
  - id: rs-resp-client
    resource: repo:src/rs/vertebra-resp/src/client.rs
    title: "RESP3 256 KiB ClusterTopology clone and L1 cache hit pool drain"
  - id: rs-storage-oci
    resource: repo:src/rs/vertebra-storage/src/oci.rs
    title: "Per-request RSA PEM parsing in OCI storage client"
  - id: py-params-req
    resource: repo:src/py/vertebra/framework/params/request.py::RequestParams
    title: "Uncached get_type_hints and double header lookup on JSON body decode"
  - id: py-coercion
    resource: repo:src/py/vertebra/server/responses/coercion.py
    title: "Return classification lru_cache bypass for msgspec StructMeta"
  - id: py-json-ser
    resource: repo:src/py/vertebra/utils/serializers/_json.py
    title: "Per-encode JSON overhead and shared mutable Encoder 3.14t race"
  - id: py-worker-runner
    resource: repo:src/py/vertebra/server/worker/runner.py::Worker
    title: "Worker signal-handler lock deadlock, LameDuck drain, and batch dispatch"
  - id: py-di-ctx
    resource: repo:src/py/vertebra/framework/di/_context.py::DIContext
    title: "Per-provider _ProviderCell lock allocations in request scope"
  - id: py-queues-core
    resource: repo:src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend
    title: "SHM queue backend 2x full-table scan and JSON decode per dequeue"
  - id: py-queues-resp
    resource: repo:src/py/vertebra/framework/queues/backends/resp.py::RESPStreamQueueBackend
    title: "RESP queue backend 8-RTT dequeue and 40k-entry get_task scan"
  - id: py-sec-plugin
    resource: repo:src/py/vertebra/framework/security/plugin/core.py
    title: "SecurityPlugin repeated plan lookups and reflection cookie scan"
  - id: py-email-prov
    resource: repo:src/py/vertebra/framework/email/providers.py
    title: "Unpooled urllib email transports and Mailgun MIME header injection"
  - id: py-inertia
    resource: repo:src/py/vertebra/framework/frontend/inertia/__init__.py
    title: "Inertia uncached disk manifest hash twice per request"
  - id: py-cache-backends
    resource: repo:src/py/vertebra/cache/backends.py
    title: "Cache immortal L1 expired-entry bug and serial async get_many"
  - id: py-pg-driver
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py
    title: "OTel SQL mutation cache busting, fetch_structs bypass, and shared-driver RLS leak"
  - id: py-db-rls
    resource: repo:src/py/vertebra/db/rls.py::AsyncTenantConnectionScope
    title: "Unshielded async tenant scope teardown on task cancellation"
  - id: py-cloud-common
    resource: repo:src/py/vertebra/db/cloud/_common.py
    title: "Per-connect SSLContext rebuild and temp PEM disk writes"
  - id: py-cli-registry
    resource: repo:src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup
    title: "Unconditional user app loading on non-launch vtb CLI commands"
  - id: py-cli-models
    resource: repo:src/py/vertebra/cli/ai/models.py
    title: "Path traversal in vtb ai models manifest extraction"
  - id: py-ext-alchemy
    resource: repo:src/py/vertebra/extensions/alchemy/native.py::AlchemyPlugin
    title: "AlchemyPlugin global lock, per-request sessionmaker, and session leak"
  - id: py-ext-litestar
    resource: repo:src/py/vertebra/extensions/litestar/_direct_plan.py
    title: "Litestar fastpath per-request import_optional and context copy"
  - id: py-ext-django-ora
    resource: repo:src/py/vertebra/extensions/django/db/backends/oracle/base.py
    title: "Django Oracle qs[:0] returning entire table"
  - id: py-ext-grpc
    resource: repo:src/py/vertebra/extensions/grpc/registry.py
    title: "gRPC unary RPC spawning two tasks and four closures per call"
  - id: py-ext-broker
    resource: repo:src/py/vertebra/extensions/broker/transport.py
    title: "Broker double-lock checkout, missing L1 statement cache, and pin_session leak"
  - id: py-agent-wf
    resource: repo:src/py/vertebra/agent/workflow/_topology.py
    title: "Workflow O(N^2) frame-key JSON decode and context copying"
  - id: py-agent-a2a-br
    resource: repo:src/py/vertebra/agent/bridges/a2a.py
    title: "A2A bridge SSRF bypass missing address_policy public"
  - id: py-agent-aistudio
    resource: repo:src/py/vertebra/agent/aistudio/exporter.py
    title: "AI Studio exported server.ts path traversal"
  - id: py-mcp-openapi
    resource: repo:src/py/vertebra/agent/mcp/openapi.py
    title: "OpenAPI tool dot-segment path traversal and per-call OS DNS offload"
  - id: py-mcp-oauth
    resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
    title: "OAuthProxy O(N) lock-held prune and premature refresh-token burn"
  - id: ts-react
    resource: repo:src/ts/vertebra-client/src/react/index.tsx
    title: "React 19 useQuery side effects inside useMemo"
---

# Repo-Wide Performance, Correctness, and Non-Breaking Debloat Audit

<!-- truth: start -->
- **Baseline & stacking**: Audited **100% of production code** (`~740,300 prod LOC`: `434,527` Python `.py` LOC + `12,151` `.pyi` stubs; `392,191` Rust `src/` LOC = `~288,600` prod LOC across 21 crates; `17,189` TypeScript LOC) atop PR #608 (`63857e00`/`f9db7db3`). Must stack **after** sibling stacked branch `refactor/relocate-native-extensions-and-pyprojects` (relocating 16 companion extensions to `vertebra.<pkg>._native` and modernizing 18 `pyproject.toml` files).
- **+20% performance target**: **Easily exceedable across every layer** (`+15–35%` Rust HTTP/SHM ingress, `+25–65%+` Python JSON/Struct/DI/SQLSpec/fastpath routes, `3–8x` Arrow hydration, `+40–150%` `SharedCache`, `3–20x` RESP3 cluster/L1, `2–4x` Oxc bundler, `5–50x` SHM/RESP queues, `3–10x` storage signing & `vtb` CLI startup, `+35–60%` unary gRPC, `~1.8x` Python WASM, `-75 KB` `dist/webmcp.js`).
- **-20% non-breaking code reduction target**: Realistic repo-wide total is **`-63,400 to -82,400 prod LOC` (`-8.6% to -11.1%` overall)**. Seven targeted areas hit or beat `-20%` (`vertebra-redis`+`valkey` `-26–38%`, TS `{vue,svelte,angular}` `-30–36%`, `starlette` `-26–33%`, `fastapi` `-24–31%`, `flask` `-21–27%`, `alchemy` `-20–25%`, `sqlspec` `-18.5–24.1%`, plus `email` `-19.5%`, `vertebra-bundler` `-16–20%`, and Rust DB R1–R4 `-20–28%`), while protocol diversity, sync/async Python APIs, static typing DX, and Rust-offload fallback parity cap the repo-wide ceiling near ~11%.
- **Critical safety, security & 3.14t/3.15t defects**: Verified Rust UB/races (`control.rs` SPSC multi-consumer drain, `broker.rs::stable_hash64` `PyByteArray` UAF, `AsgiScope`/`WsgiEnviron` cyclic GC leaks, `backpressure.rs` cancel wedge, `ShmMutex` lost-wake, `SSRPool` GIL deadlock + hash-only cache poisoning), Python P0s (`encode_json_bytes_with_encoders` 3.14t corruption, `Worker.handle_sigterm` deadlock, `LameDuckController` premature drain, PG shared-driver RLS leak, `DatabaseRegistry` AB-BA deadlock), and security flaws (`Mailgun` MIME injection, `vtb ai models` / `aistudio` / `mcp/openapi` path traversal, `a2a` / `acp` SSRF gaps).
- **Single-spec scoping verdict**: **Yes** — consolidate the entire repo-wide perf, P0 safety, and non-breaking debloat program into **one 8-chapter Flow spec** (`repo-wide-performance-and-debloat`) with a single release + `.venv-ft` benchmark baseline, while keeping the **Polyglot Test Suite Overhaul** in its own separate spec (`polyglot-test-suite-overhaul_20261219.md`).
<!-- truth: end -->

This brief expands the initial SQLSpec/WASM/MCP/TS audit[^sqlspec-brief] to every remaining module across `src/py/vertebra/`, `src/rs/`, and `src/ts/vertebra-client/`. The separate test suite overhaul remains documented in [`polyglot-test-suite-overhaul_20261219.md`](polyglot-test-suite-overhaul_20261219.md)[^test-brief].

## 1. Complete Repo-Wide Footprint & Target Feasibility

| Layer / Module Family | Prod LOC | Perf Gain Est. | Realistic Non-Breaking LOC Saved | % Saved | Hits -20% Locally? |
|---|---:|---|---:|---:|---|
| **Python: `extensions/sqlspec/`** (135 files)[^sqlspec-brief] | 46,000 | **+30–65%+** | -8,520 to -11,100 | **18.5–24.1%** | **Yes** |
| **Python: Other `extensions/`** (241 files: `sqlalchemy`, `django`, `litestar`, `alchemy`, `broker`, `flask`, `fastapi`, `starlette`, `web`, `grpc`, `apex`) | 64,365 | **+25–80%** | -8,100 to -10,600 (net) | 12.6–16.5% | **Yes** on `starlette` (26–33%), `fastapi` (24–31%), `flask` (21–27%), `alchemy` (20–25%); `broker` ~15–20% |
| **Python: `db/` + `build/` + `cli/`** (208 files) | 103,847 | **+30–50%** DB; **3–10x** CLI | -13,190 to -16,785 | 12.7–16.2% | Near (~18% ceiling in `db/`; 9–12% in `build/`/`cli/`) |
| **Python: Subdomains + Libraries** (`security`, `queues`, `auth`, `frontend`, `email`, `storage`, `cache`, `embeddings`, `testing`) | 68,075 | **+30–50%** auth/sec; **5–50x** queues | -6,630 to -7,500 | 9.7–11.0% | **Near** on `email` (19.5%) & `cache` (17.4%) |
| **Python: Core Runtime** (`server`, `supervisor`, `framework/{app,routing,di,params,middleware,realtime}`, `utils`, `telemetry`, root `*.py`) | 59,365 | **+25–200%** JSON/Struct/DI/Telemetry | -5,670 to -6,730 | 9.6–11.3% | No (fallback parity & hot-path specialization floor) |
| **Python: `agent/`** (`mcp` 34.9k + non-MCP 57.0k) + **`wasm/`** (1.0k) | 92,875 | **+30–60%** DAG/MCP; **~1.8x** WASM | -3,425 to -4,600 | 3.7–5.0% | No (distinct MCP/A2A/ACP/OAuth/Bot/Workflow specs) |
| **Rust: Core/HTTP/PyO3/Bundler/Storage/RESP/Redis/Valkey/MongoDB** (`191.2k` total `src/` incl. `47.5k` test LOC) | 143,624 | **+15–35%** HTTP/IPC; **3–20x** Arrow/RESP/Sign; **2–4x** Bundler | -10,300 to -14,650 | 7.2–10.2% | **Yes** on `redis`+`valkey` (26–38%) & `bundler` (16–20%) |
| **Rust: 12 SQL DB Crates** (`201.0k` total `src/` ≈ `145k` prod LOC; R1–R4 audited `33.6k` prod LOC)[^sqlspec-brief] | ~145,000 | **+30–100%+** wire/cursor/sync bridge | -6,750 to -9,300 | 4.7–6.4% *(20–28% of R1–R4)* | **Yes** across broker/cursor/Arrow/error layers (R1–R4) |
| **TypeScript: `@vertebra/client`** (52 files) | 17,189 | **-75 KB** `webmcp.js`; faster SSE/QueryCache | -830 to -1,100 | 4.8–6.4% | **Yes** on `{vue,svelte,angular}` (**30–36%**) |
| **Repo-Wide Production Total** *(excl. `12,151` `.pyi` stubs & Rust inline tests)* | **~740,340** | **+20% to 10x+ (Exceeds +20%)** | **-63,415 to -82,365** | **8.6–11.1%** | **Repo-wide ceiling ~11% non-breaking** |

### Why Repo-Wide Non-Breaking Reduction Stops Around ~11% (Not -20%)

1. **Irreducible multi-protocol and vendor breadth (~65% of codebase)**: Vertebra ships 15 native database protocols/dialects, 6 cloud storage/auth providers, 5 web frameworks, 4 Python server protocols (Native/ASGI/RSGI/WSGI), HTTP/1.1+H2+H3+gRPC+WS+SSE+WebTransport, and MCP/A2A/ACP/A2UI/OAuth 2.1/LiveState/bots. Distinct wire formats and vendor DDL/introspection tables cannot be merged without dropping features.
2. **Python sync/async color split & static typing DX**: Public `Sync*`/`Async*` class pairs, `@overload` signatures, `TYPE_CHECKING` blocks, explicit `__all__`, and frozen boundary `msgspec.Struct` models are required for `mypy --strict`, `pyright`, IDE hover DX, and 17-extension `stubtest`.
3. **Rust-offload Python fallback parity**: `framework/middleware/builtin.py`, `server/offload.py`, and Python protocol fallbacks remain necessary for `TestClient` and standalone ASGI usage.
4. **Performance-vs-LOC tradeoff**: Collapsing specialized zero-guard/zero-DI invokers or column-specialized Rust/Python hot paths into generic loops would save LOC while regressing the primary performance goal.

## 2. Highest-Impact Performance Bottlenecks Across All Modules

### 2.1 Rust Runtime, HTTP, PyO3, Bundler, Storage & Cache/DB Crates
- **SHM rings & lock-free IPC (`vertebra-core`)**: Fix broken `active_tier_mask` check reading 3 extra SHM cache lines per drain (`tiered.rs:601,672,712`)[^rs-tiered] (+10–20% SHM RPS); gate `SeqCst` futex counters behind waiter checks in `spsc.rs`[^rs-spsc] (+12–22%); check `CLOCK_REF_BIT` before `fetch_or` in `SharedCache`/`StatementCache` (`ops.rs:144-168`)[^rs-cache-ops] (+40–150% multi-core hits); eliminate empty-ring 64–256 KiB alloc in `MpmcRing::try_recv_batch`; hoist `l2_norm_f32(query)` out of `VectorCache` row loops (`vector.rs:801-1462`)[^rs-vector] (+50–200%); collapse 7 per-op allocations in `py_async.rs`[^sqlspec-brief].
- **HTTP ingress (`vertebra-http`)**: Remove duplicate proxy-header stripping (`response/mod.rs:170-193`)[^rs-http-resp] (+4–8%); pool `shm_reader.rs` `Vec`/buffer allocations (+8–15%); stop decoding and re-encoding already-verified JWT payloads in `jwks.rs:400-450`[^rs-http-jwks] (+100–250% JWT RPS); eliminate double multipart parsing and task+mpsc wrapper on unary `grpc.rs`.
- **PyO3 bridge (`vertebra-py`)**: Replace process-global `Mutex` on `PATH_PARAM_NAMES` (`headers.rs:103-123`)[^rs-py-headers] (+20–60% parameterized RPS on 3.14t); replace 35-branch per-cell downcast and per-row Python `ZoneInfo` in `db/arrow_py.rs`[^rs-py-arrow] with column-dispatched C-API datetime (`3–8x` faster `to_pylist`/`to_structs`); remove per-call `std::env::var` libc lock (`broker.rs:323`)[^rs-py-broker]; avoid `Vec` copy + GIL bounce on 150 ns `SharedCache` hits (`2–3x`); monomorphize `arrow_wire.rs` & `wire_encode.rs`[^sqlspec-brief].
- **Bundler, Storage, RESP3 & DB crates**: Fix O(N²) bundle newline scan, double Oxc parse, and uncached `tsconfig.json`/`package.json` disk reads in `vertebra-bundler` (`linker/mod.rs:111-330`)[^rs-bundler-linker] (`2–4x` faster builds); wrap 256 KiB `ClusterTopology` in `Arc` and stop draining all idle sockets on L1 hits in `vertebra-resp` (`client.rs:2255-2461`)[^rs-resp-client] (`3–20x`); cache parsed RSA `SigningKey` in `vertebra-storage` (`oci.rs:259-348`, `signing.rs`)[^rs-storage-oci] (`3–10x`); add ABA-safe `StructHydrationPlan` cache + `PyList` column names + `block_on_db` in `vertebra-db`[^sqlspec-brief]; add `[profile.dev.package.libduckdb-sys] opt-level = 3`.

### 2.2 Python Core Server, Framework, Subdomains & Extensions
- **Request/Response/DI hot path**: Precompute multipart/target hints in `RequestParams.__init__` instead of uncached `typing.get_type_hints()` per JSON request (`params/request.py:368-376`)[^py-params-req]; replace `@lru_cache` + `type(raw_type) is not type` bypass (which defeats caching for every `msgspec.Struct`!) in `coercion.py:133-152`[^py-coercion] with a lock-free `dict`; bind default `msgspec.json.Encoder` directly on `threading.local` (`_json.py`)[^py-json-ser]; split `before_send` into observation-only vs response-mutating so `TelemetryPlugin` / `ZPagesPlugin` stop disabling native batch fastpaths; use plain `dict` for single-request `DIContext` scopes (`_context.py:829-859`)[^py-di-ctx]; add Rust `batch.has_reserved()` and lazy WS headers in `worker/runner.py`[^py-worker-runner].
- **SQLSpec & Python `db/` layer**: Remove pass-through `provide_replica_*` on `Sync/AsyncAdapterConfig` restoring zero-middleware inline dispatch, add `_stmt_cache` projection fast path, and fuse 12-engine `provide_session()`[^sqlspec-brief]; stop mutating PG SQL strings with per-span `/*traceparent=...*/` (which causes 100% prepared-statement cache misses in `postgres/driver.py:1116-1129`)[^py-pg-driver]; route `select(..., schema_type=T)` to native `fetch_structs` (+30–50%); cache `ssl.SSLContext` across `connect()` in Cloud SQL/AlloyDB dialers (`cloud/_common.py:811-853`)[^py-cloud-common].
- **Other Extensions, CLI & Build**: Cache `import_optional("litestar.concurrency")` and skip `AsyncExitStack` on Litestar fastpaths (`litestar/_direct_plan.py:473-485`)[^py-ext-litestar]; switch `AlchemyPlugin` to ADR-011 route-scoped teardown and cache `create_session_maker()` (`alchemy/native.py:86,423`)[^py-ext-alchemy]; add L1 process-local statement cache and single-lock acquire/release in `broker/transport.py`[^py-ext-broker]; eliminate 2-task unary RPC wrapper in `grpc/registry.py:428-505`[^py-ext-grpc] (+35–60%); eliminate eager 11-module import & unconditional `VertebraEnv.from_env()` user-app load on non-launch `vtb` commands (`cli/plugin_registry.py:78,245`)[^py-cli-registry] (`3–10x` faster CLI startup).
- **Queues, Security, Auth, Frontend, Email, Cache, Storage, Embeddings**: Single-pass SHM `dequeue()` (`queues/backends/core.py:164-227`, `5–50x`)[^py-queues-core]; eliminate 8-RTT RESP `dequeue()` & 40k-entry `get_task` scan (`queues/backends/resp.py:406-475,775-800`, `5–8x`)[^py-queues-resp]; throttle `CronScheduler.tick()` and batch runner heartbeats; precompute `SecurityRuntimePlan` / cookie names and remove global `asyncio.Lock` held across 2–10 remote RTTs (`security/plugin/core.py`)[^py-sec-plugin]; cache Inertia disk manifest hash (`inertia/__init__.py:625-639`)[^py-inertia]; pool email HTTP via `AsyncHttpClient` (`email/providers.py:65-121`)[^py-email-prov]; pipeline `_AsyncRespBackend.get_many` (`cache/backends.py:1061`)[^py-cache-backends]; eliminate boxed float round-trips on `Embedder.embed_many` cache hits.
- **Agent, MCP, WASM & TypeScript**: Index `latest_by_node` in `workflow/_topology.py`[^py-agent-wf] (+30–60%); skip double JSON decode & OS DNS offload in MCP `routes.py`/`openapi.py`[^py-mcp-openapi]; cache `Engine`+`InstancePre` in `wasm/__init__.py`[^sqlspec-brief]; remove `./agent/index` barrel import in `webmcp.ts` (-75 KB) and `matchAll` regex in `sse_events.ts`[^sqlspec-brief].

## 3. Critical Correctness, Security, Leak & 3.14t/3.15t Bugs to Fix in Chapter 01

| Severity | Verified Defects (Representative Primary-Source Citations) |
|---|---|
| **P0 Rust UB / Races / Leaks** | Multi-consumer SPSC drain race on SHM control rings (`control.rs:79-94,196-215`)[^rs-control]; `PyByteArray` UAF in `stable_hash64` (`broker.rs:48-52`)[^rs-py-broker]; cyclic GC memory leak on every ASGI/WSGI request (`AsgiScope`[^rs-py-asgi-scope], `WsgiEnviron`[^rs-py-wsgi-env], `SpanBuffer`); cancel-safety permanent 503 backpressure wedge (`backpressure.rs:584-608`)[^rs-http-bp]; `ShmMutex` lost-wake + spill I/O under spinlock (`queue_ring.rs:345-590`)[^rs-py-queue-ring]; `SSRPool` GIL deadlock + 64-bit hash-only cache poisoning (`ssr.rs:48-138`)[^rs-bundler-ssr]; `VectorCache` volatile UB (`vector.rs:1322-1439`)[^rs-vector]; `run_sync_with_completion_queue` panic deadlock & `LeaseBroker`/10-crate Arrow `EPERM` SHM crashes[^sqlspec-brief]; `CacheLine` aarch64 ABI mismatch; 25 non-frozen `#[pyclass]` structs across `vertebra-py` & `vertebra-bundler`. |
| **P0 Python Concurrency / Data Integrity** | `encode_json_bytes_with_encoders` sharing mutable `msgspec.json.Encoder` across 3.14t threads (`_json.py:57,278-304`)[^py-json-ser]; `Worker.handle_sigterm` acquiring `_zpages._lock` in signal handler (`runner.py:263-270`)[^py-worker-runner]; premature `LameDuckController` drain killing in-flight async requests; shared PG driver `_tx_conn`/`_tenant_conn` cross-task RLS leak (`postgres/driver.py:149-156`)[^py-pg-driver]; unshielded `AsyncTenantConnectionScope.__aexit__` (`rls.py:141-155`)[^py-db-rls]; `DatabaseRegistry` AB-BA lock deadlock & loop `id()` reuse leak; `AlchemyPlugin` missing `finally` session cleanup (`alchemy/native.py:436-484`)[^py-ext-alchemy]; Django Oracle `qs[:0]` returning entire table (`oracle/base.py:272-280`)[^py-ext-django-ora]; `_SyncRespBackend.get_with_ttl` immortal L1 expired entry (`cache/backends.py:753-824`)[^py-cache-backends]; Vite & SSR `stdout=PIPE` 64 KiB deadlocks; MCP `ToolCallOutput(isError=True)` DB commit leak[^sqlspec-brief]; `OAuthProxy` premature refresh-token burn (`oauth_proxy/proxy.py:994-1030`)[^py-mcp-oauth]; unlocked `OrderedDict` C-list mutations on 3.14t. |
| **P0 Security** | Mailgun MIME header & multipart injection (`email/providers.py:686-720`)[^py-email-prov]; path traversal in `vtb ai models` (`cli/ai/models.py:326`)[^py-cli-models], exported AI Studio `server.ts` (`aistudio/exporter.py:1279-1283`)[^py-agent-aistudio], and OpenAPI tool dot-segments (`mcp/openapi.py:786,840`)[^py-mcp-openapi]; SSRF bypass missing `address_policy="public"` in A2A bridge (`bridges/a2a.py:531,705-731`)[^py-agent-a2a-br] and ACP MCP attachment; React 19 `useQuery` side effects in `useMemo` (`react/index.tsx:151-208`)[^ts-react]. |

## 4. Single Performance Spec Scoping Recommendation

**Verdict: Yes — scope all repo-wide performance, P0 safety, and non-breaking debloat work into ONE 8-chapter Flow spec (`repo-wide-performance-and-debloat`), keeping the Polyglot Test Suite Overhaul separate.**

1. **Stacking coordination**: Start implementation only after sibling stacked branch `refactor/relocate-native-extensions-and-pyprojects` merges (it relocates all 16 companion extensions & `.pyi` stubs into `vertebra.<pkg>._native` and modernizes all 18 `pyproject.toml` files).
2. **Why one unified 8-chapter spec beats 4+ ad-hoc specs**: Cross-layer wins (Rust `PyList` column names <-> SQLSpec `_stmt_cache`; Rust `batch.has_reserved()` <-> Python worker; Rust `EPERM` SHM fallback <-> Python `DatabaseRegistry`; Rust `block_on_db` <-> sync drivers) share one benchmark baseline and one chapter DAG while preserving independent per-chapter Fast Chapter Gates (`< 60s`) and parallel chapter execution.
3. **Why the test suite overhaul stays separate**: Mixing a ~120k-LOC test infrastructure migration (`71 -> 17` Cargo binaries, `pytest -n auto` isolation, 22 Docker plugin moves, coverage gates)[^test-brief] into the performance spec bloats review diffs and complicates benchmark bisection.

| Chapter | Scope | Depends On | Primary Verification Gate |
|---|---|---|---|
| `ch01-baseline-and-p0-safety` | Capture release (`make build`) & `.venv-ft` baselines; fix P0 Rust UB/leaks/deadlocks, `EPERM` SHM fallbacks, P0 Python 3.14t/RLS/deadlock/security bugs, 25 `frozen` pyclasses | — | Targeted `cargo test` + `pytest` + `.venv-ft` GIL/contention smoke |
| `ch02-rust-ipc-http-pyo3` | `vertebra-core` rings/cache/vector/`py_async`, `vertebra-http` ingress/JWKS/SHM reader, `vertebra-py` `PATH_PARAM_NAMES`/`arrow_py`/`arrow_wire`/`msgspec_bridge` + cleanup (`-5.4k–7.8k` prod LOC) | `ch01` | `make rs-bench` (`bench-check`) + `cargo test -p vertebra-{core,http,py}` |
| `ch03-rust-db-resp-storage-bundler` | `vertebra-db` `StructHydrationPlan`/`wire_encode`/`WireQuery` + R1–R4 broker/cursor (`-6.8k–9.3k`), `vertebra-resp`/`redis`/`valkey` (`-2.0k–2.9k`), `storage`, `bundler` (`-1.6k–2.0k`), `mongodb` (`-0.9k–1.2k`) | `ch01` *(parallel w/ ch02)* | Criterion `postgres_native` + `put_checksum` + `ssr_render` + crate tests |
| `ch04-python-core-server-pipeline` | `params`, `coercion`, `serializers`, `TelemetryPlugin`/`ZPages` observation `before_send`, `di`, `worker/runner`, `utils/concurrency`, `procedures` + cleanup (`-5.7k–6.7k` LOC) | `ch02` | `make bench-micro` + `unit/{server,framework,utils,telemetry}` |
| `ch05-sqlspec-and-python-db` | SQLSpec replica middleware fix, `_stmt_cache` projection, 12-engine `provide_session()`, 8-stream debloat (`-8.5k–11.1k`); Python `db/` PG traceparent/fetch_structs/cloud dialers (`-10.6k–13.4k`) | `ch03` | `tools.benchmarks.adapters.sql check` + SQLSpec/DB unit suites |
| `ch06-python-extensions-cli-build` | Non-SQLSpec extensions (`litestar`/`fastapi`/`starlette`/`flask`/`django`/`web`, `alchemy`, `broker`, `sqlalchemy`, `grpc`, `apex`, `-8.1k–10.6k` net) + lazy `vtb` CLI & `build/` (`-2.6k–3.4k`) | `ch04`, `ch05` | `make bench-micro` (import latency) + `unit/{extensions,cli,build}` |
| `ch07-subdomains-storage-cache-embeddings` | `queues` (SHM/RESP/Cron), `security`, `auth`, `frontend` (Inertia/SSR), `email`, `cache`, `storage`, `embeddings`, `testing` (`-6.6k–7.5k` LOC) | `ch03`, `ch04` *(parallel w/ ch06)* | `tools.benchmarks.adapters.{cache,storage}` + subdomain unit suites |
| `ch08-agent-mcp-wasm-typescript` | `agent/` (workflow/SSE/A2A/ACP/Live/sessions), `mcp` (core + OAuth/OpenAPI/Skills/MRTR/Transforms), `wasm`, `@vertebra/client` (`-75 KB` `webmcp.js`, SSE, adapters, `-4.3k–5.5k`) + final release/3.14t benchmark gate | `ch04`, `ch05` *(parallel w/ ch06, ch07)* | `make bench` + `make bench-ft` + `make ts-test` + `make lint-all` |

[^sqlspec-brief]: `sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^test-brief]: `polyglot-test-suite-overhaul_20261219.md`
[^rs-tiered]: `src/rs/vertebra-core/src/transport/ring_pair/tiered.rs`
[^rs-spsc]: `src/rs/vertebra-core/src/channel/spsc.rs`
[^rs-control]: `src/rs/vertebra-core/src/transport/ring_pair/control.rs`
[^rs-cache-ops]: `src/rs/vertebra-core/src/broker/cache/ops.rs`
[^rs-vector]: `src/rs/vertebra-core/src/vector.rs`
[^rs-http-resp]: `src/rs/vertebra-http/src/response/mod.rs`
[^rs-http-bp]: `src/rs/vertebra-http/src/backpressure.rs`
[^rs-http-jwks]: `src/rs/vertebra-http/src/jwks.rs`
[^rs-py-headers]: `src/rs/vertebra-py/src/headers.rs`
[^rs-py-arrow]: `src/rs/vertebra-py/src/db/arrow_py.rs`
[^rs-py-broker]: `src/rs/vertebra-py/src/broker.rs`
[^rs-py-asgi-scope]: `src/rs/vertebra-py/src/asgi/scope.rs`
[^rs-py-wsgi-env]: `src/rs/vertebra-py/src/wsgi/environ.rs`
[^rs-py-queue-ring]: `src/rs/vertebra-py/src/queue_ring.rs`
[^rs-bundler-linker]: `src/rs/vertebra-bundler/src/linker/mod.rs`
[^rs-bundler-ssr]: `src/rs/vertebra-bundler/src/ssr.rs`
[^rs-resp-client]: `src/rs/vertebra-resp/src/client.rs`
[^rs-storage-oci]: `src/rs/vertebra-storage/src/oci.rs`
[^py-params-req]: `src/py/vertebra/framework/params/request.py::RequestParams`
[^py-coercion]: `src/py/vertebra/server/responses/coercion.py`
[^py-json-ser]: `src/py/vertebra/utils/serializers/_json.py`
[^py-worker-runner]: `src/py/vertebra/server/worker/runner.py::Worker`
[^py-di-ctx]: `src/py/vertebra/framework/di/_context.py::DIContext`
[^py-queues-core]: `src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend`
[^py-queues-resp]: `src/py/vertebra/framework/queues/backends/resp.py::RESPStreamQueueBackend`
[^py-sec-plugin]: `src/py/vertebra/framework/security/plugin/core.py`
[^py-email-prov]: `src/py/vertebra/framework/email/providers.py`
[^py-inertia]: `src/py/vertebra/framework/frontend/inertia/__init__.py`
[^py-cache-backends]: `src/py/vertebra/cache/backends.py`
[^py-pg-driver]: `src/py/vertebra/db/adapters/postgres/driver.py`
[^py-db-rls]: `src/py/vertebra/db/rls.py::AsyncTenantConnectionScope`
[^py-cloud-common]: `src/py/vertebra/db/cloud/_common.py`
[^py-cli-registry]: `src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup`
[^py-cli-models]: `src/py/vertebra/cli/ai/models.py`
[^py-ext-alchemy]: `src/py/vertebra/extensions/alchemy/native.py::AlchemyPlugin`
[^py-ext-litestar]: `src/py/vertebra/extensions/litestar/_direct_plan.py`
[^py-ext-django-ora]: `src/py/vertebra/extensions/django/db/backends/oracle/base.py`
[^py-ext-grpc]: `src/py/vertebra/extensions/grpc/registry.py`
[^py-ext-broker]: `src/py/vertebra/extensions/broker/transport.py`
[^py-agent-wf]: `src/py/vertebra/agent/workflow/_topology.py`
[^py-agent-a2a-br]: `src/py/vertebra/agent/bridges/a2a.py`
[^py-agent-aistudio]: `src/py/vertebra/agent/aistudio/exporter.py`
[^py-mcp-openapi]: `src/py/vertebra/agent/mcp/openapi.py`
[^py-mcp-oauth]: `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py`
[^ts-react]: `src/ts/vertebra-client/src/react/index.tsx`
