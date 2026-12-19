# Planner Notes — `ch01-baseline-and-p0-safety`

## Files Written

- `chapters/ch01-baseline-and-p0-safety/spec.md`
- `chapters/ch01-baseline-and-p0-safety/tasks/t01-release-and-ft-benchmark-baselines.md`
- `chapters/ch01-baseline-and-p0-safety/tasks/t02-rust-core-and-py-safety-gc-shm-frozen.md`
- `chapters/ch01-baseline-and-p0-safety/tasks/t03-rust-http-backpressure-and-bundler-safety.md`
- `chapters/ch01-baseline-and-p0-safety/tasks/t04-rust-db-sync-bridge-and-eperm-fallbacks.md`
- `chapters/ch01-baseline-and-p0-safety/tasks/t05-python-json-encoder-and-worker-lifecycle.md`
- `chapters/ch01-baseline-and-p0-safety/tasks/t06-python-pg-rls-and-registry-concurrency.md`
- `chapters/ch01-baseline-and-p0-safety/tasks/t07-python-alchemy-oracle-cache-and-pipe-fixes.md`
- `chapters/ch01-baseline-and-p0-safety/tasks/t08-python-mcp-oauth-and-p0-security-hardening.md`
- `chapters/ch01-baseline-and-p0-safety/planner-notes.md`

## Task Summaries

- `ch01:t01`: Capture unmodified release (`make build`) Criterion, microbenchmark, embedded SQL/Storage (plus conditional RESP cache), and `.venv-ft` (`3.14t`/`3.15t`) baselines under `tools/benchmarks/baselines/pre-perf-20261219*`.
- `ch01:t02`: Fix `vertebra-core` and `vertebra-py` SPSC control-ring drain races, `PyByteArray` PEP 3118 `stable_hash64`, `VectorCache` atomic seqlock, `CacheLine` aarch64 unification, 5 cyclic GC hooks (`AsgiScope`, `WsgiEnviron`, `SpanBuffer`, `AsgiProtocol`, `RsgiHttpProtocol`), `ShmMutex` lost-wake/spill/munmap, and freeze 10 `vertebra-py` pyclasses.
- `ch01:t03`: Add RAII cancel `Drop` guard in `Backpressure::try_acquire`, detach GIL and enforce full cache-key equality + bounded `order` pruning in `SSRPool`, and freeze 12 read-only/interior-mutable `vertebra-bundler` pyclasses.
- `ch01:t04`: Replace `run_sync_with_completion_queue` with `block_on_db` (dropping `vertebra-mssql` duplicate), add `ShmRegion::create_in_process` + `LeaseBroker` `EPERM` fallback (freezing `LeaseBroker`), and add `EPERM` `Inline`/in-process Arrow fallback across `vertebra-db`, DuckDB, and 9 sibling DB crates.
- `ch01:t05`: Move custom JSON encoders in `encode_json_bytes_with_encoders` to `threading.local()`, make `Worker.handle_sigterm` lock-free, and wire thread-safe async-task refcounting into `LameDuckController`.
- `ch01:t06`: Isolate PostgreSQL driver tx/tenant state in per-instance `ContextVar`, wrap `AsyncTenantConnectionScope.__aexit__` in `shield_cleanup`, fix `DatabaseRegistry` AB-BA lock order + `WeakKeyDictionary` loop map, and wire `EPERM`/`:memory:` `share_pool=False` defaults.
- `ch01:t07`: Add `finally:` session cleanup in `AlchemyPlugin`, fix Django Oracle `limit_offset_sql` when `fetch == 0`, return `None` on `PTTL == -2` in `_SyncRespBackend.get_with_ttl`, and drain `stdout`/`stderr` pipes in `build/_vite.py` and `framework/frontend/ssr/__init__.py`.
- `ch01:t08`: Validate MCP `ToolCallOutput(isError=True)` and `outputSchema` inside `DIContext` for SQLSpec rollback, fix `OAuthProxy` refresh-token burn order, sanitize Mailgun MIME parts, enforce path containment in `cli/ai/models.py`/`aistudio/exporter.py`/`mcp/openapi.py`, and enforce `address_policy="public"` in `bridges/a2a.py` and `acp/service.py`.

## Root Spec Issues

1. **Frozen `#[pyclass]` count (`25` in root `spec.md` vs `23` safe non-breaking)**: Source verification of `src/rs/vertebra-bundler/src/{config,npm}.rs` and `src/py/vertebra/build/_native.pyi` found 16 non-frozen `vertebra-bundler` pyclasses, of which 4 (`BundleEntrySpec`, `BundleConfig`, `BundleDevConfig`, `NpmInstallConfig`) expose public `#[pyo3(get, set)]` mutable fields enforced by `stubtest`. PyO3 forbids `#[pyo3(set)]` on `frozen` classes, so only 12 bundler pyclasses (`Bundler` + 11 read-only/interior-mutable) can be frozen without breaking public setters (`11` in `vertebra-py` + `12` in `vertebra-bundler` = `23` total). Root `spec.md` R1 can be updated from `25` to `23` during sync.
2. **Exact SSR sidecar module path**: The SSR sidecar lives at `src/py/vertebra/framework/frontend/ssr/__init__.py` (not `frontend/ssr/__init__.py`), and `LameDuckController` lives in `src/py/vertebra/utils/lifecycle.py` (wired by `server/worker/runner.py`). Both paths are accurately referenced in `ch01:t05` and `ch01:t07`.

## Open Questions

None.
