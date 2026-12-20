---
type: Task
id: "ch04:t07"
chapter_id: ch04-python-core-server-pipeline
title: "Add Lazy Builtin Middleware Checks and Debloat Root Exports and Supervisor"
description: "Add lazy header/body/log-level short-circuit checks in framework/middleware/builtin.py, collapse vertebra/__init__.py lazy exports into a flat table, and deduplicate supervisor helpers."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/framework/middleware/builtin.py
  - src/py/vertebra/__init__.py
  - src/py/vertebra/supervisor/integration.py
  - src/py/vertebra/supervisor/_worker.py
  - src/py/vertebra/supervisor/_supervisor.py
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
  - src/py/tests/unit/framework/test_compression_middleware_cache.py
  - src/py/tests/unit/utils/test_init.py
files:
  - src/py/vertebra/framework/middleware/builtin.py
  - src/py/vertebra/__init__.py
  - src/py/vertebra/supervisor/integration.py
  - src/py/vertebra/supervisor/_worker.py
  - src/py/vertebra/supervisor/_supervisor.py
tests:
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
  - src/py/tests/unit/framework/test_compression_middleware_cache.py
  - src/py/tests/unit/utils/test_init.py
estimated_loc: 480
plan_revision: 3
plan_commit: f9db7db3
commit: e9935926
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:56:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: py-builtin-mw
    resource: repo:src/py/vertebra/framework/middleware/builtin.py::CORSMiddleware
    title: "Python fallback builtin middlewares"
  - id: py-root-init
    resource: repo:src/py/vertebra/__init__.py
    title: "Top-level lazy export dispatch"
  - id: py-sup-int
    resource: repo:src/py/vertebra/supervisor/integration.py::ensure_vertebra_integration
    title: "Supervisor framework integration helpers"
  - id: py-sup-main
    resource: repo:src/py/vertebra/supervisor/_supervisor.py::run_supervisor
    title: "Supervisor binary and environment orchestration"
  - id: py-sup-worker
    resource: repo:src/py/vertebra/supervisor/_worker.py::resolve_worker_targets
    title: "Supervisor worker target resolution"
tags:
  - middleware
  - supervisor
  - exports
  - performance
  - debloat
  - python
---

# Add Lazy Middleware Checks and Debloat Exports

## Objective & Scope Boundary

Add lazy short-circuit checks to Python fallback middlewares in `framework/middleware/builtin.py` so same-origin, direct-peer, non-compressed, and disabled-level requests avoid eager header/body copies[^ch-spec][^py-builtin-mw]. Collapse the 16-branch `frozenset` chain in `vertebra/__init__.py` into a single O(1) lazy-export table, and deduplicate repeated framework-adapter and env-loading helpers across `supervisor/` (`~650–750` LOC saved)[^py-root-init][^py-sup-int][^py-sup-main][^py-sup-worker].

Scope is strictly limited to the 5 listed source files and 3 listed test files. Preserve every public export in `vertebra.__all__`, every `TYPE_CHECKING` import, the slim `vertebra-core` `ModuleNotFoundError` hint, and exact Rust-offload parity in `builtin.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/middleware/builtin.py` — `ProxyHeadersMiddleware`, `CORSMiddleware`, `CompressionMiddleware`, `RequestLoggingMiddleware`, and header/redaction helpers.
- `src/py/vertebra/__init__.py` — `_APP_EXPORTS`..`_EMBEDDING_EXPORTS`, `_import_framework_export`, `__getattr__`, and `__all__`.
- `src/py/vertebra/supervisor/{integration,_worker,_supervisor}.py` — Framework integration hooks, offload JSON extraction, and worker target/binary helpers.
- `src/py/tests/unit/framework/{test_native_middleware_and_logging,test_compression_middleware_cache}.py` and `src/py/tests/unit/utils/test_init.py`.

## Contracts & Edge Cases

- **Lazy checks in `framework/middleware/builtin.py`**:
  - `CORSMiddleware.__call__`: Check `request.headers.get("origin") is None` before calling `request.headers.items()` on non-`OPTIONS` requests; skip `evaluate_cors_response_headers` when no `Origin` header is present and no unconditional `Vary` header applies (preserving exact `evaluate_cors_response_headers` parity for wildcard/credentials configs)[^py-builtin-mw].
  - `ProxyHeadersMiddleware.resolve`: For untrusted peers, check whether any header in `strip_set` exists (`any(request.headers.get(h) is not None for h in strip_set)`) before materializing the full `request.headers.items()` list[^py-builtin-mw].
  - `CompressionMiddleware.__call__`: Check `self._compress is None`, `response.status`, `self._exclude_paths.matches(req_path)`, `len(response.body) < self._config.minimum_size` (using `len(response.body)` before copying `bytes(response.body)`), and `accept-encoding` eligibility before allocating a `bytes` copy or rebuilding response headers, while still attaching `Vary: Accept-Encoding` when an otherwise compressible response lacks an accepted encoding[^py-builtin-mw].
  - `RequestLoggingMiddleware.__call__`: When `self._config.sink is None` and `not self._logger.isEnabledFor(self._config.log_level)`, forward directly to `await call_next(request)` without timing or building the log record dict[^py-builtin-mw].
  - Deduplicate repeated header-decoding and redaction helpers inside `builtin.py`.
- **Flat lazy export table in `vertebra/__init__.py`**:
  - Replace the 16 `_<GROUP>_EXPORTS` `frozenset` constants and 16 `if name in ...` branches with one flat module-level table `_LAZY_EXPORTS: dict[str, tuple[str, bool]]` (mapping export name to `(module_name, is_server_only)`) built compactly from a `tuple[tuple[str, bool, tuple[str, ...]], ...]` manifest[^py-root-init].
  - Preserve exact `__all__`, `TYPE_CHECKING`, `__lazy_modules__`, `__dir__()`, caching in `globals()[name]`, and the actionable `"requires 'vertebra-server'"` `ModuleNotFoundError` hint when `is_server_only` is `True`.
- **`supervisor/` helper deduplication**:
  - Consolidate repeated framework detection, state attribute get/set, and offload config serialization helpers across `supervisor/integration.py`, `supervisor/_worker.py`, and `supervisor/_supervisor.py` without changing any public function signature or environment variable contract[^py-sup-int][^py-sup-main][^py-sup-worker].

## Test Matrix

- **Lazy builtin middleware short-circuits**:
  - Verify `CORSMiddleware` skips `request.headers.items()` on same-origin `GET` requests without `Origin` while still emitting headers on cross-origin and `OPTIONS` preflight requests.
  - Verify `ProxyHeadersMiddleware` skips `request.headers.items()` for untrusted peers carrying zero proxy/forwarding headers, and still strips spoofed identity/forwarding headers when present.
  - Verify `CompressionMiddleware` skips `bytes(response.body)` copy on below-threshold bodies or excluded paths while preserving `Vary: Accept-Encoding` and compressed output for eligible responses.
  - Verify `RequestLoggingMiddleware` skips `_build_record()` when `sink is None` and logger level is higher than `config.log_level`.
- **Root lazy exports**: Verify every symbol in `vertebra.__all__` resolves cleanly via `getattr(vertebra, name)`, unknown attributes raise `AttributeError`, and missing `vertebra.framework.*` raises `ModuleNotFoundError` mentioning `vertebra-server`.
- **Supervisor parity**: Verify existing middleware, init, and integration tests pass with unchanged offload JSON and worker target resolution behavior.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/middleware/builtin.py src/py/vertebra/__init__.py src/py/vertebra/supervisor
uv run --no-sync mypy src/py/vertebra/framework/middleware/builtin.py src/py/vertebra/__init__.py src/py/vertebra/supervisor
uv run --no-sync pytest src/py/tests/unit/framework/test_native_middleware_and_logging.py src/py/tests/unit/framework/test_compression_middleware_cache.py src/py/tests/unit/utils/test_init.py -q --tb=short
```

## Acceptance Criteria

- [ ] `CORSMiddleware`, `ProxyHeadersMiddleware`, `CompressionMiddleware`, and `RequestLoggingMiddleware` short-circuit eagerly without copying headers/bodies or building log records on no-op requests while retaining full Rust-offload semantic parity.
- [ ] `vertebra/__init__.py` uses a single flat O(1) lazy-export table with unchanged `__all__`, `TYPE_CHECKING`, and slim-wheel error messages.
- [ ] Duplicated helpers across `supervisor/{integration,_worker,_supervisor}.py` are consolidated with zero public API changes.
- [ ] All targeted `ruff`, `mypy`, and `pytest` checks pass.

[^ch-spec]: `../spec.md`
[^py-builtin-mw]: `src/py/vertebra/framework/middleware/builtin.py::CORSMiddleware`
[^py-root-init]: `src/py/vertebra/__init__.py`
[^py-sup-int]: `src/py/vertebra/supervisor/integration.py::ensure_vertebra_integration`
[^py-sup-main]: `src/py/vertebra/supervisor/_supervisor.py::run_supervisor`
[^py-sup-worker]: `src/py/vertebra/supervisor/_worker.py::resolve_worker_targets`
