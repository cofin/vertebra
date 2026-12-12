---
type: Task
id: "perf-headroom:ch04:t05"
chapter_id: ch04-python-request-path
title: Compression backend resolved on the first eligible response
description: CompressionMiddleware imports nothing at construction, resolves its gzip, brotli, or zstd compressor callable on the first eligible response with today's fallback order, and caches the result, including "no backend", so later responses pay no import attempt.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t01"]
read_set:
  - src/py/vertebra/framework/middleware/_builtin.py
  - src/py/vertebra/utils/module_loader.py
  - src/py/vertebra/typing.py
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
files:
  - src/py/vertebra/framework/middleware/_builtin.py
tests:
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
estimated_loc: 190
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: middleware
    resource: repo:src/py/vertebra/framework/middleware/_builtin.py::CompressionMiddleware
    title: "Compression middleware"
  - id: compress-body
    resource: repo:src/py/vertebra/framework/middleware/_builtin.py::_compress_body
    title: "Per-response backend lookup"
  - id: loader
    resource: repo:src/py/vertebra/utils/module_loader.py::import_optional
    title: "Optional import with availability cache"
  - id: empty
    resource: repo:src/py/vertebra/server/_fastpath.py::wrap_asgi_fastpath
    title: "Existing Empty sentinel pattern for an unresolved slot"
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Measured failed-import cost"
tags: [compression, middleware, performance, free-threading]
---

# ch04:t05 — Compression Backend Resolved on the First Eligible Response

## Objective & Scope Boundary

A zstd or brotli response compressed in Python stops paying a failed import on every response: 75.8 µs for `compression.zstd` on Python 3.12 and 35.9 µs per missing brotli module (R4.3) [^headroom].
Resolution waits for the first response that needs the backend, so constructing the middleware imports nothing. A worker whose clients never ask for `br` or `zstd` never imports `brotli` or `zstandard`, a free-threaded build does not turn the GIL on at startup for an unused C extension, and a backend that fails to import with an error other than `ImportError` fails that request instead of startup.
`CompressionMiddleware`'s public signature stays `(config: CompressionConfig)` [^middleware]. Only the module lookup is cached; compressor objects are still built per call.

## Bounded Read Manifest

- `src/py/vertebra/framework/middleware/_builtin.py` — re-read `CompressionMiddleware.__init__`, `__call__`, `__slots__`, `_load_compressor`, and `_compress_body` [^compress-body].
  `ProxyHeadersMiddleware`, `build_builtin_middlewares`, and `_rebuild_request` in the same module carry the `Request.app` change; this task leaves them as it finds them.
- `src/py/vertebra/utils/module_loader.py` — `import_string` and `import_optional` [^loader].
- `src/py/vertebra/typing.py` — `Empty` and `EmptyType`, used as the unresolved marker the way `wrap_asgi_fastpath` uses them [^empty].
- `src/py/tests/unit/framework/test_native_middleware_and_logging.py::test_compression_config_gzip_threshold_vary_and_exclusions`.

## Contracts & Edge Cases

1. `_builtin.py` and the test module already lack `from __future__ import annotations`; no annotation step.
2. Add `_resolve_compressor(config: CompressionConfig) -> Callable[[bytes], tuple[str, bytes]] | None`. It runs the same lookups `_compress_body` runs today, in the same order:
   - `gzip`: `functools.partial` over a helper returning `("gzip", gzip.compress(body, compresslevel=level))`. No import.
   - `brotli`: `_load_compressor("brotli") or _load_compressor("brotlicffi")`; a helper returns `("br", mod.compress(body, quality=q))`; `None` when both are missing.
   - `zstd`: `_load_compressor("compression.zstd")` first, with `("zstd", mod.compress(body, level=l))`; else `import_optional("zstandard")`, building `ZstdCompressor(level=l)` per call; else `None`.
3. Add a `_compress` slot typed `Callable[[bytes], tuple[str, bytes]] | None | EmptyType`. `__init__` sets it to `Empty` and calls neither `_load_compressor` nor `import_optional`.
4. In `__call__`, where `_compress_body(body, self._config)` runs today (after every eligibility check and only when `accept-encoding` accepts the backend):

   ```python
   compress = self._compress
   if compress is Empty:
       compress = _resolve_compressor(self._config)
       self._compress = compress
   compressed = compress(body) if compress is not None else None
   ```

   A response that fails any earlier check, or whose client does not accept the backend, leaves `_compress` as it is.
5. A `None` result is cached, so a missing backend is looked up once per middleware instance.
6. Delete `_compress_body` once it has no caller.
7. With no backend, the response keeps its body and gains `Vary: Accept-Encoding`, as today.
8. Two threads that reach step 4 together on a free-threaded build both resolve and both store the same result; the single slot write publishes it, so no lock is needed.
9. A backend module installed after the first eligible response is not used. This changes no public name, response byte for a fixed environment, log line, or setting, so it meets the non-breaking rule.

## Test Matrix

In `test_native_middleware_and_logging.py`, calling `CompressionMiddleware(config)(request, call_next)` directly with a 2 KB JSON `Response`.

Lookup rows replace `_builtin._load_compressor` and `_builtin.import_optional` through `monkeypatch.setattr` with recorders that append each module name to a list and return either `None` or a fake module from `types.SimpleNamespace`. They need no optional dependency.

| Test | Assertion |
| --- | --- |
| Nothing imported at construction | For each backend, constructing the middleware leaves the recorder list empty |
| Ineligible responses do not resolve | A request without `accept-encoding`, and one below `minimum_size`, leave the list empty and the response unchanged |
| zstd lookup order | Recorder returns `None` for `compression.zstd` and a fake `zstandard` whose `ZstdCompressor(level=...).compress` returns `b"Z" + body`: list is `["compression.zstd", "zstandard"]`, `content-encoding: zstd`, body is the fake output |
| brotli lookup order | Recorder returns `None` for `brotli` and a fake `brotlicffi`: list is `["brotli", "brotlicffi"]`, `content-encoding: br` |
| Resolved once | Two eligible responses: the list after the second equals the list after the first |
| Missing backend cached | Recorder returns `None` for every name: first response is uncompressed with `Vary: Accept-Encoding`; the second adds nothing to the list and is also uncompressed |
| zstd prefers stdlib | With `pytest.importorskip("compression.zstd")` and no recorder, the body equals `compression.zstd.compress(body, level=...)` |
| brotli prefers `brotli` | With `pytest.importorskip("brotli")` and no recorder, the body equals `brotli.compress(body, quality=...)` |
| gzip unchanged | Existing gzip test passes unchanged |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/framework/middleware/_builtin.py src/py/tests/unit/framework/test_native_middleware_and_logging.py
uv run --no-sync mypy src/py/vertebra/framework/middleware/_builtin.py src/py/tests/unit/framework/test_native_middleware_and_logging.py
uv run --no-sync pytest src/py/tests/unit/framework/test_native_middleware_and_logging.py -q --tb=short
```

Benchmark: cases `compression_middleware_zstd` and `compression_middleware_brotli` on Python 3.12 with the chapter's measurement protocol. Each benchmark's probe response resolves the backend, so the timed responses read the cached slot. The keep rule applies.

## Acceptance Criteria

- Every row passes or skips only for a missing optional module.
- On Python 3.12, `compression_middleware_zstd` and `compression_middleware_brotli` each improve by more than the spread, or the change is restored with the result recorded. The commit body records both cases.

[^middleware]: repo:src/py/vertebra/framework/middleware/_builtin.py::CompressionMiddleware
[^compress-body]: repo:src/py/vertebra/framework/middleware/_builtin.py::_compress_body
[^loader]: repo:src/py/vertebra/utils/module_loader.py::import_optional
[^empty]: repo:src/py/vertebra/server/_fastpath.py::wrap_asgi_fastpath
[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
