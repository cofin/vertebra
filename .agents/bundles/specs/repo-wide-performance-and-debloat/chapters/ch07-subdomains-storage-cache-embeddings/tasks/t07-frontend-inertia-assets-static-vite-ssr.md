---
type: Task
id: "ch07:t07"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Optimize frontend Inertia, AssetManifest, static, ViteBridge, and SSR"
description: "Cache Inertia disk manifest hash and gather async props, cache AssetManifest.resolve_entry and static.py realpath/non-nonce shells, fix ViteBridge._early_hints race, pool sidecar SSR HTTP, harden StdioIPCTransport cancel framing, and trim -510 LOC."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch01:t07"
read_set:
  - src/py/vertebra/framework/frontend/inertia/__init__.py
  - src/py/vertebra/framework/frontend/assets.py
  - src/py/vertebra/framework/frontend/static.py
  - src/py/vertebra/framework/frontend/vite.py
  - src/py/vertebra/framework/frontend/ssr/__init__.py
  - src/py/vertebra/framework/frontend/ssr/_ipc.py
files:
  - src/py/vertebra/framework/frontend/inertia/__init__.py
  - src/py/vertebra/framework/frontend/assets.py
  - src/py/vertebra/framework/frontend/static.py
  - src/py/vertebra/framework/frontend/vite.py
  - src/py/vertebra/framework/frontend/ssr/__init__.py
  - src/py/vertebra/framework/frontend/ssr/_ipc.py
tests:
  - src/py/tests/unit/framework/test_inertia_middleware.py
  - src/py/tests/unit/framework/test_inertia_state_and_redirects.py
  - src/py/tests/unit/framework/test_static_spa.py
  - src/py/tests/unit/framework/test_vite.py
  - src/py/tests/unit/framework/test_ssr.py
estimated_loc: -510
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: frontend-inertia
    resource: repo:src/py/vertebra/framework/frontend/inertia/__init__.py::InertiaMiddleware
    title: "Uncached disk manifest hash and serial async prop resolution"
  - id: frontend-assets
    resource: repo:src/py/vertebra/framework/frontend/assets.py::AssetManifest
    title: "Uncached recursive chunk walk in AssetManifest.resolve_entry"
  - id: frontend-static
    resource: repo:src/py/vertebra/framework/frontend/static.py::_resolve_safe_file
    title: "Per-request directory realpath and non-nonce SPA shell recomputation"
  - id: frontend-vite
    resource: repo:src/py/vertebra/framework/frontend/vite.py::ViteBridge
    title: "Mutable shared _early_hints race across concurrent requests"
  - id: frontend-ssr
    resource: repo:src/py/vertebra/framework/frontend/ssr/__init__.py::_BaseSidecarSSRClient
    title: "Unpooled urllib.request.urlopen per SSR sidecar render"
  - id: frontend-ipc
    resource: repo:src/py/vertebra/framework/frontend/ssr/_ipc.py::StdioIPCTransport
    title: "Partial stdin frame corruption on timeout or cancellation during drain"
tags:
  - frontend
  - inertia
  - ssr
  - static
  - concurrency
---

# ch07:t07 — Optimize frontend Inertia, AssetManifest, static, ViteBridge, and SSR

## Objective & Scope Boundary

Eliminate redundant disk hashing, manifest graph walks, per-request `realpath()` calls, unpooled sidecar HTTP connections, and two concurrency/framing races across `framework/frontend/`, alongside `-510` LOC non-breaking cleanup.

- **Inertia (`inertia/__init__.py`)**[^frontend-inertia]:
  - Cache `_compute_manifest_version()` keyed by `(manifest_path, stat.st_mtime_ns, stat.st_size)` (guarded by `threading.Lock`) so unchanged manifests are not re-read and hashed twice per request.
  - Resolve multiple async/callable props in `aresolve_props()` concurrently via `asyncio.gather()` while preserving original key order and exception propagation.
- **Asset manifest (`assets.py`)**[^frontend-assets]:
  - Cache `AssetManifest.resolve_entry()` graph traversal output (chunk lists, CSS, SRI attrs, early hints, and tag templates) keyed by `(entry_name, asset_url, preload_dynamic)` using a lock-protected cache (external or attached without breaking frozen struct semantics), substituting `csp_nonce` into precomputed tag templates on cache hit.
- **Static & SPA serving (`static.py`)**[^frontend-static]:
  - Pre-resolve configured root `directories` to canonical `Path`s once when building the static handler instead of calling `directory.resolve()` on every request.
  - Cache rendered non-nonce SPA HTML shell bytes/ETag keyed by `(file_path, mtime_ns, size)` so repeated SPA fallback hits avoid re-reading and rebuilding shell strings.
- **Vite bridge (`vite.py`)**[^frontend-vite]:
  - Fix the concurrent request race on `ViteBridge._early_hints` by tracking the current request/task's resolved `EarlyHintsSpec` in a `contextvars.ContextVar` (keeping `self._early_hints` as a thread-safe fallback when read outside the request context so existing single-request tests keep passing).
- **SSR sidecar & stdio IPC (`ssr/__init__.py`, `ssr/_ipc.py`)**[^frontend-ssr][^frontend-ipc]:
  - Replace per-render `urllib.request.urlopen` in `SyncSidecarSSRClient` and `AsyncSidecarSSRClient` with pooled `SyncHttpClient` / `AsyncHttpClient` (`vertebra._vertebra`), closing clients in `stop()` / `aclose()`.
  - Fix `StdioIPCTransport.send_request()` write cancellation/timeout framing: track whether `process.stdin.write(frame_bytes)` has begun; if `drain()` is interrupted by `TimeoutError` or `CancelledError`, mark the subprocess stream desynchronized and terminate/restart the worker rather than letting subsequent requests interleave into a half-written frame.
  - Do NOT overlap `ch01:t07`'s `stdout=PIPE`/`stderr=PIPE` deadlock fix in `ssr/__init__.py`; preserve it intact.
- **Non-breaking cleanup (`~-510` LOC)**: Consolidate duplicated sync/async Inertia prop/render helpers, static response builders, and SSR client wrappers across the 6 frontend files.

Out of scope: `ch01:t07`'s subprocess pipe deadlock fix, `_FALLBACK_CLIENT_SUBPATHS` `./agent/*` additions in `assets.py` (owned by downstream `ch08:t07`, which depends on `ch07:t07`), `framework/frontend/dev.py`, `fragments.py`, `htmx.py`, and Rust `vertebra-bundler` (`ch03`).

## Bounded Read Manifest

- `src/py/vertebra/framework/frontend/inertia/__init__.py`
- `src/py/vertebra/framework/frontend/assets.py`
- `src/py/vertebra/framework/frontend/static.py`
- `src/py/vertebra/framework/frontend/vite.py`
- `src/py/vertebra/framework/frontend/ssr/__init__.py`
- `src/py/vertebra/framework/frontend/ssr/_ipc.py`

## Contracts & Edge Cases

- **Inertia manifest invalidation**: Editing or replacing the manifest file on disk updates `(mtime_ns, size)` and immediately invalidates the cached version hash; missing manifest still returns the same fallback value.
- **Inertia `aresolve_props` ordering & errors**: When `to_resolve` has 0 or 1 awaitable items, skip `asyncio.gather` overhead; when 2+ items run via `asyncio.gather`, dict insertion order matches `to_resolve` order and any prop exception propagates unchanged.
- **`AssetManifest` frozen immutability**: Caching `resolve_entry` must not break `msgspec.Struct(frozen=True)` equality, hashing, or JSON decoding; invalid entry names still raise `KeyError`.
- **Static symlink confinement preserved**: Pre-resolving root directories must still reject symlinks inside the root pointing outside `canonical_root` (`follow_symlinks=False`) and still block all `PROTECTED_METADATA_FILENAMES` paths.
- **`StdioIPCTransport` cancel safety**: If cancellation hits BEFORE `process.stdin.write()` runs (while waiting for `_write_lock`), the subprocess stays healthy and running; if cancellation/timeout hits AFTER `write()` while awaiting `drain()`, the subprocess is cleanly reset so the next request restarts a clean pipe.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Inertia manifest cache + invalidation | Call `get_version()` twice on unchanged file, then overwrite file and call again | File read/hashed once for identical `(mtime_ns, size)` and recomputed after edit |
| Inertia concurrent async props | 3 async props sleeping 20 ms each | Total wall time ~20–30 ms instead of ~60 ms; output key order preserved |
| `AssetManifest.resolve_entry` cache | Resolve same entry with two distinct `csp_nonce` values | Graph walked once; each response carries its exact escaped `nonce="..."` attribute |
| `ViteBridge` concurrent `early_hints` | Two concurrent async tasks calling `asset_tags("a.ts")` and `asset_tags("b.ts")` | Each task reads its own `early_hints` via `ContextVar` without cross-contamination |
| Sidecar HTTP pool & `StdioIPCTransport` cancel | Sidecar renders reuse pooled client; timeout during `stdin.drain()` | Next `send_request()` sees fresh restarted worker with clean NDJSON framing |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/frontend/inertia/__init__.py src/py/vertebra/framework/frontend/assets.py src/py/vertebra/framework/frontend/static.py src/py/vertebra/framework/frontend/vite.py src/py/vertebra/framework/frontend/ssr/__init__.py src/py/vertebra/framework/frontend/ssr/_ipc.py
uv run --no-sync mypy src/py/vertebra/framework/frontend/inertia/__init__.py src/py/vertebra/framework/frontend/assets.py src/py/vertebra/framework/frontend/static.py src/py/vertebra/framework/frontend/vite.py src/py/vertebra/framework/frontend/ssr/__init__.py src/py/vertebra/framework/frontend/ssr/_ipc.py
uv run --no-sync pytest src/py/tests/unit/framework/test_inertia_middleware.py src/py/tests/unit/framework/test_inertia_state_and_redirects.py src/py/tests/unit/framework/test_static_spa.py src/py/tests/unit/framework/test_vite.py src/py/tests/unit/framework/test_ssr.py -q --tb=short
```

## Acceptance Criteria

- [ ] Inertia caches disk manifest hashes by `(path, mtime_ns, size)` and resolves independent async props concurrently.
- [ ] `AssetManifest.resolve_entry()` caches dependency graph walks and `static.py` caches canonical roots and non-nonce SPA shells without weakening symlink/metadata guards.
- [ ] `ViteBridge.early_hints` is isolated per concurrent task via `ContextVar`.
- [ ] Sidecar SSR clients use pooled `SyncHttpClient`/`AsyncHttpClient`, `StdioIPCTransport` resets on interrupted writes, and `ch01:t07`'s pipe fix remains intact.
- [ ] Net LOC drops by ~`-510` lines and Ruff, Mypy, and all 5 frontend unit test suites pass.

[^frontend-inertia]: `repo:src/py/vertebra/framework/frontend/inertia/__init__.py::InertiaMiddleware`
[^frontend-assets]: `repo:src/py/vertebra/framework/frontend/assets.py::AssetManifest`
[^frontend-static]: `repo:src/py/vertebra/framework/frontend/static.py::_resolve_safe_file`
[^frontend-vite]: `repo:src/py/vertebra/framework/frontend/vite.py::ViteBridge`
[^frontend-ssr]: `repo:src/py/vertebra/framework/frontend/ssr/__init__.py::_BaseSidecarSSRClient`
[^frontend-ipc]: `repo:src/py/vertebra/framework/frontend/ssr/_ipc.py::StdioIPCTransport`
