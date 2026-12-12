---
type: Task
id: "ch01:t18"
chapter_id: ch01-wire-routing-discovery
title: "Migrate MountedAppRunner to PyO3 Router, delete server/_route_matcher.py, and update trailing-slash tests"
description: "Switch MountedAppRunner in server/_vertebra_mount.py onto PyO3 vertebra._vertebra.Router (replacing _child_for, mount_takes_precedence, and _current_matcher with Router::add_mount), delete src/py/vertebra/server/_route_matcher.py, rewrite test_route_matcher.py against PyO3 Router, and update test_server_trailing_slash.py for Litestar path vs raw_path normalization (#356)."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t14"
  - "ch01:t17"
read_set:
  - "src/py/vertebra/server/_vertebra_mount.py:1-263"
  - "src/py/vertebra/server/_route_matcher.py:1-315"
  - "src/py/tests/unit/server/test_route_matcher.py:1-210"
  - "src/py/tests/unit/server/test_vertebra_mount.py:1-160"
  - "src/py/tests/integration/server/test_server_trailing_slash.py:185-214"
files:
  - src/py/vertebra/server/_vertebra_mount.py
  - src/py/vertebra/server/_route_matcher.py
tests:
  - src/py/tests/unit/server/test_route_matcher.py
  - src/py/tests/unit/server/test_vertebra_mount.py
  - src/py/tests/integration/server/test_server_trailing_slash.py
estimated_loc: 175
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: py-route-matcher
    resource: "repo:src/py/vertebra/server/_route_matcher.py::RouteMatcher"
    title: "Python route matcher to delete"
  - id: core-router
    resource: "repo:src/rs/vertebra-core/src/router.rs::normalize_typed_path"
    title: "Shared Rust matchit Router"
tags:
  - router
  - cleanup
  - normalization
  - python
completed_at: 2026-12-12T23:29:10Z
blocked_reason: null
---

# Task ch01:t18 — Migrate MountedAppRunner to PyO3 Router, delete server/_route_matcher.py, and update trailing-slash tests

## Objective & Scope Boundary

Finish removing the duplicated Python route matcher (`src/py/vertebra/server/_route_matcher.py`) now that `TestClient` (`ch01:t14`) and `_dispatch.py` (`ch01:t17`) no longer import it[^py-route-matcher][^core-router]:

1. Migrate `MountedAppRunner` in `src/py/vertebra/server/_vertebra_mount.py` from `RouteMatcher`, `match_mount_prefix`, and `mount_takes_precedence` onto `vertebra._vertebra.Router` (`add_route` + `add_mount`) and `normalize_request_path`.
2. Delete `src/py/vertebra/server/_route_matcher.py`.
3. Rewrite `src/py/tests/unit/server/test_route_matcher.py` to test the native PyO3 `vertebra._vertebra.Router` and `normalize_request_path` directly (verifying parity for static routes, parameterized routes, parameterized mounts, `catch_all_depth <= mount.depth` precedence, `405` `allowed_methods`, custom HTTP methods, and Litestar path normalization without automatic `HEAD`-to-`GET` fallback).
4. Update `src/py/tests/integration/server/test_server_trailing_slash.py` (around line 210) to assert Litestar normalization (`request.path == "/users"`, `request.raw_path == "/users//"`, `#356`).

Write zero inline `#` comments in Python; use PEP 585/604 types and Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/server/_vertebra_mount.py:1-263` — `MountedAppRunner` construction, `_current_matcher`, `_child_for`, route matching, mount prefix stripping, and discovery fallback.
- `src/py/vertebra/server/_route_matcher.py:1-315` — full file slated for deletion (verify zero symbols remain imported anywhere in the repo).
- `src/py/tests/unit/server/test_route_matcher.py:1-210` — existing matcher unit tests to migrate to PyO3 `Router`.
- `src/py/tests/unit/server/test_vertebra_mount.py:1-160` — `MountedAppRunner` unit tests.
- `src/py/tests/integration/server/test_server_trailing_slash.py:185-214` — `//` path normalization assertion.

## Contracts & Edge Cases

- In `src/py/vertebra/server/_vertebra_mount.py`:
  - Remove all imports from `vertebra.server._route_matcher` (`DiscoveryMatch`, `MethodNotAllowedMatch`, `RouteMatch`, `RouteMatcher`, `RouteResolution`, `match_mount_prefix`, `mount_takes_precedence`).
  - Import `Router` and `normalize_request_path` from `vertebra._vertebra`, and `find_document` from `vertebra.server._discovery`.
  - In `MountedAppRunner.__init__`:
    - Build `self._router = Router()` once from `app.handler_index` (`self._router.add_route(info.method, info.path, handler_id)`) AND every child mount in `self._children` (`for idx, (rel_prefix, _joined, _runner, _proto) in enumerate(self._children): self._router.add_mount(rel_prefix, idx)`).
    - Because Rust `vertebra_core::router::Router` implements the exact `catch_all_depth <= mount.depth` precedence rule natively, delete `_child_for`, `_current_matcher`, and `self._matcher` completely.
  - In `MountedAppRunner.handle(self, request: Request)`:
    - Compute the stripped child path by segment count when `self._prefix` contains `{` (or `request.path[len(self._prefix):] or "/"` for static prefixes, `#349`).
    - Resolve `match = self._router.resolve(request.method, stripped)`.
    - If `match.kind == "found" and not match.is_mount`: bind `handler_id = match.handler_id` and `path_params = dict(match.params) if match.params else None` onto the rebuilt `nested` `Request` (converting `PyRouteMatchResult.params: list[tuple[str, str]]` to `dict[str, str]` because `Request.from_parts` requires `Option<&Bound<'py, PyDict>>`, matching `ch01:t14`).
    - Otherwise: bind `handler_id = 0` and `path_params = None` so `_dispatch_endpoint` handles discovery documents, child mounts, 405, and 404 inside `self._pipeline`.
  - In `MountedAppRunner._dispatch_endpoint(self, request: Request)`:
    - If `request.handler_id in self._handlers`: call `await self._endpoint(request)`.
    - Otherwise resolve `match = self._router.resolve(request.method, request.path)`:
      1. If `match.kind == "found" and match.is_mount`: look up `child = self._children[match.mount_index]`. First check `self._app._discovery_documents` on `normalize_request_path(request.path)` (preserving ingress precedence: own non-mount route > discovery document for `GET`/`HEAD`/`OPTIONS` with preflight > child mount > 405 > 404), then dispatch `await self._dispatch_child(child, request)` when no discovery document matches.
      2. If `request.method in {"GET", "HEAD", "OPTIONS"}`: check `doc = find_document(self._app._discovery_documents, normalize_request_path(request.path))`; if found (and for `OPTIONS`, `doc.preflight_headers` is non-empty), return `_discovery_response(doc, request)` (applying `before_send` when configured). Because `_app._discovery_documents` is read directly on lookup, documents published after startup are served immediately without rebuilding `self._router`.
      3. If `match.kind == "method_not_allowed"`: raise/handle `MethodNotAllowedException(headers={"allow": ", ".join(sorted(match.allowed_methods))})` via `handle_exception_async`.
      4. Otherwise fall through to `await self._endpoint(request)` (404 / custom `NotFoundException`).
- Delete `src/py/vertebra/server/_route_matcher.py` completely; verify `rg "_route_matcher|RouteMatcher" src/py/` returns zero matches.
- In `src/py/tests/integration/server/test_server_trailing_slash.py`:
  - Update the repeated-slash assertion (`GET /users//`) to assert `payload["path"] == "/users"` and `payload["raw_path"] == "/users//"`, matching Litestar's `normalize_path` contract (`#356`).
  - Keep `preserve_trailing_slash=True` tests asserting `/strict/` matches `/strict/` and `/strict//`.

## Test Matrix

- Rewrite `src/py/tests/unit/server/test_route_matcher.py` against `vertebra._vertebra.Router` and `normalize_request_path`:
  - Static routes, typed params (`/items/{id:int}`), wildcard catch-all, `catch_all_depth <= mount.depth` mount precedence, custom methods (`PROPFIND`), `405` `allowed_methods`, parameterized mounts (`/tenants/{tenant_id:int}`), and `normalize_request_path` edge cases (`""`, `"///"`, `"/users//42/"`, `"/strict/"`).
  - Verify `HEAD` on a `GET`-only path returns `method_not_allowed` (or hits a mount when mounted, with NO automatic `HEAD`-to-`GET` fallback).
- Run `src/py/tests/unit/server/test_vertebra_mount.py` (including a parameterized child route verifying `dict(match.params)` passes `Request.from_parts` without `TypeError`) and `src/py/tests/integration/server/test_server_trailing_slash.py` (against the rebuilt `vertebra-server` from `ch01:t16`).

## Verification

```bash
test ! -e src/py/vertebra/server/_route_matcher.py
uv run --no-sync ruff check src/py/vertebra/server/_vertebra_mount.py src/py/tests/unit/server/test_route_matcher.py src/py/tests/unit/server/test_vertebra_mount.py src/py/tests/integration/server/test_server_trailing_slash.py
uv run --no-sync mypy src/py/vertebra/server/_vertebra_mount.py
uv run --no-sync pytest src/py/tests/unit/server/test_route_matcher.py src/py/tests/unit/server/test_vertebra_mount.py src/py/tests/integration/server/test_server_trailing_slash.py -q --tb=short
```

## Acceptance Criteria

- `src/py/vertebra/server/_route_matcher.py` is deleted and zero imports of `_route_matcher` remain anywhere in `src/py/`.
- `MountedAppRunner` routes exclusively through PyO3 `vertebra._vertebra.Router` (`add_route` + `add_mount`) with `_child_for` and `_current_matcher` removed.
- All tests in `test_route_matcher.py`, `test_vertebra_mount.py`, and `test_server_trailing_slash.py` pass.

## Notes & Discoveries

- `src/py/tests/unit/server/test_dispatch_handler_spec.py` (outside `ch01:t18` ownership; updated earlier in `ch02:t21` / commit `8a0d5302`) still imports `DiscoveryMatch`, `MethodNotAllowedMatch`, `NotFoundMatch`, `_CatchAllEdge`, and `_RouteEntry` from the deleted `vertebra.server._route_matcher` module for `test_server_struct_gc_configuration`. Those 5 dead entries must be removed before full-repo `mypy` (`make lint`) and `test_dispatch_handler_spec.py` pass.
- `Router` and `normalize_request_path` are accessed from `vertebra._vertebra` via a typed `Protocol` seam (`_NATIVE_EXT: Any = _vertebra`) because `src/py/vertebra/_vertebra.pyi` is updated in `ch01:t19`.
- Full `make lint` was not run because `ch01:t19` has not yet updated `_vertebra.pyi` for `stubtest` and `test_dispatch_handler_spec.py` retains the stale `_route_matcher` import noted above; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` all passed on every owned file and test.
