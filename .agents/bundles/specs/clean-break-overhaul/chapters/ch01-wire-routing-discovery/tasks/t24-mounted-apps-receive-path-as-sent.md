---
type: Task
id: "ch01:t24"
chapter_id: ch01-wire-routing-discovery
title: "Rebuild mounted-app requests from the path as sent"
description: "Make MountedAppRunner, strip_mount_prefix, and the test client mount dispatch build child requests from Request.raw_path with the mount prefix segments removed, so mounted ASGI, WSGI, RSGI, and Vertebra apps receive repeated and trailing slashes as sent while routing and Request.path stay normalized."
worksheet_format: compact
status: stable
state: pending
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch01:t23"
read_set:
  - "src/py/vertebra/server/_vertebra_mount.py:166-302"
  - "src/py/vertebra/server/_dispatch.py::strip_mount_prefix"
  - "src/py/vertebra/testing/_mounts.py:71-90"
  - "src/py/vertebra/testing/_mounts.py:210-226"
  - "src/py/vertebra/testing/_mounts.py::_build_mount_request"
  - "src/py/vertebra/testing/_mounts.py::_split_matched_prefix"
  - "src/py/tests/unit/server/test_vertebra_mount.py"
  - "src/py/tests/unit/testing/test_client.py"
files:
  - src/py/vertebra/server/_vertebra_mount.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/testing/_mounts.py
tests:
  - src/py/tests/unit/server/test_vertebra_mount.py
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/testing/test_client.py
estimated_loc: 220
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: mount-runner
    resource: "repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner"
    title: "Mounted Vertebra app runner"
  - id: dispatch-strip
    resource: "repo:src/py/vertebra/server/_dispatch.py::strip_mount_prefix"
    title: "Prefix stripping for flattened mounted routes"
  - id: test-mounts
    resource: "repo:src/py/vertebra/testing/_mounts.py::resolve_test_mount"
    title: "Test client mount resolution"
tags:
  - mounts
  - path-normalization
  - python
---

## Objective & Scope Boundary

Mount dispatch rebuilds child requests from `request.path`, which is normalized. `MountedAppRunner.handle` strips the prefix from it, `MountedAppRunner._dispatch_child` joins it into the path for ASGI, WSGI, and RSGI children, `strip_mount_prefix` splits it for flattened routes, and `resolve_test_mount` strips it for the test clients[^mount-runner][^dispatch-strip][^test-mounts]. A mounted third-party app therefore loses the trailing slash its own router depends on, and a mounted `Vertebra` app's `raw_path` is no longer what the client sent.

This task rebuilds every child request from the as-sent path. Native routing still resolves through `Router`, which collapses repeated slashes and folds trailing slashes itself, and `Request.path` on the child stays normalized by its getter.

Out of scope: `AsgiScope` (`ch01:t23`), framework extension dispatchers (`ch01:t25`), and the WSGI `PATH_INFO` adjustment in `src/py/vertebra/server/_wsgi/_adapter.py`.

## Bounded Read Manifest

Read the ranges in `read_set`: `_strip_prefix`, `handle`, `_dispatch_endpoint`, and `_dispatch_child`; `strip_mount_prefix`; and the test client's mount resolution and request rebuild.

## Contracts & Edge Cases

1. **`src/py/vertebra/server/_dispatch.py`**: add `split_mount_prefix_as_sent(raw_path: str, segment_count: int) -> tuple[str, str]` and export it in `__all__`. Walk `raw_path` from the start: for each of `segment_count` segments, skip any run of `/`, then consume characters up to the next `/`. Return `(concrete, rest)` where `concrete` is `"/" + "/".join(consumed segments)` (or `""` when `segment_count` is `0`) and `rest` is the remaining text starting at its `/`, or `"/"` when nothing remains. `strip_mount_prefix` uses it on `request.raw_path.decode("latin-1")` in place of splitting `request.path`, so `cumulative_root` holds the concrete prefix without repeated slashes and the child target is the as-sent rest.
2. **`MountedAppRunner`**: store the prefix segment count for every prefix (static and parameterized) and replace `_strip_prefix` with a call to `split_mount_prefix_as_sent(request.raw_path.decode("latin-1"), count)[1]`. `handle` resolves with `self._router.resolve(request.method, stripped)` and builds `nested` from the as-sent `stripped`. `_dispatch_child` builds `full_path` from `request.raw_path.decode("latin-1")` in place of `request.path`.
3. **`src/py/vertebra/testing/_mounts.py`**: `resolve_test_mount` returns the stripped path as sent (split the as-sent path by the matched prefix's segment count with the same walk, imported from `vertebra.server._dispatch`), and `_build_mount_request` builds the mount request from it, so `SyncTestClient` and `AsyncTestClient` hand mounted apps the same path the worker does.
4. Write zero inline `#` comments.

Edge cases: `/api//v1/items/` under mount `/api` gives the child `raw_path == b"//v1/items/"` and `path == "/v1/items"`; `/tenants//42/orders/9/` under `/tenants/{tenant_id:int}` gives `raw_path == b"/orders/9/"`, `path == "/orders/9"`, and `state["root_path"] == "/tenants/42"`; a request for exactly `/api` gives the child `/`.

## Test Matrix

Use `@pytest.mark.parametrize` in the existing modules:

- `test_dispatch.py`: `split_mount_prefix_as_sent` cases for zero segments, one static segment, repeated slashes inside and after the prefix, a trailing slash, and the bare prefix; `strip_mount_prefix` returns a child whose `raw_path` keeps the trailing slash and whose `path` is normalized.
- `test_vertebra_mount.py`: a mounted `Vertebra` handler observes `request.path == "/items"` and `request.raw_path == b"/items/"` for `/sub/items/`; a nested ASGI child and a nested WSGI child observe `scope["path"] == "/items/"` and `PATH_INFO == "/items/"`.
- `test_client.py`: the same ASGI and WSGI observations through `SyncTestClient` for a mount on the root app.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_vertebra_mount.py src/py/vertebra/server/_dispatch.py src/py/vertebra/testing/_mounts.py
uv run --no-sync ruff format --check src/py/vertebra/server/_vertebra_mount.py src/py/vertebra/server/_dispatch.py src/py/vertebra/testing/_mounts.py
uv run --no-sync mypy src/py/vertebra/server/_vertebra_mount.py src/py/vertebra/server/_dispatch.py src/py/vertebra/testing/_mounts.py
uv run --no-sync pytest src/py/tests/unit/server/ src/py/tests/unit/testing/ -q --tb=short
env -u HTTP_PROXY -u HTTPS_PROXY -u http_proxy -u https_proxy NO_PROXY=127.0.0.1,localhost uv run --no-sync pytest src/py/tests/integration/server/test_server_nested_vertebra.py src/py/tests/integration/server/test_server_trailing_slash.py -q --tb=short
```

## Acceptance Criteria

- No mount dispatcher in `_vertebra_mount.py`, `_dispatch.py`, or `testing/_mounts.py` builds a child request from `request.path`.
- Mounted ASGI and WSGI apps receive the trailing slash as sent through the worker and through both test clients.
- All commands above exit `0`.
