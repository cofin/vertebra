---
type: Task
id: "ch01-server-runtime:t03"
chapter_id: ch01-server-runtime
title: "Strip ASGI fastpath over-checks"
description: "Delete always-true scope hasattr checks in wrap_asgi_fastpath and _cache_scope_body, and route _probe_and_cache_prebuffered_body through one body resolver shared with extract_scope_body_fast."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t20"
read_set:
  - "src/py/vertebra/server/_fastpath.py::wrap_asgi_fastpath"
  - "src/py/vertebra/server/_fastpath.py::extract_scope_body_fast"
  - "src/py/vertebra/server/_fastpath.py::_probe_and_cache_prebuffered_body"
  - "src/py/vertebra/server/_fastpath.py::_cache_scope_body"
  - "src/py/vertebra/server/_fastpath.py::resolve_relative_path"
  - "src/py/vertebra/_vertebra.pyi::AsgiScope"
files:
  - src/py/vertebra/server/_fastpath.py
tests:
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_zero_copy_buffer.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 0c245588
last_reviewed_commit: null
verification_evidence: "pytest test_zero_copy_buffer 22/22 + fastpath 48/48, ruff/mypy/pyright exit 0, host_fastpath_dispatch +1.6%"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 0c245588
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout finding 12"
  - id: native-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "AsgiScope mapping methods"
tags:
  - server
  - hot-path
  - asgi
---

# Strip ASGI fastpath over-checks

## Objective & Scope Boundary

ASGI scopes are either `dict` or native `AsgiScope`, and both implement `get`, `__contains__`, and `__setitem__` [^native-stub]. Delete checks for those methods and collapse the duplicate prebuffered-body logic [^scout]. Class: `equivalent`. No test edits are expected.

Keep: the `send` probes in `send_asgi_direct` and in `_fastpath_asgi_app` (`send.started`, `send.__self__`, `send_raw_response`), because `send` may come from a foreign ASGI server. Keep `isinstance(raw_method, str)` only if a foreign server can pass bytes; ASGI requires `str`, so delete it.

## Bounded Read Manifest

- `src/py/vertebra/server/_fastpath.py`: `resolve_relative_path`, `extract_scope_body_fast`, `wrap_asgi_fastpath` and its inner `_fastpath_asgi_app`, `_cache_scope_body`, `_probe_and_cache_prebuffered_body`.
- `src/py/vertebra/_vertebra.pyi::AsgiScope`.

## Contracts & Edge Cases

- `_fastpath_asgi_app`: replace `has_get` branches with `scope.get("type", "http")` and `scope["method"]`.
- `_cache_scope_body`: assign `scope["_vertebra_body_bytes"] = payload` without `hasattr` or `suppress`.
- `_probe_and_cache_prebuffered_body`: drop `hasattr(scope, "__contains__")`. Express the `body_bytes` and `receive.__self__.body_bytes` lookups through one private resolver that `extract_scope_body_fast` also uses, if both read the same sources. If they differ, keep both and note the difference here.
- `callable(receive)` and `isinstance(message, dict)` checks on ASGI messages: delete where the value comes from the ASGI contract.
- Keep `getattr(scope, "body_bytes", None)` because only native scopes expose it.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Native scope with prebuffered body | `AsgiScope` with `body_bytes` | Body cached once, limit enforced |
| Dict scope from foreign server | `dict` scope, streaming `receive` | Falls back to `receive` loop |
| Oversized body | Body above `max_body_size` | `PayloadTooLargeError` path returns 413 |
| Non-HTTP scope | `{"type": "lifespan"}` | Forwarded to fallback app |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/server/test_litestar_direct_fastpath.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py -q --tb=short
make bench-micro
```

Run `make bench-micro` before the edit and after it, and record the `host_fastpath_dispatch` and `asgi_scope_build_and_copy` results in `verification_evidence`.

## Acceptance Criteria

- `server/_fastpath.py` contains no `hasattr(scope,` call.
- The listed tests pass unchanged and `make bench-micro` shows no regression in `host_fastpath_dispatch`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 12.
[^native-stub]: `src/py/vertebra/_vertebra.pyi` — AsgiScope mapping methods.
