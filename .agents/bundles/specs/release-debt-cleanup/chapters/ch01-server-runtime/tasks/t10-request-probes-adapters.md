---
type: Task
id: "ch01-server-runtime:t10"
chapter_id: ch01-server-runtime
title: "Drop duck-typed requests in protocol adapters (PA-04)"
description: "Delete AsgiRunner._build_scope_from_stub and the non-native fallbacks in _build_scope and _extract_body, rebuild handle_path on a native Request, and drop header duck typing in the RSGI and WSGI adapters."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch01-server-runtime:t09"
read_set:
  - "src/py/vertebra/server/_asgi/_runner.py::AsgiRunner._build_scope"
  - "src/py/vertebra/server/_asgi/_runner.py::AsgiRunner._build_scope_from_stub"
  - "src/py/vertebra/server/_asgi/_runner.py::AsgiRunner._extract_body"
  - "src/py/vertebra/server/_asgi/_runner.py::AsgiRunner.handle_path"
  - "src/py/vertebra/server/_asgi/_runner.py::_InlineAsgiRequest"
  - "src/py/vertebra/server/_rsgi/_adapter.py"
  - "src/py/vertebra/server/_wsgi/_adapter.py"
  - "src/py/vertebra/_vertebra.pyi::Request.from_parts"
files:
  - src/py/vertebra/server/_asgi/_runner.py
  - src/py/vertebra/server/_rsgi/_adapter.py
  - src/py/vertebra/server/_wsgi/_adapter.py
  - src/py/tests/unit/server/test_asgi.py
  - src/py/tests/unit/server/test_rsgi_protocol.py
  - src/py/tests/unit/server/test_wsgi.py
  - docs/changelog/index.md
  - CHANGELOG.md
tests:
  - src/py/tests/unit/server/test_asgi.py
  - src/py/tests/unit/server/test_asgi_scope_and_extensions.py
  - src/py/tests/unit/server/test_rsgi_protocol.py
  - src/py/tests/unit/server/test_wsgi.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: d2b9a516
last_reviewed_commit: null
verification_evidence: "pytest 213 passed + test_e2e/litestar/hotpath migrated, ruff/mypy/pyright exit 0, zero _build_scope_from_stub/_InlineAsgiRequest hits"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: d2b9a516
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout finding 11"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register row PA-04"
  - id: server-reference
    resource: docs/reference/server.md
    title: "AsgiRunner, RsgiAdapter, and WsgiAdapter reference entries"
tags:
  - server
  - asgi
  - rsgi
  - wsgi
  - public-api
---

# Drop duck-typed requests in protocol adapters (PA-04)

## Objective & Scope Boundary

`AsgiRunner` builds scopes from duck-typed request objects through a 60-line stub builder whose docstring says it serves tests [^scout]. `AsgiRunner`, `RsgiAdapter`, and `WsgiAdapter` are documented [^server-reference], so this is the adapter half of approved PA-04 [^root-spec]. Class: `behavior_change`, public. This task runs after `t09` and before `t12` and `t18`. It leaves the trailer-frame code in `_runner.py` to `ch08` (PA-21).

Keep: `RsgiAdapter.__call__` and `WsgiAdapter.__call__` acceptance of `RequestBatch | Iterable[Request]`. Keep `AsgiRunner._resolve_fastpath` probes of host-framework app state, which are foreign objects.

## Bounded Read Manifest

- `src/py/vertebra/server/_asgi/_runner.py`: `_InlineAsgiRequest`, `AsgiRunner.handle_path`, `run_single`, `_build_scope`, `_build_scope_from_stub`, `_extract_body`.
- `src/py/vertebra/server/_rsgi/_adapter.py` header handling (`req_headers.items() if hasattr(req_headers, "items")`).
- `src/py/vertebra/server/_wsgi/_adapter.py` header handling (`raw_headers.items() if hasattr(raw_headers, "items")`).
- `src/py/vertebra/_vertebra.pyi::Request.from_parts` and `Headers`.

## Contracts & Edge Cases

- `_build_scope(request: Request) -> AsgiScope` calls `request.asgi_scope(self._mount_prefix or None)` and applies lifespan state. Delete `_build_scope_from_stub`.
- `_extract_body(request: Request) -> Buffer` returns `request.body_view`, falling back to `request.body or b""` on `BufferError`.
- `handle_path(path, *, method="GET", headers=None, body=None, query=None, request_id=0)` keeps its public signature. It builds `Request.from_parts(method, path_with_query, body, request_id or None, headers=...)` and calls `run_single`. Delete `_InlineAsgiRequest`.
- Check whether `Request.from_parts` splits `?query` from `path`. If it does not, record that here and route the gap through `/flow:revise`; do not keep the stub builder.
- RSGI and WSGI adapters: request headers are native `Headers`; call `.items()` or `asgi_items()` directly and delete the `hasattr` and `isinstance(k, str)` branches.
- Rewrite adapter tests that pass fake request objects onto `Request.from_parts`.
- Extend the PA-04 changelog entry from `t09` to name `AsgiRunner`, `RsgiAdapter`, and `WsgiAdapter`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| `handle_path` POST with body | `test_asgi.py` existing case | Same status and body |
| `handle_path` with query | `query="a=1"` | App sees `query_string == b"a=1"` |
| Mounted runner | Mount prefix `/api` | `root_path` and stripped path correct |
| RSGI headers | Native `Headers` | Same header pairs as before |
| WSGI environ headers | Native `Headers` | `HTTP_*` keys unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_asgi.py src/py/tests/unit/server/test_asgi_scope_and_extensions.py src/py/tests/unit/server/test_rsgi_protocol.py src/py/tests/unit/server/test_wsgi.py src/py/tests/unit/extensions/test_fastapi_plugin.py -q --tb=short
```

## Acceptance Criteria

- `git grep -n "_build_scope_from_stub\|_InlineAsgiRequest" src docs .agents/bundles/knowledge` returns no hits.
- `hasattr(` does not appear in the header paths of `_rsgi/_adapter.py` and `_wsgi/_adapter.py`.
- The listed tests pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 11.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register row PA-04.
[^server-reference]: `docs/reference/server.md` — AsgiRunner, RsgiAdapter, and WsgiAdapter reference entries.
