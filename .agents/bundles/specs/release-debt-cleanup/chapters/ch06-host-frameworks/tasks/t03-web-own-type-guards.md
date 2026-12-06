---
type: Task
id: "ch06-host-frameworks:t03"
chapter_id: ch06-host-frameworks
title: "Type shared web offload config and own lookups"
description: "Replace getattr probes on host VertebraConfig toggles, our own MsgspecJSONResponse classes, ExtractedRoute, and RouteCompiler in _web, FastAPI router, and Flask fastpath."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t01"
read_set:
  - "src/py/vertebra/extensions/_web/asgi_starlette.py::offload_asgi_middlewares"
  - "src/py/vertebra/extensions/_web/asgi_starlette.py::has_non_offloadable_asgi_middleware"
  - "src/py/vertebra/extensions/_web/fastpath_base.py::_build_buffered_response_types"
  - "src/py/vertebra/extensions/fastapi/router.py"
  - "src/py/vertebra/extensions/flask/fastpath.py::FastPath.wrap_wsgi"
  - "src/py/vertebra/extensions/starlette/config.py::VertebraConfig"
  - "src/py/vertebra/extensions/fastapi/config.py::VertebraConfig"
files:
  - src/py/vertebra/extensions/_web/asgi_starlette.py
  - src/py/vertebra/extensions/_web/fastpath_base.py
  - src/py/vertebra/extensions/fastapi/router.py
  - src/py/vertebra/extensions/flask/fastpath.py
tests:
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: edf8d01b
last_reviewed_commit: null
verification_evidence: "OffloadToggles Protocol, direct MsgspecJSONResponse/regex_pattern/_app reads, host_fastpath_dispatch 22.1k ops/s, 119 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: edf8d01b
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - over-check
  - starlette
  - fastapi
  - flask
---

# Type shared web offload config and own lookups

## Objective & Scope Boundary

Remove probes on types this package owns (scout findings 2 and 3, class `equivalent`) [^scout].

- `_web/asgi_starlette.py::offload_asgi_middlewares` and `has_non_offloadable_asgi_middleware` read `getattr(config, "offload_*", True)`. Add a private `Protocol` named `OffloadToggles` in `_web/asgi_starlette.py` with the four `bool` fields and type `config` as `OffloadToggles | None`.
- `_web/fastpath_base.py::_build_buffered_response_types` reads `getattr(mod, "MsgspecJSONResponse", None)` plus `isinstance(cls, type)` on our own response modules. Read `mod.MsgspecJSONResponse` directly. Keep the `import_optional` calls for the host modules.
- `fastapi/router.py` reads `getattr(entry, "regex_pattern", None)` on `ExtractedRoute`. Read `entry.regex_pattern`.
- `flask/fastpath.py::FastPath.wrap_wsgi` reads `getattr(self._compiler, "_app", None)`. `RouteCompiler` owns `_app`; read it directly and keep `getattr(app, "wsgi_app", None)` on the Flask app.

## Bounded Read Manifest

- `_web/asgi_starlette.py::offload_asgi_middlewares`, `has_non_offloadable_asgi_middleware`.
- `_web/fastpath_base.py::_build_buffered_response_types`.
- `fastapi/router.py` fallback route loop after `match_with_params`.
- `flask/fastpath.py::FastPath.wrap_wsgi` and `src/py/vertebra/server/_routing.py::BaseRouteCompiler`.
- `starlette/config.py::VertebraConfig` and `fastapi/config.py::VertebraConfig` (field names only).

## Contracts & Edge Cases

- `_web` must not import `vertebra.extensions.starlette` or `vertebra.extensions.fastapi` config modules. `test_fastapi_plugin.py` forbids FastAPI importing the Starlette extension; the `Protocol` avoids both imports.
- The Starlette and FastAPI `getattr(starlette_mod, name, None)` reads on the host `starlette.responses` module stay; they are host lookups.
- Keep `_web/fastpath_base.py` hot-path helpers (`serialize_buffered_response`, `preseed_request_body`) free of extra call frames or per-request probes.
- Hot path: Run `make bench-micro` before the first edit and after the last edit, and record the `host_fastpath_dispatch` result (Starlette `FastPath.dispatch`, added by `ch01-server-runtime:t20`) in `verification_evidence`. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the measurement.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Offload toggles off | `test_starlette_plugin.py`, `test_fastapi_plugin.py` | Matching spec is `None` |
| Buffered `MsgspecJSONResponse` serialized directly | `test_fastapi_plugin.py` | Passes unchanged |
| Regex fallback route match | `test_fastapi_plugin.py` | Passes unchanged |
| Flask `wrap_wsgi()` with no explicit app | `test_flask_plugin.py` | Falls back to `app.wsgi_app` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_flask_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- No `getattr(config, "offload_` call remains under `_web/`.
- `_build_buffered_response_types` has no `getattr` on Vertebra modules.
- `make bench-micro` shows no regression.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
