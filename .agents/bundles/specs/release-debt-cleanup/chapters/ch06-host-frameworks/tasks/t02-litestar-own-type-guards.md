---
type: Task
id: "ch06-host-frameworks:t02"
chapter_id: ch06-host-frameworks
title: "Type Litestar offload config and router lookups"
description: "Replace getattr probes on VertebraConfig, RouterTable, and ExtractedRoute in the Litestar offload and fastpath modules, delete _fallback_match_with_params, and inline _get_scope_state_cls."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t01"
read_set:
  - "src/py/vertebra/extensions/litestar/offload.py::offload_middlewares"
  - "src/py/vertebra/extensions/litestar/config.py::VertebraConfig"
  - "src/py/vertebra/extensions/litestar/fastpath.py::_compile_routes_from_table"
  - "src/py/vertebra/extensions/litestar/fastpath.py::_fallback_match_with_params"
  - "src/py/vertebra/extensions/litestar/router.py::ExtractedRoute"
  - "src/py/vertebra/server/_routing.py::RouterTable"
files:
  - src/py/vertebra/extensions/litestar/offload.py
  - src/py/vertebra/extensions/litestar/fastpath.py
tests:
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/server/test_litestar_rust_offload.py
  - src/py/tests/unit/server/test_litestar_routing_acceleration.py
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: 2cd6b0da
last_reviewed_commit: null
verification_evidence: "typed Litestar offload config & direct RouterTable/max_body_size checks, 110 passed, host_fastpath_dispatch 21.8k->21.3k ops/s (noise; chapter baseline check PASSED), ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:15:00Z"
commit: 2cd6b0da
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
  - litestar
  - hot-path
---

# Type Litestar offload config and router lookups

## Objective & Scope Boundary

Remove probes on types this package owns (scout findings 2, 3, and 15a, class `equivalent`) [^scout].

- `litestar/offload.py::offload_middlewares` takes `config: Any`. Type it `VertebraConfig | None` from `litestar/config.py` and read `cfg.offload_compression`, `cfg.offload_cors`, `cfg.offload_static_files`, and `cfg.offload_openapi` directly.
- `litestar/fastpath.py::FastPath.dispatch` calls `table.match_with_params` only when `hasattr(table, "match_with_params")`. `RouterTable` always has it, so call it directly and delete `_fallback_match_with_params`.
- `litestar/fastpath.py::_compile_routes_from_table` reads `getattr(vtb_cfg, "offload_cors", True)` and `getattr(entry, "injection_setup", None)`. Read the declared attributes directly.
- `litestar/fastpath.py::_get_scope_state_cls` only returns the module global `ScopeState`. Delete it and use `ScopeState` at its call sites.
- `litestar/fastpath.py:271`: delete the duplicate `if compiled.max_body_size is not None and len(resolved_body) > compiled.max_body_size: return None` check immediately after `_resolve_request_body` (`:264-270`), enforcing `max_body_size` in a single pass inside `_resolve_request_body`.

Out of scope: the `ScopeState` and `ASGIResponse` stand-ins (task t23, PA-15) and every probe on Litestar handlers, apps, and layers.

## Bounded Read Manifest

- `litestar/offload.py::offload_middlewares` (config read block).
- `litestar/config.py::VertebraConfig` (four `offload_*` fields).
- `litestar/fastpath.py::FastPath.dispatch` (`:264-272`), `_resolve_request_body`, `_compile_routes_from_table`, `_fallback_match_with_params`, `_get_scope_state_cls`.
- `litestar/router.py::ExtractedRoute` (`injection_setup` field).
- `src/py/vertebra/server/_routing.py::RouterTable.match_with_params`.

## Contracts & Edge Cases

- `app.state.get("vertebra_config")` reads a host object and may return `None` or a user value. Keep the `None` default; type the result as `VertebraConfig | None` with one `cast` at that read.
- `getattr(handler, "_injection_setup", None)` probes a Litestar handler and stays.
- Tests that pass `SimpleNamespace` configs or tables move to real `VertebraConfig` and `RouterTable` instances.
- Hot path: Run `make bench-micro` before the first edit and after the last edit, and record the `host_fastpath_dispatch` result in `verification_evidence`. No micro case drives Litestar offload middleware, so the chapter-end `make bench-check` is the gate for that path. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the measurement.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Offload toggles each `False` | `test_litestar_rust_offload.py` | Matching spec is `None` |
| Route match with path params | `test_litestar_direct_fastpath.py` | Same params as before |
| Handler with `injection_setup` | `test_litestar_direct_fastpath.py` | Not direct-dispatch eligible |
| Tests using fake tables | same files | Rewritten onto `RouterTable` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_plugin.py src/py/tests/unit/server/test_litestar_direct_fastpath.py src/py/tests/unit/server/test_litestar_rust_offload.py src/py/tests/unit/server/test_litestar_routing_acceleration.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- `_fallback_match_with_params` and `_get_scope_state_cls` no longer exist.
- `litestar/fastpath.py:271` no longer duplicates the `max_body_size` length check after `_resolve_request_body`.
- `offload_middlewares` has a typed `config` parameter and no `getattr(cfg, "offload_*"` calls.
- `make bench-micro` shows no regression.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
