---
type: Task
id: "ch10:t10"
chapter_id: ch10-framework-server-security-storage
title: "Fix mount prefix normalization, conflict detection, and plugin registration order (#520)"
description: "Normalize mount prefixes consistently, detect conflicting duplicate or overlapping mount registrations, fix lazy mount target resolution edge cases, and preserve deterministic on_app_init/receive_route ordering across mounted apps."
worksheet_format: full
status: draft
state: completed
blocked_reason: null
unblock_condition: "Clarify whether duplicate normalized root mounts ('/' / '') are rejected by mount_subapp (and add test_worker_websocket_routes.py + runner.py to ch10:t10 scope to update those tests) or explicitly exempt/allow override semantics."
next_step: "/black_belt_studio:spec refine backlog-fixes"
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch10:t05"
read_set:
  - "src/py/vertebra/framework/app/routing.py:84-152"
  - "src/py/vertebra/framework/app/routing.py:717-758"
  - "src/py/vertebra/framework/app/plugins.py:148-299"
  - "src/py/vertebra/server/mounts/spec.py:80-170"
  - "src/py/tests/unit/server/test_lazy_mounts.py:1-120"
  - "src/py/tests/unit/server/test_vertebra_mount.py:1-120"
files:
  - src/py/vertebra/framework/app/routing.py
  - src/py/vertebra/framework/app/plugins.py
  - src/py/vertebra/server/mounts/spec.py
tests:
  - src/py/tests/unit/server/test_lazy_mounts.py
  - src/py/tests/unit/server/test_vertebra_mount.py
estimated_loc: 155
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: app-routing
    resource: "repo:src/py/vertebra/framework/app/routing.py::mount_subapp"
    title: "Mount prefix normalization and route flattening"
  - id: app-plugins
    resource: "repo:src/py/vertebra/framework/app/plugins.py::register_plugin"
    title: "Dynamic plugin initialization and receive_route replay"
  - id: mount-spec
    resource: "repo:src/py/vertebra/server/mounts/spec.py::resolve_mount_target"
    title: "Lazy mount target parsing and resolution"
tags:
  - server
  - framework
  - mounts
  - plugins
  - issue-520
completed_at: 2026-12-17T01:13:07Z
---

## Objective & Scope Boundary

Resolve GitHub issue `#520` by eliminating mount prefix normalization inconsistencies, detecting duplicate/conflicting mount registrations deterministically, hardening lazy mount target resolution, and ensuring plugin `on_app_init` and `receive_route` hooks run in documented order across mounted apps[^app-routing][^app-plugins][^mount-spec].

Scope boundaries:
- Do not modify `Vertebra.shutdown` store refcounting (owned by `ch10:t05`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/app/routing.py:84-152`, `717-758` — `_normalize_mount_prefix`, `_join_mount_prefix`, `mount_subapp`[^app-routing]
- `src/py/vertebra/framework/app/plugins.py:148-299` — `register_plugin`, `run_dynamic_plugin_init`[^app-plugins]
- `src/py/vertebra/server/mounts/spec.py:80-170` — `validate_mount_target_spec`, `resolve_mount_target`, `parse_mount_spec`[^mount-spec]
- `src/py/tests/unit/server/test_lazy_mounts.py:1-120` — lazy mount tests
- `src/py/tests/unit/server/test_vertebra_mount.py:1-120` — Vertebra sub-app mount tests

## Symbol & Signature Contracts

1. **`src/py/vertebra/framework/app/routing.py` (`_normalize_mount_prefix`, `mount_subapp`)**:
   - Reject control characters, query strings (`?`), or fragments (`#`) in `_normalize_mount_prefix` with `ValueError`, and normalize `""` and `"/"` consistently.
   - Detect duplicate mount registrations on the exact same normalized prefix (`ValueError` when a prefix is already registered on `app._mounts` unless explicitly distinct), and validate `protocol` against `VALID_MOUNT_PROTOCOLS`.
   - When flattening `build_ingress_route_table`, ensure route/mount precedence and conflict checks stay deterministic regardless of registration order.
2. **`src/py/vertebra/framework/app/plugins.py` (`register_plugin`, `run_dynamic_plugin_init`)**:
   - Ensure `on_app_init` runs in registration order for parent and dynamically appended child plugins, and replay `receive_route` in deterministic registration order across both root routes and mounted `Vertebra` sub-app routes when a new `ReceiveRoutePlugin` is registered.
3. **`src/py/vertebra/server/mounts/spec.py` (`resolve_mount_target`, `parse_mount_spec`)**:
   - Validate factory arguments (`module:factory()`) and empty/invalid protocol tokens consistently, and wrap import/factory resolution failures with clear `WorkerStartupError` / contextual `ValueError`.

## Edge Cases & Error Semantics

- **Prefix equivalence**: Mounting `"/api"` and `"/api/"` or `"api"` normalizes both to `"/api"` and triggers duplicate mount conflict detection rather than silently shadowing.
- **Root mount normalization**: Mounting `""` and `"/"` normalize to `""` consistently across `mount_subapp` and `parse_mount_spec`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/server/test_lazy_mounts.py`**:
  - Verify `parse_mount_spec` / `resolve_mount_target` prefix normalization, malformed target/protocol errors, and lazy factory resolution.
- **`src/py/tests/unit/server/test_vertebra_mount.py`**:
  - Verify duplicate normalized mount prefix rejection, overlapping mount precedence, and deterministic `on_app_init` + `receive_route` hook ordering across mounted `Vertebra` apps.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/app/routing.py src/py/vertebra/framework/app/plugins.py src/py/vertebra/server/mounts/spec.py src/py/tests/unit/server/test_lazy_mounts.py src/py/tests/unit/server/test_vertebra_mount.py`
- `uv run --no-sync mypy src/py/vertebra/framework/app/routing.py src/py/vertebra/framework/app/plugins.py src/py/vertebra/server/mounts/spec.py`
- `uv run --no-sync pytest src/py/tests/unit/server/test_lazy_mounts.py src/py/tests/unit/server/test_vertebra_mount.py -q --tb=short`

## Acceptance Criteria

- Equivalent mount prefixes normalize identically and reject duplicate conflicting registrations.
- `on_app_init` and `receive_route` execute in documented registration order across root and mounted apps.
- Ruff, Mypy, and both mount test suites pass.

## Notes & Discoveries

- Keep `Vertebra.shutdown` store refcounting untouched (`ch10:t05`).
- **Contract gap (2026-12-17)**: `ch10:t10` requires `mount_subapp` (`src/py/vertebra/framework/app/routing.py`) to reject duplicate mount registrations on the exact same normalized prefix with `ValueError` and to normalize `""` and `"/"` consistently to `""`. However, three existing tests in `src/py/tests/unit/server/test_worker_websocket_routes.py:335-380` (`test_worker_serves_the_last_of_two_top_level_root_websocket_mounts`, `test_worker_rejects_a_nested_root_websocket_target_beside_another[child-beside-top-level]`, and `test_worker_rejects_a_nested_root_websocket_target_beside_another[two-children]`, corroborated by `src/py/vertebra/server/worker/runner.py:868-892`) explicitly call `root.mount("/", ...)` twice on the same `Vertebra` instance with distinct targets and assert that mounting succeeds and either the last `"/"` mount serves WebSockets or worker startup raises `WorkerStartupError("/", "websocket")`. Both files are outside `ch10:t10` ownership (`files:`/`tests:`).
- Note also for `spec refine`: `src/py/vertebra/server/mounts/spec.py:330-366` (`_apply_mount_overrides`) calls `app.mount(spec.prefix or "/", ...)` to override an existing prefix on `base_app` and pops/replaces matching entries afterwards; when duplicate mount detection lands in `mount_subapp`, `_apply_mount_overrides` must delete matching prior entries before calling `app.mount(...)` and re-insert at the first matched index.
