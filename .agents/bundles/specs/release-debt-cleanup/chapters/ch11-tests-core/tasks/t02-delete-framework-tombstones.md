---
type: Task
id: "ch11-tests-core:t02"
chapter_id: ch11-tests-core
title: "Delete framework and utils tombstone and export-pin tests"
description: "Delete legacy-name absence tests, re-export identity pins, and no-assert smoke tests in framework and utils test files."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_vertebra_di.py
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/utils/test_text_and_humanize.py
  - src/py/tests/unit/utils/test_utils_core.py
  - src/py/tests/unit/framework/test_hmr_routing.py
  - src/py/tests/unit/framework/test_ssr.py
files:
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_vertebra_di.py
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/utils/test_text_and_humanize.py
  - src/py/tests/unit/utils/test_utils_core.py
  - src/py/tests/unit/framework/test_hmr_routing.py
  - src/py/tests/unit/framework/test_ssr.py
tests:
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_vertebra_di.py
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/utils/test_text_and_humanize.py
  - src/py/tests/unit/utils/test_utils_core.py
  - src/py/tests/unit/framework/test_hmr_routing.py
  - src/py/tests/unit/framework/test_ssr.py
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: cc9d237a
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: cc9d237a
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: test-strength
    resource: .agents/skills/review-core/references/test-strength.md
    title: "Strong and weak test criteria and canonical test layout"
tags:
  - tests
  - tombstones
  - framework
---

# Delete framework and utils tombstone and export-pin tests

## Objective & Scope Boundary

Delete tests that only assert a removed name is absent, that a re-export is the same object, or that a call returns without asserting anything. Stubtest and Pyright cover the public surface; these tests fail on no regression a user could see [^scout-tests-other] [^test-strength].

Class: `equivalent`. Chapters 1 and 2 run first and may already have deleted some of these tests; skip any that no longer exist.

## Bounded Read Manifest

- `framework/test_app.py::test_clean_break_domain_exports_and_absence_of_legacy_defs`, `::test_clean_rename_and_zero_app_alias`
- `framework/test_vertebra_di.py::test_clean_break_exports_present`, `::test_clean_break_legacy_di_exports_removed`, `::test_framework_lazy_modules_includes_params`, constants `_EXPECTED_NEW_EXPORTS`, `_REMOVED_LEGACY_EXPORTS`
- `framework/test_params.py::test_codegen_marker_identity_removed_legacy_exports_and_empty_filtering`
- `utils/test_text_and_humanize.py::test_text_and_humanize_modules_omit_pure_python_fallback_tables`
- `utils/test_utils_core.py::test_uuids_module_omits_legacy_monkeypatch_hooks`
- `framework/test_hmr_routing.py::test_hmr_event_router_routing_no_bridge_skips_invalidation`, `::test_hmr_event_router_broadcast_without_loop_is_noop`, `::test_hmr_event_router_broadcast_set_event_loop`
- `framework/test_ssr.py::test_sidecar_ssr_client_invalidate_is_noop`

## Contracts & Edge Cases

- Delete whole tests listed above, except `test_params.py`: delete its identity (`codegen_markers.X is framework_params.X`) and absence asserts, keep the `Empty` default filtering asserts, and rename it `test_codegen_markers_filter_empty_defaults`.
- Delete module constants and imports that only the deleted tests used.
- `test_hmr_event_router_broadcast_set_event_loop` asserts a private attribute after a setter. Delete it; `test_hmr_event_router_broadcast_sends_to_clients` covers the loop path.
- Keep `test_welcome_page_assets_shipped_in_package_data`: it checks packaged asset content through `importlib.resources`, which is install behavior.
- Keep subprocess import-isolation tests and any test that calls behavior after its export asserts. Cut only the export lines from those.

## Test Matrix

| File | Expectation after cut |
| --- | --- |
| each file in `tests:` | passes; collected count drops by the deleted tests only |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_vertebra_di.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/utils src/py/tests/unit/framework/test_hmr_routing.py src/py/tests/unit/framework/test_ssr.py && uv run --no-sync ruff format --check src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_vertebra_di.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/utils src/py/tests/unit/framework/test_hmr_routing.py src/py/tests/unit/framework/test_ssr.py
uv run --no-sync mypy src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_vertebra_di.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/utils src/py/tests/unit/framework/test_hmr_routing.py src/py/tests/unit/framework/test_ssr.py
uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_vertebra_di.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/utils/test_text_and_humanize.py src/py/tests/unit/utils/test_utils_core.py src/py/tests/unit/framework/test_hmr_routing.py src/py/tests/unit/framework/test_ssr.py -q --tb=short
```

## Acceptance Criteria

- None of the listed test names exist: `git grep -n -e "test_clean_break" -e "_is_noop()" -e "omits_legacy" -- src/py/tests/unit/framework src/py/tests/unit/utils` returns nothing.
- No unused imports remain (`ruff check` passes).

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria and canonical test layout.
