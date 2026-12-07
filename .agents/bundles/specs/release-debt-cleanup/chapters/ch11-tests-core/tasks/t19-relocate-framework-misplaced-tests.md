---
type: Task
id: "ch11-tests-core:t19"
chapter_id: ch11-tests-core
title: "Relocate misplaced framework, codegen, and typing tests"
description: "Move build, codegen, cache, and typing tests out of unit/framework, move unit/codegen under unit/build, rename queue doubles, and update the review_setup allowlist."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t02"
  - "ch11-tests-core:t05"
  - "ch11-tests-core:t06"
  - "ch11-tests-core:t17"
read_set:
  - src/py/tests/unit/framework/
  - src/py/tests/unit/codegen/
  - src/py/tests/unit/cli/test_realtime_offload.py
  - tools/scripts/review_setup/validator.py
  - .pre-commit-config.yaml
  - .agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md
  - .agents/bundles/knowledge/domains/framework/framework-extension-limitations.md
  - .agents/skills/review-python-framework/references/layout-and-serializers.md
files:
  - src/py/tests/unit/framework/test_import_map.py
  - src/py/tests/unit/framework/test_orchestrator.py
  - src/py/tests/unit/framework/test_js_config.py
  - src/py/tests/unit/framework/test_wasm_static_assets.py
  - src/py/tests/unit/framework/test_hmr_routing.py
  - src/py/tests/unit/framework/test_cache_store.py
  - src/py/tests/unit/framework/test_typing.py
  - src/py/tests/unit/framework/queue_test_doubles.py
  - src/py/tests/unit/framework/_queue_doubles.py
  - src/py/tests/unit/framework/test_email_providers.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
  - src/py/tests/unit/extensions/litestar/test_queues.py
  - src/py/tests/unit/cli/test_realtime_offload.py
  - src/py/tests/unit/cli/test_plugin_registry.py
  - src/py/tests/unit/codegen/
  - src/py/tests/unit/build/
  - src/py/tests/unit/cache/
  - src/py/tests/unit/test_typing.py
  - tools/scripts/review_setup/validator.py
  - .agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md
  - .agents/bundles/knowledge/domains/framework/framework-extension-limitations.md
  - .agents/skills/review-python-framework/references/layout-and-serializers.md
tests:
  - src/py/tests/unit/build/
  - src/py/tests/unit/cache/
  - src/py/tests/unit/test_typing.py
  - src/py/tests/unit/cli/test_plugin_registry.py
estimated_loc: 5300
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: c100c36c
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: c100c36c
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: review-setup
    resource: tools/scripts/review_setup/validator.py
    title: "Review setup validator and private-typing allowlist"
  - id: codegen-chapter
    resource: .agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md
    title: "Codegen architecture chapter citing unit/codegen tests"
tags:
  - tests
  - layout
  - framework
---

# Relocate misplaced framework, codegen, and typing tests

## Objective & Scope Boundary

Move tests that sit in the wrong directory to the directory of the package they import [^scout-tests-other]. Update the `review_setup.py` private-typing allowlist that names `test_typing.py` [^review-setup].

Class: `equivalent` (pure move and rename).

## Bounded Read Manifest

- Each file in `files:`
- `tools/scripts/review_setup/validator.py::ReviewSetup._check_python_imports` (`allowed_private_typing` set)

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
| Current | Target | Reason |
| --- | --- | --- |
| `framework/test_import_map.py` | `build/test_import_map.py` | imports `vertebra.build._import_map` |
| `framework/test_orchestrator.py` | `build/test_orchestrator.py` | imports `vertebra.build` |
| `framework/test_js_config.py` | `build/test_config.py` | imports `vertebra.build` config |
| `framework/test_wasm_static_assets.py` | `build/test_assets.py` | imports `vertebra.build._assets` |
| `unit/codegen/*` | `build/codegen/*` | mirrors `vertebra.build.codegen` |
| `framework/test_hmr_routing.py` | `build/codegen/test_watch.py` | imports `vertebra.build.codegen._watch` |
| `framework/test_cache_store.py` | `cache/test_cache.py` | imports `vertebra.cache` |
| `framework/test_typing.py` | `unit/test_typing.py` | mirrors `vertebra/typing.py` |
| `framework/queue_test_doubles.py` | `framework/_queue_doubles.py` | matches `agent/_cache_doubles.py` naming |
| `cli/test_realtime_offload.py` | `cli/test_plugin_registry.py` | it tests `vertebra.cli.plugin_registry` |

- Update every importer of `queue_test_doubles`, including `unit/extensions/litestar/test_queues.py`, where `ch10-tests-data:t37` moved `test_litestar_ecosystem_queues.py`. Change only that import line.
- Replace `src/py/tests/unit/framework/test_typing.py` with `src/py/tests/unit/test_typing.py` in `allowed_private_typing`.
- `unit/codegen/test_codegen_valibot.py` uses `parents[5]`; recompute for the new depth.
- `unit/build/codegen/` already exists from `ch10-tests-data:t37`, with `__init__.py` and `test_codegen_suite.py`. Move the `unit/codegen/*` files in beside them; do not recreate `__init__.py` or touch `test_codegen_suite.py`. Add `__init__.py` to `unit/cache/`.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected count under `unit/` before and after | equal |
| `python -m tools.scripts.review_setup validate` | passes |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit tools/scripts/review_setup && uv run --no-sync ruff format --check src/py/tests/unit tools/scripts/review_setup
uv run --no-sync mypy src/py/tests/unit/build src/py/tests/unit/cache src/py/tests/unit/test_typing.py src/py/tests/unit/cli/test_plugin_registry.py
uv run --no-sync pytest src/py/tests/unit/build src/py/tests/unit/cache src/py/tests/unit/test_typing.py src/py/tests/unit/cli/test_plugin_registry.py src/py/tests/unit/framework/test_queue_plugin.py -n auto -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- `src/py/tests/unit/codegen/` no longer exists.
- `git grep -n -e "unit/framework/test_typing" -e "queue_test_doubles" -e "unit/codegen/" -e "test_realtime_offload"` returns nothing.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^review-setup]: `tools/scripts/review_setup/validator.py` — Review setup validator and private-typing allowlist.
[^codegen-chapter]: `.agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md` — Codegen architecture chapter citing unit/codegen tests.
