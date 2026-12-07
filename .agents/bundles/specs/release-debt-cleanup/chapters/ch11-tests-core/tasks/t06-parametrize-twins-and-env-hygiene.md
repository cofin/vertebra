---
type: Task
id: "ch11-tests-core:t06"
chapter_id: ch11-tests-core
title: "Parametrize sibling tests and fix environment hygiene"
description: "Collapse structurally identical sibling tests into parametrized tests and replace direct os.environ writes with monkeypatch."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t05"
read_set:
  - src/py/tests/unit/test_bench_infrastructure.py
  - src/py/tests/unit/framework/test_import_map.py
  - src/py/tests/unit/cli/test_cli_theme.py
  - src/py/tests/unit/utils/test_text_and_humanize.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/test_utils_misc.py
files:
  - src/py/tests/unit/test_bench_infrastructure.py
  - src/py/tests/unit/framework/test_import_map.py
  - src/py/tests/unit/cli/test_cli_theme.py
  - src/py/tests/unit/utils/test_text_and_humanize.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/test_utils_misc.py
tests:
  - src/py/tests/unit/test_bench_infrastructure.py
  - src/py/tests/unit/framework/test_import_map.py
  - src/py/tests/unit/cli/test_cli_theme.py
  - src/py/tests/unit/utils/test_text_and_humanize.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/test_utils_misc.py
estimated_loc: 150
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: adc0eead
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: adc0eead
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: test-strength
    resource: .agents/skills/review-core/references/test-strength.md
    title: "Strong and weak test criteria and canonical test layout"
tags:
  - tests
  - parametrize
  - hygiene
---

# Parametrize sibling tests and fix environment hygiene

## Objective & Scope Boundary

Merge sibling tests that differ only in input and expected value into one `@pytest.mark.parametrize` test with readable `ids`. Fix `test_utils_misc.py::test_env_coercion`, which writes `os.environ` directly and leaks state into later tests [^scout-tests-other].

Class: `equivalent`.

## Bounded Read Manifest

- `test_bench_infrastructure.py`: the `test_targets_vtb_shm_asgi_4w_*` group (4 tests), the `test_targets_*` group, and the `test_scenarios_*` group (7 tests)
- `framework/test_import_map.py`: the `test_parse_package_spec_*` group starting at `test_parse_package_spec_simple_package`
- `cli/test_cli_theme.py`: the `test_console_<level>_contains_<glyph>` group starting at `test_console_success_contains_checkmark`
- `utils/test_text_and_humanize.py`: sibling groups next to `test_split_qualified_identifier_parity`
- `framework/test_app.py`: the `test_handler_id_stability_*` group
- `test_utils_misc.py::test_env_coercion`

## Contracts & Edge Cases

- Parametrize only when bodies match line for line except literals. Leave a test alone when merging needs a branch inside the body.
- Each `ids` value names the case in a few words, for example `ids=["plaintext", "echo", "io"]`.
- The scout counted 10 groups and 43 tests. After the named groups, scan the same six files for further identical siblings and merge them under the same rule.
- `test_env_coercion` takes `monkeypatch: pytest.MonkeyPatch` and uses `monkeypatch.setenv`.
- Wall-clock sleeps in this scope were audited: each one simulates work duration or polls a subprocess under a deadline. Leave them.

## Test Matrix

| File | Expectation |
| --- | --- |
| each file | passes; the collected case count is unchanged (parametrized cases replace siblings) |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/test_bench_infrastructure.py src/py/tests/unit/framework/test_import_map.py src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/utils/test_text_and_humanize.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/test_utils_misc.py && uv run --no-sync ruff format --check src/py/tests/unit/test_bench_infrastructure.py src/py/tests/unit/framework/test_import_map.py src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/utils/test_text_and_humanize.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/test_utils_misc.py
uv run --no-sync mypy src/py/tests/unit/test_bench_infrastructure.py src/py/tests/unit/framework/test_import_map.py src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/utils/test_text_and_humanize.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/test_utils_misc.py
uv run --no-sync pytest src/py/tests/unit/test_bench_infrastructure.py src/py/tests/unit/framework/test_import_map.py src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/utils/test_text_and_humanize.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/test_utils_misc.py -q --tb=short
```

## Acceptance Criteria

- `git grep -n "os.environ\[" -- src/py/tests/unit/test_utils_misc.py` returns nothing.
- Collected case counts before and after match for each file.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria and canonical test layout.
