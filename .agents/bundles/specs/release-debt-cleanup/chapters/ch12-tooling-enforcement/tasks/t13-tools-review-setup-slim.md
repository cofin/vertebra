---
type: Task
id: "ch12-tooling-enforcement:t13"
chapter_id: ch12-tooling-enforcement
title: "Slim review_setup.py parsing and dispatch"
description: "Replace the hand-rolled YAML and argv parsers with pyyaml and argparse, a rule dispatch table, a module-level matcher, and no swallowed errors."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch12-tooling-enforcement:t20"
read_set:
  - "tools/scripts/review_setup/"
  - "src/py/tests/unit/tools/test_review_setup.py"
  - "pyproject.toml"
files:
  - "tools/scripts/review_setup/"
  - "src/py/tests/unit/tools/test_review_setup.py"
tests:
  - "src/py/tests/unit/tools/test_review_setup.py"
estimated_loc: 250
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: a9bf0644
last_reviewed_commit: null
verification_evidence: "649/649 .agents frontmatter parity verified with yaml.safe_load; 31 passed; 0 BLE001 in review_setup"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: a9bf0644
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: review-setup
    resource: tools/scripts/review_setup/validator.py
    title: "Agentic review setup validator"
  - id: review-test
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t20-relocate-top-level-unit-tests.md
    title: "Moves the review setup tests to unit/tools/test_review_setup.py"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
tags:
  - tools
  - cleanup
  - review
---

# Slim review_setup.py parsing and dispatch

## Objective & Scope Boundary

`review_setup.py` hand-rolls YAML and argv parsing, wraps functions in pass-throughs, and calls another class's private matcher [^scout] [^review-setup]. `pyyaml` is already a runtime dependency [^pyproject]. This task removes those layers. The package split is `t14`.

## Bounded Read Manifest

- `review_setup.py::MarkdownDocument.parse`, `MarkdownDocument._parse_simple_yaml`, `MarkdownDocument._parse_scalar` [^review-setup]
- `ReviewRouter._matches_any` and its four external callers in `ReviewSetupValidator`
- `ReviewSetupValidator.__init__` and `_get_tracked_files` (`except Exception` sites), `validate` (ten `if` blocks), `_get_checklist_ids_and_retired`, `_get_suppression_ids`, `main`

## Contracts & Edge Cases

- `MarkdownDocument.parse` calls `yaml.safe_load` on the frontmatter. Before deleting `_parse_simple_yaml`, run a scratch script comparing old and new output for every `.agents/**/*.md` file. Convert any `datetime.date` values back to `str` where callers compare strings.
- `_matches_any` becomes a module-level function used by both classes.
- `validate` uses a `dict[str, Callable[[], list[ReviewIssue]]]` keyed by rule name, preserving rule order.
- Delete `_get_checklist_ids_and_retired` and `_get_suppression_ids`; callers use the module functions directly.
- `main` uses `argparse` with subcommands `validate [--rules a,b]`, `route [--base REF]`, and `ledger`. Flags, defaults, and exit codes stay identical; `.agents/agents/*.md` call them.
- Manifest load failure raises instead of setting `_manifest = None`. `_get_tracked_files` narrows its handler to `OSError` and `subprocess.SubprocessError`.
- Class `equivalent` except the manifest error, which is `behavior_change`, internal.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Real repo | `make review-check` | Exit 0 |
| Frontmatter parity | Scratch comparison over `.agents/**/*.md` | Identical dicts |
| Broken areas.toml | Fixture repo with invalid TOML | Error raised |
| CLI | `route --base HEAD`, `validate --rules bundles,privacy` | Same output as before |

## Verification

```bash
uv run --no-sync ruff check tools/scripts && uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py -q --tb=short && make review-check
```

## Acceptance Criteria

- `_parse_simple_yaml`, `_parse_scalar`, and the two pass-through methods are gone.
- No `except Exception` remains in `review_setup.py`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^review-setup]: `tools/scripts/review_setup/validator.py` — Agentic review setup validator.
[^review-test]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t20-relocate-top-level-unit-tests.md` — Moves the review setup tests to unit/tools/test_review_setup.py.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
