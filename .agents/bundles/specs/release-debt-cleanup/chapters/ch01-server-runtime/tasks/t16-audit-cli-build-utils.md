---
type: Task
id: "ch01-server-runtime:t16"
chapter_id: ch01-server-runtime
title: "Audit and cut CLI, build, and utils internals"
description: "Apply R1, R2, and R4 to cli/run.py, cli/dev.py, build/packaging, build/spa.py, utils/serializers, typing.py, and _typing.py, which the scout did not audit."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/cli/run.py"
  - "src/py/vertebra/cli/dev.py"
  - "src/py/vertebra/build/packaging/onefile.py"
  - "src/py/vertebra/build/packaging/_onefile_extract.py"
  - "src/py/vertebra/build/packaging/targets.py"
  - "src/py/vertebra/build/spa.py"
  - "src/py/vertebra/utils/serializers/__init__.py"
  - "src/py/vertebra/typing.py"
  - "src/py/vertebra/_typing.py"
files:
  - src/py/vertebra/cli/run.py
  - src/py/vertebra/cli/dev.py
  - src/py/vertebra/build/packaging/onefile.py
  - src/py/vertebra/build/packaging/_onefile_extract.py
  - src/py/vertebra/build/packaging/targets.py
  - src/py/vertebra/build/spa.py
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/serializers/_msgpack.py
  - src/py/vertebra/utils/serializers/_numpy.py
  - src/py/vertebra/utils/serializers/_schema.py
  - src/py/vertebra/utils/serializers/_zero_copy.py
  - src/py/vertebra/typing.py
  - src/py/vertebra/_typing.py
tests:
  - src/py/tests/unit/cli
  - src/py/tests/unit/utils
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/build/test_spa_export.py
  - src/py/tests/unit/test_utils_json.py
  - src/py/tests/unit/test_utils_misc.py
  - src/py/tests/unit/framework/test_typing.py
estimated_loc: 250
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout risks section listing unaudited areas"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R1, R2, and R4"
tags:
  - cli
  - build
  - utils
  - audit
---

# Audit and cut CLI, build, and utils internals

## Objective & Scope Boundary

The scout did not audit these files beyond grep counts [^scout]. Read each one, apply R1, R2, and R4 [^root-spec], and cut what qualifies. Class: `equivalent` or `behavior_change`, internal. A cut that changes a documented name, CLI option, argument, or fallback stops and goes under Root Spec Issues instead.

Limits from the chapter keep list: `build/packaging/standalone.py` stays untouched (user manifest validation); host-framework probes in `cli/` stay; `utils/serializers/__init__.py` public names (`encode_json_bytes`, `encode_json_sorted`, `JSONSerializer`, `MsgPackSerializer`) keep their signatures; `typing.py` optional-import probes for numpy, pandas, pyarrow, and pydantic stay.

## Bounded Read Manifest

- The files in `files:`, read in full.
- Their tests in `tests:`. Skip `test_tauri_sidecar.py` and `test_sidecar_runtime.py` during the fast check because they take over 60 seconds; run them once before commit if `build/packaging/` changes.

## Contracts & Edge Cases

Look for these patterns and record each cut in the table below:

- `isinstance`, `hasattr`, `getattr` with default, and `callable` on values Vertebra code produces (R1).
- `except Exception` or `suppress(Exception)` around Vertebra code that is not cleanup or a user boundary (R2). CLI top-level handlers that print a user message and exit stay.
- Private symbols and branches with no production caller, proved with `git grep -n -F` (R4).
- The 12 function-local imports the scout counted; 9 are in `cli/plugin_registry.py` and stay as optional host-framework imports. Move the rest to module level unless they are optional imports or break a cycle.

- Do not edit `cli/theme.py`, `cli/banner/renderer.py`, the eight utils modules in `t13`, or their test files. Blocked tasks `t13` and `t14` own them. `t21` owns `cli/workers.py`, `cli/inspect_cmd.py`, and the other `build/` modules.

| File | Site | Pattern | Cut or keep reason |
| --- | --- | --- | --- |
| Fill in during execution | | | |

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| CLI suite | `src/py/tests/unit/cli` | Passes |
| Serializer round trips | `test_utils_json.py`, `src/py/tests/unit/utils` | Passes |
| Packaging and SPA export | `test_packaging_and_pgo.py`, `test_spa_export.py` | Passes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/cli src/py/tests/unit/utils src/py/tests/unit/build/test_packaging_and_pgo.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/test_utils_json.py src/py/tests/unit/test_utils_misc.py src/py/tests/unit/framework/test_typing.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/cli src/py/vertebra/build src/py/vertebra/utils src/py/vertebra/typing.py src/py/vertebra/_typing.py
```

## Acceptance Criteria

- The audit table lists every R1, R2, and R4 site found, with its decision.
- The listed tests and Ruff pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout risks section listing unaudited areas.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R1, R2, and R4.
