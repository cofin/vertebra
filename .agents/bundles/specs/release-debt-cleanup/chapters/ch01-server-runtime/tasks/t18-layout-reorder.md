---
type: Task
id: "ch01-server-runtime:t18"
chapter_id: ch01-server-runtime
title: "Order public before private in 26 files"
description: "Reorder the chapter's modules as docstring, imports, TYPE_CHECKING, __all__, public, private, and move single-class helpers onto their class, with no logic changes."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t03"
  - "ch01-server-runtime:t15"
  - "ch01-server-runtime:t21"
read_set:
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
files:
  - src/py/vertebra/build/_import_map.py
  - src/py/vertebra/build/_vite.py
  - src/py/vertebra/build/codegen/_metadata.py
  - src/py/vertebra/build/packaging/onefile.py
  - src/py/vertebra/cli/inspect_cmd.py
  - src/py/vertebra/cli/workers.py
  - src/py/vertebra/server/_asgi/_runner.py
  - src/py/vertebra/server/_asgi/_ws_bridge.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_exception_policy.py
  - src/py/vertebra/server/_fastpath.py
  - src/py/vertebra/server/_fastpath_core.py
  - src/py/vertebra/server/_loops.py
  - src/py/vertebra/server/_mounts.py
  - src/py/vertebra/server/_realtime.py
  - src/py/vertebra/server/_routing.py
  - src/py/vertebra/server/_webtransport.py
  - src/py/vertebra/server/_wsgi/_frameworks.py
  - src/py/vertebra/server/platform.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/telemetry/logger.py
  - src/py/vertebra/telemetry/otel.py
  - src/py/vertebra/utils/serializers/_schema.py
  - src/py/vertebra/utils/serializers/_zero_copy.py
  - src/py/vertebra/utils/sync_tools.py
  - src/py/vertebra/wasm/__init__.py
tests:
  - src/py/tests/unit/server
  - src/py/tests/unit/cli
  - src/py/tests/unit/utils
  - src/py/tests/unit/telemetry
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/build/test_spa_export.py
estimated_loc: 2500
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: d0435909
last_reviewed_commit: null
verification_evidence: "public-before-private awk check 0 failures across all chapter dirs, ruff/mypy 113 files exit 0, pytest 1603 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: d0435909
sources:
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Module and class layout rules"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout finding 15"
tags:
  - layout
  - readability
---

# Order public before private in 26 files

## Objective & Scope Boundary

These 26 files define public symbols after private ones [^scout]. Reorder them per R5 and the layout pattern [^layout-pattern]. Class: `equivalent`. Pure reorder; no renames and no logic edits. Runs after every logic, split, and audit task in this chapter (`t01`–`t12`, `t15`, `t17`, `t21`). Also check the four new modules `t12` creates (`_handler_spec.py`, `_guards.py`, `_args.py`, `_responses.py`) and reorder any that fail the ordering check.

## Bounded Read Manifest

- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`.
- Each file in `files:` at its current state.

## Contracts & Edge Cases

- Module order: docstring, imports, `TYPE_CHECKING` block, `__all__`, module constants, public classes and functions, private classes and functions.
- A module constant that a public definition needs at import time (decorator argument, default value, base class) stays above that definition.
- Class order: `__slots__`, `__init__`, properties, public methods, private methods.
- A private module function used by exactly one class moves onto that class as a `@staticmethod` or private method, unless it sits on a per-request path where a bound-method lookup costs more; then it stays and the reason goes in the commit message.
- Drop any remaining private names from `__all__` in these files. Underscore names in `__all__` are private, so this needs no register row.
- In `server/_asgi/_runner.py`, move blocks only; `ch08` edits the trailer-frame code after this task.
- Find files that still fail with this check, run from `src/py/vertebra`:

```bash
for f in $(git ls-files 'server/**.py' 'supervisor/**.py' 'cli/**.py' 'build/**.py' 'utils/**.py' 'telemetry/**.py' 'wasm/**.py' '*.py'); do awk -v F="$f" '/^(async def|def|class) /{n=$0; sub(/^(async def|def|class) /,"",n); sub(/[(:\[].*/,"",n); if (n ~ /^_/) p=1; else if (p) {print F; exit}}' "$f"; done
```

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Ordering check | Loop above | No output |
| Suites | `tests:` list | Same pass count as before |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/cli src/py/tests/unit/utils src/py/tests/unit/telemetry src/py/tests/unit/build/test_packaging_and_pgo.py src/py/tests/unit/build/test_spa_export.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra
```

## Acceptance Criteria

- The ordering check prints nothing for the chapter's directories.
- `git diff` shows only moved blocks and `__all__` edits.
- The listed tests and Ruff pass.

[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Module and class layout rules.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 15.
