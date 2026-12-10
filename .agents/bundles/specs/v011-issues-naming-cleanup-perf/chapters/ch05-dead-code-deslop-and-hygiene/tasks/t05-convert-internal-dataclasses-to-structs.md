---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t05"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Convert internal dataclass value objects to frozen msgspec Structs"
description: "Convert HostBindingSpec, ReturningStatement, WriteThenSelectStatements, and WriteStatement from @dataclass to frozen msgspec.Struct."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/_web/host_bind.py:1-60"
  - "src/py/vertebra/extensions/sqlspec/_adk/_exec.py:1-90"
  - "src/py/tests/unit/extensions/alchemy/test_exports.py:1025-1085"
  - "src/py/tests/unit/extensions/sqlspec/test_adk.py:1-40"
files:
  - src/py/vertebra/extensions/_web/host_bind.py
  - src/py/vertebra/extensions/sqlspec/_adk/_exec.py
tests:
  - src/py/tests/unit/extensions/alchemy/test_exports.py
  - src/py/tests/unit/extensions/sqlspec/test_adk.py
estimated_loc: 60
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-host-bind
    resource: src/py/vertebra/extensions/_web/host_bind.py
    title: "HostBindingSpec lazy web-extension binder"
  - id: src-adk-exec
    resource: src/py/vertebra/extensions/sqlspec/_adk/_exec.py
    title: "SQLSpec ADK SQL write plan value objects"
tags:
  - deslop
  - python
  - msgspec
completed_at: 2026-12-09T23:38:00Z
blocked_reason: null
---

# Task t05: Convert Internal Dataclasses to Frozen msgspec Structs

## Objective & Scope Boundary

Convert four internal `@dataclass(frozen=True, slots=True)` value objects under `REQ-14` to `msgspec.Struct(..., frozen=True)`: `HostBindingSpec` [^src-host-bind] plus `ReturningStatement`, `WriteThenSelectStatements`, and `WriteStatement` [^src-adk-exec]. Leave `AsyncAlchemyConfig` and `SyncAlchemyConfig` in `src/py/vertebra/extensions/alchemy/config.py` as `@dataclass` because upstream `advanced_alchemy` requires dataclass bases.

## Bounded Read Manifest

- `src/py/vertebra/extensions/_web/host_bind.py:1-60` — `HostBindingSpec` fields and `__post_init__` validation.
- `src/py/vertebra/extensions/sqlspec/_adk/_exec.py:1-90` — `ReturningStatement`, `WriteThenSelectStatements`, `WriteStatement`, and union aliases.
- `src/py/tests/unit/extensions/alchemy/test_exports.py:1025-1085` — `HostBindingSpec` binding and cycle-detection tests.
- `src/py/tests/unit/extensions/sqlspec/test_adk.py:1-40` — ADK store test imports and setup.

## Contracts & Edge Cases

- Replace `@dataclass(frozen=True, slots=True)` on `HostBindingSpec` with `class HostBindingSpec(msgspec.Struct, frozen=True):`. Preserve all field defaults, positional/keyword construction, and `__post_init__` checks (`ValueError` when `(host_module, host_attr)` is half-populated or when both host and `base_name` are set or omitted).
- Replace `@dataclass(frozen=True, slots=True)` on `ReturningStatement`, `WriteThenSelectStatements`, and `WriteStatement` with `msgspec.Struct, frozen=True`. Omit `gc=False` on all four structs because fields can hold Python callables, types, or arbitrary `ADKParams` containers.
- Remove unused `from dataclasses import dataclass` imports in both files and add `import msgspec`.
- Keep zero inline `#` comments in edited Python files.

## Test Matrix

| Case | File | Observable Assertion |
| :--- | :--- | :--- |
| `HostBindingSpec` frozen struct and validation | `src/py/tests/unit/extensions/alchemy/test_exports.py` | `isinstance(spec, msgspec.Struct)` holds, mutation raises `AttributeError`, and invalid `(host_module, host_attr)` or `base_name` combinations raise `ValueError`. |
| ADK write plan frozen structs | `src/py/tests/unit/extensions/sqlspec/test_adk.py` | `ReturningStatement`, `WriteThenSelectStatements`, and `WriteStatement` are frozen `msgspec.Struct` instances preserving positional and keyword fields. |

## Verification

Run focused unit tests and Python static checks:

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_exports.py src/py/tests/unit/extensions/sqlspec/test_adk.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/_web/host_bind.py src/py/vertebra/extensions/sqlspec/_adk/_exec.py src/py/tests/unit/extensions/alchemy/test_exports.py src/py/tests/unit/extensions/sqlspec/test_adk.py
uv run --no-sync mypy src/py/vertebra/extensions/_web/host_bind.py src/py/vertebra/extensions/sqlspec/_adk/_exec.py
uv run --no-sync pyright src/py/vertebra/extensions/_web/host_bind.py src/py/vertebra/extensions/sqlspec/_adk/_exec.py
```

## Acceptance Criteria

- [ ] `HostBindingSpec`, `ReturningStatement`, `WriteThenSelectStatements`, and `WriteStatement` inherit from `msgspec.Struct` with `frozen=True`.
- [ ] `dataclasses` imports are removed from both files; `AsyncAlchemyConfig` and `SyncAlchemyConfig` remain untouched.
- [ ] Focused `pytest`, `ruff`, `mypy`, and `pyright` commands exit `0`.

[^src-host-bind]: `src/py/vertebra/extensions/_web/host_bind.py` — HostBindingSpec lazy web-extension binder.
[^src-adk-exec]: `src/py/vertebra/extensions/sqlspec/_adk/_exec.py` — SQLSpec ADK SQL write plan value objects.
