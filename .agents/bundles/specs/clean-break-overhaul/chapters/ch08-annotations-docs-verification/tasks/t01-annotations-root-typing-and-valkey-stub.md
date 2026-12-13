---
type: Task
id: "ch08:t01"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in _typing.py, typing.py, and _valkey.pyi"
description: "Remove from __future__ import annotations from src/py/vertebra/_typing.py, src/py/vertebra/typing.py, and src/py/vertebra/_valkey.pyi (#355), quoting only genuine forward and TYPE_CHECKING-only annotations and verifying Ruff, Mypy, Pyright, and _valkey stubtest."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/_typing.py:1-120"
  - "src/py/vertebra/typing.py:1-65"
  - "src/py/vertebra/_valkey.pyi:1-90"
  - "src/py/tests/unit/test_typing.py:1-60"
files:
  - src/py/vertebra/_typing.py
  - src/py/vertebra/typing.py
  - src/py/vertebra/_valkey.pyi
tests:
  - src/py/tests/unit/test_typing.py
estimated_loc: 20
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: typing-internal
    resource: "repo:src/py/vertebra/_typing.py"
    title: "Internal typing aliases and BaseStruct definitions"
  - id: typing-facade
    resource: "repo:src/py/vertebra/typing.py"
    title: "Public typing facade"
  - id: valkey-stub
    resource: "repo:src/py/vertebra/_valkey.pyi"
    title: "Native _valkey extension type stub"
tags:
  - annotations
  - typing
  - stubs
  - valkey
---

# ch08:t01 — Remove Future Annotations in `_typing.py`, `typing.py`, and `_valkey.pyi`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from the three root files under `src/py/vertebra/`: `_typing.py`, `typing.py`, and `_valkey.pyi` (`#355`)[^typing-internal][^typing-facade][^valkey-stub]. Quote only genuine forward references and `TYPE_CHECKING`-only names while preserving PEP 562 lazy optional-dependency loading in `typing.py`.

Out of scope: subpackages under `src/py/vertebra/*/` (owned by `ch08:t02`–`ch08:t25`).

## Bounded Read Manifest

- `src/py/vertebra/_typing.py:1-120` — future import, `TYPE_CHECKING` block, and class definitions.
- `src/py/vertebra/typing.py:1-65` — future import, `TYPE_CHECKING` re-exports, and `__all__`.
- `src/py/vertebra/_valkey.pyi:1-90` — future import and `ValkeyClientConfig.__new__` / `from_url` self-return signatures.
- `src/py/tests/unit/test_typing.py:1-60` — typing facade assertions.

## Contracts & Edge Cases

- **`src/py/vertebra/_typing.py`**: Delete `from __future__ import annotations`; quote any forward references (such as `OptionalDependency` or self-referencing class methods) and any `TYPE_CHECKING`-only names. Keep `gc=True` defaults from `ch02` untouched.
- **`src/py/vertebra/typing.py`**: Delete `from __future__ import annotations`; keep all optional types (`BaseModel`, `ndarray`, `NDArray`, `Table`, `RecordBatch`, `BaseStruct`, etc.) inside `if TYPE_CHECKING:` and `__getattr__` so `import vertebra.typing` never imports optional third-party libraries eagerly.
- **`src/py/vertebra/_valkey.pyi`**: Delete `from __future__ import annotations`. Because `.pyi` stub files defer annotation evaluation natively under PEP 484, keep `-> ValkeyClientConfig`, `-> SyncValkeyClient`, and `-> AsyncValkeyClient` unquoted (matching `src/py/vertebra/_redis.pyi`).
- **Style**: Zero inline `#` comments (`PY-02`), zero unnecessary annotation quotes (`UP037`), and zero `from __future__ import annotations` left in any root file under `src/py/vertebra/`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Ruff lint & `UP037`/`F821` | `_typing.py`, `typing.py`, `_valkey.pyi` | Exits `0` |
| Mypy strict + Pyright | `_typing.py`, `typing.py`, `_valkey.pyi` | Exits `0` |
| Native stub parity | `mypy.stubtest vertebra._valkey` | Exits `0` |
| Typing unit suite | `src/py/tests/unit/test_typing.py` | Passes with lazy imports intact |

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra/_typing.py src/py/vertebra/typing.py src/py/vertebra/_valkey.pyi && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/_typing.py src/py/vertebra/typing.py src/py/vertebra/_valkey.pyi
uv run --no-sync mypy src/py/vertebra/_typing.py src/py/vertebra/typing.py src/py/vertebra/_valkey.pyi
uv run --no-sync pyright src/py/vertebra/_typing.py src/py/vertebra/typing.py src/py/vertebra/_valkey.pyi
uv run --no-sync python -m mypy.stubtest vertebra._valkey
uv run --no-sync pytest src/py/tests/unit/test_typing.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain in `src/py/vertebra/_typing.py`, `src/py/vertebra/typing.py`, and `src/py/vertebra/_valkey.pyi`.
- [ ] `ruff check`, `mypy`, `pyright`, `mypy.stubtest vertebra._valkey`, and `test_typing.py` all exit `0`.
