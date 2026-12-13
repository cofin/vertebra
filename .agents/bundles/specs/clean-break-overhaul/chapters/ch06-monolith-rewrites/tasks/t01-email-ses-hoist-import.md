---
type: Task
id: "ch06:t01"
chapter_id: ch06-monolith-rewrites
title: "Hoist deferred vertebra._storage import in framework/email/ses.py"
description: "Replace the bottom-of-file with-block import in framework/email/ses.py with a top-level import_optional_attr lookup, drop unused contextlib, and verify module layout compliance."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t31"
read_set:
  - "src/py/vertebra/framework/email/ses.py:1-35"
  - "src/py/vertebra/framework/email/ses.py:129-165"
  - "src/py/vertebra/framework/email/ses.py:235-242"
  - "src/py/vertebra/utils/module_loader.py:143-149"
  - "src/py/tests/unit/framework/test_email_providers.py:1-120"
files:
  - src/py/vertebra/framework/email/ses.py
tests:
  - src/py/tests/unit/framework/test_email_providers.py
estimated_loc: 40
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: email-ses
    resource: "repo:src/py/vertebra/framework/email/ses.py::SESEmailTransport"
    title: "AWS SES v2 email transport"
  - id: module-loader
    resource: "repo:src/py/vertebra/utils/module_loader.py::import_optional_attr"
    title: "Optional attribute loader helper"
tags:
  - refactoring
  - python
  - email
  - code-style
---

# Task ch06:t01 — Hoist deferred vertebra._storage import in framework/email/ses.py

## Objective & Scope Boundary

Hoist the bottom-of-file `from vertebra._storage import sign_aws_sigv4_headers` import in `src/py/vertebra/framework/email/ses.py` to the top-level imports section using `vertebra.utils.module_loader.import_optional_attr`[^email-ses][^module-loader]. Keep all SES v2 payload construction, native SigV4 delegation, and pure-Python SigV4 fallback behavior unchanged. Keep zero inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/framework/email/ses.py:1-35` — module docstring, imports, `__all__`, and class header.
- `src/py/vertebra/framework/email/ses.py:129-165` — `_sign_headers` call to `_py_sign_headers` and fallback path.
- `src/py/vertebra/framework/email/ses.py:235-242` — bottom-of-file `with contextlib.suppress(...)` import to remove.
- `src/py/vertebra/utils/module_loader.py:143-149` — `import_optional_attr(module_name, attr_name, default=None)` helper.
- `src/py/tests/unit/framework/test_email_providers.py:1-120` — SES provider unit tests and fixtures.

## Contracts & Edge Cases

- Remove `import contextlib` from top-level imports.
- Import `import_optional_attr` from `vertebra.utils.module_loader` in the first-party imports block.
- Resolve optional native SigV4 signing directly at module top level without introducing a temporary module global or constant-name `getattr`:
  - `_py_sign_headers: Any = import_optional_attr("vertebra._storage", "sign_aws_sigv4_headers")`
- Delete lines 240–242 (`with contextlib.suppress(ImportError, AttributeError): from vertebra._storage import ...`).
- Preserve module layout order: module docstring, grouped top-level imports, `if TYPE_CHECKING:`, `__all__ = ("SESEmailTransport",)`, public `SESEmailTransport`, and private module state.
- Preserve `_py_sign_headers` symbol name so any test monkeypatching `ses._py_sign_headers = None` to exercise `_fallback_sigv4` continues working unchanged.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Native signer available | Import `vertebra.framework.email.ses` with `_storage` built | `_py_sign_headers` resolves via `import_optional_attr` without bottom-of-file import and `SESEmailTransport.send` succeeds |
| Fallback SigV4 path | Monkeypatch `ses._py_sign_headers = None` | `SESEmailTransport._sign_headers` falls back to `_fallback_sigv4` and produces valid SigV4 headers |
| Layout & lint compliance | Run `ruff check`, `mypy`, and `pyright` on `ses.py` | Zero warnings, zero `PLC0415`, zero inline `#` comments |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/email/ses.py src/py/tests/unit/framework/test_email_providers.py
uv run --no-sync mypy src/py/vertebra/framework/email/ses.py
uv run --no-sync pyright src/py/vertebra/framework/email/ses.py
uv run --no-sync pytest src/py/tests/unit/framework/test_email_providers.py -q --tb=short
```

## Acceptance Criteria

- `src/py/vertebra/framework/email/ses.py` contains zero nested or bottom-of-file `import` statements, zero `contextlib` imports, and zero redundant `getattr` wrappers.
- `_py_sign_headers` resolves via top-level `import_optional_attr("vertebra._storage", "sign_aws_sigv4_headers")` and preserves the pure-Python SigV4 fallback.
- `ruff check`, `mypy`, `pyright`, and `test_email_providers.py` pass with zero errors.
