---
type: Task
id: static-files-plugin:t01
chapter_id: null
title: Block Windows reserved device names in the shared protected-path check
description: Make is_protected_build_metadata_path reject CON, PRN, AUX, NUL, COM1-COM9, and LPT1-LPT9 segments with any extension, matching the Rust asset check.
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/build/_assets.py
  - src/rs/vertebra-http/src/assets.rs
  - src/py/tests/unit/build/test_assets.py
  - src/py/vertebra/extensions/litestar/vite/plugin.py
files:
  - src/py/vertebra/build/_assets.py
tests:
  - src/py/tests/unit/build/test_assets.py
estimated_loc: 30
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: protected-helper
    resource: repo:src/py/vertebra/build/_assets.py::is_protected_build_metadata_path
    title: "Shared protected build metadata and traversal check"
  - id: rust-device-names
    resource: repo:src/rs/vertebra-http/src/assets.rs::is_windows_reserved_device_name
    title: "Rust Windows reserved device-name rule"
  - id: parity-test
    resource: repo:src/py/tests/unit/build/test_assets.py::test_is_protected_build_metadata_path_parity
    title: "Python and Rust protected-path parity test"
tags: [static-files, security, parity]
---

# t01 — Device-Name Parity in the Protected-Path Check

## Objective & Scope Boundary

Add Windows reserved device-name rejection to `is_protected_build_metadata_path` [^protected-helper] so it matches Rust's `is_windows_reserved_device_name` [^rust-device-names] (spec R6).
Change only `build/_assets.py` and its parity test. The static plugin picks up the rule through its existing calls; `t02` adds the plugin-level check.

## Bounded Read Manifest

- `src/py/vertebra/build/_assets.py` — `is_protected_build_metadata_path` and its segment loop.
- `src/rs/vertebra-http/src/assets.rs` — `is_windows_reserved_device_name` and where `is_protected_build_metadata` calls it.
- `src/py/tests/unit/build/test_assets.py` — `test_is_protected_build_metadata_path_parity` [^parity-test].
- `src/py/vertebra/extensions/litestar/vite/plugin.py` — read-only. Its route guard calls the helper, so it inherits the device-name rule, matching Rust `dev_proxy.rs`. No code change.

## Contracts & Edge Cases

- In the existing segment loop, a segment is protected when `base = segment.split(".", 1)[0].rstrip(" ")` satisfies either rule:
  - `base.upper()` is one of `CON`, `PRN`, `AUX`, `NUL`.
  - `base` has exactly four characters, `base[:3].upper()` is `COM` or `LPT`, and `base[3]` is a digit from `1` to `9`.
- Match Rust exactly: `COM0`, `LPT0`, `COM10`, and `CONSOLE` stay allowed. `con.js` and `nul.txt` are blocked because the base is `con` or `nul`.
- Keep the rule as a private module-level helper (`_is_windows_device_name(segment: str) -> bool`) with a one-line Google docstring, or inline it in the loop. Do not export it.
- Update the public docstring to mention Windows device names.

## Test Matrix

Extend the parametrize list of `test_is_protected_build_metadata_path_parity`:

| Path | Expected |
| --- | --- |
| `CON` | `True` |
| `assets/nul.txt` | `True` |
| `com1.js` | `True` |
| `LPT9` | `True` |
| `aux ` (trailing space) | `True` |
| `com0.js` | `False` |
| `com10.js` | `False` |
| `console.js` | `False` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/_assets.py src/py/tests/unit/build/test_assets.py
uv run --no-sync ruff format --check src/py/vertebra/build/_assets.py src/py/tests/unit/build/test_assets.py
uv run --no-sync mypy src/py/vertebra/build/_assets.py
uv run --no-sync pytest src/py/tests/unit/build/test_assets.py -q --tb=short
```

## Acceptance Criteria

- Every row in the test matrix passes.
- Existing parity rows still pass.
- No new public name is exported from `vertebra.build`.

[^protected-helper]: repo:src/py/vertebra/build/_assets.py::is_protected_build_metadata_path
[^rust-device-names]: repo:src/rs/vertebra-http/src/assets.rs::is_windows_reserved_device_name
[^parity-test]: repo:src/py/tests/unit/build/test_assets.py::test_is_protected_build_metadata_path_parity
