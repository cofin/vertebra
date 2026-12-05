---
type: Task
id: "ch04-sybase:t27"
chapter_id: ch04-sybase
title: "Wire build_ci_wheels.py and Makefile sybase targets"
description: "Register sybase in tools/scripts/build_ci_wheels.py and Makefile (dev, dev-ext, stubtest, db-conformance, sybase-test, sybase-wheel-check), then build and verify the wheel."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t26"
read_set:
  - "tools/scripts/build_ci_wheels.py:50-82"
  - "Makefile:164-198"
  - "Makefile:244-272"
  - "Makefile:323-338"
files:
  - tools/scripts/build_ci_wheels.py
  - Makefile
tests: []
estimated_loc: 55
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "Companion wheel package tuple and standalone check entries"
  - id: makefile
    resource: Makefile
    title: "Canonical dev, dev-ext, stubtest, mssql-test, and mssql-wheel-check targets"
tags:
  - sybase
  - wiring
  - makefile
  - packaging
---

# Wire `build_ci_wheels.py` and `Makefile` sybase targets

## Objective & Scope Boundary

Add `"sybase"` to `tools/scripts/build_ci_wheels.py` and add all matching `Makefile` build, stubtest, test, and wheel-isolation targets. Build `vertebra._sybase` in debug mode and verify `mypy.stubtest` plus `make sybase-wheel-check`.

## Bounded Read Manifest

- `tools/scripts/build_ci_wheels.py:50-82`
- `Makefile:164-198`
- `Makefile:244-272`
- `Makefile:323-338`

## Contracts & Edge Cases

- `tools/scripts/build_ci_wheels.py`:
  - Add `"sybase",` to `COMPANION_PACKAGES`.
  - Add `StandaloneWheelCheck(package="sybase", forbid_python_files=True),` to `STANDALONE_CHECKS`.
- `Makefile`:
  - Add `--exclude vertebra-sybase` to non-extension `cargo build` lines in `dev` and release `build`.
  - Add `maturin develop --uv [-r] -m src/rs/vertebra-sybase/Cargo.toml` in `dev` and release `build`.
  - Add `sybase` case to `dev-ext` help text and dispatch.
  - Add `vertebra._sybase` to the `importlib.util.find_spec` check and `mypy.stubtest` command lines (update the extension count text to `17` if present).
  - Add `sybase` to `db-conformance` help text and allowed `ENGINE` list.
  - Add `.PHONY: sybase-test` mirroring `mssql-test`: `cargo test -p vertebra-sybase --locked --quiet`, `mypy.stubtest vertebra._sybase`, and `pytest` targeting `test_sybase_*.py`, `test_optional_driver_wheels.py`, `test_sybase_native.py`, and `test_driver_conformance.py -k sybase -q --tb=short`.
  - Add `.PHONY: sybase-wheel-check` mirroring `mssql-wheel-check`: builds `src/rs/vertebra-sybase/Cargo.toml` into `/tmp/vtb-wheels-sybase` and runs `tools/scripts/_wheel_verify.py --wheel-glob "vertebra_sybase-*.whl" --extension-prefix "vertebra/_sybase" --forbid-python-files`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Debug build | `make dev-ext EXT=sybase` | Installs `vertebra._sybase` (`GIL_USED is False`) |
| Fail-loud stubtest | `mypy.stubtest vertebra._sybase` | Zero missing or mismatched signatures |
| Wheel archive isolation | `make sybase-wheel-check` | Only `_sybase` binary + `_sybase.pyi`, zero `.py` or sibling `.pyi` |
| `parse_packages` | `parse_packages("sybase")` | Returns `("sybase",)` |

## Verification

Build the extension, check `GIL_USED`, run `stubtest`, and run the wheel isolation verifier.

```bash
make dev-ext EXT=sybase
uv run --no-sync python -c "import vertebra._sybase as s; assert s.GIL_USED is False"
uv run --no-sync python -m mypy.stubtest vertebra._sybase
make sybase-wheel-check
```

## Acceptance Criteria

- [ ] `make dev-ext EXT=sybase` builds and imports `vertebra._sybase` with `GIL_USED is False`.
- [ ] `mypy.stubtest vertebra._sybase` passes with zero errors.
- [ ] `make sybase-wheel-check` passes with `--forbid-python-files`.
- [ ] `tools/scripts/build_ci_wheels.py` includes `sybase` in both `COMPANION_PACKAGES` and `STANDALONE_CHECKS`.
