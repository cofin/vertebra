---
type: Task
id: "ch03:t01"
chapter_id: ch03-build-codegen-grpc-apex
title: "Issue #451: Populate tsgo checksums and add win32-arm64 platform entry"
description: "Pin verified SHA-256 checksums for DEFAULT_TSGO_VERSION across all six platforms and map Windows ARM64 to win32-arm64."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/build/typecheck.py:38-65"
  - "src/py/vertebra/build/typecheck.py:120-165"
  - "src/py/vertebra/build/typecheck.py:208-292"
  - "src/py/tests/unit/build/test_typecheck.py:34-115"
files:
  - src/py/vertebra/build/typecheck.py
tests:
  - src/py/tests/unit/build/test_typecheck.py
estimated_loc: 60
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: build-typecheck
    resource: repo:src/py/vertebra/build/typecheck.py::TSGO_CHECKSUMS
    title: "Managed tsgo platform map and checksum table"
tags:
  - build
  - typecheck
  - tsgo
completed_at: 2026-12-16T00:56:06Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#451` in `src/py/vertebra/build/typecheck.py` and `src/py/tests/unit/build/test_typecheck.py`. Add the `win32-arm64` platform entries to `TSGO_PLATFORMS` and populate `TSGO_CHECKSUMS` for `DEFAULT_TSGO_VERSION` (`"7.0.0-dev.20250601.1"`) with the verified SHA-256 digests from the npm registry tarballs while preserving fail-closed behavior for any unpinned version.

## Bounded Read Manifest

- `src/py/vertebra/build/typecheck.py:38-65` — `DEFAULT_TSGO_VERSION`, `TSGO_PLATFORMS`, and `TSGO_CHECKSUMS`.
- `src/py/vertebra/build/typecheck.py:120-165` — `resolve_tsgo_platform`, `tsgo_download_url`, and `resolve_tsgo_cache_path`.
- `src/py/vertebra/build/typecheck.py:208-292` — `resolve_tsgo_binary` checksum lookup and `.tgz` verification.
- `src/py/tests/unit/build/test_typecheck.py:34-115` — existing platform and unpinned-checksum assertions.

## Contracts & Edge Cases

- `TSGO_PLATFORMS` adds `("win32", "arm64"): "win32-arm64"` and `("win32", "aarch64"): "win32-arm64"`.
- `TSGO_CHECKSUMS` pins `"7.0.0-dev.20250601.1"` with the verified SHA-256 digests:
  - `"darwin-arm64": "80ace75f099e3ac1506b3c209cc39040115465769a721f3170d70a789e7ffc9c"`
  - `"darwin-x64": "e1f3eae08e6af0320750ae2fa995c453e3226a164a35a40994b943ba2cf7ea42"`
  - `"linux-x64": "b26b5cf69e62c9aed5e7c3448ee37cdaf77578316c2cc11ea04554106e644775"`
  - `"linux-arm64": "245c455214874fbde171542e69b4240bac9f7275c5e4c5dde96dc5e3d2a6dda6"`
  - `"win32-x64": "ee43980b921fe679e786b25e8d0be06eeffc014cfd228da9c4eefda2bbff9e99"`
  - `"win32-arm64": "375d2c911fcffa5a8a32d8e3a7ed2a9bde064ee8cef7ed03b6077dda9363428e"`
- `resolve_tsgo_cache_path("7.0.0", "win32-arm64", ...)` ends with `tsgo.exe` because `platform_tag.startswith("win32")`.
- Unpinned `tsgo_version` values (for example `"7.0.0-unpinned"`) still raise `TypecheckError` without invoking `downloader`.
- Update existing `test_resolve_tsgo_binary_fails_closed_when_checksum_is_unpinned` (`src/py/tests/unit/build/test_typecheck.py:98,106`) so it asserts `DEFAULT_TSGO_VERSION in TSGO_CHECKSUMS` instead of `TSGO_CHECKSUMS == {}` and passes `tsgo_version="7.0.0-unpinned"` explicitly to `TypecheckConfig`.

## Test Matrix

- Update `test_resolve_tsgo_platform_maps_supported_hosts` (`@pytest.mark.parametrize`) to include `("win32", "arm64", "win32-arm64")` and `("win32", "aarch64", "win32-arm64")`.
- Update `test_resolve_tsgo_binary_fails_closed_when_checksum_is_unpinned` (`src/py/tests/unit/build/test_typecheck.py:98,106`) to assert `DEFAULT_TSGO_VERSION in TSGO_CHECKSUMS` and pass `tsgo_version="7.0.0-unpinned"` so unpinned-version fail-closed behavior remains tested without contradicting pinned default checksums.
- Verify `resolve_tsgo_cache_path` produces `tsgo.exe` for `"win32-arm64"`.
- Verify `TSGO_CHECKSUMS[DEFAULT_TSGO_VERSION]` contains all six canonical platform keys with 64-char hex digests, and verify `resolve_tsgo_binary` succeeds via mock `downloader` with matching payload digest while still failing closed on an unpinned version.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/typecheck.py src/py/tests/unit/build/test_typecheck.py && uv run --no-sync mypy src/py/vertebra/build/typecheck.py src/py/tests/unit/build/test_typecheck.py && uv run --no-sync pytest src/py/tests/unit/build/test_typecheck.py -q --tb=short
```

## Acceptance Criteria

- [ ] `TSGO_PLATFORMS` maps `("win32", "arm64")` and `("win32", "aarch64")` to `"win32-arm64"`.
- [ ] `TSGO_CHECKSUMS[DEFAULT_TSGO_VERSION]` pins verified SHA-256 checksums for all six platforms.
- [ ] `test_typecheck.py` passes with zero inline comments and zero Ruff/Mypy errors.
