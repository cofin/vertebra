---
type: Task
id: "t02"
chapter_id: ch01-public-guides
title: "Explain key normalization and prefix behavior"
description: "Explain key normalization and prefix behavior against the current implementation."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: documentation_validation
depends_on: []
read_set:
  - "docs/usage/storage.md:84-94"
  - "src/rs/vertebra-storage/src/store/config.rs:465-492"
  - ".agents/bundles/knowledge/domains/storage/object-storage-limitations.md:77-83"
  - "src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py:426-444"
  - "src/py/vertebra/storage/_common.py::_BaseObjectStore._normalize_key"
files:
  - "docs/usage/storage.md"
tests: []
estimated_loc: 15
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: native-path
    resource: repo:src/rs/vertebra-storage/src/store/config.rs::validate_object_path
    title: Native object key validation
  - id: storage-keys
    resource: "repo:src/py/vertebra/storage/_common.py::_BaseObjectStore._normalize_key"
    title: "Explain key normalization and prefix behavior"
tags: [documentation, compatibility]
---
# Explain key normalization and prefix behavior

## Objective & Scope Boundary

Explain key normalization and prefix behavior. Edit only the listed documentation. Use existing suites without changing tests.

## Bounded Read Manifest

- `docs/usage/storage.md:84-94`
- `src/rs/vertebra-storage/src/store/config.rs:465-492`
- `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md:77-83`
- `src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py:426-444`
- `src/py/vertebra/storage/_common.py::_BaseObjectStore._normalize_key`

## Contracts & Edge Cases

Describe surrounding whitespace and leading slash removal, repeated separator collapse, and removal of whole dot segments. The facade preserves one trailing slash on a nonempty prefix. Native writes trim trailing slashes and reject empty paths. They also reject encoded parent segments.[^native-path] Preserve ordinary percent signs, internal spaces and Unicode without promising byte-for-byte listing of unnormalized inputs. [^storage-keys]

Edit only `docs/usage/storage.md` here; `.agents/bundles/knowledge/domains/storage/object-storage-limitations.md` is reconciled once in `ch09-limitation-records-and-release`.

## Test Matrix

Show ` /a//./b/ ` becoming `a/b/`, `a/.hidden` remaining unchanged, and `a/../b` raising `ValueError`. A slash-only input normalizes to an empty string. Do not promise that writes accept empty keys.

## Verification

Run the focused checks and compare the edited passages with the cases above.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/storage/test_storage_bulk_checksums_and_backends.py -k object_keys
git diff --check -- docs/usage/storage.md .agents/bundles/knowledge/domains/storage/object-storage-limitations.md
```

## Acceptance Criteria

- [x] The text matches each case above. Each changed knowledge claim cites its implementation.
- [x] The focused checks pass. Report skipped cases separately from verified behavior.
