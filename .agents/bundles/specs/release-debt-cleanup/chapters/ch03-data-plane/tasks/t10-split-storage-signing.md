---
type: Task
id: "ch03-data-plane:t10"
chapter_id: ch03-data-plane
title: "Move object store signing into a signer"
description: "Move SigningConfig and the presign and verify methods into storage/_signing.py as a signer holding a non-optional config, deleting ten narrowing asserts."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t09"
read_set:
  - "src/py/vertebra/storage/_store.py::SigningConfig"
  - "src/py/vertebra/storage/_store.py::_BaseObjectStore"
  - "src/py/vertebra/storage/__init__.py"
files:
  - src/py/vertebra/storage/_store.py
  - src/py/vertebra/storage/_signing.py
  - src/py/vertebra/storage/__init__.py
tests:
  - src/py/tests/unit/storage/test_signing.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
  - src/py/tests/unit/storage/test_multicloud_storage.py
estimated_loc: 520
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 475e64ec
last_reviewed_commit: null
verification_evidence: "SigningConfig/_ObjectStoreSigner moved to _signing.py (-487 LOC), 0 assert self._signing, 160 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 475e64ec
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: store
    resource: src/py/vertebra/storage/_store.py
    title: "Object store"
  - id: storage-init
    resource: src/py/vertebra/storage/__init__.py
    title: "Storage package exports"
tags:
  - storage
  - signing
  - file-split
---

# Move object store signing into a signer

## Objective & Scope Boundary

Split signing out of the 2,545-line `storage/_store.py` (scout section 3 and finding 5)[^scout][^store]. Class: `equivalent`. The move is mostly verbatim; the only logic change is that the signer holds a non-optional `SigningConfig`, so the ten `assert self._signing is not None` lines go.

## Bounded Read Manifest

- `storage/_store.py::SigningConfig` and its static methods `sign_oci_headers`, `sign_azure_sas`.
- `_BaseObjectStore`: `supports_signing`, `verify_presigned_url`, `_presign`, `_sign_oci_par`, `_sign_hmac`, `_verify_hmac`, `_sign_s3_v4`, `_verify_s3_v4`, `_verify_azure_sas`, `_build_signing_adc_helper`, `_sign_gcs_v4_iam`, `_backfill_options_from_signing`, `_derive_signing_from_config`.
- `storage/__init__.py`: the `SigningConfig` import[^storage-init].

## Contracts & Edge Cases

- New `storage/_signing.py` holds `SigningConfig` and a private `_ObjectStoreSigner` class with `__slots__`, `__init__(self, store: _BaseObjectStore, config: SigningConfig)`, and the sign and verify methods.
- `_BaseObjectStore` keeps `supports_signing`, `verify_presigned_url`, and the public `presign_*` methods. Each delegates to `self._signer`, typed `_ObjectStoreSigner | None`, and raises the existing "SigningConfig is required" error when it is `None`.
- `_derive_signing_from_config` and `_backfill_options_from_signing` move only if they read nothing but the config; otherwise they stay on the store.
- `vertebra.storage.SigningConfig` keeps working. `storage/__init__.py` imports it from `_signing`. Do not leave a re-export in `_store.py`.
- Use `TYPE_CHECKING` for the `_BaseObjectStore` import in `_signing.py` to avoid a cycle.
- Update test imports of `vertebra.storage._store.SigningConfig` to `vertebra.storage.SigningConfig`.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Presign without config | Store with no signing | Same `ImproperConfigurationError` text as before. |
| S3, HMAC, Azure SAS, OCI PAR, GCS IAM presign | Existing `test_signing.py` cases | Identical URLs. |
| Verify round trip | Presigned then verified | `True`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/storage/test_signing.py src/py/tests/unit/storage/test_storage_core_and_ranges.py src/py/tests/unit/storage/test_multicloud_storage.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `grep -c "assert self._signing" src/py/vertebra/storage/*.py` returns `0`.
- `storage/_store.py` is at least 350 lines shorter.
- `from vertebra.storage import SigningConfig` works.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^store]: `src/py/vertebra/storage/_store.py` — Object store.
[^storage-init]: `src/py/vertebra/storage/__init__.py` — Storage package exports.
