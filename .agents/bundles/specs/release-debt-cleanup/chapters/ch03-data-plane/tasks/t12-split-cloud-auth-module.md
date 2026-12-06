---
type: Task
id: "ch03-data-plane:t12"
chapter_id: ch03-data-plane
title: "Split cloud auth into HTTP, AWS, and Entra modules"
description: "Pure move of the 1,771-line _cloud_auth.py into _auth_http.py, _aws_auth.py, and _entra_auth.py, with the db.driver lazy export map updated."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t11"
read_set:
  - "src/py/vertebra/db/driver/_cloud_auth.py"
  - "src/py/vertebra/db/driver/__init__.py"
files:
  - src/py/vertebra/db/driver/_cloud_auth.py
  - src/py/vertebra/db/driver/_auth_http.py
  - src/py/vertebra/db/driver/_aws_auth.py
  - src/py/vertebra/db/driver/_entra_auth.py
  - src/py/vertebra/db/driver/__init__.py
tests:
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
estimated_loc: 1800
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 1caacbf4
last_reviewed_commit: null
verification_evidence: "_cloud_auth.py split into _auth_http/_aws_auth/_entra_auth (all <=737 LOC), 667 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 1caacbf4
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: cloud-auth
    resource: src/py/vertebra/db/driver/_cloud_auth.py
    title: "Database cloud token providers"
  - id: driver-init
    resource: src/py/vertebra/db/driver/__init__.py
    title: "Driver package lazy exports"
tags:
  - cloud-auth
  - file-split
---

# Split cloud auth into HTTP, AWS, and Entra modules

## Objective & Scope Boundary

Split `db/driver/_cloud_auth.py` along the seams the scout lists (scout section 3)[^scout][^cloud-auth]. Pure move: no logic edits in this task.

## Bounded Read Manifest

- `_cloud_auth.py`: full file outline.
- `db/driver/__init__.py`: the `TYPE_CHECKING` import block and the lazy map entries pointing at `vertebra.db.driver._cloud_auth`[^driver-init].
- Tests that `monkeypatch` dotted paths under `vertebra.db.driver._cloud_auth`.

## Contracts & Edge Cases

- `_cloud_auth.py` keeps `TokenSnapshot`, `DatabaseTokenProvider`, `_TokenCacheSlot`, `_LOOP_REFRESH_LOCKS`, `_resolve_snapshot_sync`, `_resolve_snapshot_async`, the `AZURE_*_SCOPE` constants, and `__all__`.
- `_auth_http.py` takes URL validation, host checks, `is_loopback_host`, `_RefuseRedirectHandler`, `_CredentialResponseRejectedError`, `_read_credential_response`, and the timing and file helpers.
- `_aws_auth.py` takes `_BaseAwsSigV4TokenProvider`, `AwsRdsIamTokenProvider`, `AwsAuroraDsqlIamTokenProvider`, `_ResolvedAwsCredentials`, the AWS fetchers and parsers, `_resolve_aws_credentials`, `_sign_sigv4_presigned_token`, `_invoke_custom_signer`, `_normalize_signed_token`.
- `_entra_auth.py` takes `AzureEntraTokenProvider` and the `_parse_entra_*`, `_normalize_entra_snapshot`, and `_execute_entra_token_request` functions.
- Public names keep resolving from `vertebra.db.driver` through the lazy map; point each entry at its new module. `_cloud_auth.__all__` lists only names it defines.
- Keep type-only imports under `TYPE_CHECKING`. Add no function-local imports.
- Update test monkeypatch paths to the new modules.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Public import | `from vertebra.db.driver import AwsRdsIamTokenProvider, AzureEntraTokenProvider, TokenSnapshot` | Resolves. |
| Existing provider tests | Listed files | Pass with updated patch paths only. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_cloud_dialers.py src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py src/py/tests/unit/storage/test_gcs_token_refresh.py src/py/tests/unit/extensions/test_drop_in_names_and_generics.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- No file in `db/driver/` with `auth` in its name exceeds 800 lines.
- The diff shows moved blocks with no body changes.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^cloud-auth]: `src/py/vertebra/db/driver/_cloud_auth.py` — Database cloud token providers.
[^driver-init]: `src/py/vertebra/db/driver/__init__.py` — Driver package lazy exports.
