---
type: Task
id: "ch07:t02"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Implement AWS source_profile chains, SSO cache, and credential_process (#484)"
description: "Add source_profile role assumption chains, AWS IAM Identity Center SSO cached token exchange, and opt-in credential_process execution to Python AWS IAM token resolution."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/cloud/aws.py:122-215"
  - "src/py/vertebra/db/cloud/aws.py:280-325"
  - "src/py/vertebra/db/cloud/aws.py:490-585"
  - "src/py/vertebra/db/cloud/aws.py:699-805"
  - "src/py/vertebra/db/cloud/aws.py:894-1363"
  - "src/py/tests/unit/db/driver/test_cloud_auth.py:1607-1683"
  - "src/py/tests/unit/db/dialer/test_aws.py:1-120"
files:
  - src/py/vertebra/db/cloud/aws.py
tests:
  - src/py/tests/unit/db/driver/test_cloud_auth.py
  - src/py/tests/unit/db/dialer/test_aws.py
estimated_loc: 230
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: cloud-aws-py
    resource: repo:src/py/vertebra/db/cloud/aws.py::_resolve_aws_credentials
    title: "Python AWS IAM credential resolver"
tags:
  - aws
  - cloud-auth
  - credentials
completed_at: 2026-12-16T20:05:14Z
blocked_reason: null
---

# Task ch07:t02 — Implement AWS source_profile chains, SSO cache, and credential_process (#484)

## Objective & Scope Boundary

Implement `source_profile` `AssumeRole` chaining, AWS SSO cached token credential exchange, and opt-in `credential_process` execution in `src/py/vertebra/db/cloud/aws.py`[^cloud-aws-py]. Covers GitHub issue `#484` only.

## Bounded Read Manifest

- `src/py/vertebra/db/cloud/aws.py:122-215` (`_load_aws_profile_settings`, `_BaseAWSSigV4TokenProvider`)
- `src/py/vertebra/db/cloud/aws.py:280-325` (`_BaseAWSSigV4TokenProvider._mint_sigv4_snapshot`)
- `src/py/vertebra/db/cloud/aws.py:490-585` (`_parse_sts_web_identity_xml`, `_fetch_sts_web_identity_credentials`)
- `src/py/vertebra/db/cloud/aws.py:699-805` (`_resolve_aws_credentials`)
- `src/py/vertebra/db/cloud/aws.py:894-1363` (`_BaseAWSRDSDialer`, `SyncAWSRDSDialer`, `AsyncAWSRDSDialer`, `_BaseAWSAuroraDSQLDialer`, `SyncAWSAuroraDSQLDialer`, `AsyncAWSAuroraDSQLDialer`)
- `src/py/tests/unit/db/driver/test_cloud_auth.py:1607-1683` and `src/py/tests/unit/db/dialer/test_aws.py:1-120`

## Contracts & Edge Cases

- **`source_profile` assume-role chain**: When a profile defines `role_arn` and `source_profile` (with optional `external_id`, `role_session_name`, and bounded cycle detection at depth `<= 8`), recursively resolve base credentials from `source_profile` and sign an STS `Action=AssumeRole` SigV4 POST request to `sts_endpoint` / `AWS_ENDPOINT_URL_STS` / `https://sts.<region>.amazonaws.com/`. Update existing tests in `src/py/tests/unit/db/driver/test_cloud_auth.py:1607-1656` for `source_profile` while keeping `credential_source` / incomplete web-identity errors intact.
- **AWS SSO cached token**: When a profile defines `sso_account_id` and `sso_role_name` (via legacy `sso_start_url` + `sso_region` or `[sso-session <name>]` section), locate the matching `~/.aws/sso/cache/<sha1>.json` token, validate non-expired `accessToken`, and fetch temporary credentials via `GetRoleCredentials` on `https://portal.sso.<sso_region>.amazonaws.com/federation/credentials` (with loopback/override endpoint support for tests).
- **`credential_process` execution**: Expose `allow_credential_process: bool = False` on `AWSRDSIAMTokenProvider`, `AWSAuroraDSQLIAMTokenProvider`, and AWS dialers (default `False` fail-closed). When `True` and `credential_process` is set in the active profile, parse command via `shlex.split` (`shell=False`), enforce `timeout=10.0` seconds, check `Version == 1`, and parse `AccessKeyId`/`SecretAccessKey`/`SessionToken`/`Expiration` via `_parse_aws_credentials_json_bytes`. Never leak secret tokens or command stdout in error messages.

## Test Matrix

- Update `src/py/tests/unit/db/driver/test_cloud_auth.py` and `src/py/tests/unit/db/dialer/test_aws.py` using `@pytest.mark.parametrize`:
  - `source_profile` multi-hop assume-role chain, `external_id` forwarding, and cycle rejection.
  - AWS SSO cache file hashing (`sso_start_url` and `sso-session`), expired cache rejection, and `GetRoleCredentials` signing.
  - `credential_process` disabled by default (`ImproperConfigurationError`), opt-in JSON credential parsing, timeout enforcement, and malformed output rejection.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/cloud/aws.py src/py/tests/unit/db/driver/test_cloud_auth.py src/py/tests/unit/db/dialer/test_aws.py && uv run --no-sync mypy src/py/vertebra/db/cloud/aws.py src/py/tests/unit/db/driver/test_cloud_auth.py src/py/tests/unit/db/dialer/test_aws.py && uv run --no-sync pytest src/py/tests/unit/db/driver/test_cloud_auth.py src/py/tests/unit/db/dialer/test_aws.py -q --tb=short
```

## Acceptance Criteria

- Issue `#484` criteria pass: `source_profile` role assumption chains, SSO cached token lookup, and opt-in `credential_process` execution work with zero shell injection or secret leaks.
