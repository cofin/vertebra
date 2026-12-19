---
type: Task
id: "ch05:t11"
chapter_id: ch05-sqlspec-and-python-db
title: "Cache Cloud SQL/AlloyDB SSLContext and AWS SigV4 credentials, harden GCP dialers, and trim cloud boilerplate"
description: "Cache ssl.SSLContext by cert bundle identity and AWS SigV4 resolved credentials, harden _post_urllib against redirects and unbounded reads, fix AlloyDB short-read/DoS/per-loop lock defects, and consolidate db/cloud boilerplate (net ~-600 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/db/cloud/_common.py
  - src/py/vertebra/db/cloud/gcp.py
  - src/py/vertebra/db/cloud/aws.py
  - src/py/vertebra/db/cloud/azure.py
files:
  - src/py/vertebra/db/cloud/_common.py
  - src/py/vertebra/db/cloud/gcp.py
  - src/py/vertebra/db/cloud/aws.py
  - src/py/vertebra/db/cloud/azure.py
tests:
  - src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py
  - src/py/tests/unit/db/dialer/test_aws.py
  - src/py/tests/unit/db/dialer/test_azure.py
  - src/py/tests/unit/db/dialer/test_retry.py
  - src/py/tests/unit/db/driver/test_cloud_auth.py
estimated_loc: 700
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:58:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 05 specification and Requirement R5.11"
  - id: repo-audit
    resource: ../../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Cloud dialer SSLContext caching audit"
  - id: db-cloud-common
    resource: repo:src/py/vertebra/db/cloud/_common.py
    title: "Shared GCP dialer build_tls_context, _resolve_ssl_context, and _post_urllib"
  - id: db-cloud-gcp
    resource: repo:src/py/vertebra/db/cloud/gcp.py
    title: "AlloyDB and Cloud SQL dialers short-read, DoS, and eager asyncio.Lock"
  - id: db-cloud-aws
    resource: repo:src/py/vertebra/db/cloud/aws.py::_BaseAWSSigV4TokenProvider
    title: "AWS SigV4 token provider credential resolution and custom signer"
  - id: db-cloud-azure
    resource: repo:src/py/vertebra/db/cloud/azure.py
    title: "Azure Entra token provider and dialer"
tags:
  - performance
  - security
  - database
  - cloud-dialers
  - gcp
  - aws
---

# Cache Cloud Dialer TLS/AWS Creds and Harden

## Objective & Scope Boundary

Eliminate per-`connect()` `TemporaryDirectory`/PEM disk writes by caching `ssl.SSLContext`, cache resolved AWS SigV4 credentials, harden GCP dialers against short-read/DoS/redirect/cross-loop-lock bugs, and trim duplicated boilerplate across `db/cloud/`[^ch-spec][^repo-audit].

Changes stay strictly inside `src/py/vertebra/db/cloud/{_common,gcp,aws,azure}.py`. Do not modify DB adapters or `extensions/sqlspec/`.

## Bounded Read Manifest

- `../spec.md` — Requirement R5.11 and security invariants[^ch-spec].
- `src/py/vertebra/db/cloud/_common.py` — Inspect `_BaseGCPDialer.{build_tls_context,_post_urllib,_clear_cached_credentials,_resolve_ssl_context}`[^db-cloud-common].
- `src/py/vertebra/db/cloud/gcp.py` — Inspect `SyncAlloyDBDialer.connect`, `AsyncAlloyDBDialer.{__init__,connect}`, `CloudSQLConfig.from_url`, `AlloyDBConfig.from_url`, and `AsyncCloudSQLDialer.__init__`[^db-cloud-gcp].
- `src/py/vertebra/db/cloud/aws.py` — Inspect `_BaseAWSSigV4TokenProvider._mint_sigv4_snapshot`, `_resolve_aws_credentials`, and `_invoke_custom_signer`[^db-cloud-aws].
- `src/py/vertebra/db/cloud/azure.py` — Inspect shared dialer/HTTP/token helper overlap[^db-cloud-azure].

## Contracts & Edge Cases

- **Cache Cloud SQL & AlloyDB `ssl.SSLContext` (`src/py/vertebra/db/cloud/_common.py::_BaseGCPDialer`)**: Store `_cached_ssl_context: ssl.SSLContext | None` and `_cached_ssl_bundle: EphemeralCertBundle | None` on `_BaseGCPDialer`. In `_resolve_ssl_context(ssl_context)`, return `_cached_ssl_context` when `ssl_context is None` and `self._cached_cert_bundle is self._cached_ssl_bundle` (rebuilding only on first call or cert bundle rotation, guarded by a lock). Clear both in `_clear_cached_credentials()`[^db-cloud-common].
- **Harden `_post_urllib` against redirects & memory DoS (`src/py/vertebra/db/cloud/_common.py::_BaseGCPDialer._post_urllib`)**: Replace bare `urllib.request.urlopen` with an opener carrying a no-redirect `HTTPRedirectHandler` (raising an error on 3xx so `Authorization: Bearer` tokens are never leaked cross-host) and cap reads via `_read_credential_response` (rejecting oversized bodies > 1 MiB)[^db-cloud-common].
- **Fix GCP dialer short-read, DoS cap & cross-loop `asyncio.Lock` (`src/py/vertebra/db/cloud/gcp.py`)**:
  - In `SyncAlloyDBDialer.connect`, read the 4-byte length prefix in a loop (`_read_exact(tls_sock, 4)`) instead of a single `tls_sock.recv(4)` call, and reject `body_len > _MAX_METADATA_EXCHANGE_BYTES` (`1 MiB`) BEFORE allocating or reading in both `SyncAlloyDBDialer.connect` and `AsyncAlloyDBDialer.connect`[^db-cloud-gcp].
  - Replace eager `self._refresh_lock = asyncio.Lock()` in `AsyncAlloyDBDialer.__init__` and `AsyncCloudSQLDialer.__init__` with lazy per-loop lock resolution (keyed by `asyncio.get_running_loop()` via `WeakKeyDictionary`) so dialers constructed outside a loop or reused across test/worker loops never raise cross-loop `RuntimeError`[^db-cloud-gcp].
- **Cache AWS SigV4 credentials (`db/cloud/aws.py`)**: Add a thread-safe credential cache slot on `_BaseAWSSigV4TokenProvider` storing `_ResolvedAWSCredentials` until `creds.expires_at - margin` (cleared by `invalidate()`), avoiding redundant STS/SSO/IMDSv2/`credential_process` calls on every 15-minute token mint when explicit/env/STS credentials remain valid[^db-cloud-aws]. Cache custom signer parameter dispatch plan (`_invoke_custom_signer` `inspect.signature` result).
- **Cloud boilerplate consolidation (`_common.py`, `gcp.py`, `aws.py`, `azure.py`)**: Factor shared URL retry-query parsing (`connector_retry_*` duplicated in `AlloyDBConfig.from_url` and `CloudSQLConfig.from_url`) and shared token/dialer helpers into `_common.py` without changing public APIs.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Repeated Cloud SQL/AlloyDB `connect()` calls | `dialer/test_cloudsql_alloydb.py` | Reuses cached `ssl.SSLContext` across connects with zero repeated `TemporaryDirectory`/PEM writes until cert refresh or `close()` |
| AlloyDB fragmented 1-byte header chunks & oversized `body_len` | `dialer/test_cloudsql_alloydb.py` | `_read_exact` reassembles 4-byte header across partial `recv()` calls; `body_len > 1 MiB` raises `ValueError` without reading unbounded bytes |
| `_post_urllib` HTTP 302 redirect & oversized payload | `dialer/test_cloudsql_alloydb.py` | Redirects are rejected without forwarding Bearer header; oversized response bodies raise before unbounded read |
| `AsyncAlloyDBDialer`/`AsyncCloudSQLDialer` created before loop / across loops | `dialer/test_cloudsql_alloydb.py` | `refresh_client_cert` / `refresh_certificate` succeeds cleanly across distinct event loops |
| AWS SigV4 cached credential reuse & `invalidate()` | `dialer/test_aws.py`, `driver/test_cloud_auth.py` | Repeated token refreshes within credential lifetime reuse cached STS/IMDS credentials; `invalidate()` forces fresh resolution |
| Azure & retry regression | `dialer/test_azure.py`, `dialer/test_retry.py` | All existing Azure dialer and retry backoff tests stay green |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/cloud && \
uv run --no-sync mypy src/py/vertebra/db/cloud && \
uv run --no-sync pytest src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py src/py/tests/unit/db/dialer/test_aws.py src/py/tests/unit/db/dialer/test_azure.py src/py/tests/unit/db/dialer/test_retry.py src/py/tests/unit/db/driver/test_cloud_auth.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_BaseGCPDialer` caches `ssl.SSLContext` keyed to cert bundle identity and invalidates it on refresh/`close()`.
- [ ] `_post_urllib` rejects HTTP redirects and enforces bounded response reads.
- [ ] AlloyDB sync/async handshakes handle partial 4-byte header reads, enforce a `body_len` cap, and use lazy per-loop `asyncio.Lock`s.
- [ ] `_BaseAWSSigV4TokenProvider` caches resolved credentials until expiry/`invalidate()` and caches custom signer dispatch plans.
- [ ] Scoped `ruff`, `mypy`, and `pytest` exit 0.

[^ch-spec]: `../spec.md`
[^repo-audit]: `../../../research/repo-wide-performance-and-debloat_20261219.md`
[^db-cloud-common]: `src/py/vertebra/db/cloud/_common.py`
[^db-cloud-gcp]: `src/py/vertebra/db/cloud/gcp.py`
[^db-cloud-aws]: `src/py/vertebra/db/cloud/aws.py::_BaseAWSSigV4TokenProvider`
[^db-cloud-azure]: `src/py/vertebra/db/cloud/azure.py`
