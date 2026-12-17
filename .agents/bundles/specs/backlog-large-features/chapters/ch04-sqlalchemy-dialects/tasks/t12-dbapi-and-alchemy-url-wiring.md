---
type: Task
id: "ch04:t12"
chapter_id: ch04-sqlalchemy-dialects
title: "Add Db2/Sybase DB-API connect_args, scheme aliases, and Alchemy URL normalization (#408, #410, #412)"
description: "Register db2 and sybase connect_args allowlists and db2s/sybases aliases in db/dbapi/_sync.py, add db2/sybase/databricks to _NORMALIZABLE_ENGINES in alchemy/config.py, and add unit tests."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/dbapi/_sync.py:878-920"
  - "src/py/vertebra/db/adapters/db2/config.py:37-93"
  - "src/py/vertebra/db/adapters/db2/config.py:496-527"
  - "src/py/vertebra/db/adapters/sybase/config.py:31-73"
  - "src/py/vertebra/db/adapters/sybase/config.py:153-185"
  - "src/py/vertebra/extensions/alchemy/config.py:45-61"
  - "src/py/vertebra/extensions/alchemy/config.py:246-261"
  - "src/py/tests/unit/db/dbapi/test_dbapi.py:86-140"
files:
  - src/py/vertebra/db/dbapi/_sync.py
  - src/py/vertebra/extensions/alchemy/config.py
tests:
  - src/py/tests/unit/db/dbapi/test_dbapi.py
estimated_loc: 110
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca1af8b78
sources:
  - id: dbapi-sync
    resource: "repo:src/py/vertebra/db/dbapi/_sync.py::_SUPPORTED_CONNECT_ARGS_BY_DIALECT"
    title: "Standalone DB-API connect_args validation"
  - id: alchemy-config
    resource: "repo:src/py/vertebra/extensions/alchemy/config.py::normalize_alchemy_url"
    title: "Advanced Alchemy URL scheme normalization"
tags:
  - dbapi
  - alchemy
  - db2
  - sybase
  - databricks
completed_at: 2026-12-17T20:37:10Z
blocked_reason: null
---

## Objective & Scope Boundary

Wire `db2` and `sybase` `connect_args` allowlists and TLS scheme aliases into `src/py/vertebra/db/dbapi/_sync.py` [^dbapi-sync], and add `db2`, `sybase`, and `databricks` to `_NORMALIZABLE_ENGINES` in `src/py/vertebra/extensions/alchemy/config.py` [^alchemy-config].

Scope boundaries:
- Do not modify `databricks` entry in `_SUPPORTED_CONNECT_ARGS_BY_DIALECT` (added by `backlog-fixes` `ch05:t07`).
- Keep `src/py/vertebra/db/dbapi/_sync.py` SQLAlchemy-free.
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/db/dbapi/_sync.py:878-920` — `_SUPPORTED_CONNECT_ARGS_BY_DIALECT`, `_SCHEME_ALIASES` [^dbapi-sync]
- `src/py/vertebra/db/adapters/db2/config.py:37-93`, `496-527` — `DB2Config` fields and `_apply_url_query_params` (`tls`/`ssl`/`security`)
- `src/py/vertebra/db/adapters/sybase/config.py:31-73`, `153-185` — `SybaseConfig` fields and `from_url` (`tls_mode`/`sslmode`)
- `src/py/vertebra/extensions/alchemy/config.py:45-61`, `246-261` — `normalize_alchemy_url`, `_NORMALIZABLE_ENGINES` [^alchemy-config]
- `src/py/tests/unit/db/dbapi/test_dbapi.py:86-140` — DB-API connect/URL tests

## Contracts & Edge Cases

- In `src/py/vertebra/db/dbapi/_sync.py`:
  - Add `"db2"` to `_SUPPORTED_CONNECT_ARGS_BY_DIALECT` covering `DB2Config` fields (`dsn`, `host`, `port`, `database`, `user`, `password`, `application_name`, `current_schema`, `security`, `secmec`, `tls_enabled`, `tls_profile`, `trust_server_certificate`, `ca_pem`, `server_name`, `krb_token`, `krb_principal`, `token_provider`, `connect_timeout_ms`, `query_timeout_ms`, `pool_min_size`, `pool_max_size`, `acquire_timeout`, `statement_cache_size`, `fetch_batch_size`, `lob_chunk_size`, `enable_lowercase_column_names`).
  - Add `"sybase"` to `_SUPPORTED_CONNECT_ARGS_BY_DIALECT` covering `SybaseConfig` fields (`dsn`, `host`, `port`, `database`, `user`, `password`, `application_name`, `charset`, `packet_size`, `tls_mode`, `tls_profile`, `password_encryption`, `ca_pem`, `client_cert_pem`, `client_key_pem`, `server_name`, `connect_timeout_ms`, `query_timeout_ms`, `statement_cache_capacity`, `enable_lowercase_column_names`).
  - Add `"db2s": "db2"` and `"sybases": "sybase"` to `_SCHEME_ALIASES` so `db2s+vtb://...` and `sybases+vtb://...` validate `connect_args` against `"db2"` and `"sybase"`.
- In `src/py/vertebra/extensions/alchemy/config.py`:
  - Add `"db2"`, `"sybase"`, and `"databricks"` to `_NORMALIZABLE_ENGINES`.
  - In `normalize_alchemy_url`, preserve implicit TLS when rewriting `db2s://` or `sybases://` to `db2+vtb[ _async]://` or `sybase+vtb[_async]://`:
    - When `lowered == "db2s"` and none of `tls`, `ssl`, or `security` are present in the URL query parameters, append `tls=true` so `DB2Config.from_url` preserves `effective_tls_enabled = True` (matching `src/py/vertebra/db/adapters/db2/config.py:504-526`).
    - When `lowered == "sybases"` and neither `tls_mode` nor `sslmode` is present in the URL query parameters, append `tls_mode=verify-full` so `SybaseConfig.from_url` preserves `verify-full` instead of downgrading to `"disable"` (matching `src/py/vertebra/db/adapters/sybase/config.py:158-180`).

## Test Matrix

- Extend `src/py/tests/unit/db/dbapi/test_dbapi.py` verifying valid `connect_args` pass for `db2+vtb://`, `db2s+vtb://`, `sybase+vtb://`, and `sybases+vtb://`, unknown `connect_args` raise `InterfaceError`, and `normalize_alchemy_url` preserves implicit TLS on bare `db2s://` (`tls=true`) and `sybases://` (`tls_mode=verify-full`) without overriding explicit `tls`/`ssl`/`security` or `tls_mode`/`sslmode` query params (mirrored in `test_exports.py` in `ch04:t13`).

## Verification

- `uv run --no-sync ruff check src/py/vertebra/db/dbapi/_sync.py src/py/vertebra/extensions/alchemy/config.py src/py/tests/unit/db/dbapi/test_dbapi.py`
- `uv run --no-sync mypy src/py/vertebra/db/dbapi/_sync.py src/py/vertebra/extensions/alchemy/config.py src/py/tests/unit/db/dbapi/test_dbapi.py`
- `uv run --no-sync pytest src/py/tests/unit/db/dbapi/test_dbapi.py -q --tb=short`

## Acceptance Criteria

- `SyncDBAPIConnection` and `AsyncDBAPIConnection` validate `db2`, `db2s`, `sybase`, and `sybases` `connect_args` without rejecting valid `DB2Config` / `SybaseConfig` fields.
- `normalize_alchemy_url` normalizes `db2://`, `db2s://`, `sybase://`, `sybases://`, and `databricks://` URLs to `+vtb` / `+vtb_async` while preserving implicit TLS on `db2s://` and `sybases://`.
