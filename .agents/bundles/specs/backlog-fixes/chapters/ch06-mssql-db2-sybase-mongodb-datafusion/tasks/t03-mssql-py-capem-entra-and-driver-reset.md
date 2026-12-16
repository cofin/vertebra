---
type: Task
id: "ch06:t03"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "MSSQL Python ca_pem normalization, Entra URL/config forwarding, and cursor nextset (#473)"
description: "Accept str or bytes ca_pem and Entra credential query/override parameters in MSSQLConfig, forward them into AzureEntraTokenProvider and FEDAUTH, and add reset_session/nextset on MSSQL drivers."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t02"
read_set:
  - "src/py/vertebra/db/adapters/mssql/config.py:140-245"
  - "src/py/vertebra/db/adapters/mssql/config.py:320-415"
  - "src/py/vertebra/db/adapters/mssql/config.py:485-530"
  - "src/py/vertebra/db/adapters/mssql/core.py:43-80"
  - "src/py/vertebra/db/adapters/mssql/core.py:160-241"
  - "src/py/vertebra/db/adapters/mssql/driver.py:234-250"
  - "src/py/vertebra/db/adapters/mssql/driver.py:610-630"
  - "src/py/vertebra/db/adapters/mssql/driver.py:862-948"
files:
  - src/py/vertebra/db/adapters/mssql/config.py
  - src/py/vertebra/db/adapters/mssql/core.py
  - src/py/vertebra/db/adapters/mssql/driver.py
tests:
  - src/py/tests/unit/db/adapters/mssql/test_config.py
estimated_loc: 170
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: mssql-config-py
    resource: "repo:src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig"
    title: "MSSQL Python config, ca_pem validation, and Entra transport checks"
tags:
  - mssql
  - entra
  - tls
  - config
completed_at: 2026-12-16T19:21:25Z
blocked_reason: null
---

# Task ch06:t03 — MSSQL Python ca_pem normalization, Entra URL/config forwarding, and cursor nextset (#473)

## Objective & Scope Boundary

Accept `ca_pem: bytes | str | None` in `MSSQLConfig` (including URL query parsing), support Entra credential parameter forwarding (`aad_token`, `tenant_id`, `client_id`, `client_secret`, `federated_token_file`, `authority_host`, `token_endpoint`, `imds_endpoint`, `scope`) into `AzureEntraTokenProvider` / `FEDAUTH`, and expose `reset_session()` plus `_AsyncMSSQLTokenCursor.nextset()` on the MSSQL Python drivers[^mssql-config-py]. Completes the `db/adapters/mssql` portion of GitHub issue `#473`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/config.py:140-245` (`MSSQLConfig` fields and `__post_init__`)
- `src/py/vertebra/db/adapters/mssql/config.py:320-415` (`MSSQLConfig.from_url`, `resolve_aad_token_*`)
- `src/py/vertebra/db/adapters/mssql/config.py:485-530` (`_validate_pem_bytes`, `_resolve_driver_config`)
- `src/py/vertebra/db/adapters/mssql/core.py:43-80` and `160-241` (`create_*_rust_client`, `_build_rust_client_kwargs`)
- `src/py/vertebra/db/adapters/mssql/driver.py:234-250`, `610-630`, `862-948` (`SyncMSSQLDriver`, `AsyncMSSQLDriver`, `_AsyncMSSQLTokenCursor`)

## Contracts & Edge Cases

- In `src/py/vertebra/db/adapters/mssql/config.py`:
  - Widen `ca_pem: bytes | str | None = None` (and normalize `str` UTF-8 -> `bytes` in `__post_init__` via `msgspec.structs.force_setattr`, validating `-----BEGIN ` / `-----END ` and rejecting blank/NUL inputs). Parse `ca_pem` from URL query parameters in `from_url` and coerce string PEMs passed via `overrides`.
  - Add optional `aad_token: str | None = None` on `MSSQLConfig`, validate in `__post_init__` that a provided `aad_token` is non-empty/non-blank and NUL-free (raising `ImproperConfigurationError`), and include a SHA-256 digest of `self.aad_token` in `pool_key()` so distinct static tokens never share a pool entry.
  - Support Entra credential forwarding in `from_url` and `_resolve_driver_config`: pop Entra credential keys (`tenant_id`, `client_id`, `client_secret`, `federated_token_file`, `authority_host`, `token_endpoint`, `imds_endpoint`, `scope`, `fedauth`, `authentication`) from `overrides` before constructing `cls(**kwargs)` or calling `msgspec.structs.replace(config, **overrides)`; when Entra parameters (or non-ROPC `fedauth`/`authentication` such as `ActiveDirectoryServicePrincipal`, `ActiveDirectoryWorkloadIdentity`, `ActiveDirectoryManagedIdentity`, `ActiveDirectoryDefault`) are present without an explicit `token_provider`, construct `AzureEntraTokenProvider(...)` automatically; keep rejecting `ActiveDirectoryPassword` (ROPC) with `ImproperConfigurationError`.
  - Enforce `_validate_entra_transport_security()` whenever `aad_token` is set or `token_provider` is `AzureEntraTokenProvider`.
- In `src/py/vertebra/db/adapters/mssql/core.py`:
  - Resolve `aad_token` from `aad_token` arg -> `config.aad_token` -> `config.resolve_aad_token_sync()` and forward it in `_build_rust_client_kwargs`.
- In `src/py/vertebra/db/adapters/mssql/driver.py`:
  - Add `reset_session(self) -> None` on `SyncMSSQLDriver` and `async def reset_session(self) -> None` on `AsyncMSSQLDriver` delegating to `_ensure_open().reset_session()` and clearing `_in_transaction`.
  - Add `async def nextset(self) -> bool` on `_AsyncMSSQLTokenCursor` delegating to `await self._cursor.nextset()`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/mssql/test_config.py` with `@pytest.mark.parametrize` tests verifying:
  - `ca_pem` accepts inline `str` and `bytes` via constructor, `from_url`, and `overrides`, and rejects empty/NUL/malformed values.
  - Entra parameters (`tenant_id`, `client_id`, `client_secret`, `federated_token_file`, `authority_host`, `scope`, `aad_token`, `fedauth`) passed via URL query or `overrides` to `from_url` and `_resolve_driver_config` are popped before struct construction/replacement, synthesize `AzureEntraTokenProvider` / `aad_token`, forward to `SyncMSSQLClient`/`AsyncMSSQLClient`, enforce remote TLS checks, and still reject `ActiveDirectoryPassword` ROPC.
  - `aad_token` rejects empty/blank/NUL values in `__post_init__`, and distinct `aad_token` values produce distinct `pool_key()` tuples.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/mssql/config.py src/py/vertebra/db/adapters/mssql/core.py src/py/vertebra/db/adapters/mssql/driver.py src/py/tests/unit/db/adapters/mssql/test_config.py && uv run --no-sync mypy src/py/vertebra/db/adapters/mssql/config.py src/py/vertebra/db/adapters/mssql/core.py src/py/vertebra/db/adapters/mssql/driver.py src/py/tests/unit/db/adapters/mssql/test_config.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_config.py src/py/tests/unit/db/adapters/mssql/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- `MSSQLConfig` accepts both `str` and `bytes` `ca_pem` and forwards all supported Entra parameters to `FEDAUTH` (`AzureEntraTokenProvider` / `aad_token`).
- `SyncMSSQLDriver.reset_session()`, `AsyncMSSQLDriver.reset_session()`, and `_AsyncMSSQLTokenCursor.nextset()` pass lint, mypy, and tests.
