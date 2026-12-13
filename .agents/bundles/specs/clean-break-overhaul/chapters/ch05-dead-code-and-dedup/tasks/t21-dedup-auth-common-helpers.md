---
type: Task
id: "ch05:t21"
chapter_id: ch05-dead-code-and-dedup
title: "Deduplicate shared auth timestamp, strict-text, security-epoch, and base64url helpers into framework/auth/_common.py"
description: "Extract duplicated UTC timestamp, strict-text, security-epoch, and base64url helpers shared across framework/auth/accounts.py, framework/auth/oauth_accounts.py, and framework/auth/local.py into framework/auth/_common.py."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/auth/accounts.py:765-815"
  - "src/py/vertebra/framework/auth/accounts.py:2290-2425"
  - "src/py/vertebra/framework/auth/oauth_accounts.py:1650-1706"
  - "src/py/vertebra/framework/auth/local.py:638-692"
  - "src/py/vertebra/framework/auth/local.py:1225-1285"
  - "src/py/vertebra/framework/auth/local.py:1465-1485"
  - "src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py:1-90"
  - "src/py/tests/unit/framework/auth/test_oauth_accounts.py:1-90"
files:
  - src/py/vertebra/framework/auth/_common.py
  - src/py/vertebra/framework/auth/accounts.py
  - src/py/vertebra/framework/auth/oauth_accounts.py
  - src/py/vertebra/framework/auth/local.py
tests:
  - src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py
  - src/py/tests/unit/framework/auth/test_oauth_accounts.py
estimated_loc: 115
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch05
claimed_at: 2026-12-13T05:21:00Z
commit: null
sources:
  - id: auth-accounts
    resource: "repo:src/py/vertebra/framework/auth/accounts.py::_aware_utc"
    title: "Duplicated timestamp, strict-text, and epoch helpers in accounts.py"
  - id: auth-oauth-accounts
    resource: "repo:src/py/vertebra/framework/auth/oauth_accounts.py::_aware_utc"
    title: "Duplicated timestamp, strict-text, and epoch helpers in oauth_accounts.py"
  - id: auth-local
    resource: "repo:src/py/vertebra/framework/auth/local.py::_encode_b64url"
    title: "Duplicated timestamp, epoch, and base64url helpers in local.py"
tags:
  - auth
  - deduplication
  - framework
---

# ch05:t21 — Deduplicate Shared Auth Timestamp, Strict-Text, Security-Epoch, and Base64url Helpers into `framework/auth/_common.py`

## Objective & Scope Boundary

Create `src/py/vertebra/framework/auth/_common.py` containing the helpers duplicated across `src/py/vertebra/framework/auth/accounts.py`, `src/py/vertebra/framework/auth/oauth_accounts.py`, and `src/py/vertebra/framework/auth/local.py` (`ASCII_CONTROL_LIMIT`, `ASCII_DELETE`, `MAX_SECURITY_EPOCH`, `BASE64URL_CHARS`, `utc_now`, `aware_utc`, `is_strict_text`, `valid_security_epoch`, `encode_b64url`, and `decode_b64url`), and remove the local duplicate definitions from all three modules[^auth-accounts][^auth-oauth-accounts][^auth-local].

Exporting `encode_b64url` and `decode_b64url` from `framework/auth/_common.py` eliminates the duplicated URL-safe base64 codec shared by `accounts.py` (`_encode_b64url`/`_decode_b64url`) and `local.py` (`_encode_b64url`/`_decode_b64url_any`) and matches the downstream import contract expected by `ch06:t14` (`framework/auth/accounts/tokens.py`). Do not modify `EmailService.send_with_receipt` in `test_local_accounts_mfa_api_keys.py` here (`ch05:t33` updates that email call in Step 2).

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/accounts.py:765-815` and `2290-2425` — `_ASCII_CONTROL_LIMIT`, `_ASCII_DELETE`, `_MAX_SECURITY_EPOCH`, `_BASE64URL_CHARS`, `_utc_now`, `_aware_utc`, `_is_strict_text`, `_valid_security_epoch`, `_encode_b64url`, `_decode_b64url`, and token codec callers.
- `src/py/vertebra/framework/auth/oauth_accounts.py:1650-1706` — `_MAX_EPOCH`, `_utc_now`, `_aware_utc`, `_is_strict_text`, `_valid_security_epoch`.
- `src/py/vertebra/framework/auth/local.py:638-692`, `1225-1285`, and `1465-1485` — `_MAX_SECURITY_EPOCH`, `_ASCII_CONTROL_LIMIT`, `_ASCII_DELETE`, `_utc_now`, `_aware_utc`, `_encode_b64url`, `_decode_b64url_any`, and JWT segment codec callers.
- `src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py` and `test_oauth_accounts.py` — Canonical auth account and local JWT issuer test suites.

## Contracts & Edge Cases

- **`src/py/vertebra/framework/auth/_common.py`**:
  - Export `ASCII_CONTROL_LIMIT: Final[int] = 0x20`, `ASCII_DELETE: Final[int] = 0x7F`, `MAX_SECURITY_EPOCH: Final[int] = (1 << 63) - 1`, `BASE64URL_CHARS: Final[frozenset[str]] = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")`.
  - Export:
    - `utc_now() -> datetime`
    - `aware_utc(value: datetime) -> datetime` (raises `ValueError("Timestamp must be a timezone-aware datetime")` when `value.tzinfo is None or value.utcoffset() is None`)
    - `is_strict_text(value: object) -> bool` (requires `type(value) is str`, non-empty, stripped, no ASCII control `< 0x20` or `0x7F` DEL characters)
    - `valid_security_epoch(value: object) -> bool` (`type(value) is int and 0 <= value <= MAX_SECURITY_EPOCH`, rejecting `bool`)
    - `encode_b64url(data: bytes) -> str` (`base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")`)
    - `decode_b64url(value: str, *, expected_bytes: int | None = None) -> bytes | None` (rejects empty strings or characters outside `BASE64URL_CHARS`, decodes URL-safe base64 with `=` padding restored, enforces `expected_bytes` when provided, and requires canonical round-trip `encode_b64url(decoded) == value`)
- **`accounts.py`, `oauth_accounts.py`, & `local.py`**:
  - `accounts.py`: import `MAX_SECURITY_EPOCH`, `utc_now`, `aware_utc`, `is_strict_text`, `valid_security_epoch`, `encode_b64url`, and `decode_b64url` from `vertebra.framework.auth._common`; delete local `_ASCII_CONTROL_LIMIT`, `_ASCII_DELETE`, `_MAX_SECURITY_EPOCH`, `_BASE64URL_CHARS`, `_utc_now`, `_aware_utc`, `_is_strict_text`, `_valid_security_epoch`, `_encode_b64url`, `_decode_b64url`, and unused `base64`/`binascii` imports.
  - `oauth_accounts.py`: import `MAX_SECURITY_EPOCH`, `utc_now`, `aware_utc`, `is_strict_text`, and `valid_security_epoch` from `vertebra.framework.auth._common` and delete the local private copies and shared constants.
  - `local.py`: import `ASCII_CONTROL_LIMIT`, `ASCII_DELETE`, `MAX_SECURITY_EPOCH`, `utc_now`, `aware_utc`, `encode_b64url`, and `decode_b64url` from `vertebra.framework.auth._common`; replace `_decode_b64url_any(segment)` callers (`src/py/vertebra/framework/auth/local.py:641-643`) with `decode_b64url(segment)` and delete local `_ASCII_CONTROL_LIMIT`, `_ASCII_DELETE`, `_MAX_SECURITY_EPOCH`, `_utc_now`, `_aware_utc`, `_encode_b64url`, and `_decode_b64url_any` (retaining `base64`/`binascii` imports for standard base64 scrypt PHC helpers `_b64_encode_no_pad`/`_b64_decode_no_pad`).
  - Verify `test_local_accounts_mfa_api_keys.py` and `test_oauth_accounts.py` pass without modifying existing error contracts (`ValueError` on naive timestamps or invalid epochs).

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Local accounts, JWT access tokens, purpose tokens & strict text | `src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py` | Naive datetime rejection, strict-text validation, epoch bounds, purpose-token `decode_b64url(..., expected_bytes=...)`, and local JWT `decode_b64url(...)` round-trips pass unchanged. |
| OAuth accounts & link proofs | `src/py/tests/unit/framework/auth/test_oauth_accounts.py` | Token vault AAD, naive timestamp rejection, bool epoch rejection, and link flows pass. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/auth/_common.py src/py/vertebra/framework/auth/accounts.py src/py/vertebra/framework/auth/oauth_accounts.py src/py/vertebra/framework/auth/local.py
uv run --no-sync mypy src/py/vertebra/framework/auth/_common.py src/py/vertebra/framework/auth/accounts.py src/py/vertebra/framework/auth/oauth_accounts.py src/py/vertebra/framework/auth/local.py
uv run --no-sync pytest src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py src/py/tests/unit/framework/auth/test_oauth_accounts.py -q --tb=short
```

## Acceptance Criteria

- [ ] `framework/auth/_common.py` is the sole home for `utc_now`, `aware_utc`, `is_strict_text`, `valid_security_epoch`, `encode_b64url`, and `decode_b64url`.
- [ ] Local duplicate definitions are deleted from `accounts.py`, `oauth_accounts.py`, and `local.py`.
- [ ] `ruff`, `mypy`, and both auth test suites pass cleanly.
