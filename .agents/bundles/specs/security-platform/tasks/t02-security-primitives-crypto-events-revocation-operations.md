---
okf_version: "0.2"
kind: task
flow_id: security-platform
task_id: t02
title: Security Crypto, Events, AccessTokenRevocationStore, Rate-Limit Operations, and Step-Up Primitives
state: completed
commit: efb65db5
sources:
  - id: security_init
    path: ../../../../../src/py/vertebra/framework/security/__init__.py
  - id: validation
    path: ../../../../../src/py/vertebra/utils/validation.py
---

# t02: Security Crypto, Events, AccessTokenRevocationStore, Rate-Limit Operations, and Step-Up Primitives

## Scope

Create standalone security foundation modules for `#264`, `#265`, `#268`, `#269`, and `#278`[^security_init][^validation]:
- `src/py/vertebra/framework/security/_crypto.py`: pure-stdlib RFC 5869 `hkdf_sha256`, `KeyRing` (primary + fallback secrets with min-length validation), `ProtectedSecret`, `SecretProtector` protocol, `SecretProtectorKey`, `AESGCMSecretProtector` (rotatable AES-256-GCM key ring with AAD binding).
- `src/py/vertebra/framework/security/events.py`: `SecurityEvent` (using `FrozenDict`), `SecurityEventSink` protocol, `NoOpSecurityEventSink`, fail-safe `emit_security_event`.
- `src/py/vertebra/framework/security/revocation.py`: `@runtime_checkable AccessTokenRevocationStore`, `SecurityEpochStore`, `MemoryAccessTokenRevocationStore`, `KVAccessTokenRevocationStore`, `SQLSpecAccessTokenRevocationStore`.
- `src/py/vertebra/framework/security/operations.py`: all 19 `litestar-security 0.10.0` rate-limit operation constants, `RATE_LIMITED_OPERATIONS`, `RateLimitPolicy`, `DEFAULT_RATE_LIMIT_POLICIES`, `RateLimitAttempt`, `RateLimitDecision`, `RateLimited`, `UnlimitedRateLimiter`, `OperationRateLimitGuard`.
- `src/py/vertebra/framework/security/step_up.py`: `StepUpCredential`, `StepUpGrantState`, `StepUpStore`, `MemoryStepUpStore`, `StepUpService`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/security/test_crypto_events_revocation_operations.py -v`

[^security_init]: `src/py/vertebra/framework/security/__init__.py`
[^validation]: `src/py/vertebra/utils/validation.py`
