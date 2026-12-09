---
type: Task
id: "ch02-auth-security-sqlspec:t02"
chapter_id: ch02-auth-security-sqlspec
title: "Refresh-token models and Memory, KV, and SQLSpec stores"
description: "Implement SHA-256 refresh-token value objects, RefreshTokenStore protocol, and Memory, KV, and SQLSpec backends with atomic rotation and family revocation (#306)."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/security/revocation.py:22-160"
  - "src/py/vertebra/framework/security/revocation.py:162-286"
  - "src/py/vertebra/framework/security/sessions.py:545-775"
  - "src/py/vertebra/framework/stores.py:46-83"
  - "src/py/vertebra/extensions/sqlspec/store.py:288-297"
  - "src/py/tests/unit/framework/security/test_crypto_events_revocation_operations.py:93-125"
files:
  - src/py/vertebra/framework/security/_refresh_stores.py
tests:
  - src/py/tests/unit/framework/security/test_refresh_tokens.py
estimated_loc: 245
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-revocation
    resource: src/py/vertebra/framework/security/revocation.py
    title: "Access-token revocation store patterns"
  - id: src-sessions
    resource: src/py/vertebra/framework/security/sessions.py
    title: "KVSessionStore and SQLSpecSessionStore patterns"
  - id: src-stores
    resource: src/py/vertebra/framework/stores.py
    title: "KeyValueStoreProtocol and ExpirableStoreProtocol"
  - id: src-sqlspec-store
    resource: src/py/vertebra/extensions/sqlspec/store.py
    title: "SQLSpecStore wall-clock delete_expired implementation"
  - id: src-research
    resource: .agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md
    title: "Vertebra v0.11 research dossier"
tags:
  - security
  - jwt
  - refresh-tokens
  - storage
completed_at: 2026-12-09T21:14:04Z
blocked_reason: null
---

# Task t02 — Refresh-token models and Memory, KV, and SQLSpec stores

## Objective & Scope Boundary

Create `src/py/vertebra/framework/security/_refresh_stores.py` defining the refresh-token domain models, `RefreshTokenStore` protocol, and `MemoryRefreshTokenStore`, `KVRefreshTokenStore`, and `SQLSpecRefreshTokenStore` backends (`#306`, `REQ-03`). Every backend stores only 64-character lowercase SHA-256 hex digests, performs atomic single-use rotation, and revokes the entire `family_id` on replay.

Out of scope: `RefreshTokenService`, `TokenCookieConfig`, `TokenPair`, `TokenPairService`, and `security/__init__.py` exports (owned by `t04`). Keep zero inline `#` comments and route JSON through `vertebra.utils.serializers`.

## Bounded Read Manifest

- `src/py/vertebra/framework/security/revocation.py:22-160` — `MemoryAccessTokenRevocationStore` UTC clock, validation, and thread-lock conventions [^src-revocation].
- `src/py/vertebra/framework/security/revocation.py:162-286` — `KVAccessTokenRevocationStore` and `SQLSpecAccessTokenRevocationStore` lazy `SQLSpecStore` pattern.
- `src/py/vertebra/framework/security/sessions.py:545-775` — `KVSessionStore` index TTL calculation and `SQLSpecSessionStore` wrapper [^src-sessions].
- `src/py/vertebra/framework/stores.py:46-83` — `KeyValueStoreProtocol` and `ExpirableStoreProtocol` contracts [^src-stores].
- `src/py/vertebra/extensions/sqlspec/store.py:288-297` — `SQLSpecStore.delete_expired` wall-clock UTC cleanup [^src-sqlspec-store].
- `src/py/tests/unit/framework/security/test_crypto_events_revocation_operations.py:93-125` — `_MutableClock` and `_FailingKVStore` test helpers.

## Symbol & Signature Contracts

### `src/py/vertebra/framework/security/_refresh_stores.py`

Export in `__all__`: `KVRefreshTokenStore`, `MemoryRefreshTokenStore`, `RefreshRotationOutcome`, `RefreshRotationResult`, `RefreshTokenConfig`, `RefreshTokenRecord`, `RefreshTokenStore`, `SQLSpecRefreshTokenStore`, `hash_refresh_token`.

1. `hash_refresh_token(raw_token: str) -> str`:
   - Reject blank or non-ASCII text with `ValueError`. Return `hashlib.sha256(raw_token.encode("utf-8")).hexdigest()`.
2. `RefreshRotationOutcome(StrEnum)`:
   - Members: `ROTATED = "rotated"`, `INVALID = "invalid"`, `EXPIRED = "expired"`, `REPLAY_DETECTED = "replay_detected"`, `REVOKED = "revoked"`, `EPOCH_MISMATCH = "epoch_mismatch"`, `RATE_LIMITED = "rate_limited"`, `UNAVAILABLE = "unavailable"`.
3. `RefreshTokenConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True)`:
   - Fields:
     - `lifetime: timedelta = timedelta(days=30)` (whole seconds between `60s` and `365 days`)
     - `token_bytes: int = 32` (`32 <= token_bytes <= 64`)
     - `bump_epoch_on_replay: bool = True`
     - `token_prefix: str = "vtb_rt_"` (strict printable ASCII without whitespace)
   - `__post_init__` raises `ImproperConfigurationError` on invalid configuration (sub-second or out-of-range `lifetime`, `token_bytes` outside `32..64`, non-bool `bump_epoch_on_replay`, or invalid `token_prefix`).
4. `RefreshTokenRecord(msgspec.Struct, frozen=True, gc=False, kw_only=True)`:
   - Core fields: `token_id: str`, `token_hash: str`, `family_id: str`, `subject: str`, `issued_at: datetime`, `expires_at: datetime`.
   - Identity metadata defaults: `tenant_id: str | None = None`, `security_epoch: int = 0`, `scopes: tuple[str, ...] = ()`, `amr: tuple[str, ...] = ()`.
   - Lifecycle state defaults: `rotated_at: datetime | None = None`, `revoked_at: datetime | None = None`, `replaced_by_id: str | None = None`.
   - `__post_init__` validates strict text on IDs and `subject`, validates 64-char lowercase hex on `token_hash`, validates non-negative 64-bit `security_epoch`, normalizes all timestamps to aware UTC, and verifies `expires_at > issued_at`.
   - `__repr__` outputs `token_hash=<redacted>`.
5. `RefreshRotationResult(msgspec.Struct, frozen=True, gc=False, kw_only=True)`:
   - Fields: `outcome: RefreshRotationOutcome`, `raw_token: str | None = None`, `record: RefreshTokenRecord | None = None`, `prior_record: RefreshTokenRecord | None = None`, `family_revoked: bool = False`, `epoch_bumped: bool = False`, `retry_after: int | None = None`.
   - `__repr__` always outputs `raw_token=<redacted>` when `raw_token is not None` (or `raw_token=None`).
6. `@runtime_checkable class RefreshTokenStore(Protocol)`:
   - `async def create(self, record: RefreshTokenRecord) -> None`
   - `async def get_by_hash(self, token_hash: str) -> RefreshTokenRecord | None`
   - `async def rotate(self, token_hash: str, replacement: RefreshTokenRecord, *, now: datetime) -> RefreshRotationResult`
   - `async def revoke_family(self, family_id: str, *, now: datetime) -> int`
   - `async def revoke_subject(self, subject: str, *, now: datetime) -> int`
   - `async def is_family_revoked(self, family_id: str) -> bool`
   - `async def purge_expired(self, *, now: datetime | None = None) -> int`
7. `MemoryRefreshTokenStore`:
   - `__init__(self, *, clock: Callable[[], datetime] | None = None) -> None` using `threading.Lock()`.
   - Tracks `_by_hash`, `_by_family`, `_by_subject`, and `_revoked_families: dict[str, datetime]`.
   - `create` rejects duplicate `token_hash` with `ValueError` and rejects a revoked `family_id` with `ValueError`.
   - `rotate` runs atomically under `self._lock`:
     - Missing `token_hash` returns `RefreshRotationResult(outcome=INVALID)`.
     - If `record.rotated_at is not None` or `record.replaced_by_id is not None`: revoke every token in `record.family_id`, set `_revoked_families[record.family_id]` to that family's max `expires_at`, and return `RefreshRotationResult(outcome=REPLAY_DETECTED, prior_record=record, family_revoked=True)`.
     - If `record.revoked_at is not None` or `record.family_id` is in `_revoked_families`: ensure `_revoked_families[record.family_id]` is set and return `RefreshRotationResult(outcome=REVOKED, prior_record=record, family_revoked=True)`.
     - If `record.expires_at <= now_utc`: return `RefreshRotationResult(outcome=EXPIRED, prior_record=record)`.
     - Validate `replacement` matches `record.family_id`, `record.subject`, and `record.tenant_id`, mark `record` with `rotated_at=now_utc, replaced_by_id=replacement.token_id` (retaining it until `expires_at` for replay detection), store `replacement`, and return `RefreshRotationResult(outcome=ROTATED, record=replacement, prior_record=updated_prior)`.
   - `purge_expired(self, *, now: datetime | None = None) -> int`: resolve `_aware_utc(self._clock() if now is None else now)`, remove expired token records and expired `_revoked_families` entries under `self._lock`, and return the removed token count.
8. `KVRefreshTokenStore`:
   - `__init__(self, store: KeyValueStoreProtocol, *, key_prefix: str = "vertebra:refresh_token", default_ttl: timedelta = timedelta(days=30), clock: Callable[[], datetime] | None = None) -> None`
   - Uses `anyio.Lock()` and hashes `family_id` and `subject` into storage keys (`f"{prefix}:t:{token_hash}"`, `f"{prefix}:frev:{family_digest}"`, `f"{prefix}:fam:{family_digest}"`, `f"{prefix}:sub:{subject_digest}"`).
   - Serializes `RefreshTokenRecord` directly via `encode_json_bytes` and `decode_json(..., type=RefreshTokenRecord)`.
   - Matches `MemoryRefreshTokenStore.rotate` outcome semantics exactly: rotated-token reuse revokes the full family (persisting `f"{prefix}:frev:{family_digest}"`) and returns `REPLAY_DETECTED`; unrotated revoked token or revoked family marker returns `REVOKED` with `family_revoked=True`; expired token returns `EXPIRED`.
   - `async def purge_expired(self, *, now: datetime | None = None) -> int`: validate `_aware_utc(now)` when `now is not None`. Delegate to `await self._store.delete_expired()` when `isinstance(self._store, ExpirableStoreProtocol)`; otherwise return `0`.
9. `SQLSpecRefreshTokenStore(KVRefreshTokenStore)`:
   - `__init__(self, config: Any, *, table_name: str = "vertebra_refresh_tokens", key_prefix: str = "vertebra:refresh_token", default_ttl: timedelta = timedelta(days=30), clock: Callable[[], datetime] | None = None) -> None`
   - Lazily resolves `vertebra.extensions.sqlspec.store.SQLSpecStore(config, table_name=table_name)` via `import_string`.
   - Exposes `async def create_table(self) -> None` and inherits `KVRefreshTokenStore.purge_expired(self, *, now: datetime | None = None) -> int` (delegating to `self._store.delete_expired()`, since `SQLSpecStore` satisfies `ExpirableStoreProtocol`).

## Edge Cases & Error Semantics

- **Replay vs explicit revocation**: Re-presenting a rotated token returns `REPLAY_DETECTED` and revokes the entire `family_id`. Presenting an unrotated token that was explicitly revoked or whose family is revoked returns `REVOKED` with `family_revoked=True`.
- **Wall-clock TTL cleanup in KV and SQLSpec stores**: `MemoryStore` expires entries using `time.monotonic()`, and `SQLSpecStore.delete_expired()` compares against wall-clock `datetime.now(UTC)` rather than the injected `now` argument. Logical expiry during `rotate(..., now=...)` always checks `record.expires_at <= now_utc` across all backends.
- **Naive timestamps**: Passing a naive `datetime` to `RefreshTokenRecord` or store methods raises `ValueError`.
- **Invalid `token_hash`**: Non-hex or non-64-char `token_hash` values raise `ValueError` in `RefreshTokenRecord.__post_init__`.
- **Concurrent single-use race**: Two concurrent `rotate` calls presenting the same active token produce exactly one `ROTATED` outcome and one `REPLAY_DETECTED` outcome with `family_revoked=True`.
- **Redaction**: Neither `repr(record)` nor `repr(result)` exposes raw tokens or `token_hash` bytes.

## Public-Seam Test Blueprint

Create `src/py/tests/unit/framework/security/test_refresh_tokens.py` with parametrized backend fixtures covering `MemoryRefreshTokenStore`, `KVRefreshTokenStore(MemoryStore())`, and `SQLSpecRefreshTokenStore(SQLiteSyncConfig(path=":memory:", share_pool=False))`:

- **Digest-only persistence**: Verify `hash_refresh_token` produces 64-char SHA-256 hex, raw token text never appears in stored KV bytes or `repr(record)` / `repr(result)`.
- **Single-use rotation & replay containment**: Rotate `t1 -> t2`, replay `t1`, assert `outcome == REPLAY_DETECTED` and `family_revoked is True`. Then present `t2` and assert `t2` is rejected with `REVOKED`, `family_revoked is True`, and `is_family_revoked(family_id) is True`.
- **Explicit family & subject revocation**: Call `revoke_family` or `revoke_subject`, verify all unrotated family tokens fail rotation with `REVOKED` (never `REPLAY_DETECTED`), and verify a separate family for another subject stays active.
- **Expiry & backend-aligned pruning**: Across all three parametrized backends, advance the fixed test clock past `expires_at` and assert `rotate` returns `EXPIRED`. For `purge_expired`, assert `MemoryRefreshTokenStore` removes clock-expired rows (`>= 1`). Assert `KVRefreshTokenStore(MemoryStore())` returns `0` and delegates to `delete_expired()` on an `ExpirableStoreProtocol` stub. Assert `SQLSpecRefreshTokenStore` returns `0` on active rows and deletes a row whose wall-clock `expires_at` has passed.
- **Concurrency race**: Launch two simultaneous `rotate` tasks on the same active token via `anyio.create_task_group()` and assert `{ROTATED, REPLAY_DETECTED}` outcomes plus revoked family state.
- **Config validation**: Verify `RefreshTokenConfig` rejects out-of-bounds or sub-second `lifetime`, `token_bytes < 32` or `> 64`, non-bool `bump_epoch_on_replay`, and blank or whitespace `token_prefix` with `ImproperConfigurationError`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/security/test_refresh_tokens.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/security/_refresh_stores.py src/py/tests/unit/framework/security/test_refresh_tokens.py
uv run --no-sync mypy src/py/vertebra/framework/security/_refresh_stores.py src/py/tests/unit/framework/security/test_refresh_tokens.py
uv run --no-sync pyright src/py/vertebra/framework/security/_refresh_stores.py
```

## Acceptance Criteria

- [ ] `RefreshTokenRecord`, `RefreshTokenConfig`, `RefreshRotationOutcome`, `RefreshRotationResult`, `RefreshTokenStore`, `MemoryRefreshTokenStore`, `KVRefreshTokenStore`, and `SQLSpecRefreshTokenStore` pass all parametrized backend tests.
- [ ] Raw refresh tokens never appear in storage payloads or `__repr__` output.
- [ ] Re-presenting a rotated token returns `REPLAY_DETECTED` and revokes the full `family_id`, while presenting an explicitly revoked unrotated token or revoked family returns `REVOKED` across all three backends.
- [ ] `KVRefreshTokenStore.purge_expired` delegates to `delete_expired()` for `ExpirableStoreProtocol` backends and returns `0` otherwise.
- [ ] All verification commands pass with zero errors and zero inline `#` comments.

## Notes & Discoveries

- `encode_json_bytes(record)` and `decode_json(raw, type=RefreshTokenRecord)` handle `msgspec.Struct` with UTC `datetime` fields directly without hand-written JSON mappers.

[^src-revocation]: `src/py/vertebra/framework/security/revocation.py` — Access-token revocation store patterns.
[^src-sessions]: `src/py/vertebra/framework/security/sessions.py` — KVSessionStore and SQLSpecSessionStore patterns.
[^src-stores]: `src/py/vertebra/framework/stores.py` — KeyValueStoreProtocol and ExpirableStoreProtocol.
[^src-sqlspec-store]: `src/py/vertebra/extensions/sqlspec/store.py` — SQLSpecStore wall-clock delete_expired implementation.
[^src-research]: `.agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md` — Vertebra v0.11 research dossier.
