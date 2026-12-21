"""Public-seam unit tests for refresh-token stores, services, cookies, and token-pair lifecycle."""

import asyncio
import base64
import hashlib
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import jwt as pyjwt
import pytest

import vertebra.framework.security as security_pkg
import vertebra.framework.security.config as security_config_mod
import vertebra.framework.security.refresh_tokens as refresh_tokens_mod
from vertebra._vertebra import Request, Response
from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteAsyncConfig, SQLiteSyncConfig
from vertebra.framework.auth.accounts import LocalAccountState
from vertebra.framework.auth.local import LocalAccessTokenIssuer
from vertebra.framework.security._refresh_stores import (
    KVRefreshTokenStore,
    MemoryRefreshTokenStore,
    RefreshRotationOutcome,
    RefreshRotationResult,
    RefreshTokenConfig,
    RefreshTokenRecord,
    RefreshTokenStore,
    SQLSpecRefreshTokenStore,
    hash_refresh_token,
)
from vertebra.framework.security.config import TokenCookieConfig
from vertebra.framework.security.crypto import KeyRing
from vertebra.framework.security.events import MemorySecurityEventSink
from vertebra.framework.security.operations import (
    REFRESH_ROTATE,
    FixedWindowOperationRateLimiter,
    OperationRateLimitGuard,
    RateLimitAttempt,
    RateLimitDecision,
    RateLimitPolicy,
)
from vertebra.framework.security.policy import InvalidCredentials, VerificationUnavailable
from vertebra.framework.security.principal import (
    AssuranceTrait,
    AuthenticationEvidence,
    Principal,
    SecurityContext,
    requires_assurance,
)
from vertebra.framework.security.refresh_tokens import (
    CookieTokenResponse,
    RefreshTokenService,
    TokenDelivery,
    TokenPair,
    TokenPairService,
)
from vertebra.framework.security.revocation import (
    MemoryAccessTokenRevocationStore,
    MemorySecurityEpochStore,
)
from vertebra.framework.security.sessions import SET_COOKIES_STATE_KEY
from vertebra.framework.stores import AtomicKeyValueStoreProtocol, ExpirableStoreProtocol, MemoryStore, NamespacedStore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.serializers import decode_json, encode_json_bytes

BASE_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_TEST_SIGNING_SECRET = b"test-token-placeholder-hs256-signing-secret-32b"
_TEST_RATE_LIMIT_PEPPER = b"test-token-placeholder-rate-limit-pepper-32bytes"


class _MutableClock:
    """Deterministic UTC test clock supporting manual advancement."""

    def __init__(self, current: datetime) -> None:
        self.current = current

    def __call__(self) -> datetime:
        return self.current

    def advance(self, delta: timedelta) -> None:
        self.current = self.current + delta


class _ExpirableKVStub(MemoryStore):
    """Key-value store stub implementing ExpirableStoreProtocol for delegation verification."""

    def __init__(self, deleted_count: int) -> None:
        super().__init__()
        self.deleted_count = deleted_count
        self.delete_expired_calls = 0

    async def delete_expired(self) -> int:
        self.delete_expired_calls += 1
        return self.deleted_count


def _make_record(
    *,
    token_id: str,
    raw_token: str,
    family_id: str = "fam-1",
    subject: str = "user-1",
    issued_at: datetime = BASE_NOW,
    expires_at: datetime | None = None,
    tenant_id: str | None = "tenant-a",
    security_epoch: int = 1,
    scopes: tuple[str, ...] = ("read",),
    amr: tuple[str, ...] = ("pwd",),
) -> RefreshTokenRecord:
    return RefreshTokenRecord(
        token_id=token_id,
        token_hash=hash_refresh_token(raw_token),
        family_id=family_id,
        subject=subject,
        issued_at=issued_at,
        expires_at=expires_at if expires_at is not None else issued_at + timedelta(hours=1),
        tenant_id=tenant_id,
        security_epoch=security_epoch,
        scopes=scopes,
        amr=amr,
    )


async def _make_memory_store(clock: _MutableClock) -> RefreshTokenStore:
    return MemoryRefreshTokenStore(clock=clock)


async def _make_kv_store(clock: _MutableClock) -> RefreshTokenStore:
    return KVRefreshTokenStore(MemoryStore(), clock=clock)


async def _make_sqlspec_store(clock: _MutableClock) -> RefreshTokenStore:
    config = SQLiteSyncConfig(path=":memory:", share_pool=False)
    store = SQLSpecRefreshTokenStore(config, clock=clock)
    await store.create_table()
    return store


STORE_FACTORIES = [
    pytest.param(_make_memory_store, id="memory"),
    pytest.param(_make_kv_store, id="kv"),
    pytest.param(_make_sqlspec_store, id="sqlspec"),
]


async def test_digest_only_persistence_and_redaction() -> None:
    """Raw refresh tokens hash to 64-char SHA-256 hex and never appear in KV bytes or repr output."""
    raw_token = "test-token-placeholder-raw-secret-value"
    digest = hash_refresh_token(raw_token)
    assert len(digest) == 64
    assert digest == hashlib.sha256(raw_token.encode("utf-8")).hexdigest()
    assert digest == digest.lower()

    backing = MemoryStore()
    clock = _MutableClock(BASE_NOW)
    store = KVRefreshTokenStore(backing, clock=clock)
    record = _make_record(token_id="tok-1", raw_token=raw_token)
    await store.create(record)

    assert backing._entries
    for storage_key, (payload_bytes, _expires_at) in backing._entries.items():
        assert raw_token not in storage_key
        assert raw_token.encode("utf-8") not in payload_bytes

    record_repr = repr(record)
    assert "token_hash=<redacted>" in record_repr
    assert digest not in record_repr
    assert raw_token not in record_repr

    rotated_result = RefreshRotationResult(
        outcome=RefreshRotationOutcome.ROTATED,
        raw_token=raw_token,
        record=record,
        prior_record=record,
    )
    result_repr = repr(rotated_result)
    assert "raw_token=<redacted>" in result_repr
    assert raw_token not in result_repr
    assert digest not in result_repr

    empty_result = RefreshRotationResult(outcome=RefreshRotationOutcome.INVALID)
    assert "raw_token=None" in repr(empty_result)


@pytest.mark.parametrize("bad_token", ["", "   ", "\t\n", "test-token-\u00e9", "test-token-\x00bad", "test-token-\x7f"])
def test_hash_refresh_token_rejects_invalid_inputs(bad_token: str) -> None:
    """hash_refresh_token rejects blank, non-ASCII, and control-character tokens with ValueError."""
    with pytest.raises(ValueError):
        hash_refresh_token(bad_token)


@pytest.mark.parametrize("store_factory", STORE_FACTORIES)
async def test_single_use_rotation_and_replay_containment(
    store_factory: Callable[[_MutableClock], Awaitable[RefreshTokenStore]],
) -> None:
    """Rotating t1 -> t2, replaying t1 triggers REPLAY_DETECTED and revokes t2 and the full family."""
    clock = _MutableClock(BASE_NOW)
    store = await store_factory(clock)
    assert isinstance(store, RefreshTokenStore)

    t1 = _make_record(token_id="tok-1", raw_token="test-token-placeholder-t1", family_id="fam-rot")
    t2 = _make_record(
        token_id="tok-2",
        raw_token="test-token-placeholder-t2",
        family_id="fam-rot",
        issued_at=BASE_NOW + timedelta(minutes=5),
        expires_at=BASE_NOW + timedelta(hours=2),
    )
    t3 = _make_record(
        token_id="tok-3",
        raw_token="test-token-placeholder-t3",
        family_id="fam-rot",
        issued_at=BASE_NOW + timedelta(minutes=6),
        expires_at=BASE_NOW + timedelta(hours=3),
    )
    t4 = _make_record(
        token_id="tok-4",
        raw_token="test-token-placeholder-t4",
        family_id="fam-rot",
        issued_at=BASE_NOW + timedelta(minutes=7),
        expires_at=BASE_NOW + timedelta(hours=4),
    )

    await store.create(t1)
    assert await store.get_by_hash(t1.token_hash) == t1

    with pytest.raises(ValueError, match="already exists"):
        await store.create(t1)

    unknown = await store.rotate(hash_refresh_token("test-token-placeholder-unknown"), t2, now=BASE_NOW)
    assert unknown.outcome is RefreshRotationOutcome.INVALID
    assert unknown.family_revoked is False

    mismatched = _make_record(
        token_id="tok-bad",
        raw_token="test-token-placeholder-bad",
        family_id="fam-other",
    )
    with pytest.raises(ValueError, match="match"):
        await store.rotate(t1.token_hash, mismatched, now=BASE_NOW + timedelta(minutes=1))

    rot_now = BASE_NOW + timedelta(minutes=5)
    rotated = await store.rotate(t1.token_hash, t2, now=rot_now)
    assert rotated.outcome is RefreshRotationOutcome.ROTATED
    assert rotated.record == t2
    assert rotated.prior_record is not None
    assert rotated.prior_record.rotated_at == rot_now
    assert rotated.prior_record.replaced_by_id == t2.token_id
    assert rotated.family_revoked is False
    assert await store.is_family_revoked("fam-rot") is False

    replay = await store.rotate(t1.token_hash, t3, now=BASE_NOW + timedelta(minutes=6))
    assert replay.outcome is RefreshRotationOutcome.REPLAY_DETECTED
    assert replay.family_revoked is True
    assert replay.prior_record is not None
    assert replay.prior_record.token_id == t1.token_id
    assert await store.is_family_revoked("fam-rot") is True

    revoked_t2 = await store.rotate(t2.token_hash, t4, now=BASE_NOW + timedelta(minutes=7))
    assert revoked_t2.outcome is RefreshRotationOutcome.REVOKED
    assert revoked_t2.family_revoked is True
    assert revoked_t2.prior_record is not None
    assert revoked_t2.prior_record.token_id == t2.token_id
    assert await store.is_family_revoked("fam-rot") is True

    with pytest.raises(ValueError, match="revoked"):
        await store.create(t4)


@pytest.mark.parametrize("store_factory", STORE_FACTORIES)
async def test_explicit_family_and_subject_revocation(
    store_factory: Callable[[_MutableClock], Awaitable[RefreshTokenStore]],
) -> None:
    """Explicit revoke_family and revoke_subject return REVOKED without affecting unrelated subjects."""
    clock = _MutableClock(BASE_NOW)
    store = await store_factory(clock)

    fam_a_t1 = _make_record(
        token_id="tok-a1",
        raw_token="test-token-placeholder-a1",
        family_id="fam-a",
        subject="user-alice",
    )
    fam_b_t1 = _make_record(
        token_id="tok-b1",
        raw_token="test-token-placeholder-b1",
        family_id="fam-b",
        subject="user-alice",
    )
    fam_c_t1 = _make_record(
        token_id="tok-c1",
        raw_token="test-token-placeholder-c1",
        family_id="fam-c",
        subject="user-bob",
    )
    await store.create(fam_a_t1)
    await store.create(fam_b_t1)
    await store.create(fam_c_t1)

    revoked_fam_count = await store.revoke_family("fam-a", now=BASE_NOW + timedelta(minutes=2))
    assert revoked_fam_count == 1
    assert await store.is_family_revoked("fam-a") is True
    assert await store.is_family_revoked("fam-b") is False

    res_a = await store.rotate(
        fam_a_t1.token_hash,
        _make_record(
            token_id="tok-a2",
            raw_token="test-token-placeholder-a2",
            family_id="fam-a",
            subject="user-alice",
        ),
        now=BASE_NOW + timedelta(minutes=3),
    )
    assert res_a.outcome is RefreshRotationOutcome.REVOKED
    assert res_a.family_revoked is True

    revoked_sub_count = await store.revoke_subject("user-alice", now=BASE_NOW + timedelta(minutes=4))
    assert revoked_sub_count == 1
    assert await store.is_family_revoked("fam-b") is True

    res_b = await store.rotate(
        fam_b_t1.token_hash,
        _make_record(
            token_id="tok-b2",
            raw_token="test-token-placeholder-b2",
            family_id="fam-b",
            subject="user-alice",
        ),
        now=BASE_NOW + timedelta(minutes=5),
    )
    assert res_b.outcome is RefreshRotationOutcome.REVOKED
    assert res_b.family_revoked is True

    bob_next = _make_record(
        token_id="tok-c2",
        raw_token="test-token-placeholder-c2",
        family_id="fam-c",
        subject="user-bob",
        issued_at=BASE_NOW + timedelta(minutes=5),
        expires_at=BASE_NOW + timedelta(hours=2),
    )
    res_bob = await store.rotate(fam_c_t1.token_hash, bob_next, now=BASE_NOW + timedelta(minutes=5))
    assert res_bob.outcome is RefreshRotationOutcome.ROTATED
    assert res_bob.record == bob_next
    assert await store.is_family_revoked("fam-c") is False


@pytest.mark.parametrize("store_factory", STORE_FACTORIES)
async def test_logical_expiry_across_all_backends(
    store_factory: Callable[[_MutableClock], Awaitable[RefreshTokenStore]],
) -> None:
    """Advancing the fixed test clock past expires_at causes rotate to return EXPIRED across all backends."""
    clock = _MutableClock(BASE_NOW)
    store = await store_factory(clock)

    record = _make_record(
        token_id="tok-exp",
        raw_token="test-token-placeholder-exp",
        family_id="fam-exp",
        issued_at=BASE_NOW,
        expires_at=BASE_NOW + timedelta(minutes=30),
    )
    await store.create(record)

    clock.advance(timedelta(minutes=31))
    replacement = _make_record(
        token_id="tok-exp-next",
        raw_token="test-token-placeholder-exp-next",
        family_id="fam-exp",
        issued_at=clock(),
        expires_at=clock() + timedelta(hours=1),
    )
    result = await store.rotate(record.token_hash, replacement, now=clock())
    assert result.outcome is RefreshRotationOutcome.EXPIRED
    assert result.prior_record == record
    assert result.family_revoked is False


async def test_memory_store_purge_expired_removes_tokens_and_revoked_markers() -> None:
    """MemoryRefreshTokenStore.purge_expired removes clock-expired tokens and expired family revocations."""
    clock = _MutableClock(BASE_NOW)
    store = MemoryRefreshTokenStore(clock=clock)

    short = _make_record(
        token_id="tok-short",
        raw_token="test-token-placeholder-mem-short",
        family_id="fam-short",
        issued_at=BASE_NOW,
        expires_at=BASE_NOW + timedelta(minutes=15),
    )
    long = _make_record(
        token_id="tok-long",
        raw_token="test-token-placeholder-mem-long",
        family_id="fam-long",
        issued_at=BASE_NOW,
        expires_at=BASE_NOW + timedelta(hours=2),
    )
    await store.create(short)
    await store.create(long)
    await store.revoke_family("fam-short", now=BASE_NOW + timedelta(minutes=1))
    assert await store.is_family_revoked("fam-short") is True
    assert await store.purge_expired() == 0

    clock.advance(timedelta(minutes=20))
    removed = await store.purge_expired()
    assert removed >= 1
    assert await store.get_by_hash(short.token_hash) is None
    assert await store.is_family_revoked("fam-short") is False
    assert await store.get_by_hash(long.token_hash) == long


async def test_kv_store_purge_expired_delegation() -> None:
    """KVRefreshTokenStore.purge_expired returns 0 on MemoryStore and delegates on ExpirableStoreProtocol."""
    kv_memory = KVRefreshTokenStore(MemoryStore())
    assert await kv_memory.purge_expired() == 0

    expirable = _ExpirableKVStub(deleted_count=3)
    assert isinstance(expirable, ExpirableStoreProtocol)
    kv_expirable = KVRefreshTokenStore(expirable)
    assert await kv_expirable.purge_expired() == 3
    assert expirable.delete_expired_calls == 1


async def test_sqlspec_store_purge_expired_wall_clock() -> None:
    """SQLSpecRefreshTokenStore.purge_expired returns 0 on active rows and deletes wall-clock expired rows."""
    config = SQLiteSyncConfig(path=":memory:", share_pool=False)
    store = SQLSpecRefreshTokenStore(config)
    await store.create_table()

    now_wall = datetime.now(UTC)
    active = _make_record(
        token_id="tok-sql-active",
        raw_token="test-token-placeholder-sql-active",
        family_id="fam-sql-active",
        subject="user-sql-active",
        issued_at=now_wall,
        expires_at=now_wall + timedelta(hours=1),
    )
    await store.create(active)
    assert await store.purge_expired() == 0
    assert await store.get_by_hash(active.token_hash) == active

    short = _make_record(
        token_id="tok-sql-short",
        raw_token="test-token-placeholder-sql-short",
        family_id="fam-sql-short",
        subject="user-sql-short",
        issued_at=now_wall,
        expires_at=now_wall + timedelta(milliseconds=40),
    )
    await store.create(short)
    await asyncio.sleep(0.08)

    removed = await store.purge_expired()
    assert removed >= 1
    assert await store.get_by_hash(short.token_hash) is None
    assert await store.get_by_hash(active.token_hash) == active


@pytest.mark.parametrize("store_factory", STORE_FACTORIES)
async def test_concurrent_single_use_rotation_race(
    store_factory: Callable[[_MutableClock], Awaitable[RefreshTokenStore]],
) -> None:
    """Two simultaneous rotate calls on the same active token produce {ROTATED, REPLAY_DETECTED} and revoke family."""
    clock = _MutableClock(BASE_NOW)
    store = await store_factory(clock)

    t1 = _make_record(token_id="tok-race-1", raw_token="test-token-placeholder-race-1", family_id="fam-race")
    await store.create(t1)

    rep_a = _make_record(
        token_id="tok-race-a",
        raw_token="test-token-placeholder-race-a",
        family_id="fam-race",
        issued_at=BASE_NOW + timedelta(seconds=10),
        expires_at=BASE_NOW + timedelta(hours=2),
    )
    rep_b = _make_record(
        token_id="tok-race-b",
        raw_token="test-token-placeholder-race-b",
        family_id="fam-race",
        issued_at=BASE_NOW + timedelta(seconds=10),
        expires_at=BASE_NOW + timedelta(hours=2),
    )
    results: list[RefreshRotationResult] = []
    ready_count = 0
    both_ready = asyncio.Event()

    async def _attempt(replacement: RefreshTokenRecord) -> None:
        nonlocal ready_count
        ready_count += 1
        if ready_count == 2:
            both_ready.set()
        await both_ready.wait()
        outcome = await store.rotate(t1.token_hash, replacement, now=BASE_NOW + timedelta(seconds=10))
        results.append(outcome)

    async with TaskGroup() as tg:
        tg.start_soon(_attempt, rep_a)
        tg.start_soon(_attempt, rep_b)

    assert len(results) == 2
    assert {res.outcome for res in results} == {
        RefreshRotationOutcome.ROTATED,
        RefreshRotationOutcome.REPLAY_DETECTED,
    }
    replay_result = next(res for res in results if res.outcome is RefreshRotationOutcome.REPLAY_DETECTED)
    rotated_result = next(res for res in results if res.outcome is RefreshRotationOutcome.ROTATED)
    assert replay_result.family_revoked is True
    assert await store.is_family_revoked("fam-race") is True

    assert rotated_result.record is not None
    followup = await store.rotate(
        rotated_result.record.token_hash,
        _make_record(
            token_id="tok-race-after",
            raw_token="test-token-placeholder-race-after",
            family_id="fam-race",
            issued_at=BASE_NOW + timedelta(seconds=20),
            expires_at=BASE_NOW + timedelta(hours=3),
        ),
        now=BASE_NOW + timedelta(seconds=20),
    )
    assert followup.outcome is RefreshRotationOutcome.REVOKED
    assert followup.family_revoked is True


@pytest.mark.parametrize("use_namespace", [False, True], ids=["direct-memory", "namespaced-memory"])
async def test_cross_instance_kv_concurrent_rotation_race(use_namespace: bool) -> None:
    """Two separate KVRefreshTokenStore instances sharing one MemoryStore enforce single-use rotation atomically."""
    clock = _MutableClock(BASE_NOW)
    shared_backing = MemoryStore()
    store_backing_a = NamespacedStore(shared_backing, "auth") if use_namespace else shared_backing
    store_backing_b = NamespacedStore(shared_backing, "auth") if use_namespace else shared_backing
    assert isinstance(store_backing_a, AtomicKeyValueStoreProtocol)

    store_a = KVRefreshTokenStore(store_backing_a, clock=clock)
    store_b = KVRefreshTokenStore(store_backing_b, clock=clock)

    t1 = _make_record(token_id="tok-xkv-1", raw_token="test-token-placeholder-xkv-1", family_id="fam-xkv")
    await store_a.create(t1)

    rep_a = _make_record(
        token_id="tok-xkv-a",
        raw_token="test-token-placeholder-xkv-a",
        family_id="fam-xkv",
        issued_at=BASE_NOW + timedelta(seconds=10),
        expires_at=BASE_NOW + timedelta(hours=2),
    )
    rep_b = _make_record(
        token_id="tok-xkv-b",
        raw_token="test-token-placeholder-xkv-b",
        family_id="fam-xkv",
        issued_at=BASE_NOW + timedelta(seconds=10),
        expires_at=BASE_NOW + timedelta(hours=2),
    )

    results: list[RefreshRotationResult] = []
    ready_count = 0
    both_ready = asyncio.Event()

    async def _attempt(target_store: KVRefreshTokenStore, replacement: RefreshTokenRecord) -> None:
        nonlocal ready_count
        ready_count += 1
        if ready_count == 2:
            both_ready.set()
        await both_ready.wait()
        results.append(await target_store.rotate(t1.token_hash, replacement, now=BASE_NOW + timedelta(seconds=10)))

    async with TaskGroup() as tg:
        tg.start_soon(_attempt, store_a, rep_a)
        tg.start_soon(_attempt, store_b, rep_b)

    assert len(results) == 2
    assert {res.outcome for res in results} == {
        RefreshRotationOutcome.ROTATED,
        RefreshRotationOutcome.REPLAY_DETECTED,
    }
    replay_result = next(res for res in results if res.outcome is RefreshRotationOutcome.REPLAY_DETECTED)
    rotated_result = next(res for res in results if res.outcome is RefreshRotationOutcome.ROTATED)
    assert replay_result.family_revoked is True
    assert await store_a.is_family_revoked("fam-xkv") is True
    assert await store_b.is_family_revoked("fam-xkv") is True

    assert rotated_result.record is not None
    followup = await store_b.rotate(
        rotated_result.record.token_hash,
        _make_record(
            token_id="tok-xkv-after",
            raw_token="test-token-placeholder-xkv-after",
            family_id="fam-xkv",
            issued_at=BASE_NOW + timedelta(seconds=20),
            expires_at=BASE_NOW + timedelta(hours=3),
        ),
        now=BASE_NOW + timedelta(seconds=20),
    )
    assert followup.outcome is RefreshRotationOutcome.REVOKED
    assert followup.family_revoked is True


@pytest.mark.parametrize("use_async_sqlite", [False, True], ids=["sqlite-sync", "sqlite-async"])
async def test_cross_instance_sqlspec_concurrent_rotation_race(
    tmp_path: Path,
    use_async_sqlite: bool,
) -> None:
    """Two separate SQLSpecRefreshTokenStore instances sharing one SQLite database enforce single-use rotation."""
    clock = _MutableClock(BASE_NOW)
    db_path = tmp_path / f"refresh_race_{'async' if use_async_sqlite else 'sync'}.db"
    if use_async_sqlite:
        cfg_a: Any = SQLiteAsyncConfig(path=str(db_path), share_pool=False)
        cfg_b: Any = SQLiteAsyncConfig(path=str(db_path), share_pool=False)
    else:
        cfg_a = SQLiteSyncConfig(path=str(db_path), share_pool=False)
        cfg_b = SQLiteSyncConfig(path=str(db_path), share_pool=False)

    store_a = SQLSpecRefreshTokenStore(cfg_a, clock=clock)
    store_b = SQLSpecRefreshTokenStore(cfg_b, clock=clock)
    await store_a.create_table()

    t1 = _make_record(token_id="tok-xsql-1", raw_token="test-token-placeholder-xsql-1", family_id="fam-xsql")
    await store_a.create(t1)

    rep_a = _make_record(
        token_id="tok-xsql-a",
        raw_token="test-token-placeholder-xsql-a",
        family_id="fam-xsql",
        issued_at=BASE_NOW + timedelta(seconds=10),
        expires_at=BASE_NOW + timedelta(hours=2),
    )
    rep_b = _make_record(
        token_id="tok-xsql-b",
        raw_token="test-token-placeholder-xsql-b",
        family_id="fam-xsql",
        issued_at=BASE_NOW + timedelta(seconds=10),
        expires_at=BASE_NOW + timedelta(hours=2),
    )

    results: list[RefreshRotationResult] = []
    ready_count = 0
    both_ready = asyncio.Event()

    async def _attempt(target_store: SQLSpecRefreshTokenStore, replacement: RefreshTokenRecord) -> None:
        nonlocal ready_count
        ready_count += 1
        if ready_count == 2:
            both_ready.set()
        await both_ready.wait()
        results.append(await target_store.rotate(t1.token_hash, replacement, now=BASE_NOW + timedelta(seconds=10)))

    async with TaskGroup() as tg:
        tg.start_soon(_attempt, store_a, rep_a)
        tg.start_soon(_attempt, store_b, rep_b)

    assert len(results) == 2
    assert {res.outcome for res in results} == {
        RefreshRotationOutcome.ROTATED,
        RefreshRotationOutcome.REPLAY_DETECTED,
    }
    replay_result = next(res for res in results if res.outcome is RefreshRotationOutcome.REPLAY_DETECTED)
    rotated_result = next(res for res in results if res.outcome is RefreshRotationOutcome.ROTATED)
    assert replay_result.family_revoked is True
    assert await store_a.is_family_revoked("fam-xsql") is True
    assert await store_b.is_family_revoked("fam-xsql") is True

    assert rotated_result.record is not None
    followup = await store_b.rotate(
        rotated_result.record.token_hash,
        _make_record(
            token_id="tok-xsql-after",
            raw_token="test-token-placeholder-xsql-after",
            family_id="fam-xsql",
            issued_at=BASE_NOW + timedelta(seconds=20),
            expires_at=BASE_NOW + timedelta(hours=3),
        ),
        now=BASE_NOW + timedelta(seconds=20),
    )
    assert followup.outcome is RefreshRotationOutcome.REVOKED
    assert followup.family_revoked is True


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"lifetime": timedelta(seconds=59)}, id="lifetime-below-min"),
        pytest.param({"lifetime": timedelta(days=365, seconds=1)}, id="lifetime-above-max"),
        pytest.param({"lifetime": timedelta(seconds=60, microseconds=500)}, id="lifetime-subsecond"),
        pytest.param({"token_bytes": 31}, id="token-bytes-below-min"),
        pytest.param({"token_bytes": 65}, id="token-bytes-above-max"),
        pytest.param({"token_bytes": True}, id="token-bytes-bool"),
        pytest.param({"bump_epoch_on_replay": 1}, id="bump-epoch-non-bool"),
        pytest.param({"token_prefix": ""}, id="prefix-blank"),
        pytest.param({"token_prefix": "   "}, id="prefix-whitespace-only"),
        pytest.param({"token_prefix": "vtb rt"}, id="prefix-embedded-space"),
        pytest.param({"token_prefix": "vtb\trt"}, id="prefix-tab"),
        pytest.param({"token_prefix": "vtb_\u00e9"}, id="prefix-non-ascii"),
    ],
)
def test_refresh_token_config_validation(kwargs: dict[str, Any]) -> None:
    """RefreshTokenConfig rejects invalid lifetime, token_bytes, replay flag, and token_prefix."""
    valid = RefreshTokenConfig()
    assert valid.lifetime == timedelta(days=30)
    assert valid.token_bytes == 32
    assert valid.bump_epoch_on_replay is True
    assert valid.token_prefix == "vtb_rt_"

    with pytest.raises(ImproperConfigurationError):
        RefreshTokenConfig(**kwargs)


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"token_hash": "not-hex"}, id="non-hex-hash"),
        pytest.param({"token_hash": "A" * 64}, id="uppercase-hex-hash"),
        pytest.param({"token_hash": "a" * 63}, id="short-hex-hash"),
        pytest.param({"issued_at": datetime(2026, 6, 1, 12, 0)}, id="naive-issued-at"),
        pytest.param({"expires_at": datetime(2026, 6, 1, 13, 0)}, id="naive-expires-at"),
        pytest.param({"rotated_at": datetime(2026, 6, 1, 12, 5)}, id="naive-rotated-at"),
        pytest.param({"revoked_at": datetime(2026, 6, 1, 12, 5)}, id="naive-revoked-at"),
        pytest.param({"auth_time": datetime(2026, 6, 1, 11, 55)}, id="naive-auth-time"),
        pytest.param({"email": "   "}, id="blank-email"),
        pytest.param({"roles": ("",)}, id="blank-role"),
        pytest.param({"security_traits": ("  ",)}, id="blank-trait"),
        pytest.param({"expires_at": BASE_NOW}, id="expires-not-after-issued"),
        pytest.param({"token_id": ""}, id="blank-token-id"),
        pytest.param({"family_id": "  "}, id="blank-family-id"),
        pytest.param({"subject": ""}, id="blank-subject"),
        pytest.param({"security_epoch": -1}, id="negative-epoch"),
        pytest.param({"security_epoch": True}, id="bool-epoch"),
    ],
)
def test_refresh_token_record_validation_and_utc_normalization(overrides: dict[str, Any]) -> None:
    """RefreshTokenRecord rejects invalid hashes, naive timestamps, and bad metadata while normalizing UTC."""
    base_kwargs: dict[str, Any] = {
        "token_id": "tok-val",
        "token_hash": hash_refresh_token("test-token-placeholder-valid"),
        "family_id": "fam-val",
        "subject": "user-val",
        "issued_at": BASE_NOW,
        "expires_at": BASE_NOW + timedelta(hours=1),
    }
    with pytest.raises(ValueError):
        RefreshTokenRecord(**(base_kwargs | overrides))

    offset_tz = timezone(timedelta(hours=2))
    normalized = RefreshTokenRecord(
        token_id="tok-tz",
        token_hash=hash_refresh_token("test-token-placeholder-tz"),
        family_id="fam-tz",
        subject="user-tz",
        issued_at=datetime(2026, 6, 1, 14, 0, tzinfo=offset_tz),
        expires_at=datetime(2026, 6, 1, 15, 0, tzinfo=offset_tz),
    )
    assert normalized.issued_at == BASE_NOW
    assert normalized.issued_at.tzinfo is UTC
    assert normalized.expires_at == BASE_NOW + timedelta(hours=1)
    assert normalized.expires_at.tzinfo is UTC


@pytest.mark.parametrize("store_factory", STORE_FACTORIES)
async def test_store_methods_reject_naive_timestamps(
    store_factory: Callable[[_MutableClock], Awaitable[RefreshTokenStore]],
) -> None:
    """Store mutation and pruning methods reject naive datetime values with ValueError."""
    clock = _MutableClock(BASE_NOW)
    store = await store_factory(clock)
    naive = datetime(2026, 6, 1, 12, 5)

    t1 = _make_record(token_id="tok-n1", raw_token="test-token-placeholder-n1")
    t2 = _make_record(token_id="tok-n2", raw_token="test-token-placeholder-n2")
    await store.create(t1)

    with pytest.raises(ValueError, match="timezone-aware"):
        await store.rotate(t1.token_hash, t2, now=naive)
    with pytest.raises(ValueError, match="timezone-aware"):
        await store.revoke_family("fam-1", now=naive)
    with pytest.raises(ValueError, match="timezone-aware"):
        await store.revoke_subject("user-1", now=naive)
    with pytest.raises(ValueError, match="timezone-aware"):
        await store.purge_expired(now=naive)


class _FailingStore:
    """RefreshTokenStore stub that raises on lookup to verify fail-closed UNAVAILABLE handling."""

    async def create(self, record: RefreshTokenRecord) -> None:
        _ = record
        msg = "refresh store offline"
        raise RuntimeError(msg)

    async def get_by_hash(self, token_hash: str) -> RefreshTokenRecord | None:
        _ = token_hash
        msg = "refresh store offline"
        raise RuntimeError(msg)

    async def rotate(
        self,
        token_hash: str,
        replacement: RefreshTokenRecord,
        *,
        now: datetime,
    ) -> RefreshRotationResult:
        _ = (token_hash, replacement, now)
        msg = "refresh store offline"
        raise RuntimeError(msg)

    async def revoke_family(self, family_id: str, *, now: datetime) -> int:
        _ = (family_id, now)
        msg = "refresh store offline"
        raise RuntimeError(msg)

    async def revoke_subject(self, subject: str, *, now: datetime) -> int:
        _ = (subject, now)
        msg = "refresh store offline"
        raise RuntimeError(msg)

    async def is_family_revoked(self, family_id: str) -> bool:
        _ = family_id
        msg = "refresh store offline"
        raise RuntimeError(msg)

    async def purge_expired(self, *, now: datetime | None = None) -> int:
        _ = now
        msg = "refresh store offline"
        raise RuntimeError(msg)


class _FailingEpochStore:
    """SecurityEpochStore stub raising backend failures on epoch lookups and bumps."""

    async def current_epoch(self, subject: str) -> int:
        _ = subject
        msg = "epoch store offline"
        raise RuntimeError(msg)

    async def bump_epoch(self, subject: str) -> int:
        _ = subject
        msg = "epoch store offline"
        raise RuntimeError(msg)


class _FailingRateLimiter:
    """OperationRateLimiter stub raising backend errors to trigger RateLimitUnavailable."""

    async def acquire(self, request: RateLimitAttempt) -> RateLimitDecision:
        _ = request
        msg = "limiter offline"
        raise RuntimeError(msg)


class _ReadOnlyRevocationStore:
    """AccessTokenRevocationStore implementing only reads without an async revoke method."""

    async def is_access_token_revoked(self, jti: str, *, subject: str) -> bool:
        _ = (jti, subject)
        return False


def _make_issuer(clock: _MutableClock) -> LocalAccessTokenIssuer:
    return LocalAccessTokenIssuer(
        KeyRing(_TEST_SIGNING_SECRET),
        issuer="https://auth.example.test",
        audience="orders-api",
        lifetime=timedelta(minutes=10),
        clock=clock,
    )


def _decode_jwt(token: str) -> dict[str, Any]:
    return pyjwt.decode(
        token,
        _TEST_SIGNING_SECRET,
        algorithms=["HS256"],
        audience="orders-api",
        issuer="https://auth.example.test",
        options={"verify_exp": False},
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"secure": 1}, id="non-bool-secure"),
        pytest.param({"allow_insecure": 0}, id="non-bool-allow-insecure"),
        pytest.param({"secure": True, "allow_insecure": True}, id="both-secure-and-insecure"),
        pytest.param({"secure": False, "allow_insecure": False}, id="neither-secure-nor-insecure"),
        pytest.param({"same_site": "invalid"}, id="invalid-samesite"),
        pytest.param({"same_site": "none", "secure": False, "allow_insecure": True}, id="samesite-none-insecure"),
        pytest.param({"access_cookie_name": ""}, id="blank-access-name"),
        pytest.param({"access_cookie_name": "bad;name"}, id="semicolon-access-name"),
        pytest.param({"refresh_cookie_name": "bad name"}, id="space-refresh-name"),
        pytest.param(
            {"access_cookie_name": "__Host-vtb-same", "refresh_cookie_name": "__Host-vtb-same"},
            id="duplicate-cookie-names",
        ),
        pytest.param(
            {"access_cookie_name": "vtb-access", "refresh_cookie_name": "vtb-refresh", "path": "relative"},
            id="relative-path",
        ),
        pytest.param(
            {"access_cookie_name": "vtb-access", "refresh_cookie_name": "vtb-refresh", "path": "/bad;path"},
            id="semicolon-path",
        ),
        pytest.param(
            {"access_cookie_name": "vtb-access", "refresh_cookie_name": "vtb-refresh", "refresh_path": "auth/refresh"},
            id="relative-refresh-path",
        ),
        pytest.param(
            {"access_cookie_name": "vtb-access", "refresh_cookie_name": "vtb-refresh", "domain": "bad;domain"},
            id="semicolon-domain",
        ),
        pytest.param(
            {"access_cookie_name": "__Host-vtb-access", "secure": False, "allow_insecure": True},
            id="host-prefix-insecure",
        ),
        pytest.param(
            {"access_cookie_name": "__Host-vtb-access", "refresh_cookie_name": "vtb-refresh", "path": "/api"},
            id="host-access-non-root-path",
        ),
        pytest.param(
            {"access_cookie_name": "__Host-vtb-access", "refresh_cookie_name": "vtb-refresh", "domain": "example.com"},
            id="host-access-with-domain",
        ),
        pytest.param(
            {"refresh_cookie_name": "__Host-vtb-refresh", "refresh_path": "/auth/refresh"},
            id="host-refresh-path-trap",
        ),
        pytest.param(
            {
                "access_cookie_name": "__Secure-vtb-access",
                "refresh_cookie_name": "vtb-refresh",
                "secure": False,
                "allow_insecure": True,
            },
            id="secure-prefix-access-insecure",
        ),
        pytest.param(
            {
                "access_cookie_name": "vtb-access",
                "refresh_cookie_name": "__Secure-vtb-refresh",
                "secure": False,
                "allow_insecure": True,
            },
            id="secure-prefix-refresh-insecure",
        ),
    ],
)
def test_token_cookie_config_validation_rejects_invalid_settings(kwargs: dict[str, Any]) -> None:
    """TokenCookieConfig enforces RFC 6265bis __Host-/__Secure- invariants, SameSite, and token syntax."""
    with pytest.raises(ImproperConfigurationError):
        TokenCookieConfig(**kwargs)


def test_token_cookie_config_headers_and_identity() -> None:
    """TokenCookieConfig formats active and expired HttpOnly Set-Cookie headers and shares identity across exports."""
    assert security_config_mod.TokenCookieConfig is refresh_tokens_mod.TokenCookieConfig
    assert security_config_mod.TokenCookieConfig is security_pkg.TokenCookieConfig

    default_cfg = TokenCookieConfig()
    assert default_cfg.effective_refresh_path == "/"
    assert default_cfg.cookie_names == ("__Host-vtb-access", "__Host-vtb-refresh")

    access_hdr = default_cfg.build_access_cookie_header("test-token-placeholder-jwt", max_age=600)
    assert (
        access_hdr
        == "__Host-vtb-access=test-token-placeholder-jwt; Path=/; Max-Age=600; Secure; HttpOnly; SameSite=Lax"
    )

    refresh_hdr = default_cfg.build_refresh_cookie_header("test-token-placeholder-rt", max_age=86400)
    assert (
        refresh_hdr
        == "__Host-vtb-refresh=test-token-placeholder-rt; Path=/; Max-Age=86400; Secure; HttpOnly; SameSite=Lax"
    )

    expired_access = default_cfg.build_expired_access_cookie_header()
    assert expired_access == (
        "__Host-vtb-access=; Path=/; Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT; Secure; HttpOnly; SameSite=Lax"
    )
    expired_refresh = default_cfg.build_expired_refresh_cookie_header()
    assert expired_refresh == (
        "__Host-vtb-refresh=; Path=/; Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT; Secure; HttpOnly; SameSite=Lax"
    )

    scoped_cfg = TokenCookieConfig(
        access_cookie_name="vtb-access",
        refresh_cookie_name="__Secure-vtb-refresh",
        same_site="none",
        path="/app",
        refresh_path="/auth/refresh",
        domain="example.test",
    )
    assert scoped_cfg.effective_refresh_path == "/auth/refresh"
    scoped_refresh = scoped_cfg.build_refresh_cookie_header("test-token-placeholder-rt2", max_age=3600)
    assert "Path=/auth/refresh" in scoped_refresh
    assert "Domain=example.test" in scoped_refresh
    assert "Secure; HttpOnly; SameSite=None" in scoped_refresh

    dev_cfg = TokenCookieConfig(
        access_cookie_name="vtb-access",
        refresh_cookie_name="vtb-refresh",
        secure=False,
        allow_insecure=True,
        same_site="strict",
    )
    dev_header = dev_cfg.build_access_cookie_header("test-token-placeholder-dev", max_age=120)
    assert "Secure" not in dev_header
    assert "HttpOnly; SameSite=Strict" in dev_header


@pytest.mark.parametrize("symbol", refresh_tokens_mod.__all__)
def test_security_package_exports_refresh_token_symbols(symbol: str) -> None:
    """Every public refresh-token symbol resolves identically from refresh_tokens and vertebra.framework.security."""
    assert getattr(security_pkg, symbol) is getattr(refresh_tokens_mod, symbol)


async def test_refresh_service_issue_epoch_resolution_and_replay_vs_revoked() -> None:
    """RefreshTokenService resolves epochs, distinguishes replay (epoch bump) from explicit revoke (no bump)."""
    clock = _MutableClock(BASE_NOW)
    store = MemoryRefreshTokenStore(clock=clock)
    epoch_store = MemorySecurityEpochStore()
    events = MemorySecurityEventSink()

    no_epoch_svc = RefreshTokenService(store, clock=clock)
    _tok0, rec0 = await no_epoch_svc.issue(subject="user-default")
    assert rec0.security_epoch == 0

    await epoch_store.bump_epoch("user-1")
    await epoch_store.bump_epoch("user-1")
    svc = RefreshTokenService(store, epoch_store=epoch_store, events=events, clock=clock)

    raw_a1, rec_a1 = await svc.issue(subject="user-1", scopes=frozenset({"read"}), amr=("pwd",))
    raw_b1, rec_b1 = await svc.issue(subject="user-1", scopes=frozenset({"read"}), amr=("pwd",))
    assert rec_a1.security_epoch == 2
    assert rec_b1.security_epoch == 2
    assert rec_a1.family_id != rec_b1.family_id

    revoked_count = await svc.revoke_family(rec_a1.family_id)
    assert revoked_count == 1

    revoked_res = await svc.rotate(raw_a1)
    assert revoked_res.outcome is RefreshRotationOutcome.REVOKED
    assert revoked_res.family_revoked is True
    assert revoked_res.epoch_bumped is False
    assert await epoch_store.current_epoch("user-1") == 2
    assert any(
        ev.operation == REFRESH_ROTATE and ev.outcome == "revoked" and ev.account_id == "user-1" for ev in events.events
    )

    clock.advance(timedelta(minutes=1))
    rot_b = await svc.rotate(raw_b1)
    assert rot_b.outcome is RefreshRotationOutcome.ROTATED
    assert rot_b.raw_token is not None
    assert rot_b.record is not None
    assert rot_b.record.family_id == rec_b1.family_id
    assert any(
        ev.operation == REFRESH_ROTATE and ev.outcome == "rotated" and ev.account_id == "user-1" for ev in events.events
    )

    clock.advance(timedelta(minutes=1))
    replay_res = await svc.rotate(raw_b1)
    assert replay_res.outcome is RefreshRotationOutcome.REPLAY_DETECTED
    assert replay_res.family_revoked is True
    assert replay_res.epoch_bumped is True
    assert await epoch_store.current_epoch("user-1") == 3
    assert any(
        ev.operation == REFRESH_ROTATE and ev.outcome == "replay_detected" and ev.account_id == "user-1"
        for ev in events.events
    )

    successor_res = await svc.rotate(rot_b.raw_token)
    assert successor_res.outcome is RefreshRotationOutcome.REVOKED
    assert successor_res.epoch_bumped is False


async def test_refresh_service_rate_limit_epoch_mismatch_expiry_and_unavailable() -> None:
    """RefreshTokenService enforces REFRESH_ROTATE rate limits, expiry, epoch mismatch, and fail-closed errors."""
    clock = _MutableClock(BASE_NOW)
    store = MemoryRefreshTokenStore(clock=clock)
    epoch_store = MemorySecurityEpochStore()
    limiter = FixedWindowOperationRateLimiter(
        policies={REFRESH_ROTATE: RateLimitPolicy(limit=1, window=timedelta(minutes=5))},
        clock=clock,
    )
    guard = OperationRateLimitGuard(limiter, pepper=_TEST_RATE_LIMIT_PEPPER, clock=clock)
    svc = RefreshTokenService(
        store,
        RefreshTokenConfig(lifetime=timedelta(minutes=10), bump_epoch_on_replay=False),
        epoch_store=epoch_store,
        rate_limits=guard,
        clock=clock,
    )

    raw1, _rec1 = await svc.issue(subject="user-rl")
    first = await svc.rotate(raw1, client_key="198.51.100.10")
    assert first.outcome is RefreshRotationOutcome.ROTATED
    assert first.raw_token is not None

    limited = await svc.rotate(first.raw_token, client_key="198.51.100.10")
    assert limited.outcome is RefreshRotationOutcome.RATE_LIMITED
    assert limited.retry_after is not None
    assert limited.retry_after >= 1

    invalid_blank = await svc.rotate("   ", client_key="198.51.100.11")
    assert invalid_blank.outcome is RefreshRotationOutcome.INVALID

    no_rl_svc = RefreshTokenService(
        store,
        RefreshTokenConfig(lifetime=timedelta(minutes=10), bump_epoch_on_replay=False),
        epoch_store=epoch_store,
        clock=clock,
    )
    raw_epoch, rec_epoch = await no_epoch_svc_issue(no_rl_svc, subject="user-epoch")
    await epoch_store.bump_epoch("user-epoch")
    mismatch = await no_rl_svc.rotate(raw_epoch)
    assert mismatch.outcome is RefreshRotationOutcome.EPOCH_MISMATCH
    assert mismatch.family_revoked is True
    assert mismatch.epoch_bumped is False
    assert await store.is_family_revoked(rec_epoch.family_id) is True

    raw_exp, _rec_exp = await no_rl_svc.issue(subject="user-exp")
    clock.advance(timedelta(minutes=11))
    expired = await no_rl_svc.rotate(raw_exp)
    assert expired.outcome is RefreshRotationOutcome.EXPIRED

    unavailable_store_svc = RefreshTokenService(_FailingStore(), clock=clock)
    assert (
        await unavailable_store_svc.rotate("test-token-placeholder-any")
    ).outcome is RefreshRotationOutcome.UNAVAILABLE

    unavailable_epoch_svc = RefreshTokenService(store, epoch_store=_FailingEpochStore(), clock=clock)
    raw_ok, _ = await no_rl_svc.issue(subject="user-epoch-fail")
    assert (await unavailable_epoch_svc.rotate(raw_ok)).outcome is RefreshRotationOutcome.UNAVAILABLE

    unavailable_rl_guard = OperationRateLimitGuard(
        _FailingRateLimiter(),
        pepper=_TEST_RATE_LIMIT_PEPPER,
        clock=clock,
    )
    unavailable_rl_svc = RefreshTokenService(store, rate_limits=unavailable_rl_guard, clock=clock)
    assert (
        await unavailable_rl_svc.rotate(raw_ok, client_key="198.51.100.12")
    ).outcome is RefreshRotationOutcome.UNAVAILABLE


async def no_epoch_svc_issue(service: RefreshTokenService, *, subject: str) -> tuple[str, RefreshTokenRecord]:
    return await service.issue(subject=subject)


@pytest.mark.parametrize(
    ("subject_kind", "expected_subject", "expected_tenant"),
    [
        pytest.param("principal", "principal-42", "tenant-west", id="principal"),
        pytest.param("account", "acct-99", None, id="local-account-state"),
    ],
)
async def test_token_pair_service_issue_pair_shares_resolved_epoch(
    subject_kind: str,
    expected_subject: str,
    expected_tenant: str | None,
) -> None:
    """TokenPairService.issue_pair resolves security_epoch once and stamps identical se on access JWT and refresh record."""
    clock = _MutableClock(BASE_NOW)
    store = MemoryRefreshTokenStore(clock=clock)
    epoch_store = MemorySecurityEpochStore()
    await epoch_store.bump_epoch(expected_subject)
    await epoch_store.bump_epoch(expected_subject)
    await epoch_store.bump_epoch(expected_subject)

    refresh_svc = RefreshTokenService(store, epoch_store=epoch_store, clock=clock)
    pair_svc = TokenPairService(_make_issuer(clock), refresh_svc, clock=clock)

    identity: Principal[Any] | LocalAccountState[Any]
    if subject_kind == "principal":
        identity = Principal(
            subject=expected_subject,
            email="user@example.test",
            tenant_id=expected_tenant,
            scopes=frozenset({"orders:read"}),
            roles=frozenset({"member"}),
        )
    else:
        identity = LocalAccountState(
            account_id=expected_subject,
            normalized_identifier="user@example.test",
            active=True,
            verified=True,
            security_epoch=1,
        )

    evidence = AuthenticationEvidence(mechanism="password", methods=frozenset({"pwd"}), amr=("pwd",))
    pair = await pair_svc.issue_pair(identity, scopes=frozenset({"orders:read"}), evidence=evidence)
    assert isinstance(pair, TokenPair)

    claims = _decode_jwt(pair.access_token)
    assert claims["sub"] == expected_subject
    assert claims["se"] == 3
    assert claims["jti"] == pair.jti
    assert claims.get("tenant_id") == expected_tenant

    stored = await store.get_by_hash(hash_refresh_token(pair.refresh_token))
    assert stored is not None
    assert stored.subject == expected_subject
    assert stored.security_epoch == 3
    assert stored.family_id == pair.family_id
    assert stored.tenant_id == expected_tenant
    assert stored.amr == ("pwd",)

    pair_repr = repr(pair)
    assert "access_token=<redacted>" in pair_repr
    assert "refresh_token=<redacted>" in pair_repr
    assert pair.access_token not in pair_repr
    assert pair.refresh_token not in pair_repr


async def test_token_pair_service_cookies_refresh_extraction_and_error_guards() -> None:
    """TokenPairService handles dual cookie emission, extract_refresh_token, and fail-fast cookie_config checks."""
    clock = _MutableClock(BASE_NOW)
    store = MemoryRefreshTokenStore(clock=clock)
    probe_bytes = b"\xaa" * 32
    expected_probe_token = f"vtb_rt_{base64.urlsafe_b64encode(probe_bytes).rstrip(b'=').decode('ascii')}"
    no_cookie_refresh_svc = RefreshTokenService(store, clock=clock, entropy=lambda _n: probe_bytes)
    refresh_svc = RefreshTokenService(store, clock=clock)
    no_cookie_svc = TokenPairService(_make_issuer(clock), no_cookie_refresh_svc, clock=clock)

    principal = Principal(subject="user-cookie", tenant_id="t-1", scopes=frozenset({"read"}))
    with pytest.raises(ImproperConfigurationError):
        await no_cookie_svc.issue_pair(principal, set_cookies=True)
    assert await store.get_by_hash(hash_refresh_token(expected_probe_token)) is None
    assert await store.revoke_subject(principal.subject, now=BASE_NOW) == 0

    with pytest.raises(ImproperConfigurationError):
        await no_cookie_svc.refresh_pair("test-token-placeholder-unused", set_cookies=True)

    inactive = LocalAccountState(
        account_id="acct-off", normalized_identifier="off@example.test", active=False, verified=True
    )
    assert isinstance(await no_cookie_svc.issue_pair(inactive), InvalidCredentials)

    failing_epoch_svc = TokenPairService(
        _make_issuer(clock),
        RefreshTokenService(store, epoch_store=_FailingEpochStore(), clock=clock),
        clock=clock,
    )
    assert isinstance(await failing_epoch_svc.issue_pair(principal), VerificationUnavailable)

    cookie_cfg = TokenCookieConfig()
    pair_svc = TokenPairService(_make_issuer(clock), refresh_svc, cookie_config=cookie_cfg, clock=clock)

    req_state = Request.from_parts("POST", "/auth/login", b"")
    pair = await pair_svc.issue_pair(principal, request=req_state, set_cookies=True)
    assert isinstance(pair, TokenPair)
    queued_headers = req_state.state[SET_COOKIES_STATE_KEY]
    assert len(queued_headers) == 2
    assert queued_headers[0].startswith(f"__Host-vtb-access={pair.access_token};")
    assert queued_headers[1].startswith(f"__Host-vtb-refresh={pair.refresh_token};")

    resp = Response(200, b"ok")
    clock.advance(timedelta(minutes=1))
    refreshed = await pair_svc.refresh_pair(pair.refresh_token, response=resp, set_cookies=True)
    assert isinstance(refreshed, TokenPair)
    assert refreshed.refresh_token != pair.refresh_token
    assert refreshed.family_id == pair.family_id
    resp_cookies = [val.decode("ascii") for key, val in resp.headers if key.lower() == b"set-cookie"]
    assert len(resp_cookies) == 2
    assert resp_cookies[0].startswith(f"__Host-vtb-access={refreshed.access_token};")
    assert resp_cookies[1].startswith(f"__Host-vtb-refresh={refreshed.refresh_token};")

    cookie_req = Request.from_parts(
        "POST",
        "/auth/refresh",
        b"",
        headers=[("cookie", f"other=1; __Host-vtb-refresh={refreshed.refresh_token}")],
    )
    assert pair_svc.extract_refresh_token(cookie_req) == refreshed.refresh_token
    assert (
        pair_svc.extract_refresh_token(cookie_req, body_token="test-token-placeholder-body")
        == "test-token-placeholder-body"
    )
    empty_req = Request.from_parts("POST", "/auth/refresh", b"")
    assert pair_svc.extract_refresh_token(empty_req) is None
    assert no_cookie_svc.extract_refresh_token(cookie_req) is None


@pytest.mark.parametrize(
    "failure_mode",
    [
        pytest.param("replay", id="replay-detected"),
        pytest.param("revoked", id="revoked"),
        pytest.param("expired", id="expired"),
        pytest.param("epoch_mismatch", id="epoch-mismatch"),
    ],
)
async def test_token_pair_service_refresh_pair_clears_cookies_on_terminal_failures(failure_mode: str) -> None:
    """refresh_pair(..., set_cookies=True) expires browser token cookies on REPLAY_DETECTED, REVOKED, EXPIRED, and EPOCH_MISMATCH."""
    clock = _MutableClock(BASE_NOW)
    store = MemoryRefreshTokenStore(clock=clock)
    epoch_store = MemorySecurityEpochStore()
    refresh_svc = RefreshTokenService(
        store,
        RefreshTokenConfig(lifetime=timedelta(minutes=5)),
        epoch_store=epoch_store,
        clock=clock,
    )
    pair_svc = TokenPairService(
        _make_issuer(clock),
        refresh_svc,
        cookie_config=TokenCookieConfig(),
        clock=clock,
    )
    principal = Principal(subject=f"user-{failure_mode}")
    pair = await pair_svc.issue_pair(principal)
    assert isinstance(pair, TokenPair)

    expected_outcome: RefreshRotationOutcome
    if failure_mode == "replay":
        rotated = await pair_svc.refresh_pair(pair.refresh_token)
        assert isinstance(rotated, TokenPair)
        expected_outcome = RefreshRotationOutcome.REPLAY_DETECTED
    elif failure_mode == "revoked":
        await pair_svc.logout(family_id=pair.family_id)
        expected_outcome = RefreshRotationOutcome.REVOKED
    elif failure_mode == "expired":
        clock.advance(timedelta(minutes=6))
        expected_outcome = RefreshRotationOutcome.EXPIRED
    else:
        await epoch_store.bump_epoch(principal.subject)
        expected_outcome = RefreshRotationOutcome.EPOCH_MISMATCH

    req = Request.from_parts("POST", "/auth/refresh", b"")
    result = await pair_svc.refresh_pair(pair.refresh_token, request=req, set_cookies=True)
    assert isinstance(result, RefreshRotationResult)
    assert result.outcome is expected_outcome

    cleared = req.state[SET_COOKIES_STATE_KEY]
    assert len(cleared) == 2
    assert "__Host-vtb-access=; Path=/; Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT" in cleared[0]
    assert "__Host-vtb-refresh=; Path=/; Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT" in cleared[1]


async def test_token_pair_service_logout_scoping_jti_revocation_and_readonly_store_rejection() -> None:
    """Logout scopes single-device vs all-device revocation, requires subject for JTI revocation, and rejects read-only stores."""
    clock = _MutableClock(BASE_NOW)
    store = MemoryRefreshTokenStore(clock=clock)
    refresh_svc = RefreshTokenService(store, clock=clock)
    revocation_store = MemoryAccessTokenRevocationStore(clock=clock)

    with pytest.raises(ImproperConfigurationError, match="revoke"):
        TokenPairService(_make_issuer(clock), refresh_svc, revocation_store=_ReadOnlyRevocationStore(), clock=clock)

    pair_svc = TokenPairService(
        _make_issuer(clock),
        refresh_svc,
        cookie_config=TokenCookieConfig(),
        revocation_store=revocation_store,
        clock=clock,
    )
    principal = Principal(subject="user-logout")
    device_a = await pair_svc.issue_pair(principal)
    device_b = await pair_svc.issue_pair(principal)
    assert isinstance(device_a, TokenPair)
    assert isinstance(device_b, TokenPair)

    with pytest.raises(ValueError, match="requires subject"):
        await pair_svc.logout(family_id=device_a.family_id, access_jti=device_a.jti)
    assert await store.is_family_revoked(device_a.family_id) is False

    req = Request.from_parts("POST", "/auth/logout", b"")
    revoked_single = await pair_svc.logout(
        family_id=device_a.family_id,
        subject="user-logout",
        access_jti=device_a.jti,
        access_expires_at=device_a.expires_at,
        request=req,
        clear_cookies=True,
    )
    assert revoked_single == 1
    assert await revocation_store.is_access_token_revoked(device_a.jti, subject="user-logout") is True
    assert await store.is_family_revoked(device_a.family_id) is True
    assert await store.is_family_revoked(device_b.family_id) is False
    assert len(req.state[SET_COOKIES_STATE_KEY]) == 2

    device_b_rotated = await pair_svc.refresh_pair(device_b.refresh_token)
    assert isinstance(device_b_rotated, TokenPair)

    revoked_all = await pair_svc.logout(subject="user-logout")
    assert revoked_all == 2
    assert await store.is_family_revoked(device_b.family_id) is True

    no_rev_svc = TokenPairService(_make_issuer(clock), refresh_svc, clock=clock)
    device_c = await no_rev_svc.issue_pair(principal)
    assert isinstance(device_c, TokenPair)
    revoked_c = await no_rev_svc.logout(family_id=device_c.family_id, access_jti=device_c.jti)
    assert revoked_c == 1


_INSECURE_COOKIES = TokenCookieConfig(
    access_cookie_name="vtb-access",
    refresh_cookie_name="vtb-refresh",
    secure=False,
    allow_insecure=True,
)


def _make_pair_service(
    clock: _MutableClock,
    *,
    cookie_config: TokenCookieConfig | None = _INSECURE_COOKIES,
    revocation_store: MemoryAccessTokenRevocationStore | None = None,
) -> tuple[TokenPairService, MemoryRefreshTokenStore]:
    store = MemoryRefreshTokenStore(clock=clock)
    service = TokenPairService(
        _make_issuer(clock),
        RefreshTokenService(store, clock=clock),
        cookie_config=cookie_config,
        revocation_store=revocation_store,
        clock=clock,
    )
    return service, store


def _principal_for(pair: TokenPair, subject: str) -> Principal[Any]:
    claims = _decode_jwt(pair.access_token)
    return Principal(subject=subject, claims=claims)


async def test_token_pair_service_deliver_cookie_body_omits_token_values() -> None:
    """deliver(COOKIE) returns a secret-free body and queues both HttpOnly cookies on the request."""
    clock = _MutableClock(BASE_NOW)
    service, _ = _make_pair_service(clock)
    pair = await service.issue_pair(Principal(subject="user-deliver"))
    assert isinstance(pair, TokenPair)

    request = Request.from_parts("POST", "/auth/login", b"")
    body = service.deliver(pair, TokenDelivery.COOKIE, request=request)

    assert isinstance(body, CookieTokenResponse)
    encoded = encode_json_bytes(body)
    decoded = decode_json(encoded)
    assert "access_token" not in decoded
    assert "refresh_token" not in decoded
    assert pair.access_token.encode() not in encoded
    assert pair.refresh_token.encode() not in encoded
    assert decoded["delivery"] == "cookie"
    assert decoded["expires_in"] == pair.expires_in
    assert decoded["refresh_expires_in"] == pair.refresh_expires_in
    pending = request.state[SET_COOKIES_STATE_KEY]
    assert len(pending) == 2
    assert pending[0].startswith(f"vtb-access={pair.access_token};")
    assert pending[1].startswith(f"vtb-refresh={pair.refresh_token};")
    assert all("HttpOnly" in header for header in pending)


async def test_token_pair_service_deliver_bearer_returns_pair_without_cookies() -> None:
    """deliver(BEARER) returns the pair itself and emits no Set-Cookie headers."""
    clock = _MutableClock(BASE_NOW)
    service, _ = _make_pair_service(clock)
    pair = await service.issue_pair(Principal(subject="user-bearer"))
    assert isinstance(pair, TokenPair)

    request = Request.from_parts("POST", "/auth/login", b"")
    response = Response(200, b"")
    assert service.deliver(pair, TokenDelivery.BEARER, request=request, response=response) is pair
    assert SET_COOKIES_STATE_KEY not in request.state
    assert not [key for key, _ in response.headers if key.lower() == b"set-cookie"]


async def test_token_pair_service_deliver_cookie_requires_cookie_config() -> None:
    """deliver(COOKIE) without cookie_config raises ImproperConfigurationError."""
    clock = _MutableClock(BASE_NOW)
    service, _ = _make_pair_service(clock, cookie_config=None)
    pair = await service.issue_pair(Principal(subject="user-no-cookie"))
    assert isinstance(pair, TokenPair)

    with pytest.raises(ImproperConfigurationError):
        service.deliver(pair, TokenDelivery.COOKIE, request=Request.from_parts("POST", "/auth/login", b""))


@pytest.mark.parametrize(
    "raw_token",
    [
        pytest.param("", id="empty"),
        pytest.param("bad\x00", id="control-character"),
        pytest.param("\u00e9", id="non-ascii"),
        pytest.param("vtb_rt_unknown-token-placeholder", id="unknown"),
    ],
)
async def test_token_pair_service_end_session_ignores_malformed_or_unknown_refresh_token(raw_token: str) -> None:
    """end_session revokes nothing for a refresh token that is malformed or not in the store."""
    clock = _MutableClock(BASE_NOW)
    service, store = _make_pair_service(clock)
    pair = await service.issue_pair(Principal(subject="user-unknown"))
    assert isinstance(pair, TokenPair)

    assert await service.end_session(refresh_token=raw_token) == 0
    assert await store.is_family_revoked(pair.family_id) is False


async def test_token_pair_service_end_session_revokes_family_from_rotated_token() -> None:
    """A rotated-out refresh token still identifies its family, and a second logout revokes nothing new."""
    clock = _MutableClock(BASE_NOW)
    service, store = _make_pair_service(clock)
    pair = await service.issue_pair(Principal(subject="user-rotated"))
    assert isinstance(pair, TokenPair)
    rotated = await service.refresh_pair(pair.refresh_token)
    assert isinstance(rotated, TokenPair)

    assert await service.end_session(refresh_token=pair.refresh_token) == 2
    assert await store.is_family_revoked(pair.family_id) is True
    assert await service.end_session(refresh_token=rotated.refresh_token) == 0


async def test_token_pair_service_end_session_revokes_only_presented_family() -> None:
    """end_session revokes the presented family and the caller's access JTI while other devices keep rotating."""
    clock = _MutableClock(BASE_NOW)
    revocation_store = MemoryAccessTokenRevocationStore(clock=clock)
    service, store = _make_pair_service(clock, revocation_store=revocation_store)
    first = await service.issue_pair(Principal(subject="user-session"))
    second = await service.issue_pair(Principal(subject="user-session"))
    assert isinstance(first, TokenPair)
    assert isinstance(second, TokenPair)

    request = Request.from_parts("POST", "/auth/logout", b"")
    revoked = await service.end_session(
        refresh_token=first.refresh_token,
        principal=_principal_for(first, "user-session"),
        request=request,
        clear_cookies=True,
    )

    assert revoked == 1
    assert await store.is_family_revoked(first.family_id) is True
    assert await store.is_family_revoked(second.family_id) is False
    assert await revocation_store.is_access_token_revoked(first.jti, subject="user-session") is True
    assert await revocation_store.is_access_token_revoked(second.jti, subject="user-session") is False
    assert len(request.state[SET_COOKIES_STATE_KEY]) == 2
    assert isinstance(await service.refresh_pair(second.refresh_token), TokenPair)


async def test_token_pair_service_end_session_refuses_foreign_refresh_token() -> None:
    """end_session ignores a refresh token owned by another subject but still revokes the caller's JTI."""
    clock = _MutableClock(BASE_NOW)
    revocation_store = MemoryAccessTokenRevocationStore(clock=clock)
    service, store = _make_pair_service(clock, revocation_store=revocation_store)
    owner = await service.issue_pair(Principal(subject="user-a"))
    foreign = await service.issue_pair(Principal(subject="user-b"))
    assert isinstance(owner, TokenPair)
    assert isinstance(foreign, TokenPair)

    revoked = await service.end_session(
        refresh_token=foreign.refresh_token,
        principal=_principal_for(owner, "user-a"),
    )

    assert revoked == 0
    assert await store.is_family_revoked(foreign.family_id) is False
    assert await revocation_store.is_access_token_revoked(owner.jti, subject="user-a") is True
    assert isinstance(await service.refresh_pair(foreign.refresh_token), TokenPair)


async def test_token_pair_service_end_session_edge_cases() -> None:
    """end_session handles absent inputs, principals without jti, and rejects clear_cookies without cookie_config."""
    clock = _MutableClock(BASE_NOW)
    revocation_store = MemoryAccessTokenRevocationStore(clock=clock)
    service, store = _make_pair_service(clock, revocation_store=revocation_store)
    pair = await service.issue_pair(Principal(subject="user-edge"))
    assert isinstance(pair, TokenPair)

    assert await service.end_session() == 0
    assert await service.end_session(principal=Principal(subject="user-edge")) == 0
    assert await revocation_store.is_access_token_revoked(pair.jti, subject="user-edge") is False

    no_cookie_service, no_cookie_store = _make_pair_service(clock, cookie_config=None)
    no_cookie_pair = await no_cookie_service.issue_pair(Principal(subject="user-edge"))
    assert isinstance(no_cookie_pair, TokenPair)
    with pytest.raises(ImproperConfigurationError):
        await no_cookie_service.end_session(refresh_token=no_cookie_pair.refresh_token, clear_cookies=True)
    assert await no_cookie_store.is_family_revoked(no_cookie_pair.family_id) is False

    assert await service.end_session(refresh_token=pair.refresh_token) == 1
    assert await store.is_family_revoked(pair.family_id) is True


async def test_token_pair_refresh_preserves_claims_and_original_auth_time() -> None:
    """refresh_pair preserves email, roles, tenant, scopes, amr, traits, and original auth_time without resetting max_age."""
    clock = _MutableClock(BASE_NOW)
    store = MemoryRefreshTokenStore(clock=clock)
    epoch_store = MemorySecurityEpochStore({"user-claims": 4})
    refresh_svc = RefreshTokenService(store, epoch_store=epoch_store, clock=clock)
    pair_svc = TokenPairService(_make_issuer(clock), refresh_svc, clock=clock)

    login_time = BASE_NOW - timedelta(minutes=2)
    principal = Principal(
        subject="user-claims",
        email="alice@example.test",
        tenant_id="tenant-north",
        roles=frozenset({"admin", "billing"}),
        scopes=frozenset({"orders:read", "orders:write"}),
    )
    login_evidence = AuthenticationEvidence(
        mechanism="password",
        authenticated_at=login_time,
        methods=frozenset({"pwd", "totp"}),
        amr=("pwd", "totp"),
        traits=frozenset({AssuranceTrait.USER_VERIFIED, AssuranceTrait.HARDWARE_BACKED}),
    )

    initial_pair = await pair_svc.issue_pair(principal, evidence=login_evidence)
    assert isinstance(initial_pair, TokenPair)
    initial_claims = _decode_jwt(initial_pair.access_token)
    assert initial_claims["email"] == "alice@example.test"
    assert initial_claims["roles"] == ["admin", "billing"]
    assert initial_claims["tenant_id"] == "tenant-north"
    assert initial_claims["scope"] == "orders:read orders:write"
    assert initial_claims["amr"] == ["pwd", "totp"]
    assert initial_claims["security_traits"] == ["hardware_backed", "user_verified"]
    assert initial_claims["auth_time"] == int(login_time.timestamp())
    assert initial_claims["se"] == 4

    assurance_guard = requires_assurance(
        methods=("pwd",),
        traits=(AssuranceTrait.USER_VERIFIED,),
        max_age=timedelta(minutes=3),
        clock=clock,
    )
    login_ctx = SecurityContext(
        principal=principal,
        evidence=(
            AuthenticationEvidence(
                mechanism="bearer",
                authenticated_at=initial_claims["auth_time"],
                methods=frozenset(initial_claims["amr"]),
                amr=tuple(initial_claims["amr"]),
                traits=frozenset(AssuranceTrait(item) for item in initial_claims["security_traits"]),
            ),
        ),
    )
    assert assurance_guard.decide(login_ctx).granted is True

    clock.advance(timedelta(minutes=5))
    first_refresh = await pair_svc.refresh_pair(initial_pair.refresh_token)
    assert isinstance(first_refresh, TokenPair)
    first_claims = _decode_jwt(first_refresh.access_token)

    clock.advance(timedelta(minutes=5))
    second_refresh = await pair_svc.refresh_pair(first_refresh.refresh_token)
    assert isinstance(second_refresh, TokenPair)
    second_claims = _decode_jwt(second_refresh.access_token)

    stable_keys = (
        "iss",
        "aud",
        "sub",
        "client_id",
        "se",
        "auth_time",
        "amr",
        "security_traits",
        "tenant_id",
        "scope",
        "email",
        "roles",
    )
    assert {key: first_claims[key] for key in stable_keys} == {key: initial_claims[key] for key in stable_keys}
    assert {key: second_claims[key] for key in stable_keys} == {key: initial_claims[key] for key in stable_keys}
    assert first_claims["jti"] != initial_claims["jti"]
    assert second_claims["jti"] != first_claims["jti"]
    assert first_claims["iat"] > initial_claims["iat"]
    assert second_claims["iat"] > first_claims["iat"]

    refreshed_ctx = SecurityContext(
        principal=principal,
        evidence=(
            AuthenticationEvidence(
                mechanism="bearer",
                authenticated_at=second_claims["auth_time"],
                methods=frozenset(second_claims["amr"]),
                amr=tuple(second_claims["amr"]),
                traits=frozenset(AssuranceTrait(item) for item in second_claims["security_traits"]),
            ),
        ),
    )
    decision = assurance_guard.decide(refreshed_ctx)
    assert decision.granted is False
    assert decision.code == "insufficient_assurance"


class _FailingClaimsIssuer:
    """Access-token issuer delegating issue() while returning a configured failure from issue_claims()."""

    def __init__(
        self,
        inner: LocalAccessTokenIssuer,
        failure: InvalidCredentials | VerificationUnavailable,
    ) -> None:
        self._inner = inner
        self._failure = failure

    async def issue(self, *args: Any, **kwargs: Any) -> Any:
        return await self._inner.issue(*args, **kwargs)

    async def issue_claims(self, *args: Any, **kwargs: Any) -> InvalidCredentials | VerificationUnavailable:
        _ = (args, kwargs)
        return self._failure


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(VerificationUnavailable(), id="verification-unavailable"),
        pytest.param(InvalidCredentials(), id="invalid-credentials"),
    ],
)
async def test_token_pair_refresh_revokes_family_and_clears_cookies_on_signer_failure(
    failure: InvalidCredentials | VerificationUnavailable,
) -> None:
    """When issue_claims fails after rotation, refresh_pair revokes the family, clears cookies, and avoids replay."""
    clock = _MutableClock(BASE_NOW)
    store = MemoryRefreshTokenStore(clock=clock)
    epoch_store = MemorySecurityEpochStore()
    refresh_svc = RefreshTokenService(store, epoch_store=epoch_store, clock=clock)
    failing_issuer: Any = _FailingClaimsIssuer(_make_issuer(clock), failure)
    pair_svc = TokenPairService(
        failing_issuer,
        refresh_svc,
        cookie_config=TokenCookieConfig(),
        clock=clock,
    )
    principal = Principal(subject="user-sign-fail", email="sign@example.test")
    device_a = await pair_svc.issue_pair(principal)
    device_b = await pair_svc.issue_pair(principal)
    assert isinstance(device_a, TokenPair)
    assert isinstance(device_b, TokenPair)

    clock.advance(timedelta(minutes=1))
    req = Request.from_parts("POST", "/auth/refresh", b"")
    outcome = await pair_svc.refresh_pair(device_a.refresh_token, request=req, set_cookies=True)
    assert type(outcome) is type(failure)
    assert await store.is_family_revoked(device_a.family_id) is True
    assert await store.is_family_revoked(device_b.family_id) is False
    assert await epoch_store.current_epoch(principal.subject) == 0

    cleared = req.state[SET_COOKIES_STATE_KEY]
    assert len(cleared) == 2
    assert "__Host-vtb-access=; Path=/; Max-Age=0;" in cleared[0]
    assert "__Host-vtb-refresh=; Path=/; Max-Age=0;" in cleared[1]

    retry = await refresh_svc.rotate(device_a.refresh_token)
    assert retry.outcome is RefreshRotationOutcome.REVOKED
    assert retry.family_revoked is True
    assert retry.epoch_bumped is False
    assert await epoch_store.current_epoch(principal.subject) == 0

    device_b_rotation = await refresh_svc.rotate(device_b.refresh_token)
    assert device_b_rotation.outcome is RefreshRotationOutcome.ROTATED


async def test_kv_refresh_token_store_rotates_disjoint_families_concurrently_and_is_multiloop_safe() -> None:
    """KVRefreshTokenStore overlaps rotations on disjoint families while still detecting same-token replay."""
    clock = _MutableClock(BASE_NOW)
    inner = MemoryStore()
    entered = 0
    both_in_flight = asyncio.Event()
    gate_enabled = True

    class _BarrierRefreshKVStore:
        async def get(self, key: str, renew_for: Any = None) -> bytes | None:
            nonlocal entered
            if gate_enabled and ":t:" in key:
                entered += 1
                if entered >= 2:
                    both_in_flight.set()
                await asyncio.wait_for(both_in_flight.wait(), timeout=2.0)
            return await inner.get(key, renew_for=renew_for)

        async def set(self, key: str, value: str | bytes, expires_in: Any = None) -> None:
            await inner.set(key, value, expires_in=expires_in)

        async def set_if_absent(self, key: str, value: str | bytes, expires_in: Any = None) -> bool:
            return await inner.set_if_absent(key, value, expires_in=expires_in)

        async def delete(self, key: str) -> None:
            await inner.delete(key)

        async def delete_all(self) -> None:
            await inner.delete_all()

        async def exists(self, key: str) -> bool:
            return await inner.exists(key)

        async def expires_in(self, key: str) -> int | None:
            return await inner.expires_in(key)

    store = KVRefreshTokenStore(_BarrierRefreshKVStore(), clock=clock)
    rec_a = _make_record(token_id="tok-a1", raw_token="raw-a1", family_id="fam-a", subject="user-a", issued_at=BASE_NOW)
    rec_b = _make_record(token_id="tok-b1", raw_token="raw-b1", family_id="fam-b", subject="user-b", issued_at=BASE_NOW)
    repl_a = _make_record(
        token_id="tok-a2",
        raw_token="raw-a2",
        family_id="fam-a",
        subject="user-a",
        issued_at=BASE_NOW + timedelta(seconds=1),
    )
    repl_b = _make_record(
        token_id="tok-b2",
        raw_token="raw-b2",
        family_id="fam-b",
        subject="user-b",
        issued_at=BASE_NOW + timedelta(seconds=1),
    )

    gate_enabled = False
    await store.create(rec_a)
    await store.create(rec_b)

    gate_enabled = True
    res_a, res_b = await asyncio.gather(
        store.rotate(rec_a.token_hash, repl_a, now=BASE_NOW + timedelta(seconds=1)),
        store.rotate(rec_b.token_hash, repl_b, now=BASE_NOW + timedelta(seconds=1)),
    )
    assert res_a.outcome is RefreshRotationOutcome.ROTATED
    assert res_b.outcome is RefreshRotationOutcome.ROTATED

    gate_enabled = False
    replay_repl = _make_record(
        token_id="tok-a3",
        raw_token="raw-a3",
        family_id="fam-a",
        subject="user-a",
        issued_at=BASE_NOW + timedelta(seconds=2),
    )
    replay = await store.rotate(rec_a.token_hash, replay_repl, now=BASE_NOW + timedelta(seconds=2))
    assert replay.outcome is RefreshRotationOutcome.REPLAY_DETECTED
    assert replay.family_revoked is True
    assert await store.is_family_revoked("fam-a") is True
    assert await store.is_family_revoked("fam-b") is False

    multiloop_store = KVRefreshTokenStore(MemoryStore(), clock=clock)
    rec_ml = _make_record(
        token_id="tok-ml1",
        raw_token="raw-ml1",
        family_id="fam-ml",
        subject="user-ml",
        issued_at=BASE_NOW,
    )
    repl_ml = _make_record(
        token_id="tok-ml2",
        raw_token="raw-ml2",
        family_id="fam-ml",
        subject="user-ml",
        issued_at=BASE_NOW + timedelta(seconds=1),
    )
    await asyncio.to_thread(asyncio.run, multiloop_store.create(rec_ml))
    ml_res = await asyncio.to_thread(
        asyncio.run,
        multiloop_store.rotate(rec_ml.token_hash, repl_ml, now=BASE_NOW + timedelta(seconds=1)),
    )
    assert ml_res.outcome is RefreshRotationOutcome.ROTATED


async def test_memory_refresh_token_store_heap_purge_expired_large_table() -> None:
    """MemoryRefreshTokenStore.purge_expired removes only expired heap heads across 5,000 stored tokens."""
    clock = _MutableClock(BASE_NOW)
    store = MemoryRefreshTokenStore(clock=clock)
    for idx in range(5000):
        await store.create(
            _make_record(
                token_id=f"live-tok-{idx}",
                raw_token=f"raw-live-tok-{idx}",
                family_id=f"fam-live-{idx}",
                subject="user-bulk",
                issued_at=BASE_NOW,
                expires_at=BASE_NOW + timedelta(hours=2),
            )
        )
    for idx in range(8):
        await store.create(
            _make_record(
                token_id=f"exp-tok-{idx}",
                raw_token=f"raw-exp-tok-{idx}",
                family_id=f"fam-exp-{idx}",
                subject="user-exp",
                issued_at=BASE_NOW,
                expires_at=BASE_NOW + timedelta(seconds=30),
            )
        )
    clock.advance(timedelta(seconds=45))
    assert await store.purge_expired() == 8
    assert len(store._by_hash) == 5000
