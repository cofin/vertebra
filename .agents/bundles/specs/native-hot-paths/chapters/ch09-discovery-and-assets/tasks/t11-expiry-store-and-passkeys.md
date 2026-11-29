---
type: Task
id: native-hot-paths:ch09:t11
chapter_id: ch09-discovery-and-assets
title: Expiry store and passkey options
description: Add a heap-ordered bounded expiry store, move the passkey challenge store onto it, and build passkey options without a JSON round trip.
status: draft
state: in_progress
priority: medium
verification_strategy: unit-test
worksheet_format: full
depends_on: []
read_set:
  - src/py/vertebra/framework/auth/passkeys.py
  - src/py/vertebra/framework/auth/oauth.py
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/tests/unit/framework/test_passkeys.py
files:
  - src/py/vertebra/framework/_expiry.py
  - src/py/vertebra/framework/auth/passkeys.py
tests:
  - src/py/tests/unit/framework/test_expiry_store.py
  - src/py/tests/unit/framework/test_passkeys.py
estimated_loc: 210
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 9 in-place items and section 10 item 10
tags: [passkeys, python-framework, expiry-store]
---
# t11 — Expiry store and passkey options

## Objective & Scope Boundary

`PasskeyMemoryStore.put_challenge` rebuilds a 4096-entry dict under a lock on every put at capacity, and both `begin_*` methods encode options to JSON and decode them again. [^research] After this task expiry costs `O(log n)` per put and options are built field by field. The helper lives in a neutral framework module so the OAuth store (t12) and the realtime ticket store (ch08) can use it.

## Bounded Read Manifest

- `passkeys.py`: `PasskeyMemoryStore`, `PasskeyService.begin_registration`, `begin_authentication`, `_challenge`, `_CreationOptions`, `_RequestOptions`, and their nested structs.
- `oauth.py::MemoryOAuthTransactionStore`: the heap pattern the helper generalizes.
- `realtime_auth.py::MemoryRealtimeTicketStore`: the second copy of the rebuild pattern, owned by ch08.

## Symbol & Signature Contracts

New module `src/py/vertebra/framework/_expiry.py`:

```python
__all__ = ("ExpiringStore",)

class ExpiringStore[K, V]:
    """Bounded mapping whose entries leave in expiry order."""

    __slots__ = ("_entries", "_heap", "_lock", "_max_entries")

    def __init__(self, *, max_entries: int | None = None) -> None: ...
    def __len__(self) -> int: ...
    def put(self, key: K, value: V, *, expires_at: float, now: float) -> bool: ...
    def take(self, key: K, *, now: float, match: Callable[[V], bool] | None = None) -> V | None: ...
```

- `_entries: dict[K, tuple[float, V]]`, `_heap: list[tuple[float, int, K]]` where the integer is an insertion counter that breaks ties without comparing keys, `_lock: threading.Lock`.
- `put` pops due heap heads first. A head is removed from `_entries` only when the stored expiry equals the head's expiry. It returns `False` when the key exists, when `expires_at <= now`, or when `max_entries` is reached after expiry.
- `take` returns `None` for a missing key. An expired entry is deleted and yields `None`. When `match` is given and returns false, the entry stays and the result is `None`. Otherwise the entry is removed and returned.
- `max_entries` must be positive or `None`; otherwise `ValueError`.
- All methods are sync and hold the lock for their whole body.

`passkeys.py`:

- `PasskeyMemoryStore._challenges` becomes `ExpiringStore[str, PasskeyChallenge](max_entries=max_pending)`.
- `put_challenge` calls `put(challenge.challenge_id, challenge, expires_at=challenge.expires_at, now=now)` and raises `PasskeyError("Passkey challenge could not be created")` on `False`.
- `consume_challenge` calls `take` with a `match` closure that checks operation, relying party, tenant, subject, and `hmac.compare_digest` on the binding digest.
- `_lock` keeps guarding `_credentials` and `_user_handles`.

Options:

```python
def _creation_options(options: Any) -> _CreationOptions: ...
def _request_options(options: Any) -> _RequestOptions: ...
```

Each reads the fields of the object that `generate_registration_options` or `generate_authentication_options` returns and builds the struct directly. Byte fields (`challenge`, `user.id`) are encoded with unpadded URL-safe base64. `timeout`, algorithm numbers, and enum `.value` strings pass through. `begin_registration` and `begin_authentication` call these functions in place of `decode_json(self._webauthn.options_to_json(options), type=...)`. Remove the `decode_json` import when nothing else in the module uses it.

Repository rules: no inline `#` comments, Google-style docstrings, PEP 695 generics, `msgspec.Struct(frozen=True, gc=False)` for value objects.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| Put at capacity with every entry live | `False`; the passkey store raises `PasskeyError`; no dict rebuild |
| Put at capacity with expired entries | They are evicted in expiry order and the put succeeds |
| Duplicate challenge ID | `False`; `PasskeyError` |
| Consume with a wrong binding | `None`; the challenge stays usable by the right caller |
| Consume after expiry | `None`; the entry is removed |
| Entry taken, then its heap record reaches the head | Skipped because the key is absent |
| Key re-put after take with a later expiry | The stale heap record is skipped because its expiry differs |
| Unhashable or unordered keys | The tie-break counter prevents key comparison |
| Free-threaded build | One lock guards both containers |
| A webauthn options field outside the struct's literals | `msgspec.ValidationError` is not raised by direct construction, so each helper asserts the literal fields and raises `PasskeyError("Passkey options are unsupported")` |

## Public-Seam Test Blueprint

New `src/py/tests/unit/framework/test_expiry_store.py`:

- `test_put_take_and_expiry_order`.
- `test_capacity_evicts_only_expired`.
- `test_take_with_match_keeps_mismatched_entry`.
- `test_stale_heap_records_are_ignored_after_take_and_reput`.
- `test_duplicate_and_already_expired_puts_are_rejected`.
- `test_threads_cannot_double_take`: eight threads race `take` on one key; exactly one receives the value.

`src/py/tests/unit/framework/test_passkeys.py`:

- The three existing ceremony tests pass unchanged.
- `test_challenge_capacity_evicts_expired_and_rejects_when_full`: with `max_pending=2` and a controllable clock through `PasskeyService(clock=...)`.
- `test_options_match_webauthn_json_encoding`: for one registration and one authentication ceremony, `msgspec.to_builtins(start.public_key)` equals `decode_json(webauthn.options_to_json(options))` built from the same inputs.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_expiry_store.py src/py/tests/unit/framework/test_passkeys.py -q
uv run --no-sync ruff check src/py/vertebra/framework/_expiry.py src/py/vertebra/framework/auth/passkeys.py
uv run --no-sync mypy src/py/vertebra/framework/_expiry.py src/py/vertebra/framework/auth/passkeys.py
```

## Acceptance Criteria

- All listed tests pass.
- `put_challenge` at capacity 4096 with all entries live costs under 5 µs, against about 178 µs before. Record both numbers from the script below.

```bash
uv run --no-sync python - <<'PY'
import asyncio, timeit
from vertebra.framework.auth.passkeys import PasskeyChallenge, PasskeyError, PasskeyMemoryStore
store = PasskeyMemoryStore()
def grant(index: int) -> PasskeyChallenge:
    return PasskeyChallenge(challenge_id=str(index), operation="authentication", challenge=b"c", origin="https://a.example", rp_id="a.example", binding_digest=b"d", tenant_id=None, subject=None, expires_at=1e12)
loop = asyncio.new_event_loop()
for index in range(4096):
    loop.run_until_complete(store.put_challenge(grant(index), now=0.0))
extra = grant(5000)
def run() -> None:
    try:
        loop.run_until_complete(store.put_challenge(extra, now=0.0))
    except PasskeyError:
        pass
print(timeit.timeit(run, number=2000) / 2000 * 1e6, "us per put at capacity")
PY
```

- `begin_authentication` costs at least 8 µs less per call than before. Record both numbers with `timeit` over 5,000 calls on a `PasskeyService` backed by `PasskeyMemoryStore(max_pending=10_000)`.

## Notes & Discoveries

- The ch08 chapter spec did not exist when this worksheet was written, so the helper is defined here. ch08 should build its ingress grant bookkeeping on `vertebra.framework._expiry.ExpiringStore` or delete `MemoryRealtimeTicketStore` outright.
- `MemoryOAuthTransactionStore` already uses a heap inline. t12 moves it onto the helper.
- `ExpiringStore.__slots__` holds a fifth name, `_sequence`, for the insertion counter that the heap records carry.
- The acceptance script drives each put through `loop.run_until_complete`, which costs 200–400 µs per call on this host and hides the store cost. Driving the coroutine with `send(None)` measures the store: `put_challenge` at capacity 4096 with every entry live costs 189.37 µs with the dict rebuild and 0.71 µs with `ExpiringStore` (the raw `ExpiringStore.put` rejection costs 0.36 µs). Through the acceptance script unchanged, both versions read 150–290 µs.
- `begin_authentication` costs 9.03 µs per call with the JSON round trip and 5.75 µs with `_request_options` (minimum of 25 interleaved rounds of 5,000 calls, `PasskeyMemoryStore(max_pending=10_000)`, host load average above 60). The saving is 3.3 µs. The 8 µs target exceeds what the round trip costs: `decode_json(options_to_json(options))` alone measures 2.4 µs and the whole call measures 8–9 µs.
- `webauthn.options_to_json` emits `excludeCredentials: []` and `allowCredentials: []`, which `_CreationOptions` and `_RequestOptions` do not carry. `test_options_match_webauthn_json_encoding` asserts each list is empty, removes it, and compares the rest against the encoded JSON of `start.public_key`, because `msgspec.to_builtins` keeps `pub_key_cred_params` as a tuple.
- `PasskeyMemoryStore._max_pending` is removed; the capacity lives in the `ExpiringStore`.

- `put_challenge` at capacity meets its bound: 189.37 µs before and 0.71 µs after.
- Remaining: the `begin_authentication` bound asks for 8 µs saved, and the JSON round trip this task removes costs 2.4 µs out of a 9 µs call, so no change can meet it as written. The measured saving is 3.3 µs. `/flow:revise ch09-discovery-and-assets` restates the bound, after which this task closes at `b45d97e1`.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), sections 9 and 10.
