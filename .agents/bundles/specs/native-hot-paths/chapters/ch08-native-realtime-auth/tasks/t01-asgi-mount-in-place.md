---
type: Task
id: native-hot-paths:ch08:t01
chapter_id: ch08-native-realtime-auth
title: Fix the ASGI mount in place
description: Remove the per-frame decode, the store rebuild at capacity, the extra header dicts, and the object-identity recheck from the ASGI path of LiveStateTicketMount.
status: draft
state: pending
priority: high
verification_strategy: unit
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/framework/live.py
  - src/py/vertebra/framework/auth/passkeys.py
  - src/py/tests/unit/framework/test_realtime_auth.py
files:
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/framework/_expiring.py
tests:
  - src/py/tests/unit/framework/test_realtime_auth.py
  - src/py/tests/unit/framework/test_expiring.py
estimated_loc: 220
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, sections 2.7 and 2.11
tags: [realtime, asgi, python, performance]
---
# Fix the ASGI mount in place

## Objective & Scope Boundary

The ASGI path of `LiveStateTicketMount` keeps working on non-Vertebra ASGI hosts and loses four costs listed in chapter spec section 2.11. [^chapter-spec]

In scope: `realtime_auth.py` and the new `framework/_expiring.py`. Out of scope: `framework/auth/passkeys.py` (ch09 adopts `ExpiringTable`), the ingress methods (t07), and the `httpx` import in the test file (ch07).

## Bounded Read Manifest

- `realtime_auth.py`: `MemoryRealtimeTicketStore`, `_websocket`, `_handle_frames`, `_headers`, `_auth_headers`, `_context`.
- `live.py`: `StateDeltaFrame.encode` to confirm every frame is a MessagePack fixarray of 2 to 5 items with the opcode as the first item.
- `passkeys.py`: `PasskeyMemoryStore.put_challenge` and `consume_challenge`, to keep `ExpiringTable` usable there without change.

## Contracts & Edge Cases

`framework/_expiring.py`:

```python
class ExpiringTable[K, V]:
    def __init__(self, *, max_pending: int) -> None: ...
    def put(self, key: K, value: V, *, expires_at: float, now: float) -> bool: ...
    def get(self, key: K) -> V | None: ...
    def pop(self, key: K) -> V | None: ...
    def __len__(self) -> int: ...
```

- State: `dict[K, tuple[V, float]]` plus a `heapq` list of `(expires_at, sequence, key)`. The table holds no lock; callers keep their own.
- `put` pops heap heads with `expires_at <= now` and deletes the matching dict entry only when its stored expiry equals the popped one. It returns `False` when the key exists or the table is still at `max_pending`.
- `pop` removes the dict entry and leaves the heap item to expire lazily. When the heap grows past `2 * max_pending`, `put` rebuilds it from the dict once.
- `max_pending <= 0` raises `ValueError`.

`realtime_auth.py`:

- `MemoryRealtimeTicketStore` keeps its public signature and its `threading.Lock`, and stores tickets in `ExpiringTable[bytes, RealtimeTicket]`. `consume` keeps its current rule: an expired grant is deleted, a mismatched grant stays.
- `_DIRECT_OPCODE_BYTES: frozenset[int] = frozenset({StateOpcode.SYNC_RESPONSE, StateOpcode.ACTION_RESULT})` at module level. `_is_direct_frame(frame: bytes) -> bool` returns `len(frame) >= 2 and 0x92 <= frame[0] <= 0x9F and frame[1] in _DIRECT_OPCODE_BYTES`. `_handle_frames` calls it and no longer calls `StateDeltaFrame.decode`.
- `_UpgradeHeaders(msgspec.Struct, frozen=True, gc=False)` with `origin: str | None`, `authorization: str`, `cookie: str | None`, `fields: dict[str, str]`. One pass over `scope["headers"]` builds it. A duplicated `origin` or `authorization` becomes the empty string, as today. `fields` excludes `authorization`, `cookie`, and `sec-websocket-protocol`.
- `_CredentialView(Mapping[str, str])` wraps `_UpgradeHeaders` and exposes `fields` plus `authorization` and, when allowed, `cookie`. The authenticate callbacks receive it. `SecurityContext.headers` receives `fields` itself.
- `_http` uses the same `_UpgradeHeaders`; it needs `access-control-request-headers`, which stays in `fields`.
- `_same_room(current: LiveStateRoom, resolved: LiveStateRoom | None) -> bool` returns `resolved is not None and resolved.channel == current.channel`. `watch_authority` uses it.
- No inline `#` comments; Google-style docstrings; PEP 695 generics.

## Test Matrix

| Test | File | Asserts |
| --- | --- | --- |
| Resolver returns a new `LiveStateRoom` with the same channel on each call | `test_realtime_auth.py` | Socket stays open across two rechecks and still answers `SYNC_REQUEST` |
| Resolver returns a room with another channel | `test_realtime_auth.py` | Close 1008 |
| `subscribe` set; action call | `test_realtime_auth.py` | `ACTION_RESULT` arrives directly; the delta arrives only through the stream |
| Authenticate callback header view | `test_realtime_auth.py` | Sees `authorization`; never `sec-websocket-protocol`; `cookie` only with `allow_credentials` and an origin; context headers hold no credentials |
| Put at capacity with all entries live | `test_expiring.py` | Returns `False`, length unchanged |
| Put at capacity with one expired entry | `test_expiring.py` | Returns `True`, expired key gone |
| Pop then re-put the same key with a later expiry | `test_expiring.py` | Old heap item does not delete the new entry |
| 10,000 put/pop cycles | `test_expiring.py` | Heap length stays at or below `2 * max_pending + 1` |

Existing tests in `test_realtime_auth.py` pass unchanged.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_realtime_auth.py src/py/tests/unit/framework/test_expiring.py -q
uv run --no-sync ruff check src/py/vertebra/framework/realtime_auth.py src/py/vertebra/framework/_expiring.py
uv run --no-sync mypy src/py/vertebra/framework/realtime_auth.py src/py/vertebra/framework/_expiring.py
```

## Acceptance Criteria

- All tests in the matrix pass.
- Measured before and after with `python -m timeit`, numbers recorded in this worksheet: `_is_direct_frame` on a 5 KB frame against `StateDeltaFrame.decode(frame).opcode in {...}`; and `MemoryRealtimeTicketStore.put` at `max_pending=4096` with a full table of live tickets. The frame check is under 200 ns and the put is under 5 µs on the debug build.
- `_headers`, `_auth_headers`, and the dict comprehension in `_context` are gone.
- `git grep -n "is not room" src/py/vertebra/framework/realtime_auth.py` returns nothing.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.7 and 2.11.

## Notes & Discoveries

- Coordinator decision: `framework/_expiring.py::ExpiringTable` and `test_expiring.py` are not created. `MemoryRealtimeTicketStore` stores tickets in `framework/_expiry.py::ExpiringStore[bytes, RealtimeTicket]`, the helper the passkey challenge store uses. Verification runs against `test_expiry_store.py` and `_expiry.py`.
- `ExpiringStore` holds its own `threading.Lock`, so `MemoryRealtimeTicketStore` holds none. `consume` maps to `ExpiringStore.take(digest, now=, match=)`: an expired grant is deleted and a mismatched grant stays.
- `ExpiringStore.put` rejects an entry whose `expires_at <= now`. The mount never stores such a ticket; a direct caller of `MemoryRealtimeTicketStore.put` now gets `False` for one.
- `ExpiringStore.put` rebuilds its expiry heap from the stored entries when the heap exceeds `2 * len(entries) + 16` records. Before this, records of taken entries stayed until their expiry time. The bound follows the live entry count, so it also holds for a store with no `max_entries`.
- The heap-length row of the test matrix is asserted through `tracemalloc` (10,000 put/take cycles retain under 64 KB) because the heap is private state. The other three store rows are covered by tests ch09 wrote in `test_expiry_store.py`.
- `_CredentialView` omits `authorization` when the request has none or repeats it. The former dict held an empty string for a repeated header. `_is_bearer` rejects both, so admission is unchanged.
- `evaluate_cors_preflight` receives `fields`, which holds no `authorization` or `cookie`.
- Measurements, minimum of 30 to 40 `timeit` repeats on the debug build with machine load average above 60:

| Operation | Before | After |
| --- | --- | --- |
| Direct-frame test on a 5,012-byte `SYNC_RESPONSE` | 1,320 ns (`StateDeltaFrame.decode(frame).opcode in {...}`) | 95 to 112 ns (`_is_direct_frame`) |
| `MemoryRealtimeTicketStore.put` into 4,096 live tickets at `max_pending=4096` | 183,777 ns | 501 ns |
| `ExpiringStore` put plus take at 4,095 live entries, compaction included | not applicable | 733 ns per pair |
