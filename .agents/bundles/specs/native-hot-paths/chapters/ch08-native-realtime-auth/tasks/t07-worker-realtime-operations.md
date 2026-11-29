---
type: Task
id: native-hot-paths:ch08:t07
chapter_id: ch08-native-realtime-auth
title: Worker realtime operations and mount ingress methods
description: Answer open, frame, recheck, and close operations in the Python worker, add the ingress methods to LiveStateTicketMount, and insert tickets through realtime_grant_put.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch08:t01", "native-hot-paths:ch08:t04"]
read_set:
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/framework/live.py
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_channels.py
  - src/py/vertebra/utils/serializers.py
  - src/py/vertebra/_vertebra.pyi
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
files:
  - src/py/vertebra/server/_realtime.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/framework/live.py
tests:
  - src/py/tests/unit/server/test_realtime_dispatch.py
  - src/py/tests/unit/framework/test_realtime_auth.py
estimated_loc: 420
plan_revision: 1
plan_commit: null
commit: 3dac329b
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, sections 2.6, 2.7, 2.8, and 2.10
tags: [realtime, python, worker, authorization, live-state]
---
# Worker realtime operations and mount ingress methods

## Objective & Scope Boundary

The Python worker answers the four realtime operations the ingress sends under `_REALTIME_HANDLER_ID`, and `LiveStateTicketMount` exposes the methods those operations call. [^chapter-spec] The ticket POST writes to the ingress store when the mount is attached.

In scope: the five files listed. Five files are needed because the handler id, the worker hook, the registry, the mount, and the room property each live in their own module. Out of scope: the offload JSON (t08), Rust (t06).

## Bounded Read Manifest

- `worker.py`: `_process_batch` (the three `_ZPAGES_HANDLER_ID` checks), `_handle_zpage_request`, `_submit_taskz_async`, `_zpage_tasks`, where `self._mounts` is resolved at startup.
- `_dispatch.py`: `_ZPAGES_HANDLER_ID` and its `__all__` entry.
- `realtime_auth.py` after t01: `_http`, `_websocket`, `_authorized_room`, `_active`, `_same_room`, `_is_direct_frame`, `_UpgradeHeaders`, `_CredentialView`.
- `live.py`: `LiveStateRoom`.
- `_app.py`: `App.mounts`.
- `serializers.py`: `encode_msgpack_bytes` and the typed MessagePack decode entry point.
- `_vertebra.pyi`: `Request.path`, `Request.body`, `Request.headers`, `Request.request_id`, `Request.handler_id`, `submit_response_raw`, `realtime_grant_put`.

## Symbol & Signature Contracts

`live.py`: `LiveStateRoom.has_publisher -> bool`, a property returning `self._publish_fn is not None`.

`_dispatch.py`: `_REALTIME_HANDLER_ID: int = 0xFFFE_0000_0000_0002`, exported next to `_ZPAGES_HANDLER_ID`.

`realtime_auth.py`:

```python
class RoomSocket(msgspec.Struct, frozen=True, gc=False):
    room: LiveStateRoom
    context: SecurityContext
    session: RealtimeSession
    topic: str
```

- `__init__` gains `max_pending: int = 4096`; `store` becomes `RealtimeTicketStore | None = None` and defaults to `MemoryRealtimeTicketStore(max_pending=max_pending)`.
- `ingress_config(prefix)` returns the dictionary of chapter spec section 2.2.
- `attach_ingress(prefix)` stores the normalized prefix. It raises `ValueError` when called twice with different prefixes.
- `_room_topic(channel)` returns `f"\x00rt:{prefix}:{channel}"` and raises `RuntimeError` when the mount is not attached.
- `publish(channel, payload)` awaits nothing and calls `vertebra.server._channels.pubsub_publish(self._room_topic(channel), payload)`.
- `open_socket`, `socket_frame`, and `recheck_socket` have the signatures in section 2.6.

`open_socket` steps: decode `session` with the typed MessagePack decoder when it is not `None`; otherwise call `socket_authenticate` through a `_CredentialView` over `headers`, returning 401 when no resolver is configured. Return 401 unless `_active(session, now)`. Build `SecurityContext` with `client_ip` and the non-credential headers. Return 403 when `_authorized_room` gives `None` or the session is no longer active. Otherwise return `RoomSocket`.

`socket_frame`: `frames = await socket.room.handle_client_frame(payload)`. Frames where `_is_direct_frame` is true go to `direct`. Other frames go to `publications` only when `socket.room.has_publisher` is false.

`recheck_socket`: `_active(socket.session, now) and _same_room(socket.room, await self._authorized_room(socket.context, socket.topic))`.

`_http` change: when the mount is attached, the grant goes to `realtime_grant_put(digest, prefix, audience, origin, topic, encode_msgpack_bytes(session), int(expires_at * 1000), int(session.expires_at * 1000))`. `False` and `RuntimeError` both answer 503. `ValueError` answers 503 and logs the reason once without the ticket or the principal. The mount name in the grant is the attached prefix, not `root_path`.

`server/_realtime.py`:

```python
def collect_realtime_mounts(mounts: Iterable[tuple[str, Any, str]]) -> list[tuple[str, LiveStateTicketMount]]: ...

class RealtimeConnections:
    def __init__(self, mounts: Sequence[tuple[str, LiveStateTicketMount]]) -> None: ...
    def __len__(self) -> int: ...
    async def handle(self, request: Request) -> tuple[int, bytes]: ...

def encode_reply(*, direct: Sequence[bytes] = (), publications: Sequence[bytes] = (),
                 topic: str | None = None, expires_at_ms: int | None = None) -> bytes: ...
```

- `collect_realtime_mounts` walks `(prefix, app, protocol)` tuples, skips import strings, recurses into `App` instances with the prefixes joined, and returns prefixes longest first.
- `RealtimeConnections.__init__` calls `mount.attach_ingress(prefix)` for each pair.
- `handle` parses the body layout of section 2.6 with `int.from_bytes` over a `memoryview`. It never raises: an unknown op answers `(400, b"")`, an unexpected exception is logged and answers `(500, b"")`.
- Entries are `dict[int, _Entry]` under a `threading.Lock`, where `_Entry` holds the mount, the `RoomSocket`, and the event loop that ran `open`.
- `frame` and `recheck` run on the entry's loop. When `handle` runs on another loop it forwards with `asyncio.run_coroutine_threadsafe` and awaits the wrapped future.
- `open` first removes up to 64 entries whose session expiry has passed, using a heap of `(expires_at, conn_id)`, so a lost `close` cannot leak entries.
- `open` on a `conn_id` that exists answers `(409, b"")`.

`worker.py`: `Worker` builds `self._realtime = RealtimeConnections(collect_realtime_mounts(resolved_mounts))` when the collection is non-empty, else `None`. `_process_batch` treats `_REALTIME_HANDLER_ID` at the same three sites as `_ZPAGES_HANDLER_ID` and calls `_handle_realtime_request(req, loop_pool)`. That method schedules `handle` the way `_handle_zpage_request` schedules `_submit_taskz_async` (running loop task tracked in a set, else `loop_pool.spawn`) and replies with `submit_response_raw(request_id, status, body)`. With `self._realtime` as `None` it replies 404.

Rules: no inline `#` comments; Google-style docstrings; PEP 585/604/695 types; MessagePack through `vertebra.utils.serializers`.

## Edge Cases & Error Semantics

| Case | Reply |
| --- | --- |
| `open` for a path under no registered mount | 404 |
| `open`, ticket path, session blob fails to decode | 401 |
| `open`, resolver raises `PermissionDeniedError` | 403 |
| `frame` with a malformed MessagePack payload | 400 |
| `frame` action raising an application exception | 500, logged with the exception and without the payload |
| `frame` or `recheck` for an unknown `conn_id` | 410 |
| `recheck` where the resolver returns a new room with the same channel | 204 |
| `close` for an unknown `conn_id` | 204 |
| Room with `publish_fn=mount.publish` | `publications` is empty; the room published already |
| Mount not attached, `publish` called | `RuntimeError` |

## Public-Seam Test Blueprint

`src/py/tests/unit/server/test_realtime_dispatch.py` (new). A small frozen struct with `path`, `body`, `headers`, and `request_id` stands in for `Request`. A helper encodes operation bodies per section 2.6 and decodes reply records. `realtime_grant_put` and `pubsub_publish` are replaced with recording functions through `monkeypatch` on the importing modules.

- `test_open_with_ticket_session_returns_private_topic_and_expiry`
- `test_open_with_socket_credentials_uses_resolver_and_filters_headers`
- `test_open_denials_map_to_401_and_403`
- `test_frame_splits_direct_and_publications_without_publisher` — `SYNC_REQUEST` gives one direct frame; a `FIELD_SET` gives one publication.
- `test_frame_with_publisher_emits_no_publication_records` — the room's `publish_fn` is `mount.publish`; the recorder saw the private topic and the payload once.
- `test_malformed_frame_is_400_and_unknown_connection_is_410`
- `test_recheck_keeps_equal_room_and_denies_other_channel`
- `test_close_removes_entry_and_expired_entries_are_pruned_on_open`
- `test_frames_run_on_the_loop_that_opened_the_connection` — `open` on loop A in a thread, `frame` submitted from loop B; the room's action records the running loop.
- `test_collect_realtime_mounts_recurses_into_nested_app`

`test_realtime_auth.py` additions:

- `test_attached_mount_inserts_grant_through_ingress_store` — the ticket POST calls the recorder with a 32-byte digest, the attached prefix, millisecond expiries, and a session blob that decodes to the same `RealtimeSession`; the Python store stays empty.
- `test_attached_mount_answers_503_when_store_refuses`

## Verification

```bash
make dev
uv run --no-sync pytest src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/framework/test_realtime_auth.py -q
uv run --no-sync ruff check src/py/vertebra/server/_realtime.py src/py/vertebra/server/worker.py src/py/vertebra/framework/realtime_auth.py src/py/vertebra/framework/live.py
uv run --no-sync mypy src/py/vertebra/server/_realtime.py src/py/vertebra/framework/realtime_auth.py
uv run --no-sync pyright src/py/vertebra/server/_realtime.py src/py/vertebra/framework/realtime_auth.py
```

## Acceptance Criteria

- Every blueprint test passes and the existing worker unit tests pass (`uv run --no-sync pytest src/py/tests/unit/server -q -k "worker or zpage"`).
- A worker with no `LiveStateTicketMount` allocates no registry and adds one integer comparison per batch at the sites that already compare `_ZPAGES_HANDLER_ID`.
- Measured with `python -m timeit` and recorded here: one `handle` call for a `frame` operation carrying a `SYNC_REQUEST` against a 20-field state, compared with the ASGI `_handle_frames` iteration for the same frame from t01.

## Notes & Discoveries

`LiveStateRoom.handle_client_frame` both publishes through `publish_fn` and returns the frames. `has_publisher` is what prevents a second publication from the reply records.

- Done: `LiveStateRoom.has_publisher`; `_REALTIME_HANDLER_ID`; `RoomSocket`, `ingress_config`, `attach_ingress`, `_room_topic`, `room_topic`, `publish`, `open_socket`, `socket_frame`, `recheck_socket`, the ingress grant branch of `_http`, and optional `store=` with `max_pending=` in `realtime_auth.py`; `server/_realtime.py`; the worker hook.
- The worker copies each operation into `RealtimeRequest(path, body, headers)` before scheduling, so the registry never holds a batch-backed `Request`. `handle` takes that struct.
- The registry is process-wide (`shared_connections`): embedded free-threaded workers run one `Worker` per thread over the same mount objects, and the bridge may deliver a connection's `frame` to any thread. Frames run on the loop that opened the connection when that loop is running, else on the current loop, so an idle inline loop cannot stall a frame.
- A worker attaches only the mounts whose prefix appears in `realtime_mounts` of `VERTEBRA_OFFLOAD_CONFIG`; without that entry the Rust side has no grant store, and the ticket POST keeps the Python store.
- The z-page sites compare with `handler_id in _RESERVED_HANDLER_IDS` and route through `_handle_reserved_request`.
- Adjacent cleanup: `live.py` lost the dead `_vertebra.field_id`/`state_id` lookups (neither symbol exists) and its docstrings no longer claim a Rust LiveState implementation.
- Verified: `uv run --no-sync pytest src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/framework/test_realtime_auth.py -q` (34 passed); ruff, mypy, and pyright clean on the five files; `pytest src/py/tests/unit/server -q -k "worker or zpage"` (35 passed). `make dev` is replaced by `make dev-ext EXT=core`.
- Measurement (debug build, load average 10): one `handle` call for a `frame` carrying `SYNC_REQUEST` against a 20-field state costs 4,614 ns; the ASGI `_handle_frames` iteration for the same frame costs 3,312 ns. The ingress path adds the op parse and reply encoding but removes every per-subscriber write from Python.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.6, 2.7, 2.8, and 2.10.
