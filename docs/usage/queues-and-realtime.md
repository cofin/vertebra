# Queues, LiveState, Email & Telemetry

Vertebra includes distributed task queues, cron scheduling, WebSocket delta state sync, pub/sub channels, key-value stores, transactional email, and OpenTelemetry instrumentation.

## Background Task Queues & Cron

`QueueService` runs background tasks with per-attempt dependency injection, lease heartbeats, exponential-backoff retries, dead-letter queues, delayed jobs, and sync or async producers. Pair it with `CronScheduler` for distributed cron schedules backed by leader leases.

| Backend | URL Scheme | Backing Mechanism | Optional Extra |
| --- | --- | --- | --- |
| **Memory** | `memory://` | In-process queue for local dev and unit tests | None |
| **SQLite** | `sqlite://` | WAL mode with atomic `BEGIN IMMEDIATE` claims, DLQ, and events | `vertebra-core[sqlite]` |
| **PostgreSQL** | `postgresql://`, `postgres://` | Row locking (`SKIP LOCKED`) with `LISTEN/NOTIFY` wakeups | `vertebra-core[postgres]` |
| **Oracle** | `oracle://` | Row locking (`SKIP LOCKED`) with TxEventQ / AQ wakeups | `vertebra-core[oracle]` |
| **Redis** | `redis://`, `rediss://`, `unix://` | Redis Streams consumer groups, sorted-set delays, Pub/Sub wakeups | `vertebra-core[redis]` |
| **Valkey** | `valkey://`, `valkeys://`, `unix://` | Valkey Streams consumer groups, sorted-set delays, Pub/Sub wakeups | `vertebra-core[valkey]` |
| **Spanner** | `spanner://`, `spangres://` | Hash-sharded tables, read-write claims, and dead-letter table | `vertebra-core[spanner]` |

Database backends build their queue store automatically from the configured driver or URL, raising `MissingDependencyError` when the matching extra is not installed. Redis and Valkey backends support both async and sync producers.

!!! note "Spanner wakeups and TTL cleanup"
    Spanner lacks a push notification channel, so workers wake via adaptive polling (`poll_interval_seconds`), which shortens automatically when delayed jobs are due soon. Expired rows are reclaimed asynchronously by Spanner's background TTL compaction. `SpannerQueueBackend`, `SyncSpannerQueueStore`, and `AsyncSpannerQueueStore` already default to `cleanup_on_ack=True` to delete acknowledged rows right away (pass `cleanup_on_ack=False` directly on those classes to retain them for TTL compaction; `QueueBackendSettings` and `QueueConfig` do not expose `cleanup_on_ack`). The separate SQLSpec `SpannerEventQueueStore` defaults `cleanup_on_ack` to `False`.

Install the extra for your chosen backend:

=== "uv"

    ```bash
    uv add "vertebra-core[postgres]"
    ```

=== "pip"

    ```bash
    pip install "vertebra-core[postgres]"
    ```

=== "pdm"

    ```bash
    pdm add "vertebra-core[postgres]"
    ```

=== "poetry"

    ```bash
    poetry add "vertebra-core[postgres]"
    ```

Replace `postgres` with `sqlite`, `oracle`, `redis`, `valkey`, or `spanner` for other backends. Register `QueuePlugin` on `Vertebra(plugins=[...])` to bind `QueueService` to the application DI container, register `@task` definitions, and wire worker shutdown:

```python
from vertebra.di import TypeDependency
from vertebra import Vertebra, post
from vertebra.framework.queues import (
    CronSchedule,
    QueueBackendSettings,
    QueuePlugin,
    QueueService,
    TaskRetryPolicy,
    task,
)


@task(
    name="emails.welcome",
    lane="io",
    retry_policy=TaskRetryPolicy(max_retries=3),
    cron=CronSchedule(expression="0 * * * *"),
)
async def send_welcome_email(user_id: int = 0) -> str:
    return f"sent:{user_id}"


@post("/users/{user_id:int}/welcome")
async def enqueue_welcome(
    user_id: int,
    queue: TypeDependency[QueueService],
) -> dict[str, str]:
    envelope = await queue.enqueue("emails.welcome", user_id=user_id)
    return {"task_id": envelope.task_id}


app = Vertebra(
    route_handlers=[enqueue_welcome],
    plugins=[
        QueuePlugin(
            QueueBackendSettings(kind="memory"),
            tasks=[send_welcome_email],
        ),
    ],
)
```

One `QueuePlugin` instance serves one application; create a plugin for each app. Run workers standalone with `vtb run app:app --worker-only`, or alongside HTTP workers with `vtb run app:app --with-workers --queues default,io`.

### Callable `@task`, DI-in-Tasks & Execution Context

`@task` returns a callable `Task[P, T]` object registered automatically with the task registry (use `discover_tasks("myapp.tasks")` to import task modules at startup). Direct calls to the decorated function are always awaited (`async def`), offloading synchronous task bodies to a worker thread unless `sync_to_thread=False`. Dispatch jobs through the bound or default `QueueService` using:

- `await my_task.enqueue(...)` / `await my_task.aenqueue(...)` — async enqueue returning `TaskResult[T]`.
- `my_task.enqueue_sync(...)` — sync enqueue for non-async callers.
- `my_task.using(delay_seconds=..., priority=..., queue=..., lane=..., key=..., unique_by=..., retry_policy=...)` returns a configured `Task` copy with per-call overrides. Per-call `retry_policy` takes precedence over explicit `@task(retry_policy=...)`, which takes precedence over `QueueConfig.retry_policy` or `QueueConfig.retry_backoff`, falling back to `TaskRetryPolicy()`.
- `my_task.defer(...)` — returns a `QueuedBackgroundTask` for post-response execution via `BackgroundResponse`.

Tasks participate directly in Vertebra's DI container: declare `TypeDependency[T]` or `NamedDependency[T]` parameters on any `@task` function. `QueueService` resolves request- and app-scoped providers per attempt (including in `run_next()`), excludes DI parameters from serialized payloads and `unique_by="arguments"` deduplication hashes, and raises `TypeError` if a caller attempts to pass a DI parameter at enqueue time.

Inside a running task, inspect or update the active attempt with `get_current_task_context()` (`TaskExecutionContext`): call `ctx.beat()` to extend heartbeats, `await ctx.progress(current=1, total=2, message="halfway")` and `await ctx.log("started")` to record structured events, and `ctx.raise_if_cancelled()` to honor cooperative cancellation (`JobCancelledError`). Raise `NonRetryableError` to route permanent failures straight to dead-letter storage without retrying.

```python
from vertebra.di import TypeDependency
from vertebra.framework.queues import (
    NonRetryableError,
    get_current_task_context,
    task,
)


class Mailer:
    async def send(self, user_id: int) -> str:
        return f"sent:{user_id}"


@task(name="emails.receipt", unique_by="arguments", retries=3)
async def send_receipt(
    order_id: int,
    mailer: TypeDependency[Mailer],
) -> str:
    ctx = get_current_task_context()
    if order_id <= 0:
        raise NonRetryableError("invalid order_id")
    if ctx is not None:
        await ctx.progress(
            current=1, total=2, message=f"sending:{order_id}"
        )
        await ctx.log("started")
        ctx.raise_if_cancelled()
    return await mailer.send(order_id)
```

### Introspection, Control, Events, SQLite & `vtb queues`

`QueueService` exposes runtime inspection, control, dead-letter recovery, and event streaming across backends (including `SQLiteQueueBackend`, which provides durable single-node WAL storage via `QueueBackendSettings(kind="sqlite", dsn="sqlite:///jobs.db")` or `SQLiteQueueBackend("jobs.db")`):

- **Inspect & control**: `get_statistics()`, `list_tasks(status=..., queue=..., lane=..., task_name=..., key=...)`, `get_task(task_id)`, `cancel_task(task_id, include_running=True)`, `retry_task(task_id)`, and `purge_terminal(older_than_seconds=86400)`. Every durable queue store (PostgreSQL, MySQL, MSSQL, DuckDB, SQLite, Oracle, Spanner, MongoDB, Redis, and Valkey) implements server-side `get_statistics(queue=...)`, ready-only `expire_overdue(...)`, and compare-and-swap `replace_payload(job_id, attempt=..., expected=..., payload=...)` via `SyncQueuePayloadCapable` and `AsyncQueuePayloadCapable`.
- **Dead-letter queue**: `list_dlq(limit=...)` and `replay_dlq(dlq_id)`.
- **Events & SSE**: `list_events(task_id)` and `stream_events(task_id, replay=True, stop_on_terminal=True)` paired with `format_sse_event(event)` to stream task progress and logs over Server-Sent Events.
- **After-response enqueue**: return `BackgroundResponse(content=..., background=send_receipt.defer(order_id=42))` from any HTTP route handler to enqueue tasks immediately after the HTTP response is submitted.
- **CLI operations**: inspect and manage queues from the terminal with `vtb queues status`, `vtb queues list` (add `--dlq` for dead-letter entries), `vtb queues inspect <TASK_ID> --events`, `vtb queues cancel <TASK_ID>`, `vtb queues retry <TASK_ID>` (add `--dlq` to replay a dead-letter entry), `vtb queues purge`, and `vtb run app:app --worker-only`.

```python
from vertebra import Vertebra, post
from vertebra.framework.queues import (
    BackgroundResponse,
    QueueBackendSettings,
    QueueConfig,
    QueuePlugin,
    task,
)


@task(name="invoices.generate")
async def generate_invoice(order_id: int) -> str:
    return f"invoice:{order_id}"


@post("/orders/{order_id:int}/invoice")
async def request_invoice(order_id: int) -> BackgroundResponse:
    return BackgroundResponse(
        content={"accepted": True, "order_id": order_id},
        background=generate_invoice.defer(order_id=order_id),
        status_code=202,
    )


app = Vertebra(
    route_handlers=[request_invoice],
    plugins=[
        QueuePlugin(
            QueueConfig(
                backend=QueueBackendSettings(
                    kind="sqlite", dsn="sqlite:///jobs.db"
                ),
            ),
            tasks=[generate_invoice],
        ),
    ],
)
```

### Heartbeat Resilience, Failure Logging, Maintenance Hooks & Cron Names

`QueueConfig` and `QueueBackendSettings` provide worker reliability and observability controls:

- **Heartbeat miss threshold (`heartbeat_miss_threshold=2`)**: `WorkerRunner` sorts bulk heartbeat IDs lexicographically, resets the miss count when a job is renewed (`touched_job_ids`), leaves the count unchanged when a row is temporarily skipped as locked (`locked_job_ids`, such as PostgreSQL `FOR NO KEY UPDATE SKIP LOCKED`), and cancels an in-flight task only after consecutive misses reach the configured threshold (clamped to at least `1`). Teardown metric and span recording failures log at `WARNING` level without replacing the active task exception or `CancelledError`.
- **Queue-wide retry defaults (`retry_policy`, `retry_backoff`)**: Set a queue-level `TaskRetryPolicy` or initial backoff duration on `QueueConfig`. Per-call `Task.using(retry_policy=...)` overrides an explicit `@task(retry_policy=...)`, which in turn overrides the queue default.
- **Failure logging and `error_sanitizer`**: Retried task failures log at `WARNING` and terminal/dead-letter failures log at `ERROR` with structured task metadata and `exc_info` (omitted for `NonRetryableError`). Configure `error_sanitizer=lambda exc, env: ...` on `QueueConfig` to redact exception text before logging, event emission, and result persistence.
- **Post-maintenance sweep hook (`on_maintenance_complete`)**: Pass a sync or async callback on `QueueConfig`, `QueuePlugin`, or `WorkerRunner` to receive a `MaintenanceSweepResult(kind, count, queue, duration_seconds)` after periodic stale-lease reaping (`"reap_stale"`) and terminal record purging (`"purge_terminal"`).
- **Cron timezones and names**: `CronExpression` and `CronScheduler` resolve `"UTC"` and `"Etc/UTC"` directly to `datetime.UTC`, raise a `ValueError` referencing `tzdata` when an IANA zone is unavailable, and accept standard 3-letter month (`JAN` to `DEC`) and weekday (`SUN` to `SAT`) names in values, lists, ranges, and steps.

### Application columns and cancel requests on the Oracle queue store

When the jobs table carries columns of your own, declare them on `SyncOracleQueueStore` or `AsyncOracleQueueStore`. Each `QueueExtraColumn` is written from `QueueEntry.metadata` on `enqueue()` and returned in `QueueEntry.metadata` by `get_entry()`, `list_entries()`, `get_entry_by_key()`, and `claim()`. `source` names the metadata key and defaults to the column name.

```python
from vertebra.db.adapters.oracle import AsyncOracleQueueStore
from vertebra.db.driver import QueueEntry, QueueExtraColumn

store = AsyncOracleQueueStore(
    driver,
    table_name="billing.jobs",
    extra_columns=(
        QueueExtraColumn("execution_id"),
        QueueExtraColumn("tenant_code", source="tenant"),
    ),
    cancel_request_column="cancel_requested",
)

await store.enqueue(
    QueueEntry(
        job_id="job-1",
        queue="exports",
        task_name="exports.run",
        payload=b"{}",
        metadata={"execution_id": "exec-1", "tenant": "acme"},
    )
)
```

Your application owns the extra columns: `ensure_schema()` does not create them, and a metadata key that is missing binds `NULL`.

`cancel()` moves a claimed job straight to `cancelled`. To let a long-running job unwind first, set `cancel_request_column` and call `request_cancel(job_id)`. The job stays claimed, and the worker sees the request on its next lease renewal:

```python
renewal = await store.renew_claims(
    job_ids,
    worker_id="worker-1",
    lease_seconds=30.0,
)
for job_id in renewal.cancel_requested_job_ids:
    await stop_job(job_id)
    await store.cancel(job_id)
```

`renew_claims()` renews the leases and reports `touched_job_ids`, `locked_job_ids`, `missed_job_ids`, and `cancel_requested_job_ids` in one round trip. `ensure_schema()` adds the flag column when it is missing. The request stays set until the job reaches a terminal status, so a job that is requeued reports it again to the next worker. `WorkerRunner` and `StoreQueueBackend` prefer `renew_claims()` when the store provides it, and `WorkerRunner` cancels running tasks flagged in `cancel_requested_job_ids`.

## LiveState & Pub/Sub Channels

Run the [live counter example](../examples/index.md#live-state) from the repository root.

```bash
vtb run docs.examples.live_state_and_ssr:app
```

Open [http://127.0.0.1:8000/live](http://127.0.0.1:8000/live). The server renders
the initial counter HTML from `room.state.snapshot()` and mounts
`LiveStateTicketMount` through `LiveStatePlugin`. In the browser,
`LiveStateClient` mints a single-use `wsct.` ticket from `/_live/ticket`,
connects to `/_live/counter` using the built-in MessagePack codec, and sends
`@live_action` calls over WebSocket.

For applications that send binary deltas, the room encodes changes as MessagePack.
Pass an async `publish_fn(channel, payload)` to `LiveStateRoom` to forward each
encoded frame to your transport. The transport owns connections and delivery.
You can adapt the callback to `bus.publish(payload, [channel])` on a
`create_channels_backend()` bus. The [TypeScript SDK guide](typescript-sdk.md#live-state)
shows how to deliver decoded frames to the UI.

A room keeps its newest canonical frames, up to `max_history_size` (default
1024), and numbers every frame it records. `history_sequence` is the number of
the latest one. A transport that reconnects with the last number it delivered,
such as an SSE `Last-Event-ID`, calls `replay_since(last_sequence, principal)`.
It returns `(sequence, frame)` pairs for the frames the viewer missed, projected
for that viewer. A viewer further behind than the retained window, or ahead of
the room, gets one `(history_sequence, snapshot)` pair instead, so a resumed
viewer never skips a frame. Sockets served by `LiveStateTicketMount` resync with
a full snapshot on every reconnect.

```python
frames = await room.broadcast_pending()
first = room.history_sequence - len(frames) + 1
for sequence, frame in enumerate(frames, start=first):
    await send_event(event_id=sequence, data=frame)

for sequence, frame in room.replay_since(int(last_event_id), principal):
    await send_event(event_id=sequence, data=frame)
```

Inertia supplies page props on navigation. Live updates arrive through the
application's event stream or another transport.

### Public and scoped SSE topics

`/__vertebra/sse/{topic}` serves public topics that `pubsub_publish` and the
pub/sub broker feed. Agent streams use a second, scoped topic map in the same
ingress hub that the public route cannot read: a handler opens a scoped topic
with `sse_open_topic`, publishes with `sse_publish`, and hands the connection
to the ingress by returning a `TopicSubscription`. A scoped topic records its
owner at creation and refuses attaches from another owner. The hub drops a
topic with no subscribers after its idle TTL (one hour by default) and also
drops idle public topics.

### Authenticated LiveState for a native webview

Register `LiveStatePlugin` on a `Vertebra` app and serve it with `vtb run`.
Mounted at `/live`, it serves `POST /live/ticket` and the room sockets at
`wss://api.example.com/live/<topic>`, while wiring `LiveStateTicketMount` into
application state and DI. Its authentication callback takes the request headers
and returns a `RealtimeSession` containing a verified `Principal` and its
absolute expiry. The room resolver receives the same `SecurityContext` for
ticket and cookie sessions and authorizes the specific tenant and topic.

```python
from collections.abc import Mapping

from vertebra import Vertebra
from vertebra.framework.realtime.live import LiveState, LiveStateRoom
from vertebra.framework.realtime.auth import (
    LiveStatePlugin,
    LiveStateTicketMount,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.security import Principal, SecurityContext


class Inventory(LiveState):
    count: int = 0


async def verify_api_bearer(headers: Mapping[str, str]) -> RealtimeSession | None:
    if not headers.get("authorization"):
        return None
    return RealtimeSession(principal=Principal(subject="user-1"), expires_at=4e9)


inventory_state = Inventory()
origins = WebViewOriginPolicy(
    tauri=True, browser_origins=("https://app.example.com",)
)
live: LiveStateTicketMount
inventory: LiveStateRoom


async def resolve_authorized_room(
    context: SecurityContext,
    topic: str,
) -> LiveStateRoom | None:
    if topic != "inventory" or context.principal is None:
        return None
    return inventory


live = LiveStateTicketMount(
    audience="inventory",
    origins=origins,
    authenticate=verify_api_bearer,
    resolve_room=resolve_authorized_room,
)
inventory = LiveStateRoom("inventory", inventory_state, publish_fn=live.publish)

app = Vertebra(
    plugins=[LiveStatePlugin(live, prefix="/live", rooms=[inventory])],
)
```

The Vertebra ingress and Python split the work:

- The server checks the transport, the `Origin`, the ticket, and the session
  expiry, picks the subprotocol, and closes the socket with 1008 when the
  session expires. It writes every room frame to every socket without
  the GIL.
- Python authenticates the ticket POST, resolves the room once per
  connection and once per recheck, and handles each client frame.
- `publish_fn=live.publish` sends room changes to the ingress on a
  private topic. The public `/__vertebra/ws/` and `/__vertebra/sse/`
  endpoints cannot read it.

`LiveStatePlugin` mounts the `LiveStateTicketMount` object; an import-string
mount is not served by the ingress. The ingress routes sockets by a non-root path prefix,
so a mount at `/` serves its tickets and sockets over ASGI. The `Shm` topology and the single-process `Embedded`
topology serve these sockets. `Embedded` with several worker processes
refuses to start while a `LiveStateTicketMount` is mounted; use
`--topology shm` or `--workers 1`. In `Shm` one worker serves every socket
of a topic, and the ticket POST may run `resolve_room` on another worker as
an authorization check.

The resolver may return a new `LiveStateRoom` on each call. The socket
stays open while the returned room has the same `channel`. A ticket
lives at most 300 seconds and its session encodes to at most 4,096 bytes.
`max_pending` (default 4,096) bounds outstanding tickets. A ticket that is
presented for another topic, origin, or mount is spent.

Reuse the application's existing JWT or session verifier in the
authentication callback. A cookie-based socket can use
`socket_authenticate` and `allow_credentials=True` on the origin policy.
A native socket implementation that sets HTTP headers can also
authenticate through `socket_authenticate`. Supply a publication stream
through `subscribe` if a room publishes updates to multiple sockets.

`WebViewOriginPolicy` accepts explicit `tauri://localhost`,
`http://tauri.localhost`, `https://tauri.localhost`, and
`capacitor://localhost` presets, plus configured browser and development
origins. Enable the preset corresponding to the webview's actual
`Origin`. Use its `cors()` descriptor for matching HTTP CORS settings.
The ticket route allows explicit `Authorization` and `Content-Type`
headers on preflight and emits `Cache-Control: no-store` on ticket responses.

```typescript
import { HttpClient, LiveStateClient } from "@vertebra/client";

const http = new HttpClient({
  baseURL: "https://api.example.com",
  getAccessToken,
  onUnauthorized: refreshAccessToken,
});
const state = new LiveStateClient("Inventory", { count: 0 });
const disconnect = state.connectTransport({
  url: "wss://api.example.com/live/inventory",
  topic: "inventory",
  ticket: { client: http, path: "/live/ticket" },
});
```

`connectTransport` uses the built-in `defaultLiveStateCodec` MessagePack codec
automatically (preserving 64-bit fields as `bigint`), or accepts a custom
`codec`. The client obtains a fresh single-use `wsct.` ticket on every
connection attempt and sends it in the WebSocket subprotocol list; the server
selects the application protocol. Configure reverse-proxy header logging to
omit `Sec-WebSocket-Protocol` so it never captures the ticket offer.

When the socket opens, the client flushes its queued offline writes and sends a
`SyncRequest` carrying `lastSequence`. If the room has the missed frames in its
replay log, it replays only the deltas since `lastSequence`; otherwise it sends
a `SyncResponse` snapshot. The offline queue holds the newest write per field,
up to `maxOfflineDeltas` fields (default 256).

The transport probes liveness with a lightweight `Ping` frame (answered by
`Pong`) after each 20 second interval with no inbound frame. After 45 seconds
of silence it closes the socket locally with code 4000 and reconnects with a
new ticket. Set `heartbeatIntervalMs` and `heartbeatTimeoutMs` on the transport
options to change either period.

Reconnect delays double from `baseDelayMs` up to `maxDelayMs`, with equal
jitter over the upper half of each delay. The attempt count returns to zero
after a connection stays open for `stableConnectionMs` (default 5000). A
server that accepts each socket and closes it inside that period uses up
`maxReconnectAttempts`, and the client stops.

#### Other ASGI servers

On another WebSocket-capable ASGI server the mount serves the socket in
Python and keeps tickets in `store`, a process-local
`MemoryWebSocketConnectTokenStore` by default. Supply `subscribe` to stream room
publications to each socket. For unprojected rooms `subscribe(room)` receives
the `LiveStateRoom`; for projected rooms with a `publish_fn`, supply a
two-argument `subscribe(room, viewer_channel)` callback so each socket consumes
its isolated viewer topic (passing a one-argument `subscribe` raises
`ImproperConfigurationError`). For several workers, implement
`WebSocketConnectTokenStore` with an atomic conditional consume and one shared
namespace per deployment.

`SyncTestClient` and `AsyncTestClient` run this ASGI socket path in-process;
see [Testing LiveState Sockets](testing/livestate.md). With
`realtime_transport="ingress"` they serve the socket through the ticket
grants, admission checks, close codes, and room fan-out of the Vertebra
ingress instead; see
[Testing LiveState through the ingress path](testing/livestate.md#testing-livestate-through-the-ingress-path).

The Apple arm64 Tauri fixture sends `tauri://localhost` from WKWebView.
It shares one refresh across concurrent HTTP 401s, negotiates
`vertebra.livestate.v1`, and synchronizes binary room state again after an
expired socket obtains a new ticket.

### Per-viewer LiveState projection

Rooms that hold sensitive or role-scoped fields can project snapshots and
deltas per viewer without splitting state into separate `LiveState` objects.
Pass `project_snapshot`, `project_delta`, and an optional `viewer_key` function
to `LiveStateRoom`:

- **`project_snapshot(snapshot, principal)`**: Transforms the full state
  dictionary before encoding each `SYNC_RESPONSE` frame for a connecting or
  resyncing viewer.
- **`project_delta(frame, principal)`**: Transforms or redacts outbound delta
  frames (`FIELD_SET`, `FIELD_DELETE`, `OBJECT_REPLACE`, `BATCH_PATCH`). Return
  `None` to suppress delivery of a delta to that viewer group while keeping the
  canonical state update intact. Treat the input frame as read-only: to redact,
  return a new `StateDeltaFrame` with a new value, and return the input frame
  only to send it unchanged. A frame returned from `project_delta`, and its
  value, must not be mutated afterwards; returning one object for several
  groups sends them identical bytes.
- **`viewer_key(principal)`**: Maps principals that share identical visibility
  to one visibility group (for example, `"admin"` versus `"member"`). When
  omitted, the key is the principal's `subject` (`"anonymous"` without a
  principal), prefixed by `"{tenant_id}:"` with `%`, `:`, and `~` escaped in the
  tenant when one is set. When the principal has roles or scopes, the key also
  ends in a short digest of them, so sessions with different grants never share
  a group.

Viewers with the same resolved key share one reference-counted viewer channel
(`f"{room.channel}#{key}"`). `LiveStateRoom` projects each delta once per
active visibility group instead of once per socket, attaching and detaching
groups automatically through `LiveStateTicketMount`. Encodings are shared: when
`project_delta` returns the frame unchanged, every group receives the canonical
bytes, and a projected frame object returned for several groups is encoded
once. Unprojected rooms (where neither `project_snapshot` nor `project_delta` is
set) keep the single-encode shared-topic path unchanged with no per-viewer
overhead.

Projection fails closed. If `project_delta` raises for one visibility group,
that group receives nothing for the delta, the room logs the viewer channel and
the error, and every other group still receives its frame. A viewer never gets
the unprojected frame as a fallback. `broadcast_pending` raises the first
projector error after the other groups receive the frame. A client frame only
logs another group's projector error, so the sender's socket stays open; an
error in the sender's own projection still fails that frame. When a group's
projection returns the input frame, the room re-encodes that frame once. If the
bytes differ or encoding fails, the projector edited the frame in place, which
counts as a projector error for every group: the frame is withheld everywhere,
`broadcast_pending` raises, and a client frame whose sender would receive the
edited frame fails. The edit has still changed the shared state. A raising
`project_snapshot` fails the `SYNC_REQUEST` and sends no snapshot.

Mounted through `LiveStateTicketMount`, each socket subscribes only to its own
private viewer topic in the ingress hub, isolating projected broadcasts across
roles and tenants. If a periodic authority recheck changes a viewer's resolved
`viewer_channel`, the mount closes the socket so the client reconnects under
its new visibility group.

```python
from collections.abc import AsyncIterator
from typing import Any

from vertebra.framework.realtime.live import (
    LiveState,
    LiveStateRoom,
    StateDeltaFrame,
    StateOpcode,
)
from vertebra.framework.realtime.auth import LiveStateTicketMount
from vertebra.framework.security import Principal


class OrderBoard(LiveState):
    public_count: int = 0
    internal_margin: int = 0


INTERNAL_MARGIN_ID = OrderBoard.compute_field_id("internal_margin")


def viewer_group(principal: Principal | None) -> str:
    if principal is not None and "admin" in principal.roles:
        return "admin"
    return "member"


def project_board_snapshot(
    snapshot: dict[str, Any],
    principal: Principal | None,
) -> dict[str, Any]:
    if viewer_group(principal) == "admin":
        return snapshot
    return {k: v for k, v in snapshot.items() if k != "internal_margin"}


def project_board_delta(
    frame: StateDeltaFrame,
    principal: Principal | None,
) -> StateDeltaFrame | None:
    hides_margin = frame.field_id == INTERNAL_MARGIN_ID or (
        frame.opcode == StateOpcode.BATCH_PATCH and "internal_margin" in frame.value
    )
    if hides_margin and viewer_group(principal) != "admin":
        return None
    return frame


board_room = LiveStateRoom(
    "orders",
    OrderBoard(),
    publish_fn=live.publish,
    project_snapshot=project_board_snapshot,
    project_delta=project_board_delta,
    viewer_key=viewer_group,
)


async def subscribe_viewer_channel(
    room: LiveStateRoom,
    viewer_channel: str,
) -> AsyncIterator[bytes]:
    async for frame in channel_bus.subscribe(viewer_channel):
        yield frame


asgi_mount = LiveStateTicketMount(
    audience="orders",
    origins=origins,
    authenticate=verify_api_bearer,
    resolve_room=resolve_authorized_room,
    subscribe=subscribe_viewer_channel,
)
```

A whisper is a field only its sender and recipient may see. A hidden field
needs both projectors: `project_delta` keeps it out of live updates and
`project_snapshot` keeps it out of `SYNC_RESPONSE`. With the default viewer key
every subject gets its own group, so both callbacks show the whisper only to
the two subjects named in it:

```python
class Table(LiveState):
    whisper: dict[str, str] | None = None


WHISPER_ID = Table.compute_field_id("whisper")


def can_see_whisper(whisper: Any, principal: Principal | None) -> bool:
    if not isinstance(whisper, dict) or principal is None:
        return False
    return principal.subject in (whisper.get("from"), whisper.get("to"))


def project_table_snapshot(
    snapshot: dict[str, Any],
    principal: Principal | None,
) -> dict[str, Any]:
    if can_see_whisper(snapshot.get("whisper"), principal):
        return snapshot
    return {k: v for k, v in snapshot.items() if k != "whisper"}


def project_table_delta(
    frame: StateDeltaFrame,
    principal: Principal | None,
) -> StateDeltaFrame | None:
    if frame.opcode == StateOpcode.BATCH_PATCH and "whisper" in frame.value:
        whisper = frame.value["whisper"]
    elif frame.field_id == WHISPER_ID:
        whisper = frame.value
    else:
        return frame
    return frame if can_see_whisper(whisper, principal) else None


table_room = LiveStateRoom(
    "table",
    Table(),
    publish_fn=live.publish,
    project_snapshot=project_table_snapshot,
    project_delta=project_table_delta,
)
```

The projector withholds a whole batch patch that carries a whisper from
everyone else. A `FIELD_DELETE` of `whisper` carries no value, so it reaches no
one unless the projector remembers the last whisper and returns the delete to
its participants.

## Key-Value Stores & Email

Register `StoresPlugin` to expose named stores through `app.stores` and dependency injection. It closes the stores at shutdown. Redis and Valkey stores listen for invalidation events by default. Set `max_l1_entries=0` to read directly from the remote store. Each store limits `delete_all()` to its own key prefix.

`EmailPlugin` registers an `EmailService`. Its `send()` method returns an `EmailReceipt`. Use `receipt.message_id` for the transport identifier. Register `QueuePlugin` to enable background delivery.

```python
from vertebra.di import TypeDependency
from vertebra import Vertebra, post
from vertebra.framework.email import (
    EmailConfig,
    EmailMessage,
    EmailPlugin,
    EmailService,
)
from vertebra.framework.stores import (
    BaseKeyValueStore,
    KeyValueStore,
    StoresPlugin,
)


@post("/welcome")
async def send_welcome(
    store: TypeDependency[BaseKeyValueStore],
    email: TypeDependency[EmailService],
) -> dict[str, str]:
    receipt = await email.send(
        EmailMessage(
            to=("user@example.com",),
            subject="Welcome",
            text_body="Hello from Vertebra",
        )
    )
    await store.set("welcome:sent", receipt.message_id, expires_in=300)
    return {"message_id": receipt.message_id}


app = Vertebra(
    route_handlers=[send_welcome],
    plugins=[
        StoresPlugin({"default": KeyValueStore(key_prefix="app-cache")}),
        EmailPlugin(
            EmailConfig(backend="memory", default_from="noreply@example.com")
        ),
    ],
)
```

## Telemetry & Structured Logging

Register `TelemetryPlugin` on `Vertebra(plugins=[...])` to configure structured
logging, propagate or generate request-scoped W3C `TraceContext` spans, emit
`traceparent` response headers, and inject `SpanExporter` and `GenAiRecorder`:

```python
from vertebra.di import TypeDependency
from vertebra import Vertebra, post
from vertebra.framework.telemetry import TelemetryConfig, TelemetryPlugin
from vertebra.telemetry import (
    GenAiRecorder,
    LoggingConfig,
    TraceContext,
)


@post("/summarize")
async def summarize(
    trace: TypeDependency[TraceContext],
    genai_metrics: TypeDependency[GenAiRecorder],
) -> dict[str, str]:
    genai_metrics.record_generation(
        model="gemini-2.5-flash",
        input_tokens=120,
        output_tokens=45,
        duration_seconds=0.12,
    )
    return {"trace_id": trace.trace_id}


app = Vertebra(
    route_handlers=[summarize],
    plugins=[
        TelemetryPlugin(
            TelemetryConfig(
                service_name="orders-api",
                configure_logging=True,
                logging_config=LoggingConfig(level="INFO", json_format=True),
            )
        ),
    ],
)
```

The plugin installs its logging handler when the application starts and removes
it at shutdown. Each HTTP span is named by method and route template, such as
`POST /summarize`, and keeps the requested path in `http.target`. A request
that matches no route gets a span named by its method.
