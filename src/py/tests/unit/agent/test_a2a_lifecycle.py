"""Tests for task execution shared by the A2A transport bindings."""

import asyncio
import socket
import threading
from typing import Any, cast

import anyio
import pytest

from tests.unit._wire import StubRequester, WireResponse, WireServer
from tests.unit.agent._sse import FakeSharedStore, HubCapture
from vertebra._vertebra import AsyncHttpClient, HttpResponse
from vertebra.agent.a2a import service as service_module
from vertebra.agent.a2a.models import (
    A2ASendOptions,
    Artifact,
    Message,
    PushNotificationAuthenticationInfo,
    PushNotificationConfig,
    Task,
    TaskArtifactUpdateEvent,
    TaskState,
    TaskStatus,
    TaskStatusUpdateEvent,
    TextPart,
)
from vertebra.agent.a2a.service import (
    TASK_NOT_FOUND,
    UNSUPPORTED_OPERATION,
    A2AConfig,
    A2AService,
    A2ATaskStore,
    CacheA2ATaskStore,
    PushNotificationDispatcher,
)
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.agent.core.sse import SseStreamBroker
from vertebra.utils.http_client import HttpAddressDeniedError
from vertebra.utils.serializers import decode_json, encode_json_bytes


def caller(name: str, tenant: str = "team") -> AgentContext:
    """Build a test caller with a verified tenant and principal."""
    return AgentContext(identity=CallerIdentity(user_id=name, tenant_id=tenant))


def message(
    message_id: str, text: str = "start", *, task_id: str | None = None, context_id: str | None = None
) -> Message:
    """Build an incoming A2A message with optional task or context references."""
    return Message(
        message_id=message_id, role="user", parts=(TextPart(text=text),), task_id=task_id, context_id=context_id
    )


@pytest.mark.anyio
async def test_v03_foreign_continuation_cannot_write_or_execute() -> None:
    """Reject a caller-supplied task ID owned by another caller before invoking work."""
    calls = 0

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        nonlocal calls
        calls += 1
        return TaskStatus(state="input-required"), ()

    service = A2AService(executor=execute)
    first = await service.handle_message_send(
        {"message": {"messageId": "a", "role": "user", "parts": [{"kind": "text", "text": "first"}]}},
        caller("alice"),
    )
    with pytest.raises(JSONRPCException) as error:
        await service.handle_message_send(
            {
                "taskId": first["taskId"],
                "message": {"messageId": "b", "role": "user", "parts": [{"kind": "text", "text": "foreign"}]},
            },
            caller("bob"),
        )
    assert error.value.error.code == TASK_NOT_FOUND
    assert calls == 1


@pytest.mark.anyio
async def test_standalone_response_reuses_the_verified_context_without_creating_a_task() -> None:
    """Give a direct responder the same verified caller context as task executions."""
    seen: list[tuple[Message, AgentContext]] = []

    async def respond(request: Message, ctx: AgentContext) -> Message | None:
        assert AgentContext.current() is ctx
        seen.append((request, ctx))
        if request.message_id == "fallback":
            return None
        if request.message_id == "invalid-reply":
            return Message(message_id="reply", role="agent", parts=(TextPart(text="bad scope"),), context_id="other")
        return Message(message_id="reply", role="agent", parts=(TextPart(text="hello"),))

    service = A2AService(message_responder=respond)
    who = caller("alice", "platform")
    reply = await service.respond_direct(
        message("direct", context_id="conversation"),
        who,
        tenant="workspace",
        options=A2ASendOptions(accepted_output_modes=("text/plain",), metadata={"scope": "direct"}),
    )
    assert reply is not None
    assert reply.context_id == "conversation" and reply.task_id is None
    assert seen[0][1].identity.user_id == "alice"
    assert seen[0][1].identity.tenant_id == "workspace"
    assert seen[0][1].metadata["a2a"] == {
        "accepted_output_modes": ("text/plain",),
        "request_metadata": {"scope": "direct"},
    }
    assert who.identity.tenant_id == "platform"
    assert AgentContext.current() is None
    assert service.list_tasks(who, tenant="workspace").tasks == ()

    generated = await service.respond_direct(message("generate"), who)
    assert generated is not None and generated.context_id
    with pytest.raises(JSONRPCException, match="response context differs"):
        await service.respond_direct(message("invalid-reply", context_id="conversation"), who)
    assert AgentContext.current() is None
    declined = message("fallback")
    assert await service.respond_direct(declined, who) is None
    assert (await service.send_message(declined, who)).status.state == "completed"


@pytest.mark.anyio
async def test_standalone_response_defers_all_task_bound_requests() -> None:
    """Keep continuation, asynchronous execution and notifications on the task path."""

    async def respond(_request: Message, _ctx: AgentContext) -> Message | None:
        msg = "Task-bound requests must bypass the standalone responder"
        raise AssertionError(msg)

    service = A2AService(message_responder=respond)
    who = caller("alice")
    assert await service.respond_direct(message("continuation", task_id="existing"), who) is None
    assert await service.respond_direct(message("async"), who, options=A2ASendOptions(return_immediately=True)) is None
    notification = PushNotificationConfig(url="https://example.com/webhook")
    assert (
        await service.respond_direct(
            message("notify"), who, options=A2ASendOptions(push_notification_config=notification)
        )
        is None
    )
    malformed = Message(message_id="", role="user", parts=())
    with pytest.raises(JSONRPCException) as invalid:
        await service.respond_direct(malformed, who)
    assert invalid.value.error.code == INVALID_PARAMS


@pytest.mark.anyio
async def test_duplicate_send_and_cancel_share_the_persisted_outcome() -> None:
    """Run the executor once and return the canceled task to every waiting caller."""
    started = anyio.Event()
    release = anyio.Event()
    calls = 0

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        nonlocal calls
        calls += 1
        started.set()
        await release.wait()
        return TaskStatus(state="completed"), ()

    service = A2AService(executor=execute)
    who = caller("alice")
    request = message("retry")
    replies: list[Task] = []
    task_id = ""
    canceled: Task | None = None

    async def send() -> None:
        replies.append(await service.send_message(request, who))

    with anyio.fail_after(3):
        async with anyio.create_task_group() as group:
            group.start_soon(send)
            await started.wait()
            group.start_soon(send)
            task_id = service.list_tasks(who).tasks[0].task_id
            canceled = await service.cancel_task(task_id, who)
            release.set()

    assert calls == 1
    assert canceled is not None
    assert [reply.status.state for reply in replies] == ["canceled", "canceled"]
    assert service.get_task(task_id, who) == canceled
    assert await service.send_message(request, who) == canceled
    with pytest.raises(JSONRPCException) as error:
        await service.send_message(message("retry", "other payload"), who)
    assert error.value.error.code == INVALID_PARAMS


@pytest.mark.anyio
async def test_detaching_one_stream_does_not_cancel_or_close_the_other() -> None:
    """Keep the shared task alive after the starting client closes its stream."""
    release = anyio.Event()

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await release.wait()
        return TaskStatus(state="completed"), ()

    service = A2AService(executor=execute)
    who = caller("alice")
    starter = service.send_streaming_message(message("stream"), who)
    snapshot = await anext(starter)
    assert isinstance(snapshot, Task)
    subscriber = service.subscribe_to_task(snapshot.task_id, who)
    assert await anext(subscriber) == snapshot
    await starter.aclose()
    release.set()

    with anyio.fail_after(3):
        updates = [event async for event in subscriber]
    assert [event.status.state for event in updates if isinstance(event, TaskStatusUpdateEvent)] == ["completed"]
    assert service.get_task(snapshot.task_id, who).status.state == "completed"
    await service.aclose()


@pytest.mark.anyio
async def test_two_service_handles_share_atomic_reservations_and_cancellation() -> None:
    """Protect one shared task against a stale completion from another service."""
    started = anyio.Event()
    release = anyio.Event()
    calls = 0

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        nonlocal calls
        calls += 1
        started.set()
        await release.wait()
        return TaskStatus(state="completed"), (Artifact(artifact_id="late", parts=(TextPart(text="late"),)),)

    store = A2ATaskStore()
    one = A2AService(task_store=store, executor=execute)
    two = A2AService(task_store=store, executor=execute)
    who = caller("alice")
    request = message("shared")
    snapshot = await one.send_message(request, who, options=A2ASendOptions(return_immediately=True))
    with anyio.fail_after(3):
        await started.wait()
        canceled = await two.cancel_task(snapshot.task_id, who)
        release.set()
        assert await one.send_message(request, who) == canceled
        assert await two.send_message(request, who) == canceled
    assert calls == 1
    assert two.get_task(snapshot.task_id, who).artifacts == ()
    await one.aclose()
    await two.aclose()


@pytest.mark.anyio
async def test_history_context_and_authorized_tenant_are_scoped() -> None:
    """Continue a suspended task within its authorized tenant and context."""
    seen_tenants: list[str] = []

    async def execute(
        incoming: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        trusted = AgentContext.current()
        assert trusted is not None
        seen_tenants.append(trusted.identity.tenant_id)
        state: TaskState = "completed" if incoming.message_id == "continue" else "input-required"
        reply = Message(message_id=f"reply-{incoming.message_id}", role="agent", parts=(TextPart(text=state),))
        return TaskStatus(state=state, message=reply), ()

    service = A2AService(executor=execute)
    who = caller("alice")
    first = await service.send_message(message("start"), who, tenant="work-a")
    second = await service.send_message(message("start"), who, tenant="work-b")
    assert first.task_id != second.task_id
    assert first.context_id and second.context_id and first.context_id != second.context_id
    assert first.owner_id is None
    with pytest.raises(JSONRPCException) as foreign:
        await service.send_message(message("continue", task_id=first.task_id), who, tenant="work-b")
    assert foreign.value.error.code == TASK_NOT_FOUND
    with pytest.raises(JSONRPCException) as mismatch:
        await service.send_message(
            message("continue", task_id=first.task_id, context_id=second.context_id), who, tenant="work-a"
        )
    assert mismatch.value.error.code == INVALID_PARAMS
    finished = await service.send_message(message("continue", task_id=first.task_id), who, tenant="work-a")
    assert finished.context_id == first.context_id
    assert [part.message_id for part in finished.history] == ["start", "reply-start", "continue", "reply-continue"]
    assert service.get_task(first.task_id, who, tenant="work-a", history_length=1).history == finished.history[-1:]
    assert service.get_task(first.task_id, who, tenant="work-a", history_length=0).history == ()
    assert [item.task_id for item in service.list_tasks(who, tenant="work-b").tasks] == [second.task_id]
    assert seen_tenants == ["work-a", "work-b", "work-a"]
    with pytest.raises(JSONRPCException) as terminal:
        await service.send_message(message("new", task_id=first.task_id), who, tenant="work-a")
    assert terminal.value.error.code == UNSUPPORTED_OPERATION


@pytest.mark.anyio
async def test_task_cursor_remains_ordered_when_a_newer_task_is_created() -> None:
    """Page by the prior timestamp boundary without repeating an existing task."""
    service = A2AService()
    who = caller("alice")
    older = await service.send_message(message("older", context_id="known"), who)
    newer = await service.send_message(message("newer", context_id="known"), who)
    first = service.list_tasks(who, context_id="known", page_size=1)
    assert first.tasks == (newer,)
    assert first.next_page_token
    await service.send_message(message("newest", context_id="known"), who)
    second = service.list_tasks(who, context_id="known", page_size=1, page_token=first.next_page_token)
    assert second.tasks == (older,)
    assert second.total_size == 3
    assert second.next_page_token is None
    with pytest.raises(JSONRPCException) as error:
        service.list_tasks(caller("bob"), context_id="known", page_size=1, page_token=first.next_page_token)
    assert error.value.error.code == INVALID_PARAMS


@pytest.mark.anyio
async def test_executor_exception_settles_as_a_failed_task() -> None:
    """Expose failure as a settled outcome without replaying failed effects."""
    calls = 0

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        nonlocal calls
        calls += 1
        msg = "internal executor error"
        raise RuntimeError(msg)

    service = A2AService(executor=execute)
    request = message("failed")
    who = caller("alice")
    failed = await service.send_message(request, who)
    assert failed.status.state == "failed"
    assert await service.send_message(request, who) == failed
    assert calls == 1


@pytest.mark.anyio
async def test_named_push_configs_keep_credentials_in_delivery_only() -> None:
    """Deliver with configured credentials while paging owner-scoped public views."""
    webhook = StubRequester(lambda *_: HttpResponse(204))
    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=webhook)
    dispatcher.event_serializer = lambda event: (
        (event.status.state.encode(), "application/a2a+json")
        if isinstance(event, TaskStatusUpdateEvent)
        else (b"", "application/a2a+json")
    )
    service = A2AService(push_dispatcher=dispatcher)
    who = caller("alice")
    config = PushNotificationConfig(
        id="initial",
        url="http://127.0.0.1/hook",
        token="task-token",
        authentication=PushNotificationAuthenticationInfo(schemes=("Basic",), credentials="dXNlcjpwYXNz"),
    )
    task = await service.send_message(message("notify"), who, options=A2ASendOptions(push_notification_config=config))
    await dispatcher.drain()
    assert [body for *_, body in webhook.calls] == [b"working", b"completed"]
    assert all(url == "http://127.0.0.1/hook" for _, url, _, _ in webhook.calls)
    assert all(dict(headers)["Authorization"] == "Basic dXNlcjpwYXNz" for _, _, headers, _ in webhook.calls)
    assert all(dict(headers)["Content-Type"] == "application/a2a+json" for _, _, headers, _ in webhook.calls)
    stored = service.get_push_notification_config(task.task_id, "initial", who).config
    assert stored.token is None and stored.authentication and stored.authentication.credentials is None
    created = await service.create_push_notification_config(
        task.task_id, PushNotificationConfig(url=config.url), who, config_id="second"
    )
    assert created.config.id == "second"
    page = service.list_push_notification_configs(task.task_id, who, page_size=1)
    assert [item.config.id for item in page.configs] == ["initial"]
    assert page.next_page_token
    service.delete_push_notification_config(task.task_id, "initial", who)
    assert [item.config.id for item in service.list_push_notification_configs(task.task_id, who).configs] == ["second"]
    with pytest.raises(JSONRPCException) as error:
        service.get_push_notification_config(task.task_id, "second", caller("bob"))
    assert error.value.error.code == TASK_NOT_FOUND


def test_v1_binding_requires_atomic_storage() -> None:
    """Leave cache records readable while declining an unsafe A2A 1.0 mount."""
    cache = CacheA2ATaskStore()
    service = A2AService(A2AConfig(), task_store=cache)
    try:
        with pytest.raises(ValueError, match="A2A 1.0 requires an atomic task store"):
            service.require_atomic_task_store()
    finally:
        cache.close()


@pytest.mark.anyio
@pytest.mark.parametrize("replay_capacity", (1024, 8))
async def test_slow_stream_recovers_retained_artifacts_or_reports_a_gap(replay_capacity: int) -> None:
    """Consume a burst larger than the subscriber queue without losing the terminal status."""
    artifacts = tuple(Artifact(artifact_id=str(index), parts=(TextPart(text="output"),)) for index in range(140))

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        return TaskStatus(state="completed"), artifacts

    service = A2AService(executor=execute, stream_broker=SseStreamBroker(replay_capacity=replay_capacity))
    who = caller("alice")
    stream = service.send_streaming_message(message("burst"), who)
    snapshot = await anext(stream)
    assert isinstance(snapshot, Task)
    with anyio.fail_after(2):
        while service.get_task(snapshot.task_id, who).status.state != "completed":
            await anyio.sleep(0)
        if replay_capacity < len(artifacts):
            with pytest.raises(JSONRPCException, match="replay window") as error:
                await anext(stream)
            assert error.value.error.data == {"taskId": snapshot.task_id, "state": "completed"}
        else:
            updates = [event async for event in stream]
            assert tuple(event.artifact for event in updates if isinstance(event, TaskArtifactUpdateEvent)) == artifacts
            assert isinstance(updates[-1], TaskStatusUpdateEvent)
            assert updates[-1].status.state == "completed"
    await service.aclose()


@pytest.mark.anyio
async def test_cancel_on_another_handle_notifies_stream_and_executor() -> None:
    """Signal execution and its original subscriber after cancellation from another service."""
    started = anyio.Event()
    stopped = anyio.Event()
    signals: list[bool] = []

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        context = AgentContext.current()
        assert context is not None
        try:
            started.set()
            await anyio.sleep_forever()
        finally:
            signals.append(context.cancellation_token.is_cancelled)
            stopped.set()
        raise AssertionError("Executor continued after its cancellation wait")

    store = A2ATaskStore()
    reader = A2AService(task_store=store, executor=execute)
    writer = A2AService(task_store=store)
    observer = A2AService(task_store=store)
    who = caller("alice")
    stream = reader.send_streaming_message(message("cancel"), who)
    snapshot = await anext(stream)
    assert isinstance(snapshot, Task)
    separate_stream = observer.subscribe_to_task(snapshot.task_id, who)
    try:
        with anyio.fail_after(2):
            await started.wait()
            assert await anext(separate_stream) == snapshot
            canceled = await writer.cancel_task(snapshot.task_id, who)
            updates = [event async for event in stream]
            observed = [event async for event in separate_stream]
            await stopped.wait()
        assert [event.status.state for event in updates if isinstance(event, TaskStatusUpdateEvent)] == ["canceled"]
        assert observed == updates
        assert reader.get_task(snapshot.task_id, who) == canceled
        assert signals == [True]
    finally:
        await separate_stream.aclose()
        await stream.aclose()
        await observer.aclose()
        await reader.aclose()
        await writer.aclose()


@pytest.mark.anyio
async def test_v1_owners_are_structured_and_distinct_from_v03_records() -> None:
    """Isolate colon-containing principals and tag anonymous access separately."""
    service = A2AService()
    one = caller("c", "a:b")
    two = caller("b:c", "a")
    first = await service.send_message(message("same"), one)
    second = await service.send_message(message("same"), two)
    anonymous = await service.send_message(message("same"))
    authenticated = await service.send_message(message("same"), caller("anonymous", "default"))
    assert len({first.task_id, second.task_id, anonymous.task_id, authenticated.task_id}) == 4
    with pytest.raises(JSONRPCException) as error:
        service.get_task(first.task_id, two)
    assert error.value.error.code == TASK_NOT_FOUND
    colliding_v03_owner = caller('b","c"]', '["a2a","authenticated","a')
    with pytest.raises(JSONRPCException) as v03_read:
        await service.handle_tasks_get({"taskId": first.task_id}, colliding_v03_owner)
    assert v03_read.value.error.code == TASK_NOT_FOUND
    v03 = await service.handle_message_send(
        {"message": {"messageId": "v03", "role": "user", "parts": [{"kind": "text", "text": "v03"}]}}, one
    )
    assert await service.handle_tasks_get({"taskId": v03["taskId"]}, one) == v03
    with pytest.raises(JSONRPCException) as old_error:
        service.get_task(v03["taskId"], one)
    assert old_error.value.error.code == TASK_NOT_FOUND


def _forbid_timers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make every anyio timer fail so a test proves a path never polls."""

    def forbidden(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("A2A stream code started a timer")

    monkeypatch.setattr(anyio, "move_on_after", forbidden)
    monkeypatch.setattr(anyio, "sleep", forbidden)


async def _assert_parked(pending: asyncio.Future[Any]) -> None:
    """Give a pending read twenty loop turns, then require that it is still waiting."""
    for _ in range(20):
        await asyncio.sleep(0)
    assert not pending.done()


@pytest.mark.anyio
async def test_local_stream_delivers_events_without_timer_wakeups(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stream the snapshot, artifact, and final status from the subscription without a poll timer."""
    release = asyncio.Event()
    artifact = Artifact(artifact_id="out", parts=(TextPart(text="output"),))

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await release.wait()
        return TaskStatus(state="completed"), (artifact,)

    _forbid_timers(monkeypatch)
    service = A2AService(executor=execute)
    stream = service.send_streaming_message(message("timerless"), caller("alice"))
    snapshot = await anext(stream)
    pending = asyncio.ensure_future(anext(stream))
    await _assert_parked(pending)
    release.set()
    updates = [await asyncio.wait_for(pending, 2), *[event async for event in stream]]

    assert isinstance(snapshot, Task)
    assert [type(event) for event in updates] == [TaskArtifactUpdateEvent, TaskStatusUpdateEvent]
    assert isinstance(updates[0], TaskArtifactUpdateEvent) and updates[0].artifact == artifact
    assert isinstance(updates[1], TaskStatusUpdateEvent) and updates[1].status.state == "completed"
    await service.aclose()


@pytest.mark.anyio
async def test_subscriber_on_second_handle_ends_on_settlement(monkeypatch: pytest.MonkeyPatch) -> None:
    """End a reader on a handle with its own broker when another handle settles the task."""
    release = asyncio.Event()

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await release.wait()
        return TaskStatus(state="completed"), ()

    store = A2ATaskStore()
    one = A2AService(task_store=store, executor=execute)
    two = A2AService(task_store=store)
    who = caller("alice")
    snapshot = await one.send_message(message("shared"), who, options=A2ASendOptions(return_immediately=True))
    _forbid_timers(monkeypatch)
    subscriber = two.subscribe_to_task(snapshot.task_id, who)
    assert (await anext(subscriber)).task_id == snapshot.task_id
    pending = asyncio.ensure_future(anext(subscriber))
    await _assert_parked(pending)
    release.set()
    final = await asyncio.wait_for(pending, 2)

    assert isinstance(final, TaskStatusUpdateEvent)
    assert final.status.state == "completed" and final.final
    assert [event async for event in subscriber] == []
    await one.aclose()
    await two.aclose()


@pytest.mark.anyio
async def test_subscribe_with_empty_replay_skips_frames_of_earlier_messages() -> None:
    """Show a new subscriber only the events of the message running when it subscribed."""
    release = asyncio.Event()

    async def execute(
        incoming: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        if incoming.message_id == "first":
            return TaskStatus(state="input-required"), (Artifact(artifact_id="early", parts=(TextPart(text="a"),)),)
        await release.wait()
        return TaskStatus(state="completed"), (Artifact(artifact_id="late", parts=(TextPart(text="b"),)),)

    service = A2AService(executor=execute)
    who = caller("alice")
    first = await service.send_message(message("first"), who)
    assert first.status.state == "input-required"
    service.stream_broker.close_session(first.task_id)
    await service.send_message(
        message("second", task_id=first.task_id), who, options=A2ASendOptions(return_immediately=True)
    )
    subscriber = service.subscribe_to_task(first.task_id, who)
    snapshot = await anext(subscriber)
    assert isinstance(snapshot, Task) and snapshot.status.state == "working"
    release.set()
    with anyio.fail_after(2):
        updates = [event async for event in subscriber]

    assert [event.artifact.artifact_id for event in updates if isinstance(event, TaskArtifactUpdateEvent)] == ["late"]
    assert [event.status.state for event in updates if isinstance(event, TaskStatusUpdateEvent)] == ["completed"]
    await service.aclose()


@pytest.mark.anyio
async def test_duplicate_send_on_another_loop_waits_for_settlement(monkeypatch: pytest.MonkeyPatch) -> None:
    """Return the settled task to a duplicate send whose job runs on another event loop, without polling."""
    started = threading.Event()
    release = threading.Event()

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        started.set()
        await asyncio.get_running_loop().run_in_executor(None, release.wait)
        return TaskStatus(state="completed"), ()

    service = A2AService(executor=execute)
    who = caller("alice")
    request = message("cross-loop")
    results: list[Task] = []
    worker = threading.Thread(target=lambda: results.append(asyncio.run(service.send_message(request, who))))
    worker.start()
    try:
        assert await asyncio.get_running_loop().run_in_executor(None, started.wait, 2)
        watching = asyncio.Event()
        watch = service.task_store.watch_settlement

        def watch_and_signal(*args: Any) -> None:
            watch(*args)
            watching.set()

        monkeypatch.setattr(service.task_store, "watch_settlement", watch_and_signal)
        _forbid_timers(monkeypatch)
        duplicate = asyncio.ensure_future(service.send_message(request, who))
        await asyncio.wait_for(watching.wait(), 2)
        assert not duplicate.done()
        release.set()
        settled = await asyncio.wait_for(duplicate, 2)
    finally:
        release.set()
        worker.join(2)

    assert settled.status.state == "completed"
    assert results == [settled]


@pytest.mark.anyio
async def test_evicted_task_closes_its_replay_buffer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Release a task's replay buffer when the store expires the task."""
    clock = [1_000_000.0]
    monkeypatch.setattr("vertebra.agent.a2a.tasks.time.time", lambda: clock[0])
    service = A2AService(task_store=A2ATaskStore(ttl_seconds=60))
    who = caller("alice")
    task = await service.send_message(message("expiring"), who)
    assert service.stream_broker.replay_after_checked(task.task_id, "evt-1") is not None
    assert service.stream_broker.replay_after(task.task_id, "")

    clock[0] += 61
    assert service.list_tasks(who).tasks == ()
    assert service.stream_broker.replay_after_checked(task.task_id, "") == []
    assert service.stream_broker.replay_after_checked(task.task_id, "evt-1") is None
    await service.aclose()


@pytest.mark.anyio
async def test_service_close_releases_all_stream_buffers() -> None:
    """Release the replay buffer of every task the service published to when it closes."""
    broker = SseStreamBroker()
    service = A2AService(stream_broker=broker)
    who = caller("alice")
    tasks = [await service.send_message(message(f"m{index}"), who) for index in range(3)]
    assert all(broker.replay_after(task.task_id, "") for task in tasks)

    await service.aclose()
    assert all(broker.replay_after_checked(task.task_id, "evt-1") is None for task in tasks)


@pytest.mark.anyio
async def test_stream_event_is_encoded_once_per_publish(monkeypatch: pytest.MonkeyPatch) -> None:
    """Encode each published event once and hand in-process readers the published event."""
    encoded: list[object] = []
    decoded: list[object] = []
    encode = encode_json_bytes
    decode = decode_json

    def counting_encode(value: Any) -> bytes:
        if isinstance(value, TaskStatusUpdateEvent | TaskArtifactUpdateEvent):
            encoded.append(value)
        return encode(value)

    def counting_decode(value: Any, **kwargs: Any) -> Any:
        if "type" in kwargs:
            decoded.append(value)
        return decode(value, **kwargs)

    monkeypatch.setattr(service_module, "encode_json_bytes", counting_encode)
    monkeypatch.setattr(service_module, "decode_json", counting_decode)
    artifacts = tuple(Artifact(artifact_id=str(index), parts=(TextPart(text="x"),)) for index in range(3))

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        return TaskStatus(state="completed"), artifacts

    service = A2AService(executor=execute)
    with anyio.fail_after(2):
        updates = [event async for event in service.send_streaming_message(message("once"), caller("alice"))][1:]

    assert len(updates) == 4
    assert len(encoded) == 5
    assert all(any(update is event for event in encoded) for update in updates)
    assert decoded == []
    await service.aclose()


def _resolve_all_to(monkeypatch: pytest.MonkeyPatch, address: str) -> list[str]:
    """Answer every DNS lookup with one public address and record the looked-up hosts."""
    lookups: list[str] = []

    def getaddrinfo(host: str, port: int, *_args: Any, **_kwargs: Any) -> list[Any]:
        lookups.append(host)
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port))]

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    return lookups


def _artifact_event(task_id: str, index: int) -> TaskArtifactUpdateEvent:
    return TaskArtifactUpdateEvent(
        task_id=task_id, artifact=Artifact(artifact_id=str(index), parts=(TextPart(text="x"),))
    )


@pytest.mark.anyio
async def test_send_message_returns_before_a_slow_webhook_completes() -> None:
    """Settle the task without waiting for its webhook deliveries."""
    release = asyncio.Event()
    delivered: list[bytes] = []

    async def webhook(method: str, url: str, headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        await release.wait()
        delivered.append(body)
        return HttpResponse(204)

    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=StubRequester(webhook))
    service = A2AService(push_dispatcher=dispatcher)
    config = PushNotificationConfig(url="http://127.0.0.1/hook")
    with anyio.fail_after(2):
        task = await service.send_message(
            message("slow-hook"), caller("alice"), options=A2ASendOptions(push_notification_config=config)
        )
    assert task.status.state == "completed"
    assert delivered == []
    release.set()
    with anyio.fail_after(2):
        await dispatcher.drain()
    assert [decode_json(body)["status"]["state"] for body in delivered] == ["working", "completed"]
    await service.aclose()
    await dispatcher.aclose()


@pytest.mark.anyio
async def test_webhook_events_for_one_task_arrive_in_order() -> None:
    """Deliver each task's events in publish order while other tasks use other shards."""
    received: dict[str, list[str]] = {}

    async def webhook(method: str, url: str, headers: list[tuple[str, str]], content: bytes) -> HttpResponse:
        body = decode_json(content)
        await asyncio.sleep(0.001 * (int(body["artifact"]["artifactId"]) % 3))
        received.setdefault(body["taskId"], []).append(body["artifact"]["artifactId"])
        return HttpResponse(204)

    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=StubRequester(webhook))
    for task_id in ("task-a", "task-b", "task-c"):
        dispatcher.add_config(task_id, PushNotificationConfig(url="http://127.0.0.1/hook"), "owner")
    for index in range(20):
        for task_id in ("task-a", "task-b", "task-c"):
            assert dispatcher.enqueue(task_id, _artifact_event(task_id, index), owner_id="owner")
    with anyio.fail_after(5):
        await dispatcher.drain()
    assert received == {task_id: [str(index) for index in range(20)] for task_id in ("task-a", "task-b", "task-c")}
    await dispatcher.aclose()


@pytest.mark.anyio
async def test_one_owned_client_serves_every_delivery() -> None:
    """Fifty deliveries go out on one keep-alive connection of the dispatcher's own client."""
    async with WireServer(lambda _: WireResponse(status=204)) as server:
        dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True)
        dispatcher.add_config("task", PushNotificationConfig(url=f"{server.url}/hook"), "owner")
        for index in range(50):
            dispatcher.enqueue("task", _artifact_event("task", index), owner_id="owner")
        with anyio.fail_after(5):
            await dispatcher.drain()
        await dispatcher.aclose()
        await server.wait_disconnect()
    assert len(server.requests) == 50
    assert server.connections == 1
    assert {request.target for request in server.requests} == {"/hook"}


@pytest.mark.anyio
async def test_delivery_targets_the_configured_hostname(monkeypatch: pytest.MonkeyPatch) -> None:
    """Send to the configured URL, so the HTTP host and TLS name follow the hostname, not a resolved address."""
    _resolve_all_to(monkeypatch, "93.184.216.34")
    webhook = StubRequester(lambda *_: HttpResponse(204))
    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=webhook)
    for host in ("a.example.test", "b.example.test"):
        dispatcher.add_config("task", PushNotificationConfig(id=host, url=f"https://{host}/hook"), "owner")
    for index in range(3):
        dispatcher.enqueue("task", _artifact_event("task", index), owner_id="owner")
    with anyio.fail_after(5):
        await dispatcher.drain()
    assert (
        sorted(url for _, url, _, _ in webhook.calls)
        == ["https://a.example.test/hook"] * 3 + ["https://b.example.test/hook"] * 3
    )
    assert all("Host" not in dict(headers) for _, _, headers, _ in webhook.calls)
    await dispatcher.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize(("allow_insecure", "delivered"), [(False, 0), (True, 1)])
async def test_push_delivery_refuses_private_address_at_connect(
    monkeypatch: pytest.MonkeyPatch, allow_insecure: bool, delivered: int
) -> None:
    """A DNS answer that turns private after validation never reaches the target with insecure webhooks off."""
    async with WireServer(lambda _: WireResponse(status=204)) as server:
        dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=allow_insecure)
        hook = f"http://127.0.0.1:{server.port}/hook"
        monkeypatch.setattr(
            dispatcher,
            "validate_webhook_url",
            lambda url, **_: ("http", "127.0.0.1", server.port, "/hook", "93.184.216.34"),
        )
        dispatcher.add_config("task", PushNotificationConfig(url=hook), "owner")
        dispatcher.enqueue("task", _artifact_event("task", 0), owner_id="owner")
        with anyio.fail_after(5):
            await dispatcher.drain()
        await dispatcher.aclose()
    assert len(server.requests) == delivered


@pytest.mark.anyio
async def test_push_delivery_does_not_follow_redirects() -> None:
    """A webhook redirect is not followed, so the payload and credentials reach only the configured URL."""
    async with WireServer(
        lambda request: (
            WireResponse(status=307, headers=(("Location", "/elsewhere"),))
            if request.target == "/hook"
            else WireResponse(status=204)
        )
    ) as server:
        dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True)
        dispatcher.add_config("task", PushNotificationConfig(url=f"{server.url}/hook", token="secret"), "owner")
        dispatcher.enqueue("task", _artifact_event("task", 0), owner_id="owner")
        with anyio.fail_after(5):
            await dispatcher.drain()
        await dispatcher.aclose()
    assert [request.target for request in server.requests] == ["/hook"]


@pytest.mark.parametrize("allow_insecure", [False, True])
def test_dispatcher_rejects_injected_client_without_public_policy(allow_insecure: bool) -> None:
    """An injected native client must enforce the public address policy unless insecure webhooks are allowed."""
    if allow_insecure:
        PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=AsyncHttpClient())
        return
    with pytest.raises(ValueError, match="public address policy"):
        PushNotificationDispatcher(http_client=AsyncHttpClient())
    PushNotificationDispatcher(http_client=AsyncHttpClient(address_policy="public"))


def test_dispatcher_rejects_injected_requester_that_cannot_enforce_the_address_policy() -> None:
    """A requester other than ``AsyncHttpClient`` is refused unless insecure webhooks are allowed."""
    requester = StubRequester(lambda *_: HttpResponse(204))
    with pytest.raises(ValueError, match="AsyncHttpClient"):
        PushNotificationDispatcher(http_client=requester)
    PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=requester)


@pytest.mark.anyio
async def test_insecure_webhooks_still_refuse_link_local_addresses_at_connect() -> None:
    """With insecure webhooks the owned client reaches loopback but refuses link-local metadata addresses."""
    async with WireServer(lambda _: WireResponse(status=204)) as server:
        dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True)
        client = dispatcher._client()
        assert (await client.request("POST", f"http://127.0.0.1:{server.port}/hook")).status == 204
        with anyio.fail_after(2):
            for url in ("http://169.254.169.254/latest/meta-data/", "http://[fe80::1]/hook"):
                with pytest.raises(HttpAddressDeniedError):
                    await client.request("POST", url)
        await dispatcher.aclose()
    assert len(server.requests) == 1


@pytest.mark.anyio
async def test_dns_validation_is_cached_for_the_ttl(monkeypatch: pytest.MonkeyPatch) -> None:
    """Resolve a webhook host once per DNS TTL however many events are delivered."""
    lookups = _resolve_all_to(monkeypatch, "93.184.216.34")
    now = [1000.0]
    dispatcher = PushNotificationDispatcher(
        allow_insecure_webhooks=True,
        http_client=StubRequester(lambda *_: HttpResponse(204)),
        dns_ttl_seconds=0.2,
        clock=lambda: now[0],
    )
    dispatcher.add_config("task", PushNotificationConfig(url="https://hooks.example.test/a2a"), "owner")
    for index in range(50):
        dispatcher.enqueue("task", _artifact_event("task", index), owner_id="owner")
    with anyio.fail_after(5):
        await dispatcher.drain()
    assert lookups == ["hooks.example.test"]

    now[0] += 0.25
    dispatcher.enqueue("task", _artifact_event("task", 50), owner_id="owner")
    with anyio.fail_after(5):
        await dispatcher.drain()
    assert lookups == ["hooks.example.test"] * 2
    await dispatcher.aclose()


@pytest.mark.anyio
async def test_full_queue_drops_and_counts() -> None:
    """Drop events beyond max_pending without suspending and count every drop."""
    release = asyncio.Event()

    async def webhook(*_: Any) -> HttpResponse:
        await release.wait()
        return HttpResponse(204)

    dispatcher = PushNotificationDispatcher(
        allow_insecure_webhooks=True, http_client=StubRequester(webhook), max_pending=2
    )
    dispatcher.add_config("task", PushNotificationConfig(url="http://127.0.0.1/hook"), "owner")
    accepted = [dispatcher.enqueue("task", _artifact_event("task", index), owner_id="owner") for index in range(5)]
    assert accepted == [True, True, False, False, False]
    assert dispatcher.dropped == 3
    release.set()
    with anyio.fail_after(2):
        await dispatcher.drain()
    await dispatcher.aclose()


@pytest.mark.anyio
async def test_aclose_drains_then_closes_the_owned_client_only() -> None:
    """Deliver queued events, close the owned client, keep an injected client open, and count abandoned events."""
    async with WireServer(lambda _: WireResponse(status=204)) as server:
        built = PushNotificationDispatcher(allow_insecure_webhooks=True)
        built.add_config("task", PushNotificationConfig(url=f"{server.url}/hook"), "owner")
        built.enqueue("task", _artifact_event("task", 0), owner_id="owner")
        await built.aclose()
        await server.wait_disconnect()
        assert len(server.requests) == 1
        assert not built.enqueue("task", _artifact_event("task", 1), owner_id="owner")

        injected = AsyncHttpClient(trust_env=False)
        shared = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=injected)
        shared.add_config("task", PushNotificationConfig(url=f"{server.url}/hook"), "owner")
        shared.enqueue("task", _artifact_event("task", 2), owner_id="owner")
        await shared.aclose()
        assert len(server.requests) == 2
        assert not injected.closed
        injected.close()

    async def hang(*_: Any) -> HttpResponse:
        await asyncio.Event().wait()
        return HttpResponse(204)

    stuck = PushNotificationDispatcher(allow_insecure_webhooks=True, http_client=StubRequester(hang))
    stuck.add_config("task", PushNotificationConfig(url="http://127.0.0.1/hook"), "owner")
    for index in range(3):
        stuck.enqueue("task", _artifact_event("task", index), owner_id="owner")
    with anyio.fail_after(2):
        await stuck.aclose(timeout=0.05)
    assert stuck.dropped == 2


@pytest.mark.anyio
async def test_duplicate_detection_ignores_metadata_key_order() -> None:
    """Treat a resend whose metadata keys arrive in another order as the same message."""
    service = A2AService()
    who = caller("alice")
    first = await service.send_message(
        message("ordered"), who, options=A2ASendOptions(metadata={"a": 1, "b": {"x": 1, "y": 2}})
    )
    second = await service.send_message(
        message("ordered"), who, options=A2ASendOptions(metadata={"b": {"y": 2, "x": 1}, "a": 1})
    )
    assert second == first
    assert len(service.list_tasks(who).tasks) == 1
    await service.aclose()


async def _settle_at_one_instant(
    _message: Message, _context_id: str | None, _task_id: str
) -> tuple[TaskStatus, tuple[Artifact, ...]]:
    return TaskStatus(state="completed", timestamp="2026-01-01T00:00:00+00:00"), ()


@pytest.mark.anyio
async def test_list_tasks_pages_through_equal_timestamps_without_loss() -> None:
    """Walk tasks sharing one status timestamp page by page, ordered by task id, with none repeated."""
    service = A2AService(executor=_settle_at_one_instant)
    who = caller("alice")
    created = [(await service.send_message(message(f"same-{index}"), who)).task_id for index in range(7)]
    seen: list[str] = []
    token: str | None = None
    for _ in range(4):
        page = service.list_tasks(who, page_size=2, page_token=token)
        assert page.total_size == 7
        seen.extend(task.task_id for task in page.tasks)
        token = page.next_page_token
        if token is None:
            break
    assert seen == sorted(created, reverse=True)
    assert token is None
    await service.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize(("context_id", "expected"), [("ctx-a", 3), ("ctx-b", 2), (None, 5)])
async def test_list_tasks_total_counts_filtered_tasks(context_id: str | None, expected: int) -> None:
    """Report the number of tasks passing the filter, not the number on the page."""
    service = A2AService()
    who = caller("alice")
    for index, context in enumerate(("ctx-a", "ctx-a", "ctx-a", "ctx-b", "ctx-b")):
        await service.send_message(message(f"m{index}", context_id=context), who)
    page = service.list_tasks(who, context_id=context_id, page_size=1)
    assert len(page.tasks) == 1
    assert page.total_size == expected
    await service.aclose()


@pytest.fixture
def a2a_hub(monkeypatch: pytest.MonkeyPatch) -> Any:
    with HubCapture(monkeypatch, service_module) as capture:
        yield capture


def test_close_wire_stream_releases_a_task_id_that_contains_colons(a2a_hub: Any) -> None:
    """Closing a hub stream of a task id with ``:`` stops publishing to it."""
    service = A2AService()
    service.mark_native_mount()
    stream_id = service.open_wire_stream("client:task:7", "alice", "0.3")
    service.close_wire_stream(stream_id)
    assert service._wire_streams == {}
    service.close()


@pytest.mark.anyio
async def test_native_service_with_redis_cache_shares_its_hub_stream_log(
    a2a_hub: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A native A2A service with a Redis ``cache_url`` appends hub stream events to the shared log."""
    from vertebra.agent.core import sse_hub
    from vertebra.cache import AsyncCacheStore

    store = FakeSharedStore()
    monkeypatch.setattr(AsyncCacheStore, "from_sync", staticmethod(lambda _sync: store))
    service = A2AService(A2AConfig(cache_url="redis://127.0.0.1:1"))
    service.mark_native_mount()
    hub = service.hub_broker
    try:
        assert hub is not None
        assert cast("object", hub.shared_store) is store
        stream_id = service.open_wire_stream("task-1", "alice", "0.3")
        hub.publish_event(stream_id, "status-update", b"{}")
        with anyio.fail_after(2):
            while not store.logs:
                await asyncio.sleep(0.005)
        assert list(store.logs) == [f"vtb:sse:log:a2a:{stream_id}"]
    finally:
        await service.aclose()
        for task in sse_hub._RELAY.tasks.values():
            task.cancel()
        sse_hub._RELAY.tasks.clear()


@pytest.mark.anyio
async def test_v03_message_stream_on_hub_publishes_each_event_once_with_hub_ids(a2a_hub: Any) -> None:
    """A native 0.3 message stream attaches to the hub; each task event is one id-assigning publish, the last terminal."""
    from vertebra._vertebra import TopicSubscription

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        return TaskStatus(state="completed"), ()

    service = A2AService(executor=execute)
    service.mark_native_mount()
    body = await service.stream_message_hub(
        {"message": {"messageId": "m1", "role": "user", "parts": [{"kind": "text", "text": "go"}]}}, caller("alice")
    )
    assert type(body) is TopicSubscription
    assert body.topic.startswith("a2a:") and ":0.3:" in body.topic
    assert body.replay == "retained"
    frames: list[dict[str, Any]] = []
    async with asyncio.timeout(5):
        while not any(frame["op"] == "terminal" for frame in frames):
            frames += a2a_hub.frames()
            await asyncio.sleep(0.01)
    publishes = [frame for frame in frames if frame["op"] in {"event", "terminal"}]
    assert {frame["topic"] for frame in publishes} == {body.topic}
    assert all(frame["assign_id"] and frame["id"] == "" for frame in publishes)
    assert publishes[0]["event"] == "status"
    assert decode_json(publishes[-1]["data"])["final"] is True
    attach_ops = [frame for frame in frames if frame["op"] == "configure"]
    assert attach_ops and attach_ops[0]["owner"] == "team:alice"


@pytest.mark.anyio
async def test_wire_stream_pause_publish_and_eviction_close_its_topic(a2a_hub: Any) -> None:
    """An open wire stream receives a pause publish at input-required, and task eviction closes its topic."""
    service = A2AService()
    service.mark_native_mount()
    owner = "team:alice"
    service.task_store.save(Task(task_id="t1", status=TaskStatus(state="working"), owner_id=owner), owner)
    stream_id = service.open_wire_stream("t1", owner, "0.3")
    a2a_hub.frames()
    service._publish_event("t1", TaskStatusUpdateEvent(task_id="t1", status=TaskStatus(state="input-required")))
    (published,) = [frame for frame in a2a_hub.frames() if frame["op"] == "event"]
    assert published["topic"] == f"a2a:{stream_id}"
    assert published["pause"] is True
    service._close_stream("t1")
    assert [frame["op"] for frame in a2a_hub.frames()] == ["close"]


@pytest.mark.anyio
async def test_publish_event_without_wire_streams_sends_nothing_to_the_hub(a2a_hub: Any) -> None:
    """A task with no hub stream attached publishes no hub frame."""
    service = A2AService()
    service.mark_native_mount()
    service._publish_event("t2", TaskStatusUpdateEvent(task_id="t2", status=TaskStatus(state="working")))
    assert a2a_hub.frames() == []


@pytest.mark.anyio
async def test_send_message_completes_under_an_eager_task_factory() -> None:
    """Webhook queueing starts its drainer outside the queue lock, so an eager task factory cannot deadlock it."""

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        return TaskStatus(state="completed"), ()

    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    loop.set_task_factory(asyncio.eager_task_factory)
    try:
        service = A2AService(executor=execute)
        with anyio.fail_after(5):
            task = await service.send_message(message("eager-1"), caller("alice"))
    finally:
        loop.set_task_factory(previous)
    assert task.status.state == "completed"
