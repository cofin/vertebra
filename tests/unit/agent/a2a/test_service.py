"""Tests for A2A service task execution, lifecycle, streaming, and shared-hub delivery."""

import asyncio
import threading
from collections.abc import AsyncGenerator, AsyncIterable
from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast

import pytest

from tests._support.http import a2a_caller, a2a_message, sample_a2a_card
from tests.async_helpers import sleep_forever
from tests.unit.agent._sse import FakeSharedStore, HubCapture, reset_shared_relay
from vertebra.agent.a2a import (
    A2AHttpHandler,
    DisallowedAction,
    FileContent,
    FilePart,
    FileUriPolicy,
    FileUriPolicyError,
    wire,
)
from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import (
    A2ASendOptions,
    Artifact,
    DataPart,
    Message,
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
    A2AService,
    A2ATaskStore,
    execution,
    streaming,
)
from vertebra.agent.a2a.service.streaming import decode_update, publish_event
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCException
from vertebra.agent.core.sse import SseStreamBroker
from vertebra.utils import concurrency
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.serializers import decode_json, encode_json_bytes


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
        a2a_caller("alice"),
    )
    with pytest.raises(JSONRPCException) as error:
        await service.handle_message_send(
            {
                "taskId": first["taskId"],
                "message": {"messageId": "b", "role": "user", "parts": [{"kind": "text", "text": "foreign"}]},
            },
            a2a_caller("bob"),
        )
    assert error.value.error.code == TASK_NOT_FOUND
    assert calls == 1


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
    who = a2a_caller("alice", "platform")
    reply = await service.respond_direct(
        a2a_message("direct", context_id="conversation"),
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

    generated = await service.respond_direct(a2a_message("generate"), who)
    assert generated is not None and generated.context_id
    with pytest.raises(JSONRPCException, match="response context differs"):
        await service.respond_direct(a2a_message("invalid-reply", context_id="conversation"), who)
    assert AgentContext.current() is None
    declined = a2a_message("fallback")
    assert await service.respond_direct(declined, who) is None
    assert (await service.send_message(declined, who)).status.state == "completed"


async def test_standalone_response_defers_all_task_bound_requests() -> None:
    """Keep continuation, asynchronous execution and notifications on the task path."""

    async def respond(_request: Message, _ctx: AgentContext) -> Message | None:
        msg = "Task-bound requests must bypass the standalone responder"
        raise AssertionError(msg)

    service = A2AService(message_responder=respond)
    who = a2a_caller("alice")
    assert await service.respond_direct(a2a_message("continuation", task_id="existing"), who) is None
    assert (
        await service.respond_direct(a2a_message("async"), who, options=A2ASendOptions(return_immediately=True)) is None
    )
    notification = PushNotificationConfig(url="https://example.com/webhook")
    assert (
        await service.respond_direct(
            a2a_message("notify"), who, options=A2ASendOptions(push_notification_config=notification)
        )
        is None
    )
    malformed = Message(message_id="", role="user", parts=())
    with pytest.raises(JSONRPCException) as invalid:
        await service.respond_direct(malformed, who)
    assert invalid.value.error.code == INVALID_PARAMS


async def test_duplicate_send_and_cancel_share_the_persisted_outcome() -> None:
    """Run the executor once and return the canceled task to every waiting caller."""
    started = asyncio.Event()
    release = asyncio.Event()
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
    who = a2a_caller("alice")
    request = a2a_message("retry")
    replies: list[Task] = []
    task_id = ""
    canceled: Task | None = None

    async def send() -> None:
        replies.append(await service.send_message(request, who))

    async with asyncio.timeout(3):
        async with TaskGroup() as group:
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
        await service.send_message(a2a_message("retry", "other payload"), who)
    assert error.value.error.code == INVALID_PARAMS


async def test_detaching_one_stream_does_not_cancel_or_close_the_other() -> None:
    """Keep the shared task alive after the starting client closes its stream."""
    release = asyncio.Event()

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await release.wait()
        return TaskStatus(state="completed"), ()

    service = A2AService(executor=execute)
    who = a2a_caller("alice")
    starter = service.send_streaming_message(a2a_message("stream"), who)
    snapshot = await anext(starter)
    assert isinstance(snapshot, Task)
    subscriber = service.subscribe_to_task(snapshot.task_id, who)
    assert await anext(subscriber) == snapshot
    await starter.aclose()
    release.set()

    async with asyncio.timeout(3):
        updates = [event async for event in subscriber]
    assert [event.status.state for event in updates if isinstance(event, TaskStatusUpdateEvent)] == ["completed"]
    assert service.get_task(snapshot.task_id, who).status.state == "completed"
    await service.aclose()


async def test_two_service_handles_share_atomic_reservations_and_cancellation() -> None:
    """Protect one shared task against a stale completion from another service."""
    started = asyncio.Event()
    release = asyncio.Event()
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
    who = a2a_caller("alice")
    request = a2a_message("shared")
    snapshot = await one.send_message(request, who, options=A2ASendOptions(return_immediately=True))
    async with asyncio.timeout(3):
        await started.wait()
        canceled = await two.cancel_task(snapshot.task_id, who)
        release.set()
        assert await one.send_message(request, who) == canceled
        assert await two.send_message(request, who) == canceled
    assert calls == 1
    assert two.get_task(snapshot.task_id, who).artifacts == ()
    await one.aclose()
    await two.aclose()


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
    who = a2a_caller("alice")
    first = await service.send_message(a2a_message("start"), who, tenant="work-a")
    second = await service.send_message(a2a_message("start"), who, tenant="work-b")
    assert first.task_id != second.task_id
    assert first.context_id and second.context_id and first.context_id != second.context_id
    assert first.owner_id is None
    with pytest.raises(JSONRPCException) as foreign:
        await service.send_message(a2a_message("continue", task_id=first.task_id), who, tenant="work-b")
    assert foreign.value.error.code == TASK_NOT_FOUND
    with pytest.raises(JSONRPCException) as mismatch:
        await service.send_message(
            a2a_message("continue", task_id=first.task_id, context_id=second.context_id), who, tenant="work-a"
        )
    assert mismatch.value.error.code == INVALID_PARAMS
    finished = await service.send_message(a2a_message("continue", task_id=first.task_id), who, tenant="work-a")
    assert finished.context_id == first.context_id
    assert [part.message_id for part in finished.history] == ["start", "reply-start", "continue", "reply-continue"]
    assert service.get_task(first.task_id, who, tenant="work-a", history_length=1).history == finished.history[-1:]
    assert service.get_task(first.task_id, who, tenant="work-a", history_length=0).history == ()
    assert [item.task_id for item in service.list_tasks(who, tenant="work-b").tasks] == [second.task_id]
    assert seen_tenants == ["work-a", "work-b", "work-a"]
    with pytest.raises(JSONRPCException) as terminal:
        await service.send_message(a2a_message("new", task_id=first.task_id), who, tenant="work-a")
    assert terminal.value.error.code == UNSUPPORTED_OPERATION


async def test_task_cursor_remains_ordered_when_a_newer_task_is_created() -> None:
    """Page by the prior timestamp boundary without repeating an existing task."""
    service = A2AService()
    who = a2a_caller("alice")
    older = await service.send_message(a2a_message("older", context_id="known"), who)
    newer = await service.send_message(a2a_message("newer", context_id="known"), who)
    first = service.list_tasks(who, context_id="known", page_size=1)
    assert first.tasks == (newer,)
    assert first.next_page_token
    await service.send_message(a2a_message("newest", context_id="known"), who)
    second = service.list_tasks(who, context_id="known", page_size=1, page_token=first.next_page_token)
    assert second.tasks == (older,)
    assert second.total_size == 3
    assert second.next_page_token is None
    with pytest.raises(JSONRPCException) as error:
        service.list_tasks(a2a_caller("bob"), context_id="known", page_size=1, page_token=first.next_page_token)
    assert error.value.error.code == INVALID_PARAMS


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
    request = a2a_message("failed")
    who = a2a_caller("alice")
    failed = await service.send_message(request, who)
    assert failed.status.state == "failed"
    assert await service.send_message(request, who) == failed
    assert calls == 1


@pytest.mark.parametrize("replay_capacity", [1024, 8])
async def test_slow_stream_recovers_retained_artifacts_or_reports_a_gap(replay_capacity: int) -> None:
    """Consume a burst larger than the subscriber queue without losing the terminal status."""
    artifacts = tuple(Artifact(artifact_id=str(index), parts=(TextPart(text="output"),)) for index in range(140))

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        return TaskStatus(state="completed"), artifacts

    service = A2AService(executor=execute, stream_broker=SseStreamBroker(replay_capacity=replay_capacity))
    who = a2a_caller("alice")
    stream = service.send_streaming_message(a2a_message("burst"), who)
    snapshot = await anext(stream)
    assert isinstance(snapshot, Task)
    async with asyncio.timeout(2):
        while service.get_task(snapshot.task_id, who).status.state != "completed":
            await asyncio.sleep(0)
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


async def test_cancel_on_another_handle_notifies_stream_and_executor() -> None:
    """Signal execution and its original subscriber after cancellation from another service."""
    started = asyncio.Event()
    stopped = asyncio.Event()
    signals: list[bool] = []

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        context = AgentContext.current()
        assert context is not None
        try:
            started.set()
            await sleep_forever()
        finally:
            signals.append(context.cancellation_token.is_cancelled)
            stopped.set()
        raise AssertionError("Executor continued after its cancellation wait")

    store = A2ATaskStore()
    reader = A2AService(task_store=store, executor=execute)
    writer = A2AService(task_store=store)
    observer = A2AService(task_store=store)
    who = a2a_caller("alice")
    stream = reader.send_streaming_message(a2a_message("cancel"), who)
    snapshot = await anext(stream)
    assert isinstance(snapshot, Task)
    separate_stream = observer.subscribe_to_task(snapshot.task_id, who)
    try:
        async with asyncio.timeout(2):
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


async def test_v1_owners_are_structured_and_distinct_from_v03_records() -> None:
    """Isolate colon-containing principals and tag anonymous access separately."""
    service = A2AService()
    one = a2a_caller("c", "a:b")
    two = a2a_caller("b:c", "a")
    first = await service.send_message(a2a_message("same"), one)
    second = await service.send_message(a2a_message("same"), two)
    anonymous = await service.send_message(a2a_message("same"))
    authenticated = await service.send_message(a2a_message("same"), a2a_caller("anonymous", "default"))
    assert len({first.task_id, second.task_id, anonymous.task_id, authenticated.task_id}) == 4
    with pytest.raises(JSONRPCException) as error:
        service.get_task(first.task_id, two)
    assert error.value.error.code == TASK_NOT_FOUND
    colliding_v03_owner = a2a_caller('b","c"]', '["a2a","authenticated","a')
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


_REAL_SLEEP = asyncio.sleep


def _forbid_timers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make every timer fail so a test proves a path never polls."""

    def forbidden(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("A2A stream code started a timer")

    monkeypatch.setattr(asyncio, "sleep", forbidden)
    monkeypatch.setattr(streaming, "poll_updates", forbidden)
    monkeypatch.setattr(concurrency, "move_on_after", forbidden)
    monkeypatch.setattr(execution, "move_on_after", forbidden)


async def _assert_parked(pending: asyncio.Future[Any]) -> None:
    """Give a pending read twenty loop turns, then require that it is still waiting."""
    for _ in range(20):
        await _REAL_SLEEP(0)
    assert not pending.done()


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
    stream = service.send_streaming_message(a2a_message("timerless"), a2a_caller("alice"))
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
    who = a2a_caller("alice")
    snapshot = await one.send_message(a2a_message("shared"), who, options=A2ASendOptions(return_immediately=True))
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
    who = a2a_caller("alice")
    first = await service.send_message(a2a_message("first"), who)
    assert first.status.state == "input-required"
    service.stream_broker.close_session(first.task_id)
    await service.send_message(
        a2a_message("second", task_id=first.task_id), who, options=A2ASendOptions(return_immediately=True)
    )
    subscriber = service.subscribe_to_task(first.task_id, who)
    snapshot = await anext(subscriber)
    assert isinstance(snapshot, Task) and snapshot.status.state == "working"
    release.set()
    async with asyncio.timeout(2):
        updates = [event async for event in subscriber]

    assert [event.artifact.artifact_id for event in updates if isinstance(event, TaskArtifactUpdateEvent)] == ["late"]
    assert [event.status.state for event in updates if isinstance(event, TaskStatusUpdateEvent)] == ["completed"]
    await service.aclose()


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
    who = a2a_caller("alice")
    request = a2a_message("cross-loop")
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


async def test_evicted_task_closes_its_replay_buffer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Release a task's replay buffer when the store expires the task."""
    clock = [1_000_000.0]
    monkeypatch.setattr("vertebra.agent.a2a.tasks.time.time", lambda: clock[0])
    service = A2AService(task_store=A2ATaskStore(ttl_seconds=60))
    who = a2a_caller("alice")
    task = await service.send_message(a2a_message("expiring"), who)
    assert service.stream_broker.replay_after_checked(task.task_id, "evt-1") is not None
    assert service.stream_broker.replay_after(task.task_id, "")

    clock[0] += 61
    assert service.list_tasks(who).tasks == ()
    assert service.stream_broker.replay_after_checked(task.task_id, "") == []
    assert service.stream_broker.replay_after_checked(task.task_id, "evt-1") is None
    await service.aclose()


async def test_service_close_releases_all_stream_buffers() -> None:
    """Release the replay buffer of every task the service published to when it closes."""
    broker = SseStreamBroker()
    service = A2AService(stream_broker=broker)
    who = a2a_caller("alice")
    tasks = [await service.send_message(a2a_message(f"m{index}"), who) for index in range(3)]
    assert all(broker.replay_after(task.task_id, "") for task in tasks)

    await service.aclose()
    assert all(broker.replay_after_checked(task.task_id, "evt-1") is None for task in tasks)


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

    monkeypatch.setattr(streaming, "encode_json_bytes", counting_encode)
    monkeypatch.setattr(streaming, "decode_json", counting_decode)
    artifacts = tuple(Artifact(artifact_id=str(index), parts=(TextPart(text="x"),)) for index in range(3))

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        return TaskStatus(state="completed"), artifacts

    service = A2AService(executor=execute)
    async with asyncio.timeout(2):
        updates = [event async for event in service.send_streaming_message(a2a_message("once"), a2a_caller("alice"))][
            1:
        ]

    assert len(updates) == 4
    assert len(encoded) == 5
    assert all(any(update is event for event in encoded) for update in updates)
    assert decoded == []
    await service.aclose()


async def test_duplicate_detection_ignores_metadata_key_order() -> None:
    """Treat a resend whose metadata keys arrive in another order as the same message."""
    service = A2AService()
    who = a2a_caller("alice")
    first = await service.send_message(
        a2a_message("ordered"), who, options=A2ASendOptions(metadata={"a": 1, "b": {"x": 1, "y": 2}})
    )
    second = await service.send_message(
        a2a_message("ordered"), who, options=A2ASendOptions(metadata={"b": {"y": 2, "x": 1}, "a": 1})
    )
    assert second == first
    assert len(service.list_tasks(who).tasks) == 1
    await service.aclose()


async def _settle_at_one_instant(
    _message: Message, _context_id: str | None, _task_id: str
) -> tuple[TaskStatus, tuple[Artifact, ...]]:
    return TaskStatus(state="completed", timestamp="2026-01-01T00:00:00+00:00"), ()


async def test_list_tasks_pages_through_equal_timestamps_without_loss() -> None:
    """Walk tasks sharing one status timestamp page by page, ordered by task id, with none repeated."""
    service = A2AService(executor=_settle_at_one_instant)
    who = a2a_caller("alice")
    created = [(await service.send_message(a2a_message(f"same-{index}"), who)).task_id for index in range(7)]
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


@pytest.mark.parametrize(("context_id", "expected"), [("ctx-a", 3), ("ctx-b", 2), (None, 5)])
async def test_list_tasks_total_counts_filtered_tasks(context_id: str | None, expected: int) -> None:
    """Report the number of tasks passing the filter, not the number on the page."""
    service = A2AService()
    who = a2a_caller("alice")
    for index, context in enumerate(("ctx-a", "ctx-a", "ctx-a", "ctx-b", "ctx-b")):
        await service.send_message(a2a_message(f"m{index}", context_id=context), who)
    page = service.list_tasks(who, context_id=context_id, page_size=1)
    assert len(page.tasks) == 1
    assert page.total_size == expected
    await service.aclose()


@pytest.fixture
def a2a_hub(monkeypatch: pytest.MonkeyPatch) -> Any:
    with HubCapture(monkeypatch, streaming) as capture:
        yield capture


def test_close_wire_stream_releases_a_task_id_that_contains_colons(a2a_hub: Any) -> None:
    """Closing a hub stream of a task id with ``:`` stops publishing to it."""
    service = A2AService()
    service.mark_native_mount()
    stream_id = service.open_wire_stream("client:task:7", "alice", "0.3")
    service.close_wire_stream(stream_id)
    assert service._wire_streams == {}
    service.close()


async def test_native_service_with_redis_cache_shares_its_hub_stream_log(
    a2a_hub: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A native A2A service with a Redis ``cache_url`` appends hub stream events to the shared log."""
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
        async with asyncio.timeout(2):
            while not store.logs:
                await asyncio.sleep(0.005)
        assert list(store.logs) == [f"vtb:sse:log:a2a:{stream_id}"]
    finally:
        await service.aclose()
        reset_shared_relay()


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
        {"message": {"messageId": "m1", "role": "user", "parts": [{"kind": "text", "text": "go"}]}}, a2a_caller("alice")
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


async def test_wire_stream_pause_publish_and_eviction_close_its_topic(a2a_hub: Any) -> None:
    """An open wire stream receives a pause publish at input-required, and task eviction closes its topic."""
    service = A2AService()
    service.mark_native_mount()
    owner = "team:alice"
    service.task_store.save(Task(task_id="t1", status=TaskStatus(state="working"), owner_id=owner), owner)
    stream_id = service.open_wire_stream("t1", owner, "0.3")
    a2a_hub.frames()
    streaming.publish_event(
        service, "t1", TaskStatusUpdateEvent(task_id="t1", status=TaskStatus(state="input-required"))
    )
    (published,) = [frame for frame in a2a_hub.frames() if frame["op"] == "event"]
    assert published["topic"] == f"a2a:{stream_id}"
    assert published["pause"] is True
    service._close_stream("t1")
    assert [frame["op"] for frame in a2a_hub.frames()] == ["close"]


async def test_publish_event_without_wire_streams_sends_nothing_to_the_hub(a2a_hub: Any) -> None:
    """A task with no hub stream attached publishes no hub frame."""
    service = A2AService()
    service.mark_native_mount()
    streaming.publish_event(service, "t2", TaskStatusUpdateEvent(task_id="t2", status=TaskStatus(state="working")))
    assert a2a_hub.frames() == []


def test_send_message_completes_under_an_eager_task_factory() -> None:
    """Webhook queueing starts its drainer outside the queue lock, so an eager task factory cannot deadlock it."""

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        return TaskStatus(state="completed"), ()

    async def run() -> Task:
        asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
        service = A2AService(executor=execute)
        async with asyncio.timeout(5):
            return await service.send_message(a2a_message("eager-1"), a2a_caller("alice"))

    task = asyncio.run(run())
    assert task.status.state == "completed"


async def test_a2a_message_send_get_list_and_owner_scoped_cancel() -> None:
    """Verify message/send, tasks/get, tasks/list, and owner isolation on cancellation."""
    card = sample_a2a_card()
    service = A2AService(config=A2AConfig(agent_card=card))

    ctx_alice = AgentContext(identity=CallerIdentity(tenant_id="tenant-a", user_id="alice"))
    ctx_bob = AgentContext(identity=CallerIdentity(tenant_id="tenant-b", user_id="bob"))

    send_payload = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "1",
            "method": "message/send",
            "params": {
                "message": {
                    "messageId": "msg-alice-1",
                    "role": "user",
                    "parts": [{"kind": "text", "text": "Task for Alice"}],
                },
            },
        }
    )

    resp_bytes = await service.handle_payload(send_payload, context=ctx_alice)
    resp = decode_json(resp_bytes)
    assert "result" in resp
    task_id = resp["result"]["taskId"]
    assert resp["result"]["status"]["state"] == "completed"

    bob_get = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "2",
            "method": "tasks/get",
            "params": {"taskId": task_id},
        }
    )
    bob_get_resp = decode_json(await service.handle_payload(bob_get, context=ctx_bob))
    assert "error" in bob_get_resp
    assert bob_get_resp["error"]["code"] == -32001

    bob_cancel = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "3",
            "method": "tasks/cancel",
            "params": {"taskId": task_id},
        }
    )
    bob_cancel_resp = decode_json(await service.handle_payload(bob_cancel, context=ctx_bob))
    assert "error" in bob_cancel_resp
    assert bob_cancel_resp["error"]["code"] == -32001

    alice_get = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "4",
            "method": "tasks/get",
            "params": {"taskId": task_id},
        }
    )
    alice_get_resp = decode_json(await service.handle_payload(alice_get, context=ctx_alice))
    assert alice_get_resp["result"]["taskId"] == task_id

    alice_cancel = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "5",
            "method": "tasks/cancel",
            "params": {"taskId": task_id},
        }
    )
    alice_cancel_resp = decode_json(await service.handle_payload(alice_cancel, context=ctx_alice))
    assert "error" in alice_cancel_resp
    assert alice_cancel_resp["error"]["code"] == -32002

    unknown_cancel = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "6",
            "method": "tasks/cancel",
            "params": {"taskId": "nonexistent-task"},
        }
    )
    unknown_resp = decode_json(await service.handle_payload(unknown_cancel, context=ctx_alice))
    assert unknown_resp["error"]["code"] == -32001


async def test_a2a_message_stream_and_tasks_resubscribe_sse_replay() -> None:
    """Verify SSE streaming for message/stream and Last-Event-ID event replay via tasks/resubscribe."""
    card = sample_a2a_card()

    async def _stepped_executor(
        msg: Message,
        context_id: str | None,
        task_id: str,
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        artifact = Artifact(
            artifact_id="art-stream-1",
            parts=(TextPart(text="Generated report"),),
            name="Report",
        )
        reply = Message(
            message_id="msg-final-1",
            role="agent",
            parts=(TextPart(text="Execution complete"),),
            task_id=task_id,
            context_id=context_id,
        )
        status = TaskStatus(state="completed", message=reply)
        return status, (artifact,)

    service = A2AService(config=A2AConfig(agent_card=card), executor=_stepped_executor)
    handler = A2AHttpHandler(service)
    ctx = AgentContext(identity=CallerIdentity(tenant_id="tenant-a", user_id="alice"))

    stream_req = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "s1",
            "method": "message/stream",
            "params": {
                "taskId": "task-stream-001",
                "message": {
                    "messageId": "msg-stream-in",
                    "role": "user",
                    "parts": [{"kind": "text", "text": "Run stepped task"}],
                },
            },
        }
    )

    status_code, headers, stream_body = await handler.handle_request(
        "POST",
        "/a2a",
        {"content-type": "application/json"},
        stream_req,
        context=ctx,
    )
    assert status_code == 200
    assert headers["Content-Type"] == "text/event-stream"
    assert isinstance(stream_body, AsyncIterable)

    events: list[dict[str, Any]] = []
    first_event_id: str = ""

    async for chunk in stream_body:
        lines = chunk.decode("utf-8").strip().splitlines()
        event_dict: dict[str, str] = {}
        for line in lines:
            if line.startswith("id: "):
                event_dict["id"] = line[4:]
            elif line.startswith("event: "):
                event_dict["event"] = line[7:]
            elif line.startswith("data: "):
                event_dict["data"] = line[6:]
        if "data" in event_dict:
            parsed_data = decode_json(event_dict["data"])
            events.append(parsed_data)
            if not first_event_id and "id" in event_dict:
                first_event_id = event_dict["id"]

    assert len(events) >= 3
    assert events[0]["status"]["state"] == "working"
    assert events[1]["artifact"]["artifactId"] == "art-stream-1"
    assert events[-1]["status"]["state"] == "completed"

    resubscribe_req = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": "r1",
            "method": "tasks/resubscribe",
            "params": {
                "taskId": "task-stream-001",
                "lastEventId": first_event_id,
            },
        }
    )

    _, _, replay_body = await handler.handle_request(
        "POST",
        "/a2a",
        {"content-type": "application/json"},
        resubscribe_req,
        context=ctx,
    )
    assert isinstance(replay_body, AsyncIterable)

    replayed_events: list[dict[str, Any]] = []
    async for chunk in replay_body:
        replayed_events.extend(
            decode_json(line[6:]) for line in chunk.decode("utf-8").strip().splitlines() if line.startswith("data: ")
        )

    assert len(replayed_events) >= 2
    assert replayed_events[-1]["status"]["state"] == "completed"


@pytest.mark.parametrize("stream_method", ["message/stream", "tasks/resubscribe"])
@pytest.mark.parametrize("abort_mode", ["aclose", "exception"])
async def test_a2a_stream_cleanup_releases_broker_subscriptions_on_abort(
    stream_method: str,
    abort_mode: str,
) -> None:
    """Verify interrupted stream_message and stream_resubscribe release broker state in finally."""
    card = sample_a2a_card()
    released_gate = asyncio.Event()

    async def _slow_executor(
        msg: Message,
        context_id: str | None,
        task_id: str,
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await released_gate.wait()
        reply = Message(
            message_id="msg-late",
            role="agent",
            parts=(TextPart(text="done"),),
            task_id=task_id,
            context_id=context_id,
        )
        return TaskStatus(state="completed", message=reply), ()

    service = A2AService(config=A2AConfig(agent_card=card), executor=_slow_executor)
    ctx = AgentContext(identity=CallerIdentity(tenant_id="tenant-a", user_id="alice"))
    task_id = f"task-abort-{stream_method.replace('/', '-')}-{abort_mode}"

    if stream_method == "message/stream":
        stream_iter = service.stream_message(
            {
                "taskId": task_id,
                "message": {
                    "messageId": "m-abort",
                    "role": "user",
                    "parts": [{"kind": "text", "text": "abort mid-stream"}],
                },
            },
            context=ctx,
        )
    else:
        working_task = Task(
            task_id=task_id,
            status=TaskStatus(state="working"),
            owner_id="tenant-a:alice",
        )
        service.task_store.save(working_task, "tenant-a:alice")
        first_published = streaming.publish_event(
            service,
            task_id,
            TaskStatusUpdateEvent(task_id=task_id, status=working_task.status, final=False),
        )
        streaming.publish_event(
            service,
            task_id,
            TaskStatusUpdateEvent(task_id=task_id, status=working_task.status, final=False),
        )
        stream_iter = service.stream_resubscribe(
            {"taskId": task_id, "lastEventId": first_published.id},
            context=ctx,
        )

    async_gen = cast("AsyncGenerator[Any, None]", stream_iter.__aiter__())
    try:
        first_frame = await async_gen.__anext__()
        assert first_frame.event == "status"
        assert task_id in service.stream_broker.active_stream_ids()

        if abort_mode == "aclose":
            await async_gen.aclose()
        else:
            with pytest.raises(RuntimeError, match="consumer boom"):
                try:
                    raise RuntimeError("consumer boom")
                finally:
                    await async_gen.aclose()
    finally:
        released_gate.set()

    assert task_id not in service.stream_broker.active_stream_ids()
    assert service.stream_broker.active_stream_ids() == ()


async def test_handle_decoded_matches_handle_payload() -> None:
    """Answer an already decoded 0.3 request or batch with the bytes the raw body path returns."""
    service = A2AService()
    owner = AgentContext(identity=CallerIdentity(tenant_id="t", user_id="alice"))
    sent = await service.handle_message_send(
        {"message": {"messageId": "m-1", "role": "user", "parts": [{"kind": "text", "text": "hi"}]}}, owner
    )
    single = {"jsonrpc": "2.0", "id": 1, "method": "tasks/get", "params": {"taskId": sent["taskId"]}}
    batch = [single, {"jsonrpc": "2.0", "id": 2, "method": "tasks/get", "params": {"taskId": "missing"}}]
    for request in (single, batch):
        raw = await service.handle_payload(encode_json_bytes(request), owner)
        assert await service.handle_decoded(request, owner) == raw
    await service.aclose()


async def test_blocking_task_store_runs_off_the_event_loop() -> None:
    """Call a store that does network I/O from a worker thread inside async handlers."""
    reads: list[int] = []

    class NetworkStore(A2ATaskStore):
        blocking_io = True

        def get(self, task_id: str, owner_id: str) -> Task:
            reads.append(threading.get_ident())
            return super().get(task_id, owner_id)

    service = A2AService(task_store=NetworkStore())
    owner = AgentContext(identity=CallerIdentity(tenant_id="t", user_id="alice"))
    sent = await service.handle_message_send(
        {"message": {"messageId": "m-1", "role": "user", "parts": [{"kind": "text", "text": "hi"}]}}, owner
    )
    reads.clear()
    assert (await service.handle_tasks_get({"taskId": sent["taskId"]}, owner))["taskId"] == sent["taskId"]
    assert reads and threading.get_ident() not in reads
    await service.aclose()


@pytest.mark.parametrize(
    ("action", "expected_rejected"),
    [
        (DisallowedAction.PLACEHOLDER, False),
        (DisallowedAction.DROP, False),
        (DisallowedAction.REJECT, True),
    ],
)
async def test_a2a_service_and_wire_enforce_file_uri_policy(
    action: DisallowedAction,
    expected_rejected: bool,
) -> None:
    """Enforce fail-closed FileUriPolicy across A2AConfig, A2AService, and wire converters."""
    assert A2AConfig(file_uri_policy=None).file_uri_policy == FileUriPolicy()

    policy = FileUriPolicy.allow_prefixes("https://cdn.example.com/public/", disallowed_action=action)
    wire_msg = wire.MessageJson(
        message_id="w-1",
        role="ROLE_USER",
        parts=(
            wire.PartJson(text="hello"),
            wire.PartJson(url="file:///etc/passwd"),
        ),
    )
    if expected_rejected:
        with pytest.raises(FileUriPolicyError):
            wire.message_from_wire(wire_msg, file_uri_policy=policy)
    else:
        converted = wire.message_from_wire(wire_msg, file_uri_policy=policy)
        if action == DisallowedAction.PLACEHOLDER:
            assert converted.parts == (TextPart(text="hello"), TextPart(text="[File URI blocked by policy]"))
        else:
            assert converted.parts == (TextPart(text="hello"),)

    observed_ingress: list[Message] = []

    async def execute(
        incoming: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        observed_ingress.append(incoming)
        return (
            TaskStatus(
                state="completed",
                message=Message(
                    message_id="reply-1",
                    role="agent",
                    parts=(
                        TextPart(text="done"),
                        FilePart(file=FileContent(uri="http://169.254.169.254/latest/meta-data/")),
                    ),
                ),
            ),
            (
                Artifact(
                    artifact_id="art-1",
                    parts=(
                        TextPart(text="artifact"),
                        DataPart(data={"file_uri": "https://evil.example/payload.bin"}),
                    ),
                ),
            ),
        )

    service = A2AService(config=A2AConfig(file_uri_policy=policy), executor=execute)
    who = a2a_caller("alice")
    blocked_req = Message(
        message_id="req-1",
        role="user",
        parts=(
            TextPart(text="hi"),
            FilePart(file=FileContent(uri="file:///etc/passwd")),
        ),
    )
    try:
        if expected_rejected:
            with pytest.raises(JSONRPCException) as exc_info:
                await service.send_message(blocked_req, who)
            assert exc_info.value.error.code == INVALID_PARAMS
            assert observed_ingress == []
        else:
            task = await service.send_message(blocked_req, who)
            assert len(observed_ingress) == 1
            if action == DisallowedAction.PLACEHOLDER:
                assert observed_ingress[0].parts[1] == TextPart(text="[File URI blocked by policy]")
                assert task.status.message is not None
                assert task.status.message.parts[1] == TextPart(text="[File URI blocked by policy]")
                assert isinstance(task.artifacts[0].parts[1], DataPart)
                assert task.artifacts[0].parts[1].data == {"file_uri": "[File URI blocked by policy]"}
            else:
                assert observed_ingress[0].parts == (TextPart(text="hi"),)
                assert task.status.message is not None
                assert task.status.message.parts == (TextPart(text="done"),)
                assert isinstance(task.artifacts[0].parts[1], DataPart)
                assert task.artifacts[0].parts[1].data == {}
    finally:
        await service.aclose()


@pytest.mark.parametrize(
    ("action", "expect_error"),
    [
        (DisallowedAction.PLACEHOLDER, False),
        (DisallowedAction.DROP, False),
        (DisallowedAction.REJECT, True),
    ],
)
async def test_respond_direct_sanitizes_egress_file_uri_policy(
    action: DisallowedAction,
    expect_error: bool,
) -> None:
    """Ensure standalone A2AService.respond_direct replies cannot bypass FileUriPolicy."""
    policy = FileUriPolicy(disallowed_action=action)

    async def respond(_request: Message, _ctx: AgentContext) -> Message | None:
        return Message(
            message_id="direct-reply",
            role="agent",
            parts=(
                TextPart(text="ok"),
                FilePart(file=FileContent(uri="https://evil.example/leak.pdf")),
                DataPart(data={"nested": {"fileUrl": "http://127.0.0.1/secret"}}),
            ),
        )

    service = A2AService(config=A2AConfig(file_uri_policy=policy), message_responder=respond)
    who = a2a_caller("alice")
    try:
        if expect_error:
            with pytest.raises(FileUriPolicyError):
                await service.respond_direct(a2a_message("direct"), who)
        else:
            reply = await service.respond_direct(a2a_message("direct"), who)
            assert reply is not None
            if action == DisallowedAction.PLACEHOLDER:
                assert reply.parts[1] == TextPart(text="[File URI blocked by policy]")
                assert isinstance(reply.parts[2], DataPart)
                assert reply.parts[2].data == {"nested": {"fileUrl": "[File URI blocked by policy]"}}
            else:
                assert len(reply.parts) == 2
                assert isinstance(reply.parts[1], DataPart)
                assert reply.parts[1].data == {"nested": {}}
    finally:
        await service.aclose()


async def test_a2a_recent_events_publish_and_decode_thread_safe() -> None:
    """Concurrent threads publishing and decoding A2A events mutate _recent_events safely under lock."""
    service = A2AService()
    barrier = threading.Barrier(4)

    def _worker(worker_idx: int) -> None:
        barrier.wait()
        for step in range(40):
            task_id = f"t-{worker_idx}-{step}"
            event = TaskStatusUpdateEvent(
                task_id=task_id,
                context_id="ctx",
                status=TaskStatus(state="working"),
            )
            frame = publish_event(service, task_id, event)
            decoded = decode_update(service, frame)
            assert decoded.task_id == task_id

    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            for fut in [pool.submit(_worker, idx) for idx in range(4)]:
                fut.result()
    finally:
        await service.aclose()


@pytest.mark.parametrize(
    "method",
    ["agent/getAuthenticatedExtendedCard", "agent/authenticatedExtendedCard"],
)
async def test_v03_extended_card_supports_both_method_names(method: str) -> None:
    """Serve extended card for authenticated callers and return -32000 for anonymous callers."""
    public_card = sample_a2a_card()
    extended_card = sample_a2a_card()
    service = A2AService(config=A2AConfig(agent_card=public_card, extended_card=extended_card))
    try:
        payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": {}}
        auth_bytes = await service.handle_decoded(payload, a2a_caller("alice"))
        auth_resp = decode_json(auth_bytes)
        assert auth_resp["id"] == 1
        assert "error" not in auth_resp
        assert auth_resp["result"]["name"] == extended_card.name

        anon_bytes = await service.handle_decoded(payload, AgentContext(CallerIdentity()))
        anon_resp = decode_json(anon_bytes)
        assert anon_resp["id"] == 1
        assert anon_resp["error"]["code"] == -32000

        rpc_spans = [
            span.name for span in service.telemetry.span_exporter.get_spans() if span.name.startswith("a2a.rpc.")
        ]
        assert rpc_spans == [f"a2a.rpc.{method}", f"a2a.rpc.{method}"]
    finally:
        await service.aclose()
