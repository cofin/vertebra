"""Tests for task execution shared by the A2A transport bindings."""

import anyio
import httpx
import pytest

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
async def test_legacy_foreign_continuation_cannot_write_or_execute() -> None:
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
    captured: list[httpx.Request] = []

    def webhook(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(204)

    dispatcher = PushNotificationDispatcher(allow_insecure_webhooks=True, transport=httpx.MockTransport(webhook))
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
    assert [request.content for request in captured] == [b"working", b"completed"]
    assert all(request.headers["Authorization"] == "Basic dXNlcjpwYXNz" for request in captured)
    assert all(request.headers["Content-Type"] == "application/a2a+json" for request in captured)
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


def test_modern_binding_requires_atomic_storage() -> None:
    """Leave legacy cache records readable while declining an unsafe modern mount."""
    cache = CacheA2ATaskStore()
    service = A2AService(A2AConfig(), task_store=cache)
    try:
        with pytest.raises(ValueError, match="atomic task store"):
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
async def test_modern_owners_are_structured_and_distinct_from_legacy_records() -> None:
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
    colliding_legacy_owner = caller('b","c"]', '["a2a","authenticated","a')
    with pytest.raises(JSONRPCException) as legacy_read:
        await service.handle_tasks_get({"taskId": first.task_id}, colliding_legacy_owner)
    assert legacy_read.value.error.code == TASK_NOT_FOUND
    legacy = await service.handle_message_send(
        {"message": {"messageId": "legacy", "role": "user", "parts": [{"kind": "text", "text": "legacy"}]}}, one
    )
    assert await service.handle_tasks_get({"taskId": legacy["taskId"]}, one) == legacy
    with pytest.raises(JSONRPCException) as old_error:
        service.get_task(legacy["taskId"], one)
    assert old_error.value.error.code == TASK_NOT_FOUND
