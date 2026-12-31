"""Unit tests for QueueEventLog HubStreamBroker integration and SSE attach helpers."""

from tests.unit.agent._sse import HubCapture, python_stream
from vertebra._vertebra import TopicSubscription
from vertebra.agent.core.sse import SseStreamBroker
from vertebra.framework.queues.events import QueueEventLog
from vertebra.framework.realtime.streams import HubStreamBroker
from vertebra.utils.serializers import decode_json


async def test_queue_event_log_publishes_to_hub_stream_broker_and_attaches_sse() -> None:
    """QueueEventLog routes task and wildcard streams through HubStreamBroker with terminal markers."""
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="qevents")
        log = QueueEventLog(stream_broker=broker)
        assert log.stream_broker is broker

        await log.emit("task-1", "progress", payload={"pct": 50})
        await log.emit("task-1", "completed", payload={"ok": True})
        frames = [frame for frame in hub.frames() if frame["op"] in {"event", "terminal"}]

        marker = await log.attach_sse_async("task-1", last_event_id="1", owner_id="alice")
        assert isinstance(marker, TopicSubscription)
        assert (marker.topic, marker.replay, marker.cursor) == ("qevents:task-1", "cursor", "1")

        wildcard_marker = log.attach_sse(owner_id="alice")
        assert isinstance(wildcard_marker, TopicSubscription)
        assert wildcard_marker.topic == "qevents:*"

    task_frames = [frame for frame in frames if frame["topic"] == "qevents:task-1"]
    wild_frames = [frame for frame in frames if frame["topic"] == "qevents:*"]
    assert [(frame["op"], frame["event"], frame["id"]) for frame in task_frames] == [
        ("event", "progress", "1"),
        ("terminal", "completed", "2"),
    ]
    assert [(frame["op"], frame["event"], frame["id"]) for frame in wild_frames] == [
        ("event", "progress", "1"),
        ("event", "completed", "2"),
    ]
    assert decode_json(task_frames[0]["data"])["payload"] == {"pct": 50}


async def test_queue_event_log_in_process_and_python_sse_broker_attach() -> None:
    """QueueEventLog supports attach_sse both without a broker and with an in-memory SseStreamBroker."""
    local_log = QueueEventLog()
    await local_log.emit("task-2", "progress", payload={"step": 1})
    await local_log.emit("task-2", "completed", payload={"step": 2})

    local_stream = python_stream(local_log.attach_sse("task-2", last_event_id="1"))
    chunks = [chunk async for chunk in local_stream]
    assert len(chunks) == 1
    assert b"event: completed\n" in chunks[0]

    py_broker = SseStreamBroker()
    broker_log = QueueEventLog(stream_broker=py_broker)
    await broker_log.emit("task-3", "progress", payload={"step": 1})
    await broker_log.emit("task-3", "completed", payload={"step": 2})
    broker_stream = python_stream(await broker_log.attach_sse_async("task-3", last_event_id="1"))
    replayed = [chunk async for chunk in broker_stream]
    assert len(replayed) == 1
    assert b"event: completed\n" in replayed[0]
