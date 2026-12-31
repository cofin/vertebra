"""Unit tests for A2UISurfaceStream over SseStreamBroker and HubStreamBroker."""

from tests.unit.agent._sse import HubCapture, python_stream
from vertebra._vertebra import TopicSubscription
from vertebra.agent.core.sse import SseStreamBroker
from vertebra.agent.ui import Surface, Text
from vertebra.agent.ui.a2ui import A2UI_PROTOCOL_VERSION, A2UISurfaceStream
from vertebra.framework.realtime.streams import HubStreamBroker
from vertebra.utils.serializers import decode_json


async def test_a2ui_surface_stream_publishes_and_replays_over_hub_stream_broker() -> None:
    """A2UISurfaceStream emits surface, updateDataModel, and terminal deleteSurface frames through HubStreamBroker."""
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="a2ui")
        stream = A2UISurfaceStream(broker=broker)
        assert stream.broker is broker

        surface = Surface(id="dashboard", data_model={"count": 1}, root=Text(id="t1", text="Hello"))
        count = stream.publish_surface("dashboard", surface, event_id="s1")
        assert count >= 1
        assert stream.publish_data_model("dashboard", {"count": 2}, path="/count", event_id="s2") is True
        assert stream.delete_surface("dashboard", event_id="s3") is True

        marker = await stream.attach_async("dashboard", owner_id="alice", last_event_id="s1")
        assert isinstance(marker, TopicSubscription)
        assert (marker.topic, marker.replay, marker.cursor) == ("a2ui:dashboard", "cursor", "s1")
        frames = [frame for frame in hub.frames() if frame["op"] in {"event", "terminal"}]

    assert frames[-2]["event"] == "a2ui"
    assert decode_json(frames[-2]["data"]) == {
        "version": A2UI_PROTOCOL_VERSION,
        "updateDataModel": {"surfaceId": "dashboard", "value": {"count": 2}, "path": "/count"},
    }
    assert frames[-1]["op"] == "terminal"
    assert decode_json(frames[-1]["data"]) == {
        "version": A2UI_PROTOCOL_VERSION,
        "deleteSurface": {"surfaceId": "dashboard"},
    }


async def test_a2ui_surface_stream_default_memory_broker_replays_from_cursor() -> None:
    """A2UISurfaceStream defaults to SseStreamBroker and replays frames past last_event_id."""
    stream = A2UISurfaceStream()
    assert isinstance(stream.broker, SseStreamBroker)

    stream.publish_data_model("panel", {"step": 1}, event_id="m1")
    stream.publish_data_model("panel", {"step": 2}, event_id="m2")
    stream.delete_surface("panel", event_id="m3")

    body = stream.attach("panel", last_event_id="m1")
    chunks = [chunk async for chunk in python_stream(body)]
    assert len(chunks) == 2
    assert b"id: m2\n" in chunks[0]
    assert b"deleteSurface" in chunks[1]
