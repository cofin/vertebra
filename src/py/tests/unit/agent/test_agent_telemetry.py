"""Tests for agent lifecycle spans, their ids, and the audit records they write."""

import re
from typing import Any

import pytest

from vertebra.agent.telemetry import AgentAuditEvent, AgentTelemetryRecorder
from vertebra.telemetry.genai import parse_w3c_trace_context
from vertebra.telemetry.logger import LogSink
from vertebra.telemetry.otel import SpanData, SpanExporter, TraceContext
from vertebra.utils.serializers import decode_json, encode_json_bytes

_HEX16 = re.compile(r"[0-9a-f]{16}")
_HEX32 = re.compile(r"[0-9a-f]{32}")
_PARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"


def _run_spans(recorder: AgentTelemetryRecorder) -> None:
    """Run a root RPC span with nested, failing, and remote-parent spans."""
    with recorder.span_rpc("a2a", "SendMessage", headers={"a2a-version": "1.0"}):
        with recorder.span_tool("lookup", "call-1", agent_name="agent"):
            pass
        with pytest.raises(ValueError, match="boom"), recorder.span_a2a_task("task-1", "working"):
            raise ValueError("boom")
    with recorder.span_rpc("mcp", "tools/call", headers={"TraceParent": _PARENT}):
        pass


def _audit_lines(sink: LogSink) -> list[bytes]:
    return [line for chunk in sink.drain() for line in chunk.splitlines() if line.strip()]


def _expected_audit(span: SpanData, timestamp: float, status: str) -> bytes:
    """Encode the audit record a span produced with the `AgentAuditEvent` field layout."""
    return encode_json_bytes(
        AgentAuditEvent(
            event_type=span.name,
            trace_id=span.trace_id,
            span_id=span.span_id,
            parent_span_id=span.parent_span_id,
            duration_ns=span.duration_ns,
            status=status,
            timestamp=timestamp,
            attributes=span.attributes,
        )
    )


def _assert_records_match_spans(lines: list[bytes], spans: list[SpanData]) -> None:
    statuses = {200: "ok", 500: "error", 499: "cancelled"}
    assert len(lines) == len(spans)
    for line, span in zip(lines, spans, strict=True):
        assert line == _expected_audit(span, decode_json(line)["timestamp"], statuses[span.status_code])


@pytest.mark.parametrize("configured", [True, False], ids=["configured-sink", "default-sink"])
def test_audit_records_are_byte_identical_to_the_span_layout(configured: bool) -> None:
    """Write one audit record per exported span, in order, with the `AgentAuditEvent` bytes."""
    exporter = SpanExporter()
    sink = LogSink() if configured else None
    recorder = AgentTelemetryRecorder(span_exporter=exporter, log_sink=sink)
    _run_spans(recorder)
    spans = exporter.get_spans()
    assert [span.name for span in spans] == [
        "gen_ai.tool.lookup",
        "a2a.task.transition",
        "a2a.rpc.SendMessage",
        "mcp.rpc.tools/call",
    ]
    _assert_records_match_spans(_audit_lines(recorder.log_sink), spans)
    with recorder.span_prompt("after-access"):
        pass
    _assert_records_match_spans(_audit_lines(recorder.log_sink), exporter.get_spans()[-1:])


def test_records_match_the_previous_encoder_for_the_same_span_values() -> None:
    """Produce the bytes the generator-based recorder produced for identical span values."""
    exporter = SpanExporter()
    sink = LogSink()
    recorder = AgentTelemetryRecorder(span_exporter=exporter, log_sink=sink)
    _run_spans(recorder)
    lines = _audit_lines(sink)
    for line, span in zip(lines, exporter.get_spans(), strict=True):
        decoded = decode_json(line)
        assert list(decoded) == [
            "event_type",
            "trace_id",
            "span_id",
            "parent_span_id",
            "duration_ns",
            "status",
            "timestamp",
            "attributes",
        ]
        assert decoded["attributes"] == span.attributes
        assert decoded["duration_ns"] == span.duration_ns


def test_span_ids_are_valid_unique_and_follow_the_parent() -> None:
    """Draw non-zero hex ids, keep the trace id within a trace, and honor remote parents."""
    recorder = AgentTelemetryRecorder()
    span_ids: set[str] = set()
    trace_ids: set[str] = set()
    for _ in range(5000):
        with recorder.span_rpc("a2a", "GetTask") as root:
            with recorder.span_tool("t", "c") as child:
                assert child.trace_id == root.trace_id and child.span_id != root.span_id
            span_ids.update((root.span_id, child.span_id))
            trace_ids.add(root.trace_id)
    assert len(span_ids) == 10000 and len(trace_ids) == 5000
    assert all(_HEX16.fullmatch(value) and value.strip("0") for value in span_ids)
    assert all(_HEX32.fullmatch(value) and value.strip("0") for value in trace_ids)
    for headers, params in (
        ({"TraceParent": _PARENT}, None),
        ({"traceparent": _PARENT, "host": "a"}, None),
        ({"x-traceparent": _PARENT}, None),
        ({"traceparent": "garbage"}, {"_meta": {"traceparent": _PARENT}}),
        ({"host": "a"}, None),
    ):
        with recorder.span_rpc("mcp", "ping", headers=headers, params=params) as ctx:
            remote = parse_w3c_trace_context(headers, params)
            if remote is None:
                assert TraceContext.current() == ctx
            else:
                assert ctx.trace_id == remote.trace_id
        exported = recorder.span_exporter.get_spans()[-1]
        assert exported.parent_span_id == (remote.span_id if remote is not None else None)
    assert TraceContext.current() is None


def test_default_sink_backlog_is_bounded_and_keeps_the_newest_records() -> None:
    """Keep the newest 8,192 audit records until the default sink is first read."""
    recorder = AgentTelemetryRecorder(span_exporter=SpanExporter(capacity=9000))
    for index in range(8200):
        with recorder.span_plan_node("plan", str(index), "node"):
            pass
    lines = _audit_lines(recorder.log_sink)
    assert len(lines) == 8192
    assert decode_json(lines[-1])["attributes"]["plan.node_id"] == "8199"
    assert decode_json(lines[0])["attributes"]["plan.node_id"] == "8"


def test_assigning_a_sink_flushes_the_backlog_into_it() -> None:
    """Move records kept before a sink was assigned into that sink."""
    recorder = AgentTelemetryRecorder()
    with recorder.span_resource("file://a"):
        pass
    sink = LogSink()
    recorder.log_sink = sink
    with recorder.span_resource("file://b"):
        pass
    uris: list[Any] = [decode_json(line)["attributes"]["mcp.resource.uri"] for line in _audit_lines(sink)]
    assert uris == ["file://a", "file://b"]


def test_span_exporter_keeps_spans_in_the_native_ring() -> None:
    """Return recorded spans oldest first, evict past capacity, and empty on drain."""
    exporter = SpanExporter(capacity=3)
    exporter.record_span(SpanData(name="first", trace_id="t", span_id="s1"))
    exporter.record_fields("second", "t", "s2", "s1", 10, 5, 200, {"k": 1})
    exporter.append_record(("third", "t", "s3", None, 20, 6, 500, {}))
    exporter.record_fields("fourth", "t", "s4", None, 30, 7, 499, {})
    spans = exporter.get_spans()
    assert [span.name for span in spans] == ["second", "third", "fourth"]
    assert spans[0] == SpanData(
        name="second",
        trace_id="t",
        span_id="s2",
        parent_span_id="s1",
        start_ns=10,
        duration_ns=5,
        status_code=200,
        attributes={"k": 1},
    )
    assert [span.name for span in exporter.drain_spans()] == ["second", "third", "fourth"]
    assert exporter.get_spans() == []


def test_exporter_subclass_receives_span_data() -> None:
    """Hand `SpanData` to an exporter that overrides `record_span`."""
    received: list[SpanData] = []

    class Forwarding(SpanExporter):
        def record_span(self, span: SpanData) -> None:
            received.append(span)

    recorder = AgentTelemetryRecorder(span_exporter=Forwarding())
    with recorder.span_skill("skill", "skill://a"):
        pass
    assert [span.name for span in received] == ["mcp.skill.load"]
    recorder.span_exporter = SpanExporter()
    with recorder.span_skill("skill", "skill://b"):
        pass
    assert len(received) == 1 and len(recorder.span_exporter.get_spans()) == 1


def test_non_dict_header_mappings_use_the_full_parser() -> None:
    """Find a mixed-case trace parent in a read-only header mapping."""
    from types import MappingProxyType

    recorder = AgentTelemetryRecorder()
    with recorder.span_rpc("a2a", "GetTask", headers=MappingProxyType({"TRACEPARENT": _PARENT})) as ctx:
        assert ctx.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"


def test_otel_without_a_provider_records_native_spans_under_the_active_otel_span() -> None:
    """With no tracer provider installed, spans skip the SDK yet follow an attached OTel span."""
    trace = pytest.importorskip("opentelemetry.trace")
    if not isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider):
        pytest.skip("a global tracer provider is installed")
    recorder = AgentTelemetryRecorder(emit_otel=True)
    assert recorder._otel is not None and not recorder._otel.provider_ready()
    upstream = trace.SpanContext(
        trace_id=0x4BF92F3577B34DA6A3CE929D0E0E4736,
        span_id=0x00F067AA0BA902B7,
        is_remote=True,
        trace_flags=trace.TraceFlags(1),
    )
    with (
        trace.use_span(trace.NonRecordingSpan(upstream)),
        recorder.span_tool("lookup", "call-1") as outer,
        recorder.span_rpc("mcp", "tools/call") as inner,
    ):
        assert trace.get_current_span().get_span_context() is upstream
    with recorder.span_tool("root", "call-2") as root:
        pass
    spans = recorder.span_exporter.get_spans()
    assert [span.name for span in spans] == ["mcp.rpc.tools/call", "gen_ai.tool.lookup", "gen_ai.tool.root"]
    assert outer.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert spans[1].parent_span_id == "00f067aa0ba902b7"
    assert spans[0].parent_span_id == outer.span_id and inner.trace_id == outer.trace_id
    assert spans[2].parent_span_id is None and _HEX32.fullmatch(root.trace_id)
