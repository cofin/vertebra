"""Tests for agent lifecycle spans, metrics, cost tracking, W3C trace links, and audit records."""

import gc
import re
import weakref
from typing import Any

import msgspec
import pytest

from vertebra.agent.a2a.wire import MessageJson, PartJson
from vertebra.agent.core.cursor import CursorPage
from vertebra.agent.core.sse import SseFrame
from vertebra.agent.mcp._core.subscriptions import ListenRegistration
from vertebra.agent.mcp.experimental.interceptors import Interceptor
from vertebra.agent.mcp.extensions import ExtensionBinding
from vertebra.agent.mcp.mrtr import MCPContinuationRecord
from vertebra.agent.planning import PlanNode
from vertebra.agent.runtime import TurnRequest
from vertebra.agent.telemetry import AgentAuditEvent, AgentTelemetryRecorder
from vertebra.telemetry.genai import CostTable, GenAiUsage, ModelPricing, parse_w3c_trace_context
from vertebra.telemetry.logger import LogSink
from vertebra.telemetry.otel import GenAiRecorder, SpanData, SpanExporter, TraceContext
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


def test_observability_harness_emits_genai_spans_metrics_and_audit_logs() -> None:
    """Test AgentTelemetryRecorder spans, GenAiRecorder metrics, and LogSink audit events."""
    span_exporter = SpanExporter()
    log_sink = LogSink()
    recorder = AgentTelemetryRecorder(span_exporter=span_exporter, log_sink=log_sink)

    with recorder.span_turn("lead-agent", "session-42", "turn-1") as turn_ctx:
        with recorder.span_model("gemini-2.5-flash", agent_name="lead-agent") as model_box:
            model_box["usage"] = GenAiUsage(
                input_tokens=1200,
                output_tokens=400,
                thought_tokens=200,
                cached_input_tokens=300,
            )

        with recorder.span_tool("search_docs", "call-001", agent_name="lead-agent"):
            pass

        with (
            pytest.raises(ValueError, match="tool crashed"),
            recorder.span_tool("failing_tool", "call-002", agent_name="lead-agent"),
        ):
            msg = "tool crashed"
            raise ValueError(msg)

    spans = span_exporter.drain_spans()
    assert len(spans) == 4

    root_trace_id = turn_ctx.trace_id
    assert all(s.trace_id == root_trace_id for s in spans)

    turn_span = next(s for s in spans if s.name == "gen_ai.agent.turn")
    model_span = next(s for s in spans if s.name == "gen_ai.chat")
    tool_span = next(s for s in spans if s.name == "gen_ai.tool.search_docs")
    fail_span = next(s for s in spans if s.name == "gen_ai.tool.failing_tool")

    assert model_span.parent_span_id == turn_span.span_id
    assert tool_span.parent_span_id == turn_span.span_id
    assert fail_span.status_code == 500
    assert fail_span.attributes["error.type"] == "ValueError"

    assert len(recorder.genai_recorder.samples) >= 1
    sample = recorder.genai_recorder.samples[0]
    assert sample.input_tokens == 1200
    assert sample.output_tokens == 400
    assert sample.thought_tokens == 200
    assert sample.cached_input_tokens == 300
    assert sample.usd_cost is not None and sample.usd_cost > 0.0

    duration_hist = recorder.genai_recorder.duration_histogram("chat")
    assert duration_hist.count >= 1

    audit_lines = [line for chunk in log_sink.drain() for line in chunk.splitlines() if line.strip()]
    assert len(audit_lines) == 4
    for raw in audit_lines:
        event = decode_json(raw)
        assert event["trace_id"] == root_trace_id
        assert "event_type" in event
        assert "span_id" in event


def test_model_telemetry_distinguishes_unknown_estimated_and_reported_costs() -> None:
    """Use exact resolved model pricing, preserve reported zero, and omit unknown usage."""
    rates = CostTable()
    rates.register(
        "vertex-resolved",
        ModelPricing(
            input_per_million_usd=2,
            output_per_million_usd=4,
            cached_input_per_million_usd=1,
            cache_write_input_per_million_usd=3,
        ),
        provider="gcp.vertex_ai",
    )
    recorder = AgentTelemetryRecorder(cost_table=rates)
    with recorder.span_model("vertex-alias", system="gcp.vertex_ai") as observation:
        observation["usage"] = GenAiUsage(
            input_tokens=1000,
            output_tokens=100,
            thought_tokens=50,
            cached_input_tokens=500,
            cache_write_input_tokens=100,
        )
        observation["response_model"] = "vertex-resolved"
        observation["attempt"] = 2
    with recorder.span_model("gemini-2.5-flash-other", system="gcp.vertex_ai") as observation:
        observation["usage"] = GenAiUsage(input_tokens=100, output_tokens=25)
    with recorder.span_model("ollama", system="ollama") as observation:
        observation["cost_usd"] = 0.0
    with recorder.span_model("gemini-2.5-flash"):
        pass

    estimated, unpriced, reported, unreported = recorder.genai_recorder.samples
    assert estimated.provider == "gcp.vertex_ai" and estimated.response_model == "vertex-resolved"
    assert estimated.usd_cost == pytest.approx(0.0022) and estimated.cost_source == "estimated"
    assert estimated.attempts == 2
    assert unpriced.input_tokens == 100 and unpriced.usd_cost is None
    assert reported.usd_cost == 0.0 and reported.cost_source == "reported"
    assert unreported.input_tokens is None and unreported.output_tokens is None and unreported.usd_cost is None
    assert recorder.genai_recorder.total_cost() is None


def test_agent_telemetry_accepts_a_two_argument_cost_calculator() -> None:
    """Accept an injected calculator that takes only model and usage."""

    class TwoArgumentPricing:
        def compute_cost(self, model: str, usage: GenAiUsage) -> float:
            assert model == "request-model"
            return usage.total_tokens / 8

    recorder = AgentTelemetryRecorder(genai_recorder=GenAiRecorder(cost_table=TwoArgumentPricing()))
    with recorder.span_model("request-model", system="custom") as observation:
        observation["usage"] = GenAiUsage(input_tokens=3, output_tokens=1)
        observation["response_model"] = "resolved-model"

    (sample,) = recorder.genai_recorder.samples
    assert sample.usd_cost == 0.5
    assert sample.cost_source == "estimated"


@pytest.mark.parametrize(
    ("status", "status_code"),
    [("completed", 200), ("confirmation_required", 200), ("budget_exceeded", 500), ("error", 500), ("cancelled", 499)],
)
def test_turn_telemetry_preserves_terminal_status(status: str, status_code: int) -> None:
    """Record typed terminal outcomes even when the runtime handles their underlying exceptions."""
    recorder = AgentTelemetryRecorder()
    outcome: dict[str, str] = {}
    with recorder.span_turn("agent", "session", "turn", outcome=outcome):
        outcome["status"] = status
    (span,) = recorder.span_exporter.get_spans()
    assert span.attributes["vertebra.agent.turn.status"] == status
    assert span.status_code == status_code


def test_agent_telemetry_export_links_w3c_and_omits_unknown_metrics() -> None:
    """Export coherent SDK spans and bounded metadata for available inference measurements."""
    trace_api = pytest.importorskip("opentelemetry.trace")
    trace_propagation = pytest.importorskip("opentelemetry.trace.propagation.tracecontext")
    sdk_trace = pytest.importorskip("opentelemetry.sdk.trace")
    sdk_export = pytest.importorskip("opentelemetry.sdk.trace.export")
    sdk_memory = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")
    sdk_metrics = pytest.importorskip("opentelemetry.sdk.metrics")
    sdk_metric_export = pytest.importorskip("opentelemetry.sdk.metrics.export")

    span_sink = sdk_memory.InMemorySpanExporter()
    tracer = sdk_trace.TracerProvider(shutdown_on_exit=False)
    tracer.add_span_processor(sdk_export.SimpleSpanProcessor(span_sink))
    metric_sink = sdk_metric_export.InMemoryMetricReader()
    meter = sdk_metrics.MeterProvider(metric_readers=(metric_sink,), shutdown_on_exit=False)
    recorder = AgentTelemetryRecorder(emit_otel=True, tracer_provider=tracer, meter_provider=meter)
    initial_span = trace_api.get_current_span()
    try:
        with (
            recorder.span_rpc(
                "mcp", "tools/call", headers={"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
            ) as rpc,
            recorder.span_turn("agent", "private-session", "private-turn") as turn,
        ):
            with recorder.span_model("requested", system="gcp.gemini", operation="generate_content") as observation:
                active_model = trace_api.get_current_span().get_span_context()
                assert active_model.trace_id == int(rpc.trace_id, 16)
                trace_headers: dict[str, str] = {}
                trace_propagation.TraceContextTextMapPropagator().inject(trace_headers)
                assert trace_headers["traceparent"].split("-")[2] == f"{active_model.span_id:016x}"
                observation["usage"] = GenAiUsage(
                    input_tokens=17,
                    output_tokens=6,
                    thought_tokens=4,
                    cached_input_tokens=2,
                    cache_write_input_tokens=3,
                )
                observation["response_model"] = "resolved"
                observation["time_to_first_chunk_seconds"] = 0.002
                observation["finish_reason"] = "STOP"
                observation["attempt"] = 2
            with (
                pytest.raises(ValueError, match="private prompt payload"),
                recorder.span_model("requested", system="gcp.gemini", operation="generate_content"),
            ):
                raise ValueError("private prompt payload")
        assert trace_api.get_current_span() is initial_span
    finally:
        metrics_data = metric_sink.get_metrics_data()
        spans = span_sink.get_finished_spans()
        tracer.shutdown()
        meter.shutdown()

    assert len(spans) == 4
    model, failed, sdk_turn, sdk_rpc = spans
    assert sdk_rpc.parent.span_id == int("00f067aa0ba902b7", 16)
    assert sdk_rpc.context.trace_id == model.context.trace_id == int(rpc.trace_id, 16)
    assert sdk_rpc.context.span_id == int(rpc.span_id, 16)
    assert sdk_turn.context.span_id == model.parent.span_id == int(turn.span_id, 16)
    assert model.attributes["gen_ai.request.model"] == "requested"
    assert model.attributes["gen_ai.response.model"] == "resolved"
    assert model.attributes["gen_ai.provider.name"] == "gcp.gemini"
    assert model.attributes["gen_ai.usage.output_tokens"] == 10
    assert model.attributes["gen_ai.usage.reasoning.output_tokens"] == 4
    assert model.attributes["gen_ai.response.finish_reasons"] == ("STOP",)
    assert failed.attributes["error.type"] == "ValueError"
    assert "gen_ai.usage.input_tokens" not in failed.attributes
    assert "private prompt payload" not in str(failed.attributes)
    assert not failed.events
    assert metrics_data is not None
    metrics = {
        metric.name: metric.data.data_points
        for resource in metrics_data.resource_metrics
        for scope in resource.scope_metrics
        for metric in scope.metrics
    }
    durations = metrics["gen_ai.client.inference.duration"]
    assert sum(point.count for point in durations) == 2
    complete_duration = next(
        point for point in durations if point.attributes.get("gen_ai.response.model") == "resolved"
    )
    assert complete_duration.sum == pytest.approx((model.end_time - model.start_time) / 1_000_000_000)
    assert any(point.attributes.get("error.type") == "ValueError" for point in durations)
    assert sum(point.count for point in metrics["gen_ai.client.inference.time_to_first_chunk"]) == 1
    assert [point.value for point in metrics["gen_ai.client.inference.usage.input_tokens"]] == [17]
    assert [point.value for point in metrics["gen_ai.client.inference.usage.output_tokens"]] == [10]
    assert [point.value for point in metrics["gen_ai.client.inference.usage.cache_read.input_tokens"]] == [2]
    assert [point.value for point in metrics["gen_ai.client.inference.usage.cache_write.input_tokens"]] == [3]
    assert [point.value for point in metrics["vertebra.gen_ai.client.retries"]] == [1]
    assert all(
        "private-session" not in str(point.attributes) and "private-turn" not in str(point.attributes)
        for data_points in metrics.values()
        for point in data_points
    )


@pytest.mark.parametrize(
    ("struct_cls", "expected_gc"),
    [
        (AgentAuditEvent, True),
        (CursorPage, True),
        (PlanNode, True),
        (TurnRequest, True),
        (ExtensionBinding, True),
        (Interceptor, True),
        (PartJson, True),
        (MessageJson, True),
        (ListenRegistration, True),
        (MCPContinuationRecord, True),
        (SseFrame, False),
    ],
    ids=[
        "AgentAuditEvent",
        "CursorPage",
        "PlanNode",
        "TurnRequest",
        "ExtensionBinding",
        "Interceptor",
        "PartJson",
        "MessageJson",
        "ListenRegistration",
        "MCPContinuationRecord",
        "SseFrame",
    ],
)
def test_agent_struct_gc_configuration(struct_cls: type[msgspec.Struct], expected_gc: bool) -> None:
    """Cyclic-capable agent structs enable GC while strictly acyclic structs keep gc=False."""
    assert struct_cls.__struct_config__.gc is expected_gc


def test_cyclic_agent_audit_event_is_collected_by_gc() -> None:
    """Self-referential AgentAuditEvent attributes are reclaimed by cyclic garbage collection."""

    class _Sentinel:
        pass

    sentinel = _Sentinel()
    sentinel_ref = weakref.ref(sentinel)
    attributes: dict[str, Any] = {"sentinel": sentinel}
    event = AgentAuditEvent(
        event_type="gen_ai.tool.gc_probe",
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        span_id="00f067aa0ba902b7",
        attributes=attributes,
    )
    attributes["self"] = event
    del sentinel, attributes, event
    gc.collect()
    assert sentinel_ref() is None
