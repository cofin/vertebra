"""Agent lifecycle spans, token accounting, and audit events.

The optional OpenTelemetry bridge follows the GenAI semantic conventions at
https://github.com/open-telemetry/semantic-conventions-genai/tree/81b5d438519f868a186bff088d9de24aefdb2f6b.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from collections.abc import Callable, Generator, Mapping
from contextlib import AbstractContextManager, contextmanager, suppress
from typing import TYPE_CHECKING, Any, Final, Literal

import msgspec

from vertebra._vertebra import has_trace_header, new_span_id, new_trace_ids
from vertebra.telemetry.genai import (
    A2A_TASK_ID,
    A2A_TASK_STATE,
    GEN_AI_AGENT_NAME,
    GEN_AI_OPERATION_NAME,
    GEN_AI_PROVIDER_NAME,
    GEN_AI_REQUEST_MODEL,
    GEN_AI_REQUEST_STREAM,
    GEN_AI_RESPONSE_FINISH_REASONS,
    GEN_AI_RESPONSE_MODEL,
    GEN_AI_RESPONSE_TIME_TO_FIRST_CHUNK,
    GEN_AI_SYSTEM,
    GEN_AI_TOOL_CALL_ID,
    GEN_AI_TOOL_NAME,
    GEN_AI_USAGE_CACHE_READ_INPUT_TOKENS,
    GEN_AI_USAGE_CACHE_WRITE_INPUT_TOKENS,
    GEN_AI_USAGE_COST_USD,
    GEN_AI_USAGE_INPUT_TOKENS,
    GEN_AI_USAGE_OUTPUT_TOKENS,
    GEN_AI_USAGE_REASONING_OUTPUT_TOKENS,
    MCP_METHOD_NAME,
    MCP_RESOURCE_URI,
    MCP_SKILL_NAME,
    VERTEBRA_WORKFLOW_NAME,
    VERTEBRA_WORKFLOW_NODE,
    CostTable,
    GenAiUsage,
    parse_w3c_trace_context,
)
from vertebra.telemetry.logger import LogSink
from vertebra.telemetry.otel import (
    _ACTIVE_TRACE_CTX,
    GenAiMetricSample,
    GenAiRecorder,
    SpanData,
    SpanExporter,
    TraceContext,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from opentelemetry.metrics import MeterProvider
    from opentelemetry.trace import Span, SpanContext, Tracer, TracerProvider

__all__ = (
    "AgentAuditEvent",
    "AgentTelemetryRecorder",
)

type _Outcome = Literal["ok", "error", "cancelled"]
type _AuditRecord = tuple[str, str, str, str | None, int, str, float, dict[str, Any]]

_STATUS_CODES: dict[str, int] = {"ok": 200, "error": 500, "cancelled": 499}
_AUDIT_BACKLOG = 8192
_current_trace = _ACTIVE_TRACE_CTX.get
_bind_trace = _ACTIVE_TRACE_CTX.set
_UNKNOWN_PROVIDER: Final = object()
_RPC_NAMES: dict[str, dict[str, tuple[str, dict[str, str]]]] = {"a2a": {}, "acp": {}, "mcp": {}}


class AgentAuditEvent(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Structured audit event emitted to LogSink for every completed span."""

    event_type: str
    trace_id: str
    span_id: str
    parent_span_id: str | None = None
    duration_ns: int = 0
    status: str = "ok"
    timestamp: float = msgspec.field(default_factory=time.time)
    attributes: dict[str, Any] = msgspec.field(default_factory=dict)


class AgentTelemetryRecorder:
    """Record bounded telemetry locally and optionally send spans and metrics to OpenTelemetry."""

    def __init__(
        self,
        span_exporter: SpanExporter | None = None,
        log_sink: LogSink | None = None,
        genai_recorder: GenAiRecorder | None = None,
        cost_table: CostTable | None = None,
        *,
        emit_otel: bool = False,
        tracer_provider: TracerProvider | None = None,
        meter_provider: MeterProvider | None = None,
    ) -> None:
        self.span_exporter = span_exporter if span_exporter is not None else SpanExporter()
        self._log_sink = log_sink
        self._audit_backlog: deque[_AuditRecord] | None = deque(maxlen=_AUDIT_BACKLOG) if log_sink is None else None
        self._sink_lock = threading.Lock()
        self.cost_table = cost_table if cost_table is not None else CostTable()
        self.genai_recorder = (
            genai_recorder if genai_recorder is not None else GenAiRecorder(cost_table=self.cost_table)
        )
        self._otel = (
            _OpenTelemetry(tracer_provider, meter_provider)
            if emit_otel or tracer_provider is not None or meter_provider is not None
            else None
        )

    @property
    def span_exporter(self) -> SpanExporter:
        """Ring receiving one `SpanData` per completed span."""
        return self._span_exporter

    @span_exporter.setter
    def span_exporter(self, exporter: SpanExporter) -> None:
        self._span_exporter = exporter
        self._record_span: Callable[[tuple[str, str, str, str | None, int, int, int, dict[str, Any]]], None] = (
            exporter.append_record if type(exporter).record_span is SpanExporter.record_span else self._record_span_data
        )

    @property
    def log_sink(self) -> LogSink:
        """Audit sink receiving one encoded `AgentAuditEvent` per completed span.

        A recorder built without a sink creates its in-memory sink on first access. Until then it keeps
        up to 8,192 finished audit events unencoded and writes them, in order and with the same bytes,
        when the sink is created.
        """
        sink = self._log_sink
        if sink is None:
            with self._sink_lock:
                sink = self._log_sink
                if sink is None:
                    sink = self._log_sink = LogSink()
                    backlog, self._audit_backlog = self._audit_backlog, None
                    if backlog is not None:
                        self._flush_backlog(backlog, sink)
        return sink

    @log_sink.setter
    def log_sink(self, sink: LogSink) -> None:
        backlog = self._audit_backlog
        with self._sink_lock:
            self._log_sink = sink
            self._audit_backlog = None
        if backlog is not None:
            self._flush_backlog(backlog, sink)

    def span_rpc(
        self,
        protocol: Literal["mcp", "a2a", "acp"],
        method: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
    ) -> AbstractContextManager[TraceContext]:
        """Start an incoming MCP, A2A, or ACP JSON-RPC span with a validated remote parent."""
        names = _RPC_NAMES.setdefault(protocol, {})
        cached = names.get(method)
        if cached is None:
            template = {"rpc.system": protocol, "rpc.method": method}
            if protocol == "mcp":
                template[MCP_METHOD_NAME] = method
            cached = (f"{protocol}.rpc.{method}", template)
            if len(names) < 1024:
                names[method] = cached
        name, template = cached
        remote = _remote_parent(headers, params) if headers or params else None
        return _Span(self, name, dict(template), remote, "SERVER", None, None)

    def span_tool(
        self,
        tool_name: str,
        call_id: str,
        *,
        agent_name: str | None = None,
    ) -> AbstractContextManager[TraceContext]:
        """Start a tool execution span."""
        attributes = {
            GEN_AI_OPERATION_NAME: "execute_tool",
            GEN_AI_TOOL_NAME: tool_name,
            GEN_AI_TOOL_CALL_ID: call_id,
        }
        if agent_name is not None:
            attributes[GEN_AI_AGENT_NAME] = agent_name
        return self._span(f"gen_ai.tool.{tool_name}", attributes)

    def span_resource(self, uri: str) -> AbstractContextManager[TraceContext]:
        """Start an MCP resource read span."""
        return self._span("mcp.resource.read", {MCP_RESOURCE_URI: uri})

    def span_prompt(self, prompt_name: str) -> AbstractContextManager[TraceContext]:
        """Start an MCP prompt retrieval span."""
        return self._span("mcp.prompt.get", {"mcp.prompt.name": prompt_name})

    def span_skill(self, skill_name: str, uri: str) -> AbstractContextManager[TraceContext]:
        """Start an MCP skill loading span."""
        return self._span("mcp.skill.load", {MCP_SKILL_NAME: skill_name, MCP_RESOURCE_URI: uri})

    @contextmanager
    def span_model(
        self,
        model: str,
        *,
        agent_name: str | None = None,
        system: str = "google_genai",
        operation: str = "chat",
        streaming: bool = False,
    ) -> Generator[dict[str, Any]]:
        """Start inference and collect provider metadata and usage while the span is active."""
        provider = "gcp.gen_ai" if system == "google_genai" else system
        attributes: dict[str, Any] = {
            GEN_AI_SYSTEM: system,
            GEN_AI_PROVIDER_NAME: provider,
            GEN_AI_REQUEST_MODEL: model,
            GEN_AI_OPERATION_NAME: operation,
        }
        if agent_name is not None:
            attributes[GEN_AI_AGENT_NAME] = agent_name
        if streaming:
            attributes[GEN_AI_REQUEST_STREAM] = True

        observation: dict[str, Any] = {"usage": None}

        def finish(duration_ns: int, error: BaseException | None) -> None:
            usage: GenAiUsage | None = observation.get("usage")
            sample = self.genai_recorder.record_generation(
                model=model,
                operation=operation,
                input_tokens=usage.input_tokens if usage is not None else None,
                output_tokens=usage.output_tokens if usage is not None else None,
                thought_tokens=usage.thought_tokens if usage is not None else None,
                cached_input_tokens=usage.cached_input_tokens if usage is not None else None,
                cache_write_input_tokens=usage.cache_write_input_tokens if usage is not None else None,
                duration_seconds=duration_ns / 1_000_000_000,
                agent_name=agent_name,
                provider=provider,
                response_model=observation.get("response_model"),
                time_to_first_chunk_seconds=observation.get("time_to_first_chunk_seconds"),
                finish_reason=observation.get("finish_reason"),
                attempts=observation.get("attempt", 1),
                usd_cost=observation.get("cost_usd"),
                status=self._outcome(error),
                error_type=type(error).__name__ if error is not None else None,
            )
            observation["resolved_cost_usd"] = sample.usd_cost
            observation["cost_source"] = sample.cost_source
            self._record_model(sample, attributes)

        with self._span(
            f"gen_ai.{operation}", attributes, kind="CLIENT", export_name=f"{operation} {model}", finish=finish
        ):
            yield observation

    def span_turn(
        self,
        agent_name: str,
        session_id: str,
        turn_id: str,
        *,
        outcome: Mapping[str, str] | None = None,
    ) -> AbstractContextManager[TraceContext]:
        """Start a conversation turn span."""
        attributes = {
            GEN_AI_OPERATION_NAME: "invoke_agent",
            GEN_AI_AGENT_NAME: agent_name,
            "agent.session_id": session_id,
            "agent.turn_id": turn_id,
        }

        def finish(_duration_ns: int, error: BaseException | None) -> _Outcome | None:
            status = outcome.get("status") if outcome is not None else None
            if status is None:
                return None
            attributes["vertebra.agent.turn.status"] = status
            if error is not None:
                return None
            if status == "cancelled":
                return "cancelled"
            if status in ("error", "budget_exceeded"):
                attributes["error.type"] = status
                return "error"
            return None

        return self._span("gen_ai.agent.turn", attributes, finish=finish if outcome is not None else None)

    def span_plan_node(self, plan_id: str, node_id: str, title: str) -> AbstractContextManager[TraceContext]:
        """Start a plan node execution span."""
        return self._span("gen_ai.plan.node", {"plan.id": plan_id, "plan.node_id": node_id, "plan.title": title})

    def span_workflow_step(
        self, workflow_name: str, run_id: str, node_name: str
    ) -> AbstractContextManager[TraceContext]:
        """Start a workflow step execution span."""
        return self._span(
            "gen_ai.workflow.step",
            {
                VERTEBRA_WORKFLOW_NAME: workflow_name,
                "workflow.run_id": run_id,
                VERTEBRA_WORKFLOW_NODE: node_name,
            },
        )

    def span_a2a_task(self, task_id: str, state: str) -> AbstractContextManager[TraceContext]:
        """Start an A2A task lifecycle span."""
        return self._span("a2a.task.transition", {A2A_TASK_ID: task_id, A2A_TASK_STATE: state})

    def _record_span_data(self, record: tuple[str, str, str, str | None, int, int, int, dict[str, Any]]) -> None:
        """Hand a `SpanData` to an exporter subclass that overrides `record_span`."""
        name, trace_id, span_id, parent_span_id, start_ns, duration_ns, status_code, attributes = record
        self.span_exporter.record_span(
            SpanData(
                name=name,
                trace_id=trace_id,
                span_id=span_id,
                parent_span_id=parent_span_id,
                start_ns=start_ns,
                duration_ns=duration_ns,
                status_code=status_code,
                attributes=attributes,
            )
        )

    @staticmethod
    def _flush_backlog(backlog: deque[_AuditRecord], sink: LogSink) -> None:
        while True:
            try:
                name, trace_id, span_id, parent_span_id, duration_ns, status, timestamp, attributes = backlog.popleft()
            except IndexError:
                return
            sink.write_bytes(
                encode_json_bytes(
                    AgentAuditEvent(
                        event_type=name,
                        trace_id=trace_id,
                        span_id=span_id,
                        parent_span_id=parent_span_id,
                        duration_ns=duration_ns,
                        status=status,
                        timestamp=timestamp,
                        attributes=attributes,
                    )
                )
            )

    def _record_model(self, sample: GenAiMetricSample, attributes: dict[str, Any]) -> None:
        billed_output = (
            sample.output_tokens + (sample.thought_tokens or 0) if sample.output_tokens is not None else None
        )
        attributes.update(
            (key, value)
            for key, value in (
                (GEN_AI_RESPONSE_MODEL, sample.response_model),
                (GEN_AI_RESPONSE_TIME_TO_FIRST_CHUNK, sample.time_to_first_chunk_seconds),
                (GEN_AI_RESPONSE_FINISH_REASONS, (sample.finish_reason,) if sample.finish_reason is not None else None),
                (GEN_AI_USAGE_INPUT_TOKENS, sample.input_tokens),
                (GEN_AI_USAGE_OUTPUT_TOKENS, billed_output),
                (GEN_AI_USAGE_REASONING_OUTPUT_TOKENS, sample.thought_tokens),
                (GEN_AI_USAGE_CACHE_READ_INPUT_TOKENS, sample.cached_input_tokens),
                (GEN_AI_USAGE_CACHE_WRITE_INPUT_TOKENS, sample.cache_write_input_tokens),
                (GEN_AI_USAGE_COST_USD, sample.usd_cost),
                ("vertebra.gen_ai.cost_source", sample.cost_source),
                ("vertebra.gen_ai.attempts", sample.attempts),
            )
            if value is not None
        )
        if sample.time_to_first_chunk_seconds is not None:
            attributes[GEN_AI_REQUEST_STREAM] = True
        if self._otel is not None:
            with suppress(Exception):
                self._otel.record_model(sample, billed_output)

    def _span(
        self,
        name: str,
        attributes: dict[str, Any],
        *,
        remote_parent: TraceContext | None = None,
        kind: Literal["SERVER", "CLIENT", "INTERNAL"] = "INTERNAL",
        export_name: str | None = None,
        finish: Callable[[int, BaseException | None], _Outcome | None] | None = None,
    ) -> _Span:
        return _Span(self, name, attributes, remote_parent, kind, export_name, finish)

    @staticmethod
    def _outcome(error: BaseException | None) -> _Outcome:
        if error is None:
            return "ok"
        if isinstance(error, GeneratorExit) or type(error).__name__ in ("CancelledError", "_TurnCancelled"):
            return "cancelled"
        return "error"


def _remote_parent(headers: Mapping[str, str] | None, params: Mapping[str, Any] | None) -> TraceContext | None:
    """Return the validated remote parent with `parse_w3c_trace_context` semantics.

    The native `has_trace_header` scans a header `dict` for a trace parent key ignoring case, so
    headers without one are neither lowercased nor copied.
    """
    if headers and has_trace_header(headers):
        return parse_w3c_trace_context(headers, params)
    return parse_w3c_trace_context(None, params) if params else None


class _OpenTelemetry:
    """Translate native trace contexts and inference samples to the optional OTel API."""

    def __init__(self, tracer_provider: TracerProvider | None, meter_provider: MeterProvider | None) -> None:
        self._trace = ensure_module("opentelemetry.trace", package="opentelemetry-api", extra="opentelemetry")
        metrics = ensure_module("opentelemetry.metrics", package="opentelemetry-api", extra="opentelemetry")
        self._tracer: Tracer = self._trace.get_tracer("vertebra.agent", tracer_provider=tracer_provider)
        self._get_current_span: Callable[[], Span] = self._trace.get_current_span
        self._placeholder_providers = (self._trace.ProxyTracerProvider, self._trace.NoOpTracerProvider)
        self._follows_global = tracer_provider is None or isinstance(tracer_provider, self._trace.ProxyTracerProvider)
        self._ready = not self._follows_global and not isinstance(tracer_provider, self._trace.NoOpTracerProvider)
        if self._follows_global:
            self._trace.get_tracer_provider()
            self.provider_ready()
        meter = metrics.get_meter("vertebra.agent", meter_provider=meter_provider)
        name = "gen_ai.client.inference"
        self._duration = meter.create_histogram(f"{name}.duration", unit="s")
        self._first_chunk = meter.create_histogram(f"{name}.time_to_first_chunk", unit="s")
        self._input = meter.create_histogram(f"{name}.operation.input_tokens", unit="{token}")
        self._output = meter.create_histogram(f"{name}.operation.output_tokens", unit="{token}")
        self._usage = {
            category: meter.create_counter(f"{name}.usage.{category}", unit="{token}")
            for category in (
                "input_tokens",
                "output_tokens",
                "cache_read.input_tokens",
                "cache_write.input_tokens",
                "reasoning.output_tokens",
            )
        }
        self._retries = meter.create_counter("vertebra.gen_ai.client.retries", unit="{retry}")
        self._outcomes = meter.create_counter("vertebra.gen_ai.client.outcomes", unit="{operation}")

    @staticmethod
    def to_native_context(context: SpanContext) -> TraceContext | None:
        if not context.is_valid:
            return None
        return TraceContext(
            trace_id=f"{context.trace_id:032x}",
            span_id=f"{context.span_id:016x}",
            trace_flags=int(context.trace_flags),
        )

    def provider_ready(self) -> bool:
        """Return whether spans reach a real tracer provider.

        An explicit provider is resolved at construction. Without one the tracer follows the global
        provider, which OpenTelemetry sets at most once, so the answer is cached once it turns true.
        Until then the check reads the module's provider slot (resolved from the environment by the
        first ``get_tracer_provider`` call at construction), and the SDK span, its activation, and
        its finish are skipped: the no-op tracer would return the parent's span context, which
        yields the same native child context.
        """
        if self._ready:
            return True
        if not self._follows_global:
            return False
        trace = self._trace
        provider = trace.__dict__.get("_TRACER_PROVIDER", _UNKNOWN_PROVIDER)
        if provider is None:
            return False
        if provider is _UNKNOWN_PROVIDER:
            provider = trace.get_tracer_provider()
        if isinstance(provider, self._placeholder_providers):
            return False
        self._ready = True
        return True

    def current(self) -> TraceContext | None:
        return self.to_native_context(self._get_current_span().get_span_context())

    def start_span(self, name: str, kind: str, parent: TraceContext | None, is_remote: bool, start_ns: int) -> Span:
        context = None
        if parent is not None:
            active = self._trace.get_current_span().get_span_context()
            if f"{active.trace_id:032x}" != parent.trace_id or f"{active.span_id:016x}" != parent.span_id:
                otel_parent = self._trace.SpanContext(
                    trace_id=int(parent.trace_id, 16),
                    span_id=int(parent.span_id, 16),
                    is_remote=is_remote,
                    trace_flags=self._trace.TraceFlags(parent.trace_flags),
                )
                context = self._trace.set_span_in_context(self._trace.NonRecordingSpan(otel_parent))
        return self._tracer.start_span(
            name, context=context, kind=getattr(self._trace.SpanKind, kind), start_time=start_ns
        )

    def finish_span(self, span: Span, attributes: dict[str, Any], outcome: _Outcome, end_ns: int) -> None:
        try:
            span.set_attributes(attributes)
            if outcome == "error":
                span.set_status(self._trace.StatusCode.ERROR)
        finally:
            span.end(end_time=end_ns)

    def activate_span(self, span: Span) -> AbstractContextManager[Span]:
        scope: AbstractContextManager[Span] = self._trace.use_span(
            span, end_on_exit=False, record_exception=False, set_status_on_exception=False
        )
        return scope

    def record_model(self, sample: GenAiMetricSample, billed_output: int | None) -> None:
        dimensions = {
            GEN_AI_OPERATION_NAME: sample.operation,
            GEN_AI_PROVIDER_NAME: sample.provider or "unknown",
            GEN_AI_REQUEST_MODEL: sample.model,
        }
        if sample.response_model is not None:
            dimensions[GEN_AI_RESPONSE_MODEL] = sample.response_model
        duration_dimensions = dimensions
        if sample.status == "error" and sample.error_type is not None:
            duration_dimensions = dimensions | {"error.type": sample.error_type}
        self._duration.record(sample.duration_seconds, duration_dimensions)
        if sample.time_to_first_chunk_seconds is not None:
            self._first_chunk.record(sample.time_to_first_chunk_seconds, dimensions)
        if sample.input_tokens is not None:
            self._input.record(sample.input_tokens, dimensions)
        if billed_output is not None:
            self._output.record(billed_output, dimensions)
        for category, count in (
            ("input_tokens", sample.input_tokens),
            ("output_tokens", billed_output),
            ("cache_read.input_tokens", sample.cached_input_tokens),
            ("cache_write.input_tokens", sample.cache_write_input_tokens),
            ("reasoning.output_tokens", sample.thought_tokens),
        ):
            if count is not None and count > 0:
                attributes = dimensions
                if category != "reasoning.output_tokens":
                    attributes = dimensions | {"gen_ai.token.modality": "unknown"}
                self._usage[category].add(count, attributes)
        if sample.attempts > 1:
            self._retries.add(sample.attempts - 1, dimensions)
        self._outcomes.add(1, dimensions | {"vertebra.outcome": sample.status})


class _Span:
    """Context manager of one lifecycle span: binds its trace context and records it on exit."""

    __slots__ = (
        "_attributes",
        "_ctx",
        "_export_name",
        "_finish",
        "_kind",
        "_name",
        "_old",
        "_parent",
        "_recorder",
        "_remote",
        "_sdk_scope",
        "_sdk_span",
        "_sdk_start_ns",
        "_start_ns",
    )

    def __init__(
        self,
        recorder: AgentTelemetryRecorder,
        name: str,
        attributes: dict[str, Any],
        remote_parent: TraceContext | None,
        kind: Literal["SERVER", "CLIENT", "INTERNAL"],
        export_name: str | None,
        finish: Callable[[int, BaseException | None], _Outcome | None] | None,
    ) -> None:
        self._recorder = recorder
        self._name = name
        self._attributes = attributes
        self._remote = remote_parent
        self._kind = kind
        self._export_name = export_name
        self._finish = finish

    def __enter__(self) -> TraceContext:
        old = _current_trace()
        remote = self._remote
        parent = remote or old
        self._start_ns = time.perf_counter_ns()
        ctx: TraceContext | None = None
        otel = self._recorder._otel
        if otel is not None:
            self._sdk_span: Span | None = None
            self._sdk_scope: AbstractContextManager[Span | None] | None = None
            self._sdk_start_ns = 0
            if not otel.provider_ready():
                if parent is None:
                    with suppress(Exception):
                        parent = otel.current()
            else:
                with suppress(Exception):
                    parent = parent or otel.current()
                    self._sdk_start_ns = time.time_ns()
                    sdk_span = self._sdk_span = otel.start_span(
                        self._export_name or self._name, self._kind, parent, remote is not None, self._sdk_start_ns
                    )
                    ctx = otel.to_native_context(sdk_span.get_span_context())
                    if ctx is not None and ctx != parent:
                        self._sdk_scope = otel.activate_span(sdk_span)
                    else:
                        ctx = None
        if ctx is None:
            if parent is not None:
                ctx = TraceContext(
                    trace_id=parent.trace_id,
                    span_id=new_span_id(),
                    trace_flags=parent.trace_flags,
                    version=parent.version,
                )
            else:
                trace_id, span_id = new_trace_ids()
                ctx = TraceContext(trace_id=trace_id, span_id=span_id)
        if otel is not None and self._sdk_scope is not None:
            self._sdk_scope.__enter__()
        self._old = old
        self._parent = parent
        self._ctx = ctx
        _bind_trace(ctx)
        return ctx

    def __exit__(self, exc_type: type[BaseException] | None, error: BaseException | None, traceback: Any) -> None:
        recorder = self._recorder
        otel = recorder._otel
        start_ns = self._start_ns
        duration_ns = time.perf_counter_ns() - start_ns
        outcome = "ok" if error is None else recorder._outcome(error)
        attributes = self._attributes
        try:
            try:
                if self._finish is not None:
                    outcome = self._finish(duration_ns, error) or outcome
                if error is not None:
                    attributes["error.type"] = type(error).__name__
                name = self._name
                ctx = self._ctx
                parent = self._parent
                parent_span_id = parent.span_id if parent is not None else None
                trace_id = ctx.trace_id
                span_id = ctx.span_id
                recorder._record_span(
                    (name, trace_id, span_id, parent_span_id, start_ns, duration_ns, _STATUS_CODES[outcome], attributes)
                )
                backlog = recorder._audit_backlog
                if backlog is None:
                    recorder.log_sink.write_bytes(
                        encode_json_bytes(
                            AgentAuditEvent(
                                event_type=name,
                                trace_id=trace_id,
                                span_id=span_id,
                                parent_span_id=parent_span_id,
                                duration_ns=duration_ns,
                                status=outcome,
                                attributes=attributes,
                            )
                        )
                    )
                else:
                    backlog.append(
                        (name, trace_id, span_id, parent_span_id, duration_ns, outcome, time.time(), attributes)
                    )
                    if recorder._audit_backlog is None and recorder._log_sink is not None:
                        recorder._flush_backlog(backlog, recorder._log_sink)
            finally:
                _bind_trace(self._old)
                if otel is not None and (sdk_span := self._sdk_span) is not None:
                    with suppress(Exception):
                        otel.finish_span(sdk_span, attributes, outcome, self._sdk_start_ns + duration_ns)
        finally:
            if otel is not None and self._sdk_scope is not None:
                self._sdk_scope.__exit__(exc_type, error, traceback)
