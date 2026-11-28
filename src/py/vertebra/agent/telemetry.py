"""Agent lifecycle spans, token accounting, and audit events.

The optional OpenTelemetry bridge follows the GenAI semantic conventions at
https://github.com/open-telemetry/semantic-conventions-genai/tree/81b5d438519f868a186bff088d9de24aefdb2f6b.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext, suppress
from typing import TYPE_CHECKING, Any, Literal

import msgspec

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
from vertebra.telemetry.otel import GenAiMetricSample, GenAiRecorder, SpanData, SpanExporter, TraceContext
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
        self.log_sink = log_sink if log_sink is not None else LogSink()
        self.cost_table = cost_table if cost_table is not None else CostTable()
        self.genai_recorder = (
            genai_recorder if genai_recorder is not None else GenAiRecorder(cost_table=self.cost_table)
        )
        self._otel = (
            _OpenTelemetry(tracer_provider, meter_provider)
            if emit_otel or tracer_provider is not None or meter_provider is not None
            else None
        )

    def span_rpc(
        self,
        protocol: Literal["mcp", "a2a"],
        method: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
    ) -> AbstractContextManager[TraceContext]:
        """Start an incoming MCP or A2A JSON-RPC span with a validated remote parent."""
        attributes = {"rpc.system": protocol, "rpc.method": method}
        if protocol == "mcp":
            attributes[MCP_METHOD_NAME] = method
        return self._span(
            f"{protocol}.rpc.{method}",
            attributes,
            remote_parent=parse_w3c_trace_context(headers, params),
            kind="SERVER",
        )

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
    ) -> Iterator[dict[str, Any]]:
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

    @contextmanager
    def _span(
        self,
        name: str,
        attributes: dict[str, Any],
        *,
        remote_parent: TraceContext | None = None,
        kind: Literal["SERVER", "CLIENT", "INTERNAL"] = "INTERNAL",
        export_name: str | None = None,
        finish: Callable[[int, BaseException | None], _Outcome | None] | None = None,
    ) -> Iterator[TraceContext]:
        old_ctx = TraceContext.current()
        parent = remote_parent or old_ctx
        start_ns = time.perf_counter_ns()
        sdk_span: Span | None = None
        sdk_start_ns = 0
        ctx: TraceContext | None = None
        sdk_scope: AbstractContextManager[Span | None] = nullcontext()
        if self._otel is not None:
            with suppress(Exception):
                parent = parent or self._otel.current()
                sdk_start_ns = time.time_ns()
                sdk_span = self._otel.start_span(
                    export_name or name, kind, parent, remote_parent is not None, sdk_start_ns
                )
                ctx = self._otel.to_native_context(sdk_span.get_span_context())
                if ctx is not None and ctx != parent:
                    sdk_scope = self._otel.activate_span(sdk_span)
                else:
                    ctx = None
        ctx = ctx or (parent.new_child() if parent is not None else TraceContext.generate())
        with sdk_scope:
            TraceContext.set_current(ctx)
            error: BaseException | None = None
            try:
                yield ctx
            except BaseException as exc:
                error = exc
                raise
            finally:
                duration_ns = time.perf_counter_ns() - start_ns
                outcome = self._outcome(error)
                try:
                    if finish is not None:
                        outcome = finish(duration_ns, error) or outcome
                    self._record_lifecycle(name, ctx, parent, start_ns, duration_ns, attributes, outcome, error)
                finally:
                    TraceContext.set_current(old_ctx)
                    if sdk_span is not None and self._otel is not None:
                        with suppress(Exception):
                            self._otel.finish_span(sdk_span, attributes, outcome, sdk_start_ns + duration_ns)

    @staticmethod
    def _outcome(error: BaseException | None) -> _Outcome:
        if error is None:
            return "ok"
        if isinstance(error, GeneratorExit) or type(error).__name__ in ("CancelledError", "_TurnCancelled"):
            return "cancelled"
        return "error"

    def _record_lifecycle(
        self,
        name: str,
        ctx: TraceContext,
        parent: TraceContext | None,
        start_ns: int,
        duration_ns: int,
        attributes: dict[str, Any],
        outcome: _Outcome,
        error: BaseException | None,
    ) -> None:
        status_code = {"ok": 200, "error": 500, "cancelled": 499}[outcome]
        if error is not None:
            attributes["error.type"] = type(error).__name__
        parent_span_id = parent.span_id if parent is not None else None

        self.span_exporter.record_span(
            SpanData(
                name=name,
                trace_id=ctx.trace_id,
                span_id=ctx.span_id,
                parent_span_id=parent_span_id,
                start_ns=start_ns,
                duration_ns=duration_ns,
                status_code=status_code,
                attributes=attributes,
            )
        )
        self.log_sink.write_bytes(
            encode_json_bytes(
                AgentAuditEvent(
                    event_type=name,
                    trace_id=ctx.trace_id,
                    span_id=ctx.span_id,
                    parent_span_id=parent_span_id,
                    duration_ns=duration_ns,
                    status=outcome,
                    attributes=attributes,
                )
            )
        )


class _OpenTelemetry:
    """Translate native trace contexts and inference samples to the optional OTel API."""

    def __init__(self, tracer_provider: TracerProvider | None, meter_provider: MeterProvider | None) -> None:
        self._trace = ensure_module("opentelemetry.trace", package="opentelemetry-api", extra="opentelemetry")
        metrics = ensure_module("opentelemetry.metrics", package="opentelemetry-api", extra="opentelemetry")
        self._tracer: Tracer = self._trace.get_tracer("vertebra.agent", tracer_provider=tracer_provider)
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

    def current(self) -> TraceContext | None:
        return self.to_native_context(self._trace.get_current_span().get_span_context())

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
