"""Agent definitions, multimodal conversation messages, and structured multi-agent delegation."""

import contextvars
import inspect
import uuid
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal, cast

import msgspec

from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool, ToolArgumentError, ToolCall, ToolResult
from vertebra.agent.providers.types import ContentPart, TextPart
from vertebra.agent.workflow.graph import Node, WorkflowContext
from vertebra.agent.workflow.graph import Workflow as GraphWorkflow
from vertebra.agent.workflow.scheduler import validate_json_schema
from vertebra.utils.module_loader import import_module
from vertebra.utils.serializers import decode_json, encode_json, schema_components, to_json_builtins

__all__ = (
    "FINISH_TASK_TOOL_NAME",
    "TRANSFER_TOOL_NAME",
    "Agent",
    "AgentGroup",
    "AgentMessage",
    "ProviderReplay",
    "bind_active_provider",
    "build_finish_task_tool",
    "current_active_provider",
    "resolve_json_schema",
    "validate_schema_payload",
)

TRANSFER_TOOL_NAME: str = "transfer_to_agent"
FINISH_TASK_TOOL_NAME: str = "finish_task"
DEFAULT_AGENT_MODEL: str = "gemini-4-hydrogen"

type SchemaInput = type[msgspec.Struct] | Mapping[str, Any]

_ACTIVE_PROVIDER: contextvars.ContextVar[Any] = contextvars.ContextVar(
    "vertebra_agent_active_provider",
    default=None,
)
_DEFAULT_PROMPT_INPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {"prompt": {"type": "string"}},
    "required": ["prompt"],
}
_DEFAULT_FLEXIBLE_INPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {"input": {"description": "Optional structured or text input payload"}},
    "additionalProperties": True,
}
_JSON_DECODE_TYPES: frozenset[str] = frozenset({"object", "array", "integer", "number", "boolean", "null"})


def current_active_provider() -> Any:
    """Return the active ``ModelProvider`` bound for nested delegation tools, or ``None``."""
    return _ACTIVE_PROVIDER.get()


@contextmanager
def bind_active_provider(provider: Any) -> Generator[Any]:
    """Bind ``provider`` to the active context so nested delegation tools inherit it."""
    token = _ACTIVE_PROVIDER.set(provider)
    try:
        yield provider
    finally:
        _ACTIVE_PROVIDER.reset(token)


def resolve_json_schema(schema: SchemaInput | None) -> dict[str, Any] | None:
    """Convert a ``msgspec.Struct`` subclass or JSON Schema mapping into a JSON Schema dict."""
    raw_schema = cast("object", schema)
    if raw_schema is None:
        return None
    if isinstance(raw_schema, Mapping):
        return dict(raw_schema)
    if isinstance(raw_schema, type) and issubclass(raw_schema, msgspec.Struct):
        (root_schema,), component_defs = schema_components((raw_schema,))
        schema_dict = dict(root_schema)
        ref = schema_dict.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            ref_name = ref.removeprefix("#/$defs/")
            if ref_name in component_defs:
                target_def = dict(component_defs.pop(ref_name))
                if component_defs:
                    target_def["$defs"] = dict(component_defs)
                return target_def
        if component_defs:
            schema_dict["$defs"] = dict(component_defs)
        return schema_dict
    msg = f"Expected msgspec.Struct subclass or JSON Schema mapping, got {type(schema).__name__}"
    raise TypeError(msg)


def validate_schema_payload(
    payload: Any,
    schema: SchemaInput | None,
    *,
    param_name: str = "payload",
) -> Any:
    """Validate and coerce ``payload`` against a ``msgspec.Struct`` or JSON Schema mapping.

    Raises:
        ToolArgumentError: When ``payload`` fails schema validation or JSON decoding.
        TypeError: When ``schema`` is neither ``None``, a ``Mapping``, nor a ``msgspec.Struct``.
    """
    raw_schema = cast("object", schema)
    if raw_schema is None:
        return payload
    if isinstance(raw_schema, type) and issubclass(raw_schema, msgspec.Struct):
        try:
            if isinstance(payload, str):
                return decode_json(payload, type=raw_schema)
            return msgspec.convert(payload, type=raw_schema, strict=True)
        except (msgspec.DecodeError, msgspec.ValidationError, TypeError) as exc:
            raise ToolArgumentError(
                param_name=param_name,
                message=str(exc),
                pointer=f"/{param_name}",
            ) from exc
    if isinstance(raw_schema, Mapping):
        candidate = payload
        if isinstance(payload, str) and _schema_expects_json_value(raw_schema):
            try:
                candidate = decode_json(payload)
            except msgspec.DecodeError as exc:
                raise ToolArgumentError(
                    param_name=param_name,
                    message=f"Invalid JSON payload: {exc}",
                    pointer=f"/{param_name}",
                ) from exc
        normalized = to_json_builtins(candidate)
        try:
            validate_json_schema(normalized, raw_schema)
        except ValueError as exc:
            raise ToolArgumentError(
                param_name=param_name,
                message=str(exc),
                pointer=f"/{param_name}",
            ) from exc
        return candidate
    msg = f"Expected msgspec.Struct subclass or JSON Schema mapping, got {type(schema).__name__}"
    raise TypeError(msg)


class ProviderReplay(msgspec.Struct, frozen=True, kw_only=True):
    """Opaque response state for the originating provider endpoint and model."""

    provider_key: str
    model: str
    state: dict[str, Any]


class AgentMessage(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized message representation in an agent conversation transcript."""

    role: Literal["user", "assistant", "system", "tool"]
    """Conversational speaker role (`"user"`, `"assistant"`, `"system"`, or `"tool"`)."""
    content: str | Sequence[ContentPart] = ""
    """Text body or ordered multimodal content parts of the message."""
    name: str | None = None
    """Optional sender or tool name associated with the message."""
    tool_call_id: str | None = None
    """Correlation identifier linking a `"tool"` message to its originating `ToolCall`."""
    tool_calls: tuple[ToolCall, ...] = ()
    """Tool invocations requested by an `"assistant"` turn."""
    metadata: dict[str, Any] = msgspec.field(default_factory=dict)
    """Arbitrary structured metadata attached to the message."""
    tool_result: ToolResult | None = None
    """Structured output or error for a tool result message."""
    provider_replay: ProviderReplay | None = None
    """Application-owned state for replay to the originating model endpoint."""
    pending_agent: str | None = None
    """Agent owning this tool batch while the turn waits for approval."""
    pending_confirmation: str | None = None
    """Internal reference to the outstanding approval decision."""
    pending_approvals: tuple[str, ...] = ()
    """Internal references to approvals retained until the full tool batch can run."""

    def __post_init__(self) -> None:
        """Freeze sequence content into an immutable tuple of ``ContentPart`` items."""
        if not isinstance(self.content, (str, tuple)):
            msgspec.structs.force_setattr(self, "content", tuple(self.content))

    @property
    def text_content(self) -> str:
        """Return plain text concatenated from ``str`` or ``TextPart`` content."""
        if isinstance(self.content, str):
            return self.content
        return "".join(part.text for part in self.content if isinstance(part, TextPart))


class Agent(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration, mode, schema contracts, and tool registry for a single autonomous agent."""

    name: str
    """Unique identifier of the agent within an `AgentRuntime` or `AgentGroup`."""
    description: str = ""
    """Summary of the agent's responsibilities used for routing and transfers."""
    system_instruction: str = ""
    """System prompt guiding model behavior during turns."""
    model: str = DEFAULT_AGENT_MODEL
    """Default model identifier used by the `ModelProvider`."""
    mode: Literal["chat", "task", "single_turn"] = "chat"
    """Execution mode controlling delegation, completion tools, and turn loop termination."""
    input_schema: type[msgspec.Struct] | dict[str, Any] | None = None
    """Optional structured input schema used when exposing or delegating to this agent as a tool."""
    output_schema: type[msgspec.Struct] | dict[str, Any] | None = None
    """Optional structured output schema validated on task completion or tool delegation."""
    tools: tuple[Tool, ...] = ()
    """Callable `Tool` descriptors registered on this agent."""
    skills: tuple[Any, ...] = ()
    """Progressive MCP skills attached to this agent."""
    metadata: dict[str, Any] = msgspec.field(default_factory=dict)
    """Custom configuration metadata associated with the agent."""
    workflow_engine: Any = None
    """Optional persistent ``WorkflowEngine`` shared by wrapped graph workflow tools."""

    if TYPE_CHECKING:

        def __init__(
            self,
            *,
            name: str,
            description: str = "",
            system_instruction: str = "",
            model: str = DEFAULT_AGENT_MODEL,
            mode: Literal["chat", "task", "single_turn"] = "chat",
            input_schema: type[msgspec.Struct] | dict[str, Any] | None = None,
            output_schema: type[msgspec.Struct] | dict[str, Any] | None = None,
            tools: Sequence[Tool | GraphWorkflow | Node | Callable[..., Any]] = (),
            skills: tuple[Any, ...] = (),
            metadata: dict[str, Any] = ...,
            workflow_engine: Any = None,
        ) -> None: ...

    def __post_init__(self) -> None:
        mode: object = self.mode
        if mode not in ("chat", "task", "single_turn"):
            msg = f"Invalid agent mode '{self.mode}' for agent '{self.name}'; expected 'chat', 'task', or 'single_turn'"
            raise ValueError(msg)
        resolve_json_schema(self.input_schema)
        resolve_json_schema(self.output_schema)

        shared_engine = self.workflow_engine
        if shared_engine is None and any(isinstance(entry, GraphWorkflow) for entry in self.tools):
            engine_mod = import_module("vertebra.agent.workflow.engine")
            shared_engine = engine_mod.WorkflowEngine()
            msgspec.structs.force_setattr(self, "workflow_engine", shared_engine)

        normalized: list[Tool] = []
        names: set[str] = set()
        for entry in self.tools:
            t = _coerce_agent_tool(entry, agent_name=self.name, workflow_engine=shared_engine)
            if t.name in (TRANSFER_TOOL_NAME, FINISH_TASK_TOOL_NAME):
                msg = f"Cannot manually register reserved tool '{t.name}' on agent '{self.name}'"
                raise ValueError(msg)
            if t.name in names:
                msg = f"Duplicate tool name '{t.name}' registered on agent '{self.name}'"
                raise ValueError(msg)
            names.add(t.name)
            normalized.append(t)
        if not isinstance(cast("object", self.tools), tuple) or any(
            orig is not norm for orig, norm in zip(self.tools, normalized, strict=True)
        ):
            msgspec.structs.force_setattr(self, "tools", tuple(normalized))

    def get_tool(self, name: str) -> Tool | None:
        """Retrieve a registered tool by exact name."""
        for t in self.tools:
            if t.name == name:
                return t
        return None

    def list_tools(self) -> list[Tool]:
        """Return all tools registered on this agent."""
        return list(self.tools)

    def as_tool(
        self,
        *,
        name: str | None = None,
        description: str | None = None,
        skip_summarization: bool = False,
        model_provider: Any = None,
        runtime: Any = None,
    ) -> Tool:
        """Expose this agent as a schema-validated callable ``Tool`` for parent orchestrators."""
        tool_name = name or self.name
        tool_description = (
            description if description is not None else (self.description or f"Delegate to '{self.name}'")
        )
        resolved_input_schema = resolve_json_schema(self.input_schema) or dict(_DEFAULT_PROMPT_INPUT_SCHEMA)
        resolved_output_schema = resolve_json_schema(self.output_schema)

        async def _invoke_agent(context: AgentContext | None = None, **kwargs: Any) -> Any:
            if self.input_schema is not None:
                validated_input = validate_schema_payload(kwargs, self.input_schema, param_name=tool_name)
                if (
                    isinstance(validated_input, Mapping)
                    and len(validated_input) == 1
                    and "prompt" in validated_input
                    and isinstance(validated_input["prompt"], str)
                ):
                    prompt = validated_input["prompt"]
                else:
                    prompt = encode_json(validated_input)
            else:
                validated_input = validate_schema_payload(kwargs, resolved_input_schema, param_name=tool_name)
                prompt = str(validated_input["prompt"])

            runtime_mod = import_module("vertebra.agent.runtime")
            if runtime is not None:
                runtime_agent = getattr(runtime, "agent", None)
                target_name = (
                    self.name
                    if isinstance(runtime_agent, AgentGroup) and runtime_agent.get_agent(self.name) is not None
                    else None
                )
                turn_request = runtime_mod.TurnRequest(prompt=prompt, agent_name=target_name)
                turn_response = await runtime.run_turn(turn_request, context=context)
            else:
                provider = model_provider if model_provider is not None else current_active_provider()
                child_runtime = runtime_mod.AgentRuntime(agent=self, model_provider=provider)
                turn_response = await child_runtime.run_turn(runtime_mod.TurnRequest(prompt=prompt), context=context)

            if turn_response.status != "completed":
                msg = f"Delegated agent '{self.name}' turn ended with status '{turn_response.status}'"
                raise RuntimeError(msg)

            raw_output: Any = turn_response.text
            for res in reversed(turn_response.tool_results):
                if res.name == FINISH_TASK_TOOL_NAME and not res.is_error:
                    raw_output = res.output
                    break

            if self.output_schema is not None:
                return validate_schema_payload(raw_output, self.output_schema, param_name=tool_name)
            return raw_output

        _invoke_agent.__name__ = tool_name
        _invoke_agent.__doc__ = tool_description
        return Tool(
            _invoke_agent,
            name=tool_name,
            description=tool_description,
            input_schema=resolved_input_schema,
            output_schema=resolved_output_schema,
            skip_summarization=skip_summarization,
        )


def build_finish_task_tool(agent: Agent) -> Tool:
    """Build the ``finish_task`` completion tool validating against ``agent.output_schema``."""
    resolved_output_schema = resolve_json_schema(agent.output_schema)
    expects_object = _is_object_json_schema(resolved_output_schema)
    if resolved_output_schema is None:
        tool_input_schema: dict[str, Any] = {
            "type": "object",
            "properties": {"result": {"description": "Final task result payload"}},
            "additionalProperties": True,
        }
    elif expects_object:
        tool_input_schema = resolved_output_schema
    else:
        tool_input_schema = {
            "type": "object",
            "properties": {"result": resolved_output_schema},
            "required": ["result"],
        }

    async def finish_task(**kwargs: Any) -> Any:
        """Complete the current task with a validated final result payload."""
        if agent.output_schema is None:
            if len(kwargs) == 1 and "result" in kwargs:
                return kwargs["result"]
            return dict(kwargs)
        if expects_object or isinstance(agent.output_schema, type):
            validated = validate_schema_payload(kwargs, agent.output_schema, param_name=FINISH_TASK_TOOL_NAME)
            return msgspec.to_builtins(validated) if isinstance(validated, msgspec.Struct) else validated
        if "result" not in kwargs:
            raise ToolArgumentError(
                param_name="result",
                message="Missing required parameter: result",
                pointer="/result",
            )
        return validate_schema_payload(kwargs["result"], agent.output_schema, param_name="result")

    finish_task.__name__ = FINISH_TASK_TOOL_NAME
    return Tool(
        finish_task,
        name=FINISH_TASK_TOOL_NAME,
        description="Complete the assigned task and return the final structured result.",
        input_schema=tool_input_schema,
        output_schema=resolved_output_schema,
        skip_summarization=True,
    )


class AgentGroup:
    """Group of collaborating agents with dynamic transfer and typed delegation synthesis."""

    def __init__(
        self,
        name: str,
        agents: Sequence[Agent],
        default_agent: str | None = None,
        *,
        default_agent_name: str | None = None,
    ) -> None:
        if not agents:
            raise ValueError("AgentGroup must contain at least one Agent")

        self.name = name
        self._agents: dict[str, Agent] = {a.name: a for a in agents}
        resolved_default = default_agent or default_agent_name or agents[0].name
        self.default_agent: str = resolved_default
        if self.default_agent not in self._agents:
            raise ValueError(f"Default agent '{self.default_agent}' not in agent group")

        self.transfer_tool: Tool = self._synthesize_transfer_tool()
        self._delegation_tools: dict[str, Tool] = {
            member.name: member.as_tool(name=f"delegate_{member.name}")
            for member in self._agents.values()
            if member.mode in ("task", "single_turn")
        }

    def get_agent(self, name: str) -> Agent | None:
        """Retrieve a member agent by name."""
        return self._agents.get(name)

    def get_agent_tools(self, agent_name: str) -> tuple[Tool, ...]:
        """Return member agent tools augmented according to the agent's mode."""
        ag = self._agents.get(agent_name)
        if ag is None:
            raise KeyError(f"Agent '{agent_name}' not in group '{self.name}'")
        if ag.mode == "single_turn":
            return ag.tools
        if ag.mode == "task":
            return (*ag.tools, build_finish_task_tool(ag))
        delegates = tuple(tool for member_name, tool in self._delegation_tools.items() if member_name != agent_name)
        return (*ag.tools, self.transfer_tool, *delegates)

    def list_agents(self) -> list[Agent]:
        """Return all member agents in the group."""
        return list(self._agents.values())

    def _synthesize_transfer_tool(self) -> Tool:
        agent_names = sorted(self._agents.keys())

        def transfer_to_agent(target_agent: str, reason: str = "") -> dict[str, Any]:
            """Transfer conversation control to another specialist agent in the group."""
            if target_agent not in self._agents:
                return {"error": f"Agent '{target_agent}' not found in group '{self.name}'"}
            return {"transferred": True, "target_agent": target_agent, "reason": reason}

        transfer_to_agent.__name__ = TRANSFER_TOOL_NAME

        schema: dict[str, Any] = {
            "type": "object",
            "properties": {
                "target_agent": {
                    "type": "string",
                    "enum": agent_names,
                    "description": "Name of the target specialist agent to transfer to",
                },
                "reason": {
                    "type": "string",
                    "description": "Explanation of why this task is being delegated",
                },
            },
            "required": ["target_agent"],
        }

        return Tool(
            transfer_to_agent,
            name=TRANSFER_TOOL_NAME,
            description="Transfer conversation control to another specialist agent in the group.",
            input_schema=schema,
        )


def _schema_expects_json_value(schema: Mapping[str, Any]) -> bool:
    raw_type = schema.get("type")
    if raw_type == "string":
        return False
    if isinstance(raw_type, str) and raw_type in _JSON_DECODE_TYPES:
        return True
    if isinstance(raw_type, list) and "string" not in raw_type:
        return True
    return raw_type is None and any(key in schema for key in ("properties", "items", "$ref", "anyOf", "oneOf", "const"))


def _is_object_json_schema(schema: Mapping[str, Any] | None) -> bool:
    if schema is None:
        return False
    return schema.get("type") == "object" or "properties" in schema


def _wrap_workflow_as_tool(wf: Any, *, workflow_engine: Any = None) -> Tool:
    wf_name = str(wf.name)
    wf_description = str(getattr(wf, "description", "") or f"Run workflow '{wf_name}'")
    raw_input_schema = getattr(wf, "input_schema", None)
    resolved_input_schema = resolve_json_schema(raw_input_schema)
    tool_input_schema = resolved_input_schema or dict(_DEFAULT_FLEXIBLE_INPUT_SCHEMA)
    bound_engine: Any = workflow_engine

    async def _run_workflow(context: AgentContext | None = None, **kwargs: Any) -> Any:
        nonlocal bound_engine
        if raw_input_schema is not None:
            has_input_prop = resolved_input_schema is not None and "input" in (
                resolved_input_schema.get("properties") or {}
            )
            raw_input = (
                kwargs["input"] if len(kwargs) == 1 and "input" in kwargs and not has_input_prop else dict(kwargs)
            )
            wf_input = validate_schema_payload(raw_input, raw_input_schema, param_name=wf_name)
        elif len(kwargs) == 1 and "input" in kwargs:
            wf_input = kwargs["input"]
        elif not kwargs:
            wf_input = None
        else:
            wf_input = dict(kwargs)

        if isinstance(wf, GraphWorkflow):
            ctx_engine = context.metadata.get("workflow_engine") if context is not None else None
            engine = ctx_engine if ctx_engine is not None else bound_engine
            if engine is None:
                engine_mod = import_module("vertebra.agent.workflow.engine")
                bound_engine = engine_mod.WorkflowEngine()
                engine = bound_engine
            ctx = await engine.run(wf, input=wf_input, context=context)
        else:
            ctx = WorkflowContext(
                run_id=f"tool_{uuid.uuid4().hex[:12]}",
                workflow_name=wf_name,
                agent_context=context,
                input=wf_input,
            )
            outcome = await wf.run(ctx, wf_input)
            if not isinstance(outcome, WorkflowContext):
                return outcome
            ctx = outcome

        if ctx.status == "paused":
            return {
                "status": "paused",
                "run_id": ctx.run_id,
                "pending_interrupts": [to_json_builtins(intr) for intr in ctx.pending_interrupts.values()],
            }
        return ctx.last_output

    _run_workflow.__name__ = wf_name
    _run_workflow.__doc__ = wf_description
    return Tool(
        _run_workflow,
        name=wf_name,
        description=wf_description,
        input_schema=tool_input_schema,
        skip_summarization=True,
    )


def _wrap_node_as_tool(node_obj: Any) -> Tool:
    node_name = str(node_obj.name)
    raw_doc = inspect.getdoc(getattr(node_obj, "fn", None)) or ""
    node_description = str(getattr(node_obj, "description", "") or raw_doc or f"Run workflow node '{node_name}'")

    async def _run_node(context: AgentContext | None = None, **kwargs: Any) -> Any:
        if len(kwargs) == 1 and "input" in kwargs:
            node_input = kwargs["input"]
        elif len(kwargs) == 1 and "node_input" in kwargs:
            node_input = kwargs["node_input"]
        elif not kwargs:
            node_input = None
        else:
            node_input = dict(kwargs)
        ctx = WorkflowContext(
            run_id=f"tool_{uuid.uuid4().hex[:12]}",
            workflow_name=node_name,
            agent_context=context,
            input=node_input,
        )
        return await node_obj.run(ctx, node_input)

    _run_node.__name__ = node_name
    _run_node.__doc__ = node_description
    return Tool(
        _run_node,
        name=node_name,
        description=node_description,
        input_schema=dict(_DEFAULT_FLEXIBLE_INPUT_SCHEMA),
        skip_summarization=True,
    )


def _coerce_agent_tool(entry: Any, *, agent_name: str, workflow_engine: Any = None) -> Tool:
    if isinstance(entry, Tool):
        return entry
    entry_name = getattr(entry, "name", None)
    entry_run = getattr(entry, "run", None)
    if (
        isinstance(entry_name, str)
        and entry_name.strip()
        and callable(entry_run)
        and inspect.iscoroutinefunction(entry_run)
    ):
        if hasattr(entry, "edges"):
            return _wrap_workflow_as_tool(entry, workflow_engine=workflow_engine)
        return _wrap_node_as_tool(entry)
    msg = f"Agent '{agent_name}' tools entries must be Tool, Workflow, or Node instances, got {type(entry).__name__}"
    raise TypeError(msg)
