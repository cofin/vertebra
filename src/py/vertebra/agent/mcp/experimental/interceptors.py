"""Tool request interception subset of the pinned C# provider protocol."""

import inspect
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from copy import deepcopy
from typing import Any, Literal, TypeGuard

import anyio
import msgspec

from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.mcp.extensions import ExtensionBinding

INTERCEPTORS_EXTENSION = "io.modelcontextprotocol/interceptors"
INTERCEPTORS_REVISION = "b488d14e34564dbe4e325632bd73d5f29b25af78"
INTERCEPTORS_SOURCE = (
    "https://github.com/modelcontextprotocol/experimental-ext-interceptors/blob/"
    f"{INTERCEPTORS_REVISION}/csharp/sdk/README.md"
)
_EVENT = "tools/call"
_PHASE = "request"
_KINDS = frozenset({"validation", "mutation", "sink"})
logger = logging.getLogger(__name__)

type InterceptorKind = Literal["validation", "mutation", "sink"]
type InterceptorInvoker = Callable[[Mapping[str, Any], AgentContext], Mapping[str, Any] | Awaitable[Mapping[str, Any]]]
type InterceptorAuthorizer = Callable[[str, AgentContext], bool | Awaitable[bool]]
type Observation = Callable[[], Awaitable[None]]


class Interceptor(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Register one provider operation for the incoming tool request phase."""

    name: str
    kind: InterceptorKind
    invoke: InterceptorInvoker
    priority: int = 0
    description: str | None = None


class InterceptorsBinding:
    """Expose the provider calls and optionally compose native tool request rules.

    The request pipeline follows receiving-side order: validate the original
    request, then apply ordered mutations, then submit snapshots to an
    application-owned observation scheduler. Ordinary tool authorization and
    human confirmation still run through the tool's existing policy.
    """

    def __init__(
        self,
        interceptors: Sequence[Interceptor],
        *,
        authorize: InterceptorAuthorizer,
        pipeline: bool = False,
        submit_observation: Callable[[Observation], None] | None = None,
        timeout_ms: int = 5000,
    ) -> None:
        if not interceptors or not callable(authorize) or timeout_ms <= 0:
            msg = "Interceptors requires provider declarations, authorization, and a positive timeout"
            raise ValueError(msg)
        self._interceptors: dict[str, Interceptor] = {}
        for interceptor in sorted(interceptors, key=lambda item: (item.priority, item.name)):
            if (
                not interceptor.name
                or interceptor.name in self._interceptors
                or interceptor.kind not in _KINDS
                or not callable(interceptor.invoke)
            ):
                msg = "Interceptors requires unique named provider implementations"
                raise ValueError(msg)
            self._interceptors[interceptor.name] = interceptor
        if pipeline and submit_observation is None and any(item.kind == "sink" for item in interceptors):
            msg = "A pipeline with sink interceptors requires an observation scheduler"
            raise ValueError(msg)
        self._authorize = authorize
        self._pipeline = pipeline
        self._submit_observation = submit_observation
        self._timeout_ms = timeout_ms

    def binding(self) -> ExtensionBinding:
        """Advertise the selected provider contract and optional local execution chain."""
        return ExtensionBinding(
            identifier=INTERCEPTORS_EXTENSION,
            revision=INTERCEPTORS_REVISION,
            source=INTERCEPTORS_SOURCE,
            methods={"interceptors/list": self.list_interceptors, "interceptor/invoke": self.invoke_interceptor},
            before_tool_call=self._process if self._pipeline else None,
            experimental=True,
        )

    async def list_interceptors(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """List provider definitions visible to the verified caller."""
        event = params.get("event")
        cursor = params.get("cursor")
        if cursor is not None and not isinstance(cursor, str):
            raise _invalid("Invalid interceptor cursor")
        available = [
            item
            for item in self._interceptors.values()
            if event in (None, _EVENT) and await self._allowed(item.name, context)
        ]
        page = paginate_sequence(available, cursor)
        definitions = [
            {
                "name": item.name,
                "type": item.kind,
                "hooks": [{"events": [_EVENT], "phase": _PHASE}],
                "mode": "active",
                "failOpen": False,
                "priorityHint": item.priority,
                **({"description": item.description} if item.description is not None else {}),
            }
            for item in page.items
        ]
        output: dict[str, Any] = {"interceptors": definitions}
        if page.next_cursor is not None:
            output["nextCursor"] = page.next_cursor
        return output

    async def invoke_interceptor(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Dispatch the pinned phase envelope without trusting its principal claims."""
        name = params.get("name")
        item = self._interceptors.get(name) if isinstance(name, str) else None
        if item is None or not await self._allowed(item.name, context):
            raise _invalid("Unknown interceptor")
        payload = params.get("payload")
        if params.get("event") != _EVENT or params.get("phase") != _PHASE or not _valid_payload(payload):
            raise _invalid("Unsupported interceptor event, phase, or payload")
        timeout = params.get("timeoutMs", self._timeout_ms)
        if type(timeout) not in (int, float) or timeout <= 0:
            raise _invalid("Invalid interceptor timeout")
        invocation = self._envelope(item.name, payload)
        if "config" in params:
            invocation["config"] = deepcopy(params["config"])
        return await self._invoke(item, invocation, context, min(timeout, self._timeout_ms))

    async def _allowed(self, name: str, context: AgentContext) -> bool:
        decision = self._authorize(name, context)
        return await decision if inspect.isawaitable(decision) else decision

    async def _process(self, tool: str, arguments: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        payload: dict[str, Any] = {"name": tool, "arguments": dict(arguments)}
        validators = [item for item in self._interceptors.values() if item.kind == "validation"]
        outcomes: dict[str, dict[str, Any]] = {}

        async def validate(item: Interceptor) -> None:
            try:
                outcomes[item.name] = await self._invoke(
                    item, self._envelope(item.name, payload), context, self._timeout_ms
                )
            except JSONRPCException as err:
                outcomes[item.name] = {"failure": err}

        if validators:
            async with anyio.create_task_group() as group:
                for item in validators:
                    group.start_soon(validate, item)
        errors: list[dict[str, Any]] = []
        for item in validators:
            result = outcomes[item.name]
            if "failure" in result:
                raise result["failure"]
            if _blocks(result):
                errors.append({"interceptor": item.name, "messages": result.get("messages", [])})
        if errors:
            raise JSONRPCException(
                JSONRPCError(
                    code=INVALID_PARAMS, message="Interceptor validation failed", data={"validationErrors": errors}
                )
            )

        for item in self._interceptors.values():
            if item.kind == "mutation":
                result = await self._invoke(item, self._envelope(item.name, payload), context, self._timeout_ms)
                if result["modified"]:
                    payload = result["payload"]
        if self._submit_observation is not None:
            for item in self._interceptors.values():
                if item.kind == "sink":
                    self._submit_observation(self._observation(item, payload, context.fork()))
        return dict(payload.get("arguments", {}))

    @staticmethod
    def _envelope(name: str, payload: dict[str, Any]) -> dict[str, Any]:
        return {"name": name, "event": _EVENT, "phase": _PHASE, "payload": deepcopy(payload)}

    def _observation(self, item: Interceptor, payload: dict[str, Any], context: AgentContext) -> Observation:
        invocation = self._envelope(item.name, payload)

        async def observe() -> None:
            try:
                await self._invoke(item, invocation, context, self._timeout_ms)
            except JSONRPCException as exc:
                logger.warning("MCP interceptor observation failed (%s)", exc.error.code)

        return observe

    @staticmethod
    async def _invoke(
        item: Interceptor, envelope: dict[str, Any], context: AgentContext, timeout_ms: float
    ) -> dict[str, Any]:
        target = envelope["payload"]["name"]
        try:
            with anyio.fail_after(timeout_ms / 1000):
                output = item.invoke(envelope, context)
                result = await output if inspect.isawaitable(output) else output
        except TimeoutError as exc:
            raise JSONRPCException(JSONRPCError(code=-32000, message="Interceptor timed out")) from exc
        except Exception as exc:
            raise JSONRPCException(JSONRPCError(code=INTERNAL_ERROR, message="Interceptor failed")) from exc
        flag = {"validation": "valid", "mutation": "modified", "sink": "recorded"}[item.kind]
        if (
            not isinstance(result, Mapping)
            or result.get("type", item.kind) != item.kind
            or result.get("phase", _PHASE) != _PHASE
            or type(result.get(flag)) is not bool
        ):
            raise JSONRPCException(JSONRPCError(code=INTERNAL_ERROR, message="Invalid interceptor result"))
        payload = result.get("payload")
        if item.kind == "mutation" and result[flag] and (not _valid_payload(payload) or payload["name"] != target):
            raise JSONRPCException(JSONRPCError(code=INTERNAL_ERROR, message="Invalid interceptor mutation"))
        return {**result, "type": item.kind, "phase": _PHASE, "interceptor": item.name}


def _valid_payload(payload: Any) -> TypeGuard[dict[str, Any]]:
    return (
        isinstance(payload, dict)
        and set(payload) <= {"name", "arguments"}
        and isinstance(payload.get("name"), str)
        and isinstance(payload.get("arguments", {}), dict)
    )


def _blocks(result: dict[str, Any]) -> bool:
    if result["valid"]:
        return False
    severity = result.get("severity")
    if severity in ("warning", "info"):
        return False
    if severity != "error" and isinstance(messages := result.get("messages"), list) and messages:
        return any(
            not isinstance(message, Mapping) or message.get("severity") not in ("warning", "info")
            for message in messages
        )
    return True


def _invalid(message: str) -> JSONRPCException:
    return JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=message))


__all__ = [
    "INTERCEPTORS_EXTENSION",
    "INTERCEPTORS_REVISION",
    "INTERCEPTORS_SOURCE",
    "Interceptor",
    "InterceptorsBinding",
]
