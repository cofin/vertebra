"""Tool listing, invocation, confirmation, continuation, and output formatting mixin for ``MCPCore``."""

import dataclasses
import functools
import hashlib
import inspect
import logging
import secrets
import types
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Final, NoReturn, Union, cast, get_args, get_origin

import msgspec
from msgspec.inspect import is_struct

from vertebra.agent.core.context import (
    AgentContext,
    bind_agent_context,
    current_agent_context,
    freeze_request_meta,
    reset_agent_context,
)
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.guards import BudgetExceededError, PermissionDeniedError, RateLimitExceededError
from vertebra.agent.core.jsonrpc import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    METHOD_NOT_FOUND,
    JSONRPCError,
    JSONRPCException,
)
from vertebra.agent.core.schema import SchemaBuilder, ToolArgumentError, ToolExposure, ToolSpec
from vertebra.agent.mcp._core.base import (
    CONFIRMATION_CONTEXT_KEY,
    CONFIRMATION_REQUIRED,
    CONFIRMATION_TOKEN_META_KEY,
    CONFIRMED_ACTION_CONTEXT_KEY,
    MAX_STATEFUL_INPUT_ROUNDS,
    PERMISSION_DENIED,
    RATE_LIMITED,
    CoreBase,
)
from vertebra.agent.mcp._core.streams import TaskHandlers
from vertebra.agent.mcp.context import MCPContext
from vertebra.agent.mcp.models import (
    MCP_PROTOCOL_VERSION,
    MCP_SESSION_PROTOCOL_VERSION,
    BlobContent,
    ContentBlock,
    EmbeddedResourceContent,
    ResourceLinkContent,
    TextContent,
    ToolCallOutput,
)
from vertebra.agent.mcp.mrtr import (
    _CONFIRMATION_INPUT_KEY,
    _CONFIRMATION_STATE_KEY,
    CONTINUATION_CONTEXT_KEY,
    CacheMRTRStore,
    ElicitParameter,
    MCPInputRequest,
    MCPInputRequired,
    MCPInputRequiredError,
    MCPStepContinuation,
    MRTRManager,
    build_elicit_request,
    check_request,
    check_response,
    extract_elicit_parameters,
    extract_elicit_value,
)
from vertebra.cache import AsyncCacheStore
from vertebra.di import (
    DependencyBinding,
    DependencyKey,
    DIContext,
    DIRegistrationError,
    DIRegistry,
    MissingProviderError,
)
from vertebra.di.core import unwrap_optional_type
from vertebra.utils.concurrency import run_sync
from vertebra.utils.serializers import decode_json, encode_json_bytes, encode_json_sorted

if TYPE_CHECKING:
    from vertebra.agent.core.schema import Tool
    from vertebra.agent.mcp.extensions import ExtensionBinding

__all__ = ("ToolHandlers",)

logger = logging.getLogger("vertebra.agent.mcp.service")
_UNSET_META: Final[object] = object()
_ELICIT_STATE_KEY: Final[str] = "__vertebra_elicit__"


class ToolHandlers(CoreBase):
    """Tool listing, invocation, confirmation, MRTR continuation, and output formatting for ``MCPCore``."""

    @staticmethod
    def _raise_guard_error(
        tool_name: str,
        exc: PermissionDeniedError | RateLimitExceededError | BudgetExceededError,
    ) -> NoReturn:
        if isinstance(exc, PermissionDeniedError):
            reason = str(exc) or "Permission denied"
            raise JSONRPCException(
                JSONRPCError(
                    code=PERMISSION_DENIED,
                    message=reason,
                    data={"tool": tool_name, "reason": reason},
                )
            ) from exc
        reason = str(exc) or "Rate limit exceeded"
        raise JSONRPCException(
            JSONRPCError(
                code=RATE_LIMITED,
                message=reason,
                data={"tool": tool_name, "reason": reason},
            )
        ) from exc

    def _mcp_tool_visible(self, spec: ToolSpec, context: AgentContext | None) -> bool:
        audience = context.metadata.get("mcp_app_audience") if context is not None else None
        return self.registry.mcp_tool_visible(
            spec,
            apps_enabled=self._client_supports_ui(context),
            hide_app_only=self.config.hide_app_only_tools,
            audience=audience if audience in ("host", "model", "app") else "host",
        )

    @staticmethod
    async def _project_tool_result(
        bindings: "tuple[ExtensionBinding, ...]", name: str, result: dict[str, Any], caller: AgentContext
    ) -> dict[str, Any]:
        for binding in bindings:
            if binding.project_tool_result is not None:
                projection = binding.project_tool_result(name, result, caller)
                result = await projection if inspect.isawaitable(projection) else projection
        return result

    def _client_supports_a2ui(self, context: AgentContext) -> bool:
        del context
        return False

    async def _handle_tools_list(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """List registered tools with cursor pagination, visibility filtering, and per-peer UI/A2UI metadata."""
        cursor = params.get("cursor") if params is not None else None
        specs = self.registry.list_specs(exposure="mcp")
        scopes = self._catalog_scopes(params, context)
        specs = [
            spec
            for spec in specs
            if self._mcp_tool_visible(spec, context) and all(spec.name in scope.tools for scope in scopes)
        ]
        page = paginate_sequence(specs, cursor=cursor, page_size=50)
        supported_ui = self._client_supports_ui(context)
        supported_a2ui = self._client_supports_a2ui(context)
        bindings = self._active_tool_bindings(context)
        default_version = (
            MCP_PROTOCOL_VERSION if context.metadata.get("mcp_stateless_mode") else MCP_SESSION_PROTOCOL_VERSION
        )
        protocol_version = str(context.metadata.get("mcp_protocol_version", default_version))
        emit_task_support = protocol_version == MCP_SESSION_PROTOCOL_VERSION
        tool_dicts: list[dict[str, Any]] = []
        for spec in page.items:
            item = (
                self.registry.project_mcp_tool(spec, apps_enabled=supported_ui, a2ui_enabled=True)
                if supported_a2ui
                else self.registry.project_mcp_tool(spec, apps_enabled=supported_ui)
            )
            needs_task_support = emit_task_support and spec.task_support is not None
            if scopes or bindings or spec.icons or needs_task_support:
                item = dict(item)
            if needs_task_support:
                item["execution"] = {"taskSupport": spec.task_support}
            if spec.icons and "icons" not in item:
                item["icons"] = [icon.to_mcp_dict() for icon in spec.icons]
            for scoped in scopes:
                if (description := scoped.tools.get(spec.name)) is not None:
                    item["description"] = description
            for binding in bindings:
                if binding.project_tool is not None:
                    item = binding.project_tool(item, context)
            tool_dicts.append(item)

        res: dict[str, Any] = {"tools": tool_dicts}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return self._with_meta("tools/list", res, cacheable=True, context=context)

    async def _route_tools_call(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Run ``tools/call`` for the router, whose caller stamps stateless results once."""
        return await self._handle_tools_call(params, context=context, defer_stateless_meta=True)

    async def _prepare_tool_invocation(
        self,
        tool_name: str,
        arguments: dict[str, Any],
        params: Mapping[str, Any],
        caller: AgentContext | None,
        exposure: ToolExposure,
    ) -> "tuple[dict[str, Any], tuple[ExtensionBinding, ...], bool, bool, bool, dict[str, Any] | None]":
        active_bindings = self._active_tool_bindings(caller) if exposure == "mcp" else ()
        for binding in active_bindings:
            if binding.before_tool_call is not None and caller is not None:
                updated = binding.before_tool_call(tool_name, arguments, caller)
                if inspect.isawaitable(updated):
                    updated = await updated
                if updated is not None:
                    arguments = dict(updated)

        consumed_request_state = False
        allow_background = True
        allow_continuation = True
        if caller is not None and exposure == "mcp":
            for binding in self._bindings.bindings:
                if binding.prepare_tool_call is None or MCP_PROTOCOL_VERSION not in binding.protocol_versions:
                    continue
                preparation = binding.prepare_tool_call(
                    tool_name, arguments, params, caller, binding in active_bindings
                )
                step = await preparation if inspect.isawaitable(preparation) else preparation
                if step is None:
                    continue
                if step.result is not None:
                    return (
                        arguments,
                        active_bindings,
                        consumed_request_state,
                        allow_background,
                        allow_continuation,
                        step.result,
                    )
                consumed_request_state |= step.consumed_request_state
                allow_background &= step.allow_background
                allow_continuation &= step.allow_continuation
        return arguments, active_bindings, consumed_request_state, allow_background, allow_continuation, None

    async def _enforce_tool_confirmation(
        self,
        target_tool: "Tool",
        tool_name: str,
        call_id: str,
        arguments: dict[str, Any],
        params: Mapping[str, Any],
        meta: Any,
        caller: AgentContext | None,
        *,
        stateless: bool,
        allow_continuation: bool,
    ) -> tuple[bool, dict[str, Any] | None]:
        confirmed = await target_tool.should_confirm(arguments, caller)
        if confirmed and not await self._consume_confirmation(tool_name, arguments, meta, caller):
            has_explicit_token = isinstance(meta, Mapping) and CONFIRMATION_TOKEN_META_KEY in meta
            if has_explicit_token or not self._client_supports_form_elicitation(caller):
                await self._raise_confirmation_required(tool_name, call_id, arguments, caller)
            elif stateless or not self._has_stateful_request_channel(caller):
                if not allow_continuation:
                    await self._raise_confirmation_required(tool_name, call_id, arguments, caller)
                else:
                    return confirmed, await self._issue_confirmation_continuation(
                        "tools/call", params, caller, tool_name, arguments
                    )
            else:
                await self._request_stateful_confirmation(
                    tool_name,
                    arguments,
                    caller,
                    timeout_s=self.config.confirmation_timeout_seconds,
                )
        return confirmed, None

    async def _start_promoted_session_task(
        self,
        target_tool: "Tool",
        arguments: dict[str, Any],
        caller: AgentContext | None,
        *,
        ttl_ms: int | None = None,
        confirmed: bool = False,
        confirmed_action: str | None = None,
        frozen_meta: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        task_caller = self._context_with_continuation(
            caller,
            None,
            confirmed=confirmed,
            confirmed_action=confirmed_action,
            meta=frozen_meta,
        )
        task = await self.start_tool_task(target_tool, arguments, task_caller, ttl_ms=ttl_ms)
        return self._with_meta("tools/call", {"task": TaskHandlers._task_to_dict(task)}, context=caller)

    async def _maybe_promote_tool_task(
        self,
        target_tool: "Tool",
        spec: ToolSpec,
        arguments: dict[str, Any],
        meta: Any,
        caller: AgentContext | None,
        active_bindings: "tuple[ExtensionBinding, ...]",
        *,
        stateless: bool,
        allow_background: bool,
        params: Mapping[str, Any] | None = None,
        inline_run: bool = False,
        confirmed: bool = False,
        confirmed_action: str | None = None,
        frozen_meta: Mapping[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        if stateless and caller is not None and allow_background and self.config.task_promoter is not None:
            task_binding = self._bindings.binding_for_method("tasks/get", MCP_PROTOCOL_VERSION)
            if task_binding is not None and task_binding.format_task is not None:
                promote = self.config.task_promoter(spec, arguments, caller)
                selected = await promote if inspect.isawaitable(promote) else promote
                if selected and task_binding in active_bindings:
                    task_caller = self._context_with_continuation(
                        caller,
                        None,
                        confirmed=confirmed,
                        confirmed_action=confirmed_action,
                        meta=frozen_meta,
                    )
                    task = await self.start_tool_task(target_tool, arguments, task_caller)
                    return task_binding.format_task(task)
                if selected == "required":
                    raise JSONRPCException(
                        JSONRPCError(
                            code=-32021,
                            message="Tool requires MCP Tasks support",
                            data={"requiredCapabilities": {"extensions": {task_binding.identifier: {}}}},
                        )
                    )
        elif not stateless and not inline_run:
            raw_task_param = params.get("task") if params is not None else None
            if params is not None and "task" in params and raw_task_param is not None:
                if not self._session_tasks_admitted(caller) or spec.task_support not in ("optional", "required"):
                    raise JSONRPCException(
                        JSONRPCError(
                            code=METHOD_NOT_FOUND,
                            message=f"Task execution is not supported for tool '{spec.name}'",
                        )
                    )
                if not isinstance(raw_task_param, Mapping):
                    raise JSONRPCException(
                        JSONRPCError(code=INVALID_PARAMS, message="task parameter must be an object")
                    )
                raw_ttl = raw_task_param.get("ttl")
                ttl_ms: int | None = None
                if raw_ttl is not None:
                    if not isinstance(raw_ttl, int) or isinstance(raw_ttl, bool) or raw_ttl <= 0:
                        raise JSONRPCException(
                            JSONRPCError(code=INVALID_PARAMS, message="task.ttl must be a positive integer")
                        )
                    ttl_ms = raw_ttl
                return await self._start_promoted_session_task(
                    target_tool,
                    arguments,
                    caller,
                    ttl_ms=ttl_ms,
                    confirmed=confirmed,
                    confirmed_action=confirmed_action,
                    frozen_meta=frozen_meta,
                )

            if isinstance(meta, Mapping) and meta.get("io.modelcontextprotocol/task"):
                if spec.task_support == "forbidden":
                    raise JSONRPCException(
                        JSONRPCError(
                            code=METHOD_NOT_FOUND,
                            message=f"Task execution is forbidden for tool '{spec.name}'",
                        )
                    )
                if self._session_tasks_admitted(caller):
                    return await self._start_promoted_session_task(
                        target_tool,
                        arguments,
                        caller,
                        confirmed=confirmed,
                        confirmed_action=confirmed_action,
                        frozen_meta=frozen_meta,
                    )

            if spec.task_support == "required":
                raise JSONRPCException(
                    JSONRPCError(
                        code=METHOD_NOT_FOUND,
                        message=f"Tool '{spec.name}' requires task execution",
                    )
                )
        return None

    async def _handle_tools_call(
        self,
        params: Any = None,
        context: Any = None,
        *,
        exposure: ToolExposure = "mcp",
        defer_stateless_meta: bool = False,
        _run_inline: bool = False,
    ) -> dict[str, Any]:
        """Execute a tool invocation with parameter validation and structured outputs.

        Args:
            params: ``tools/call`` parameters.
            context: Caller context; the bound context when omitted.
            exposure: Surface the tool must be exposed on.
            defer_stateless_meta: Leave a stateless result unstamped because the caller,
                ``_dispatch_request``, stamps every stateless result with ``_with_meta``.
            _run_inline: Force inline execution without promoting to a task or rejecting
                ``task_support="required"`` tools.

        Returns:
            The ``tools/call`` result.
        """
        if not (type(params) is dict or isinstance(params, Mapping)) or "name" not in params:
            msg = "Missing required 'name' in tools/call parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

        tool_name = str(params["name"])
        arguments = params.get("arguments", {})
        if not isinstance(arguments, dict):
            arguments = {}

        target_tool = self.registry.get_tool(tool_name)
        spec = self.registry.get_spec(tool_name)
        caller = context if isinstance(context, AgentContext) else current_agent_context()
        scopes = self._catalog_scopes(params, caller) if exposure == "mcp" else ()
        if (
            target_tool is None
            or spec is None
            or exposure not in spec.exposure
            or (exposure == "mcp" and not self._mcp_tool_visible(spec, caller))
            or (scopes and any(tool_name not in scope.tools for scope in scopes))
        ):
            msg = f"Unknown tool: {tool_name}"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

        try:
            await target_tool.authorize(caller)
        except (PermissionDeniedError, RateLimitExceededError, BudgetExceededError) as exc:
            self._raise_guard_error(tool_name, exc)

        stateless = caller is not None and bool(caller.metadata.get("mcp_stateless_mode"))
        raw_meta = params.get("_meta")
        meta = raw_meta if isinstance(raw_meta, Mapping) else {}
        frozen_meta: Mapping[str, Any] | None = freeze_request_meta(raw_meta) if isinstance(raw_meta, Mapping) else None
        call_id = str(params.get("callId", "call_0"))

        (
            arguments,
            active_bindings,
            consumed_request_state,
            allow_background,
            allow_continuation,
            prepared_result,
        ) = await self._prepare_tool_invocation(tool_name, arguments, params, caller, exposure)
        if prepared_result is not None:
            return prepared_result

        resumed_continuation: MCPStepContinuation | None = None
        confirmed_via_continuation = False
        confirmed_action: str | None = None
        if not consumed_request_state:
            continuation_outcome = await self._consume_continuation("tools/call", params, caller)
            if isinstance(continuation_outcome, dict):
                return continuation_outcome
            if isinstance(continuation_outcome, MCPStepContinuation):
                if self._is_confirmation_continuation(continuation_outcome):
                    confirmed_action = self._verify_confirmation_continuation(
                        continuation_outcome, tool_name, arguments, caller
                    )
                    confirmed_via_continuation = True
                else:
                    resumed_continuation = continuation_outcome

        confirmed = confirmed_via_continuation
        if not confirmed_via_continuation and resumed_continuation is None:
            confirmed, confirmation_continuation = await self._enforce_tool_confirmation(
                target_tool,
                tool_name,
                call_id,
                arguments,
                params,
                meta,
                caller,
                stateless=stateless,
                allow_continuation=allow_continuation,
            )
            if confirmation_continuation is not None:
                return confirmation_continuation

        inline_run = _run_inline or (caller is not None and bool(caller.metadata.get("_mcp_run_inline")))
        promoted_task = await self._maybe_promote_tool_task(
            target_tool,
            spec,
            arguments,
            meta,
            caller,
            active_bindings,
            stateless=stateless,
            allow_background=allow_background,
            params=params,
            inline_run=inline_run,
            confirmed=confirmed,
            confirmed_action=confirmed_action,
            frozen_meta=frozen_meta,
        )
        if promoted_task is not None:
            return promoted_task

        resolved_arguments, elicit_continuation = await self._resolve_declarative_elicitations(
            target_tool,
            arguments,
            params,
            caller,
            resumed_continuation=resumed_continuation,
            stateless=stateless,
            allow_continuation=allow_continuation,
        )
        if elicit_continuation is not None:
            return elicit_continuation

        borrow_http_ctx = (
            caller is not None
            and bool(caller.metadata.get("mcp_http_transport"))
            and caller.meta is None
            and resumed_continuation is None
            and not confirmed
            and confirmed_action is None
        )
        if borrow_http_ctx and caller is not None:
            caller.meta = frozen_meta
            exec_ctx: AgentContext | None = caller
        else:
            exec_ctx = self._context_with_continuation(
                caller,
                resumed_continuation,
                confirmed=confirmed,
                confirmed_action=confirmed_action,
                meta=frozen_meta,
            )
        if target_tool._expects_mcp_context:
            exec_ctx = self._ensure_mcp_context(exec_ctx)

        def _finalize_output(raw_value: Any) -> dict[str, Any]:
            return self._format_and_validate_tool_output(target_tool, tool_name, raw_value)

        with self.telemetry.span_tool(tool_name, call_id):
            try:
                outcome = await self._invoke_tool_with_di(
                    target_tool,
                    resolved_arguments,
                    exec_ctx,
                    caller,
                    finalize_result=_finalize_output,
                )
                rounds = 0
                while isinstance(outcome, MCPInputRequired):
                    self._ensure_continuation_allowed(allow_continuation)
                    if not stateless and self._has_stateful_request_channel(caller) and outcome.input_requests:
                        rounds += 1
                        self._check_stateful_input_rounds(rounds)
                        fulfilled = await self._fulfill_stateful_input_requests(
                            caller,
                            outcome,
                            timeout_s=self.config.confirmation_timeout_seconds,
                        )
                        if self._is_confirmation_continuation(fulfilled):
                            response = fulfilled.input_responses.get(_CONFIRMATION_INPUT_KEY)
                            self._assert_confirmation_accepted(tool_name, response)
                            raw_state = (
                                fulfilled.state.get(_CONFIRMATION_STATE_KEY)
                                if isinstance(fulfilled.state, Mapping)
                                else None
                            )
                            action_id = (
                                raw_state.get("confirmation_id")
                                if isinstance(raw_state, Mapping) and isinstance(raw_state.get("confirmation_id"), str)
                                else confirmed_action
                            )
                            confirmed = True
                            confirmed_action = action_id
                            exec_ctx = self._context_with_continuation(
                                caller,
                                None,
                                confirmed=True,
                                confirmed_action=confirmed_action,
                                meta=frozen_meta,
                            )
                        else:
                            exec_ctx = self._context_with_continuation(
                                caller,
                                fulfilled,
                                confirmed=confirmed,
                                confirmed_action=confirmed_action,
                                meta=frozen_meta,
                            )
                        if target_tool._expects_mcp_context:
                            exec_ctx = self._ensure_mcp_context(exec_ctx)
                        outcome = await self._invoke_tool_with_di(
                            target_tool,
                            resolved_arguments,
                            exec_ctx,
                            caller,
                            finalize_result=_finalize_output,
                        )
                        continue
                    bound_required = self._bind_confirmation_state(outcome, tool_name, resolved_arguments, caller)
                    return await self._issue_continuation("tools/call", params, caller, bound_required)
                result = cast("dict[str, Any]", outcome)
                projection_ctx = exec_ctx if exec_ctx is not None else caller
                if projection_ctx is not None and active_bindings:
                    result = await self._project_tool_result(active_bindings, tool_name, result, projection_ctx)
                if defer_stateless_meta and stateless:
                    return result
                return self._with_meta("tools/call", result)
            except JSONRPCException:
                raise
            except ToolArgumentError as exc:
                msg = f"Invalid arguments for tool '{tool_name}': {exc.message}"
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message=msg, data={"pointer": exc.pointer})
                ) from exc
            except (PermissionDeniedError, RateLimitExceededError, BudgetExceededError) as exc:
                self._raise_guard_error(tool_name, exc)
            except Exception:
                logger.exception("Tool '%s' execution raised exception", tool_name)
                return self._with_meta(
                    "tools/call",
                    {
                        "content": [{"type": "text", "text": "Tool execution failed"}],
                        "isError": True,
                    },
                )
            finally:
                if borrow_http_ctx and caller is not None:
                    caller.meta = None

    @staticmethod
    def _context_with_continuation(
        context: AgentContext | None,
        continuation: MCPStepContinuation | None,
        *,
        confirmed: bool = False,
        confirmed_action: str | None = None,
        meta: Any = _UNSET_META,
    ) -> AgentContext | None:
        """Return a request-local context copy carrying call state without mutating ``context``.

        The copy holds ``continuation`` under ``CONTINUATION_CONTEXT_KEY`` when one is resumed,
        ``CONFIRMATION_CONTEXT_KEY`` when ``confirmed`` is True, ``CONFIRMED_ACTION_CONTEXT_KEY``
        when an imperative confirmation action was verified, and frozen caller ``meta`` when supplied.
        """
        meta_supplied = meta is not _UNSET_META
        if context is None:
            if (
                continuation is None
                and not confirmed
                and confirmed_action is None
                and (not meta_supplied or meta is None)
            ):
                return None
            forked = AgentContext(meta=meta if meta_supplied else None)
        else:
            meta_changed = meta_supplied and meta != context.meta
            if continuation is None and not confirmed and confirmed_action is None and not meta_changed:
                return context
            forked = context.fork()
            if meta_supplied:
                forked.meta = meta
        if continuation is not None:
            forked.metadata[CONTINUATION_CONTEXT_KEY] = continuation
        if confirmed:
            forked.metadata[CONFIRMATION_CONTEXT_KEY] = True
        if confirmed_action is not None:
            forked.metadata[CONFIRMED_ACTION_CONTEXT_KEY] = confirmed_action
        return forked

    def _format_and_validate_tool_output(
        self,
        target_tool: "Tool",
        tool_name: str,
        raw_result: Any,
    ) -> dict[str, Any]:
        """Format ``raw_result`` and validate declared object ``outputSchema`` compliance."""
        result = self._format_tool_output(raw_result, is_error=False)
        output_schema = target_tool.output_schema
        if (
            isinstance(output_schema, Mapping)
            and output_schema.get("type") == "object"
            and not result.get("isError")
            and not isinstance(
                raw_result,
                (ToolCallOutput, TextContent, BlobContent, ResourceLinkContent, EmbeddedResourceContent),
            )
            and not isinstance(result.get("structuredContent"), dict)
        ):
            return {
                "content": [
                    {
                        "type": "text",
                        "text": f"Tool '{tool_name}' output does not match declared object outputSchema",
                    }
                ],
                "isError": True,
            }
        return result

    @staticmethod
    def _finalize_di_outcome(
        raw_result: Any,
        finalize_result: Callable[[Any], dict[str, Any]] | None,
        *contexts: DIContext,
    ) -> Any:
        if isinstance(raw_result, MCPInputRequired) or finalize_result is None:
            return raw_result
        formatted = finalize_result(raw_result)
        if formatted.get("isError"):
            for ctx in contexts:
                ctx.response_status = 500
        return formatted

    async def _invoke_tool_with_di(
        self,
        target_tool: "Tool",
        arguments: dict[str, Any],
        exec_ctx: AgentContext | None,
        caller: AgentContext | None,
        *,
        finalize_result: Callable[[Any], dict[str, Any]] | None = None,
    ) -> Any:
        """Invoke ``target_tool`` with request/handler-scoped native DI and LIFO teardown when bindings exist."""
        eff_registry = self._di_registry
        if eff_registry is None:
            raw_result = await self._invoke_with_context(
                target_tool.call, exec_ctx, caller, arguments, context=exec_ctx
            )
            return self._finalize_di_outcome(raw_result, finalize_result)

        mcp_registry = self._get_mcp_di_registry(eff_registry)
        di_bindings, has_app_scope = self._resolve_cached_tool_di_bindings(target_tool, mcp_registry)
        if not di_bindings:
            raw_result = await self._invoke_with_context(
                target_tool.call, exec_ctx, caller, arguments, context=exec_ctx
            )
            return self._finalize_di_outcome(raw_result, finalize_result)

        for binding in di_bindings:
            if binding.name in arguments:
                raise ToolArgumentError(
                    param_name=binding.name,
                    message=f"Argument '{binding.name}' collides with an injected dependency or context parameter",
                    pointer=f"/{binding.name}",
                )

        parent_app_ctx = self._app_di_context
        if parent_app_ctx is None and (has_app_scope or mcp_registry.scopes[0] == "app"):
            parent_app_ctx = self._get_or_create_owned_app_di_context(mcp_registry)

        request_seeds: dict[DependencyKey, Any] = {}
        if exec_ctx is not None:
            provider = mcp_registry.providers.get(AgentContext)
            if provider is not None and provider.is_seed and provider.scope == "request":
                request_seeds[AgentContext] = exec_ctx
            mcp_provider = mcp_registry.providers.get(MCPContext)
            if mcp_provider is not None and mcp_provider.is_seed and mcp_provider.scope == "request":
                request_seeds[MCPContext] = self._ensure_mcp_context(exec_ctx)

        if "request" in mcp_registry.scopes and "handler" in mcp_registry.scopes:
            async with (
                DIContext(
                    mcp_registry,
                    "request",
                    parent=parent_app_ctx,
                    seeds=request_seeds,
                    allow_lazy_seeds=True,
                ) as request_ctx,
                DIContext(
                    mcp_registry,
                    "handler",
                    parent=request_ctx,
                    allow_lazy_seeds=True,
                ) as handler_ctx,
            ):
                resolved_deps = await self._resolve_tool_di_kwargs(
                    target_tool.name, di_bindings, mcp_registry, handler_ctx
                )
                raw_result = await self._invoke_with_context(
                    target_tool.call,
                    exec_ctx,
                    caller,
                    arguments,
                    context=exec_ctx,
                    resolved_dependencies=resolved_deps,
                )
                return self._finalize_di_outcome(raw_result, finalize_result, request_ctx, handler_ctx)
        if "request" in mcp_registry.scopes:
            async with DIContext(
                mcp_registry,
                "request",
                parent=parent_app_ctx,
                seeds=request_seeds,
                allow_lazy_seeds=True,
            ) as request_ctx:
                resolved_deps = await self._resolve_tool_di_kwargs(
                    target_tool.name, di_bindings, mcp_registry, request_ctx
                )
                raw_result = await self._invoke_with_context(
                    target_tool.call,
                    exec_ctx,
                    caller,
                    arguments,
                    context=exec_ctx,
                    resolved_dependencies=resolved_deps,
                )
                return self._finalize_di_outcome(raw_result, finalize_result, request_ctx)
        innermost_scope = mcp_registry.scopes[-1]
        if parent_app_ctx is not None and parent_app_ctx.scope == innermost_scope:
            resolved_deps = await self._resolve_tool_di_kwargs(
                target_tool.name, di_bindings, mcp_registry, parent_app_ctx
            )
            raw_result = await self._invoke_with_context(
                target_tool.call,
                exec_ctx,
                caller,
                arguments,
                context=exec_ctx,
                resolved_dependencies=resolved_deps,
            )
            return self._finalize_di_outcome(raw_result, finalize_result)
        async with DIContext(
            mcp_registry,
            innermost_scope,
            parent=parent_app_ctx,
            allow_lazy_seeds=True,
        ) as active_ctx:
            resolved_deps = await self._resolve_tool_di_kwargs(target_tool.name, di_bindings, mcp_registry, active_ctx)
            raw_result = await self._invoke_with_context(
                target_tool.call,
                exec_ctx,
                caller,
                arguments,
                context=exec_ctx,
                resolved_dependencies=resolved_deps,
            )
            return self._finalize_di_outcome(raw_result, finalize_result, active_ctx)

    def _resolve_cached_tool_di_bindings(
        self,
        target_tool: "Tool",
        mcp_registry: DIRegistry,
    ) -> tuple[tuple[DependencyBinding, ...], bool]:
        cache_key = (target_tool, mcp_registry)
        provider_count = len(mcp_registry.providers)
        with self._di_lock:
            cached = self._tool_di_bindings_cache.get(cache_key)
            if cached is not None and cached[0] == provider_count:
                return cached[1], cached[2]
        bindings = mcp_registry.resolve_callable_bindings(
            target_tool.fn, signature=target_tool.signature, hints=target_tool.resolved_hints
        )
        di_bindings = tuple(
            binding
            for binding in bindings
            if not binding.is_variadic
            and (binding.marker is not None or unwrap_optional_type(binding.annotation) in (DIRegistry, DIContext))
        )
        has_app_scope = "app" in mcp_registry.scopes and any(
            provider.scope == "app" for provider in mcp_registry.providers.values()
        )
        with self._di_lock:
            self._tool_di_bindings_cache[cache_key] = (provider_count, di_bindings, has_app_scope)
        return di_bindings, has_app_scope

    def _get_mcp_di_registry(self, registry: DIRegistry) -> DIRegistry:
        if registry.is_frozen and ("request" not in registry.scopes or AgentContext in registry.providers):
            return registry
        provider_count = len(registry.providers)
        is_frozen = registry.is_frozen
        with self._di_lock:
            cached = self._mcp_di_registry_cache.get(registry)
            if cached is not None and cached[0] == provider_count and cached[1] == is_frozen:
                return cached[2]
            derived = registry.merge()
            if "request" in derived.scopes and AgentContext not in derived.providers:
                derived.register_seed(AgentContext, scope="request")
            derived.freeze()
            self._mcp_di_registry_cache[registry] = (provider_count, is_frozen, derived)
            self._tool_di_bindings_cache.clear()
            return derived

    def _get_or_create_owned_app_di_context(self, registry: DIRegistry) -> DIContext:
        with self._di_lock:
            existing = self._owned_app_di_contexts.get(registry)
            if existing is not None:
                return existing
            created = DIContext(registry, "app", allow_lazy_seeds=True)
            created.__enter__()
            self._owned_app_di_contexts[registry] = created
            return created

    @staticmethod
    async def _resolve_tool_di_kwargs(
        tool_name: str,
        di_bindings: Sequence[DependencyBinding],
        mcp_registry: DIRegistry,
        active_ctx: DIContext,
    ) -> dict[str, Any]:
        resolved: dict[str, Any] = {}
        for binding in di_bindings:
            candidate = unwrap_optional_type(binding.annotation)
            if candidate is DIRegistry:
                resolved[binding.name] = mcp_registry
                continue
            if candidate is DIContext:
                resolved[binding.name] = active_ctx
                continue
            dep_key = binding.dependency_key
            if dep_key is None:
                if binding.has_default:
                    continue
                msg = (
                    f"MCP tool {tool_name!r} parameter {binding.name!r} "
                    "declares a TypeDependency marker without a concrete type annotation"
                )
                raise DIRegistrationError(msg)
            if dep_key not in mcp_registry.providers:
                if binding.has_default:
                    continue
                raise MissingProviderError(
                    dep_key,
                    registry_name=mcp_registry.name,
                    known_keys=mcp_registry.providers,
                )
            resolved[binding.name] = await active_ctx.solve(dep_key)
        return resolved

    def _ensure_mcp_context(self, context: AgentContext | None) -> MCPContext:
        return MCPContext.from_agent_context(
            context,
            core=cast("Any", self),
            lifespan_state=getattr(self, "_lifespan_state", None),
        )

    async def _resolve_declarative_elicitations(
        self,
        target_tool: "Tool",
        arguments: dict[str, Any],
        params: Mapping[str, Any],
        caller: AgentContext | None,
        *,
        resumed_continuation: MCPStepContinuation | None,
        stateless: bool,
        allow_continuation: bool,
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        elicit_params = _tool_elicit_parameters(target_tool)
        if not elicit_params:
            return arguments, None
        missing = [param for param in elicit_params if param.name not in arguments]
        if not missing:
            return arguments, None

        existing_responses = dict(resumed_continuation.input_responses) if resumed_continuation is not None else {}
        unfulfilled = [param for param in missing if param.name not in existing_responses]
        if unfulfilled:
            pending_requests = {param.name: build_elicit_request(param) for param in unfulfilled}
            if not stateless and self._has_stateful_request_channel(caller):
                fulfilled = await self._fulfill_stateful_input_requests(
                    caller,
                    MCPInputRequired(input_requests=pending_requests, received_responses=existing_responses),
                    timeout_s=self.config.confirmation_timeout_seconds,
                )
                existing_responses = dict(fulfilled.input_responses)
            else:
                self._ensure_continuation_allowed(allow_continuation)
                prior_state = (
                    dict(resumed_continuation.state)
                    if resumed_continuation is not None and isinstance(resumed_continuation.state, Mapping)
                    else {}
                )
                prior_state[_ELICIT_STATE_KEY] = True
                issued = await self._issue_continuation(
                    "tools/call",
                    params,
                    caller,
                    MCPInputRequired(
                        input_requests=pending_requests,
                        state=prior_state,
                        received_responses=existing_responses,
                    ),
                )
                return arguments, issued

        resolved_arguments = dict(arguments)
        for param in missing:
            response = existing_responses.get(param.name)
            if response is None:
                continue
            should_bind, value = extract_elicit_value(param, response)
            if should_bind:
                resolved_arguments[param.name] = value
        return resolved_arguments, None

    async def _invoke_with_context(
        self,
        fn: Callable[..., Any],
        exec_ctx: AgentContext | None,
        caller: AgentContext | None,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Invoke a resource reader, prompt getter, or tool with ``exec_ctx`` bound as the active context."""
        del caller
        call_kwargs = kwargs
        is_tool_call = getattr(fn, "__name__", None) == "call" and hasattr(getattr(fn, "__self__", None), "spec")
        sync_offload = False
        if not is_tool_call:
            ctx_param, expects_mcp, sync_offload = _callable_dispatch_meta(fn)
            if ctx_param is not None:
                if ctx_param in kwargs:
                    raise ToolArgumentError(
                        param_name=ctx_param,
                        message=f"Argument '{ctx_param}' collides with an injected dependency or context parameter",
                        pointer=f"/{ctx_param}",
                    )
                if expects_mcp:
                    exec_ctx = self._ensure_mcp_context(exec_ctx)
                if exec_ctx is not None:
                    call_kwargs = {**kwargs, ctx_param: exec_ctx}

        try:
            if exec_ctx is not None and current_agent_context() is not exec_ctx:
                token = bind_agent_context(exec_ctx)
                try:
                    value = await _call_maybe_offload(fn, sync_offload, args, call_kwargs)
                finally:
                    reset_agent_context(token)
            else:
                value = await _call_maybe_offload(fn, sync_offload, args, call_kwargs)
        except MCPInputRequiredError as suspend:
            return suspend.input_required
        else:
            return value

    def _get_continuation_manager(self, *, create_ephemeral: bool = False) -> MRTRManager | None:
        if self.config.continuation is not None:
            return self.config.continuation
        if self._ephemeral_continuation is not None:
            return self._ephemeral_continuation
        if self.config.cache_url is not None:
            if self._owned_continuation_cache is None:
                self._owned_continuation_cache = AsyncCacheStore(
                    self.config.cache_url,
                    key_prefix="vtb:mcp:mrtr:",
                )
            signing_key = self.config.continuation_signing_key
            if signing_key is None:
                logger.warning(
                    "MCPConfig.cache_url is set without MCPConfig.continuation_signing_key; "
                    "generating a process-local signing key for single-worker MRTR continuations"
                )
                signing_key = secrets.token_bytes(32)
            self._ephemeral_continuation = MRTRManager(
                store=CacheMRTRStore(self._owned_continuation_cache, key_prefix="vtb:mcp:mrtr:"),
                signing_key=signing_key,
                ttl_seconds=self.config.confirmation_timeout_seconds,
            )
            return self._ephemeral_continuation
        if not create_ephemeral:
            return None
        logger.warning(
            "Using process-local ephemeral MCP continuation manager; multi-worker deployments "
            "require MCPConfig.continuation with a shared key and store"
        )
        self._ephemeral_continuation = MRTRManager()
        return self._ephemeral_continuation

    def _client_supports_form_elicitation(self, context: AgentContext | None) -> bool:
        if context is None:
            return False
        support = self._client_capabilities(context).get("elicitation")
        if not isinstance(support, Mapping):
            return False
        return "form" in support or not support

    @staticmethod
    def _arguments_digest(arguments: Mapping[str, Any]) -> str:
        raw = encode_json_sorted(dict(arguments))
        return hashlib.sha256(raw).hexdigest()

    @staticmethod
    def _build_confirmation_input_request(tool_name: str, arguments: Mapping[str, Any]) -> MCPInputRequest:
        summary = f"Confirm execution of tool '{tool_name}'"
        if arguments:
            encoded_args = encode_json_sorted(dict(arguments))
            args_text = encoded_args.decode("utf-8")
            summary = f"{summary} with arguments {args_text}"
        return MCPInputRequest(
            method="elicitation/create",
            params={
                "mode": "form",
                "message": summary,
                "requestedSchema": {
                    "type": "object",
                    "properties": {
                        "confirm": {
                            "type": "boolean",
                            "title": "Confirm execution",
                            "description": f"Approve running '{tool_name}'",
                        }
                    },
                    "required": ["confirm"],
                },
            },
        )

    @staticmethod
    def _is_confirmation_continuation(continuation: MCPStepContinuation) -> bool:
        return isinstance(continuation.state, Mapping) and _CONFIRMATION_STATE_KEY in continuation.state

    def _bind_confirmation_state(
        self,
        required: MCPInputRequired,
        tool_name: str,
        arguments: Mapping[str, Any],
        context: AgentContext | None,
    ) -> MCPInputRequired:
        if not isinstance(required.state, Mapping) or _CONFIRMATION_STATE_KEY not in required.state:
            return required
        raw_state = required.state[_CONFIRMATION_STATE_KEY]
        bound_entry = dict(raw_state) if isinstance(raw_state, Mapping) else {}
        bound_entry["tool"] = tool_name
        bound_entry["arguments_digest"] = self._arguments_digest(arguments)
        bound_entry["owner"] = self.caller_owner(context)
        merged_state = dict(required.state)
        merged_state[_CONFIRMATION_STATE_KEY] = bound_entry
        return msgspec.structs.replace(required, state=merged_state)

    async def _issue_confirmation_continuation(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext | None,
        tool_name: str,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        if context is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="MCP continuation is not available"))
        manager = self._get_continuation_manager(create_ephemeral=True)
        if manager is None:
            msg = "MCP continuation manager could not be initialized"
            raise RuntimeError(msg)
        required = MCPInputRequired(
            input_requests={_CONFIRMATION_INPUT_KEY: self._build_confirmation_input_request(tool_name, arguments)},
            state={
                _CONFIRMATION_STATE_KEY: {
                    "tool": tool_name,
                    "arguments_digest": self._arguments_digest(arguments),
                    "owner": self.caller_owner(context),
                }
            },
        )
        return await manager.aissue(method, params, context, self._client_capabilities(context), required)

    def _verify_confirmation_continuation(
        self,
        continuation: MCPStepContinuation,
        tool_name: str,
        arguments: Mapping[str, Any],
        context: AgentContext | None,
    ) -> str | None:
        raw_state = continuation.state.get(_CONFIRMATION_STATE_KEY) if isinstance(continuation.state, Mapping) else None
        if (
            not isinstance(raw_state, Mapping)
            or raw_state.get("tool") != tool_name
            or raw_state.get("arguments_digest") != self._arguments_digest(arguments)
            or raw_state.get("owner") != self.caller_owner(context)
        ):
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="MCP requestState is invalid, expired, or already used")
            )
        response = continuation.input_responses.get(_CONFIRMATION_INPUT_KEY)
        self._assert_confirmation_accepted(tool_name, response)
        action_id = raw_state.get("confirmation_id")
        return action_id if isinstance(action_id, str) and action_id else None

    @staticmethod
    def _assert_confirmation_accepted(tool_name: str, response: Any) -> None:
        action = response.get("action") if isinstance(response, Mapping) else None
        content = response.get("content") if isinstance(response, Mapping) else None
        confirmed = isinstance(content, Mapping) and content.get("confirm") is True
        if action == "accept" and confirmed:
            return
        reason_action = "decline" if action == "accept" else str(action or "decline")
        raise JSONRPCException(
            JSONRPCError(
                code=CONFIRMATION_REQUIRED,
                message=f"Tool '{tool_name}' confirmation was {reason_action}",
                data={"tool": tool_name, "action": reason_action},
            )
        )

    async def _request_stateful_confirmation(
        self,
        tool_name: str,
        arguments: Mapping[str, Any],
        context: AgentContext | None,
        *,
        timeout_s: float | None = None,
    ) -> None:
        if context is None:
            raise JSONRPCException(
                JSONRPCError(code=CONFIRMATION_REQUIRED, message=f"Tool '{tool_name}' requires confirmation")
            )
        confirm_request = self._build_confirmation_input_request(tool_name, arguments)
        check_request(confirm_request, self._client_capabilities(context))
        raw_response = await self._send_server_request(
            context,
            method=confirm_request.method,
            params=confirm_request.params or {},
            timeout_s=timeout_s,
        )
        validated = check_response(confirm_request, raw_response)
        self._assert_confirmation_accepted(tool_name, validated)

    async def _fulfill_stateful_input_requests(
        self,
        context: AgentContext | None,
        requested: MCPInputRequired,
        *,
        timeout_s: float | None = None,
    ) -> MCPStepContinuation:
        if context is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="MCP continuation is not available"))
        capabilities = self._client_capabilities(context)
        for input_req in requested.input_requests.values():
            check_request(input_req, capabilities)
        received = dict(requested.received_responses)
        for name, input_req in requested.input_requests.items():
            raw_response = await self._send_server_request(
                context,
                method=input_req.method,
                params=input_req.params,
                timeout_s=timeout_s,
            )
            received[name] = check_response(input_req, raw_response)
        return MCPStepContinuation(state=requested.state, input_responses=received)

    async def _consume_continuation(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext | None,
    ) -> MCPStepContinuation | dict[str, Any] | None:
        if "requestState" not in params and "inputResponses" not in params:
            return None
        manager = self._get_continuation_manager(create_ephemeral=False)
        if context is None or manager is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="MCP continuation is not available"))
        continuation = await manager.aconsume(method, params, context, self._client_capabilities(context))
        if isinstance(continuation, MCPInputRequired):
            return await self._issue_continuation(method, params, context, continuation)
        return continuation

    async def _issue_continuation(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext | None,
        requested: MCPInputRequired,
    ) -> dict[str, Any]:
        if context is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="MCP continuation is not available"))
        manager = self._get_continuation_manager(create_ephemeral=True)
        if manager is None:
            msg = "MCP continuation manager could not be initialized"
            raise RuntimeError(msg)
        return await manager.aissue(method, params, context, self._client_capabilities(context), requested)

    def _check_raw_content_blob_size(self, block: Mapping[str, Any]) -> None:
        block_type = block.get("type")
        if block_type in ("image", "audio"):
            data = block.get("data")
            if isinstance(data, str):
                _validate_base64_blob_size(data, self.config.max_blob_bytes)
        elif block_type == "resource":
            resource = block.get("resource")
            if isinstance(resource, Mapping):
                blob = resource.get("blob")
                if isinstance(blob, str):
                    _validate_base64_blob_size(blob, self.config.max_blob_bytes)

    def _format_content(self, content: ContentBlock) -> dict[str, Any]:
        if isinstance(content, TextContent):
            return {"type": "text", "text": content.text}
        if isinstance(content, BlobContent):
            _validate_base64_blob_size(content.data, self.config.max_blob_bytes)
            return {"type": content.type, "data": content.data, "mimeType": content.mimeType}
        if isinstance(content, EmbeddedResourceContent):
            if content.blob is not None:
                _validate_base64_blob_size(content.blob, self.config.max_blob_bytes)
            return content.to_mcp_dict()
        link = {"type": "resource_link", "uri": content.uri, "name": content.name or content.uri}
        if content.description is not None:
            link["description"] = content.description
        return link

    @staticmethod
    def _is_raw_content_block(value: Mapping[str, Any]) -> bool:
        block_type = value.get("type")
        return isinstance(block_type, str) and block_type in _MCP_CONTENT_BLOCK_TYPES

    def _format_tool_output(self, raw_result: Any, is_error: bool = False) -> dict[str, Any]:
        """Format arbitrary Python tool return values into MCP ToolCallOutput dictionaries."""
        result_type = type(raw_result)
        if result_type is str:
            return {"content": [{"type": "text", "text": raw_result}], "isError": is_error}
        if result_type is dict:
            if self._is_raw_content_block(raw_result):
                self._check_raw_content_blob_size(raw_result)
            payload_dict: dict[str, Any] = {
                "content": [{"type": "text", "text": encode_json_bytes(raw_result).decode("utf-8")}],
                "isError": is_error,
            }
            if not is_error and not self._is_raw_content_block(raw_result):
                payload_dict["structuredContent"] = raw_result
            return payload_dict
        content: list[dict[str, Any]] = []
        structured: dict[str, Any] | None = None

        if isinstance(raw_result, ToolCallOutput):
            effective_error = bool(raw_result.isError or is_error)
            output: dict[str, Any] = {
                "content": [self._format_content(entry) for entry in raw_result.content],
                "isError": effective_error,
            }
            if (
                not effective_error
                and raw_result.structuredContent is not None
                and not self._is_raw_content_block(raw_result.structuredContent)
            ):
                output["structuredContent"] = raw_result.structuredContent
            return output

        if isinstance(raw_result, (TextContent, BlobContent, ResourceLinkContent, EmbeddedResourceContent)):
            return {"content": [self._format_content(raw_result)], "isError": is_error}

        if is_struct(raw_result):
            encoded = encode_json_bytes(raw_result)
            structured = decode_json(encoded)
            content.append({"type": "text", "text": encoded.decode("utf-8")})
        elif dataclasses.is_dataclass(raw_result) and not isinstance(raw_result, type):
            structured = dataclasses.asdict(raw_result)
            content.append({"type": "text", "text": encode_json_bytes(structured).decode("utf-8")})
        elif isinstance(raw_result, dict):
            structured = raw_result
            content.append({"type": "text", "text": encode_json_bytes(raw_result).decode("utf-8")})
        elif isinstance(raw_result, (str, int, float, bool)):
            content.append({"type": "text", "text": str(raw_result)})
        elif raw_result is None:
            content.append({"type": "text", "text": ""})
        else:
            content.append({"type": "text", "text": str(raw_result)})

        payload: dict[str, Any] = {"content": content, "isError": is_error}
        if not is_error and isinstance(structured, dict) and not self._is_raw_content_block(structured):
            payload["structuredContent"] = structured
        return payload

    async def _consume_confirmation(
        self,
        tool_name: str,
        arguments: dict[str, Any],
        meta: Any,
        context: Any,
    ) -> bool:
        """Return True when the confirmation gate holds an approval for this tool, caller, and arguments.

        The gate is consulted on every call that needs confirmation, with the ``_meta`` ticket token
        when one is present and ``None`` otherwise, so an ``AsyncConfirmationGate`` subclass that reads
        approvals from the tool arguments is honored before any elicitation round starts.
        """
        token = meta.get(CONFIRMATION_TOKEN_META_KEY) if isinstance(meta, Mapping) else None
        return await self.confirmation_gate.consume_call_approval(
            token if isinstance(token, str) else None,
            tool_name=tool_name,
            arguments=arguments,
            owner_id=self.caller_owner(context),
        )

    async def _raise_confirmation_required(
        self,
        tool_name: str,
        call_id: str,
        arguments: dict[str, Any],
        context: Any,
    ) -> NoReturn:
        """Issue a pending confirmation ticket and raise ``CONFIRMATION_REQUIRED`` carrying its token."""
        owner_id = self.caller_owner(context)
        issued = await self.confirmation_gate.request_confirmation(
            tool_name,
            call_id,
            dict(arguments),
            owner_id=owner_id,
            reason=f"Tool '{tool_name}' requires confirmation.",
        )
        raise JSONRPCException(
            JSONRPCError(
                code=CONFIRMATION_REQUIRED,
                message=f"Tool '{tool_name}' requires confirmation",
                data={"confirmationToken": issued.token, "tool": tool_name},
            )
        )

    @staticmethod
    def _ensure_continuation_allowed(allow_continuation: bool) -> None:
        if not allow_continuation:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="This tool cannot issue a follow-up request")
            )

    @staticmethod
    def _check_stateful_input_rounds(rounds: int) -> None:
        if rounds > MAX_STATEFUL_INPUT_ROUNDS:
            raise JSONRPCException(
                JSONRPCError(
                    code=INTERNAL_ERROR,
                    message="Exceeded maximum stateful MCP input request rounds",
                )
            )


_MCP_CONTENT_BLOCK_TYPES: Final[frozenset[str]] = frozenset({"text", "image", "audio", "resource", "resource_link"})


def _tool_elicit_parameters(target_tool: "Tool") -> tuple[ElicitParameter, ...]:
    cached = target_tool._cached_elicit_parameters
    if cached is not None:
        return cast("tuple[ElicitParameter, ...]", cached)
    extracted = extract_elicit_parameters(target_tool.fn, target_tool.resolved_hints)
    target_tool._cached_elicit_parameters = extracted
    return extracted


def _is_agent_context_annotation(ann: Any) -> bool:
    if isinstance(ann, type) and issubclass(ann, AgentContext):
        return True
    if getattr(ann, "__name__", "") in ("AgentContext", "MCPContext"):
        return True
    if isinstance(ann, str):
        stripped = ann.replace(" ", "")
        return stripped in (
            "AgentContext",
            "AgentContext|None",
            "None|AgentContext",
            "Optional[AgentContext]",
            "MCPContext",
            "MCPContext|None",
            "None|MCPContext",
            "Optional[MCPContext]",
        )
    origin = get_origin(ann)
    if origin is Annotated:
        args = get_args(ann)
        return bool(args) and _is_agent_context_annotation(args[0])
    if origin is types.UnionType or origin is Union:
        non_none = [arg for arg in get_args(ann) if arg is not types.NoneType]
        return bool(non_none) and all(_is_agent_context_annotation(arg) for arg in non_none)
    return False


def _callable_dispatch_meta(fn: Callable[..., Any]) -> tuple[str | None, bool, bool]:
    """Return ``(context_param_name, expects_mcp_context, sync_to_thread)`` for a resource or prompt callable."""
    try:
        return _callable_dispatch_meta_cached(fn)
    except TypeError:
        return _compute_callable_dispatch_meta(fn)


@functools.lru_cache(maxsize=512)
def _callable_dispatch_meta_cached(fn: Callable[..., Any]) -> tuple[str | None, bool, bool]:
    return _compute_callable_dispatch_meta(fn)


def _compute_callable_dispatch_meta(fn: Callable[..., Any]) -> tuple[str | None, bool, bool]:
    sync_flag = bool(getattr(fn, "_mcp_sync_to_thread", False))
    unwrapped = inspect.unwrap(fn)
    is_async = inspect.iscoroutinefunction(unwrapped) or (
        not isinstance(unwrapped, type)
        and callable(unwrapped)
        and inspect.iscoroutinefunction(inspect.unwrap(type(unwrapped).__call__))
    )
    sync_offload = sync_flag and not is_async
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return None, False, sync_offload
    hints = SchemaBuilder.resolve_callable_hints(fn)
    for param_name, param in sig.parameters.items():
        if param_name in ("self", "cls"):
            continue
        if param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            continue
        ann = hints.get(param_name, param.annotation)
        if SchemaBuilder._is_mcp_context_annotation(ann):
            return param_name, True, sync_offload
        if _is_agent_context_annotation(ann):
            return param_name, False, sync_offload
    return None, False, sync_offload


async def _call_maybe_offload(
    fn: Callable[..., Any],
    sync_offload: bool,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any:
    if sync_offload:
        bound = functools.partial(fn, *args, **kwargs)
        value = await run_sync(bound)
    else:
        value = fn(*args, **kwargs)
    if inspect.isawaitable(value):
        return await value
    return value


def _validate_base64_blob_size(encoded: str, max_bytes: int) -> None:
    """Reject an encoded base64 binary payload exceeding ``max_bytes`` before decoding."""
    max_encoded = 4 * ((max_bytes + 2) // 3)
    if len(encoded) > max_encoded:
        raise JSONRPCException(
            JSONRPCError(
                code=INVALID_PARAMS,
                message=f"Binary media payload exceeds max_blob_bytes ({max_bytes})",
            )
        )
    if not encoded:
        return
    stripped = encoded.rstrip("=")
    padding = len(encoded) - len(stripped)
    estimated = (len(encoded) // 4) * 3 - padding if len(encoded) % 4 == 0 else (len(stripped) * 3) // 4
    if estimated > max_bytes:
        raise JSONRPCException(
            JSONRPCError(
                code=INVALID_PARAMS,
                message=f"Binary media payload exceeds max_blob_bytes ({max_bytes})",
            )
        )
