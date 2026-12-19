"""Runtime lifecycle hook dispatch helpers for AgentRuntime."""

import secrets
from collections.abc import Sequence

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool, ToolCall, ToolResult
from vertebra.agent.hooks import (
    BaseRuntimeHook,
    HookContext,
    ModelCallRequest,
    ModelCallResponse,
    RuntimeHook,
)
from vertebra.agent.runtime._relay import AgentStreamFrame, TurnRequest, TurnResponse

__all__ = ()


def build_hook_context(
    request: TurnRequest,
    agent_name: str,
    context: AgentContext | None,
    *,
    streaming: bool,
) -> HookContext:
    """Create the initial ``HookContext`` for a turn."""
    turn_id = request.turn_id or f"turn-{secrets.token_hex(6)}"
    session_id = request.session_id or f"sess-{secrets.token_hex(6)}"
    return HookContext(
        turn_id=turn_id,
        session_id=session_id,
        agent_name=agent_name,
        streaming=streaming,
        agent_context=context,
    )


def has_model_error_hook(hooks: Sequence[RuntimeHook]) -> bool:
    """Return True when any registered hook implements ``on_model_error`` beyond the no-op base."""
    for hook in hooks:
        if isinstance(hook, BaseRuntimeHook):
            if type(hook).on_model_error is not BaseRuntimeHook.on_model_error:
                return True
        elif callable(getattr(hook, "on_model_error", None)):
            return True
    return False


async def run_before_run_hooks(
    hooks: Sequence[RuntimeHook],
    request: TurnRequest,
    hook_ctx: HookContext,
) -> TurnRequest:
    """Apply ``before_run`` hooks sequentially, returning the final ``TurnRequest``."""
    for hook in hooks:
        updated_request = await maybe_await(hook.before_run(request, hook_ctx))
        if updated_request is not None:
            request = updated_request
    return request


async def run_after_run_hooks(
    hooks: Sequence[RuntimeHook],
    response: TurnResponse,
    hook_ctx: HookContext,
) -> TurnResponse:
    """Apply ``after_run`` hooks sequentially, returning the final ``TurnResponse``."""
    for hook in hooks:
        updated = await maybe_await(hook.after_run(response, hook_ctx))
        if updated is not None:
            response = updated
    return response


async def run_on_run_error_hooks(
    hooks: Sequence[RuntimeHook],
    error: Exception,
    hook_ctx: HookContext,
) -> TurnResponse | None:
    """Return the first non-None ``TurnResponse`` recovered by ``on_run_error`` hooks."""
    for hook in hooks:
        recovered = await maybe_await(hook.on_run_error(error, hook_ctx))
        if recovered is not None:
            return recovered
    return None


async def apply_on_event(
    hooks: Sequence[RuntimeHook],
    frame: AgentStreamFrame,
    hook_ctx: HookContext,
) -> tuple[AgentStreamFrame, ...]:
    """Run ``on_event`` hooks over a stream frame, supporting withholding, replacement, or expansion."""
    if not hooks:
        return (frame,)
    frames: list[AgentStreamFrame] = [frame]
    for hook in hooks:
        next_frames: list[AgentStreamFrame] = []
        for item in frames:
            outcome = await maybe_await(hook.on_event(item, hook_ctx))
            if outcome is None:
                next_frames.append(item)
            elif isinstance(outcome, AgentStreamFrame):
                next_frames.append(outcome)
            else:
                next_frames.extend(outcome)
        frames = next_frames
        if not frames:
            return ()
    return tuple(frames)


async def run_before_model_hooks(
    hooks: Sequence[RuntimeHook],
    request: ModelCallRequest,
    hook_ctx: HookContext,
) -> ModelCallRequest:
    """Apply ``before_model`` hooks sequentially, returning the effective ``ModelCallRequest``."""
    for hook in hooks:
        updated = await maybe_await(hook.before_model(request, hook_ctx))
        if updated is not None:
            request = updated
    return request


async def run_after_model_hooks(
    hooks: Sequence[RuntimeHook],
    response: ModelCallResponse,
    hook_ctx: HookContext,
) -> ModelCallResponse:
    """Apply ``after_model`` hooks sequentially, returning the effective ``ModelCallResponse``."""
    for hook in hooks:
        updated = await maybe_await(hook.after_model(response, hook_ctx))
        if updated is not None:
            response = updated
    return response


async def run_on_model_error_hooks(
    hooks: Sequence[RuntimeHook],
    error: Exception,
    request: ModelCallRequest,
    hook_ctx: HookContext,
) -> ModelCallResponse | ModelCallRequest | None:
    """Return the first recovery request or response produced by ``on_model_error`` hooks."""
    for hook in hooks:
        candidate = await maybe_await(hook.on_model_error(error, request, hook_ctx))
        if candidate is not None:
            return candidate
    return None


async def run_before_tool_hooks(
    hooks: Sequence[RuntimeHook],
    step_calls: Sequence[ToolCall],
    tools_by_name: dict[str, Tool],
    hook_ctx: HookContext,
) -> tuple[list[ToolCall], dict[int, ToolResult], set[str], dict[str, str]]:
    """Run ``before_tool`` hooks across a tool batch, collecting rewrites, blocks, and forced confirmations."""
    effective_calls: list[ToolCall] = []
    pre_results: dict[int, ToolResult] = {}
    forced_confirm_ids: set[str] = set()
    confirm_reasons: dict[str, str] = {}

    for index, raw_call in enumerate(step_calls):
        current_call = raw_call
        target_tool = tools_by_name.get(current_call.name)
        hook_result: ToolResult | None = None
        for hook in hooks:
            outcome = await maybe_await(hook.before_tool(current_call, target_tool, hook_ctx))
            if outcome is None:
                continue
            if isinstance(outcome, ToolCall):
                current_call = outcome
                target_tool = tools_by_name.get(current_call.name)
                continue
            if outcome.call is not None:
                current_call = outcome.call
                target_tool = tools_by_name.get(current_call.name)
            if outcome.action == "allow":
                continue
            if outcome.action == "confirm":
                forced_confirm_ids.add(current_call.id)
                if outcome.reason:
                    confirm_reasons[current_call.id] = outcome.reason
                continue
            if outcome.action == "block":
                hook_result = ToolResult(
                    call_id=current_call.id,
                    name=current_call.name,
                    is_error=True,
                    error=outcome.reason or "Tool call blocked by hook.",
                )
                break
            if outcome.action == "replace":
                hook_result = (
                    outcome.result
                    if outcome.result is not None
                    else ToolResult(
                        call_id=current_call.id,
                        name=current_call.name,
                        output=outcome.reason or None,
                    )
                )
                break
        effective_calls.append(current_call)
        if hook_result is not None:
            pre_results[index] = hook_result

    return effective_calls, pre_results, forced_confirm_ids, confirm_reasons


async def run_after_tool_hooks(
    hooks: Sequence[RuntimeHook],
    executable_calls: Sequence[ToolCall],
    exec_results: list[ToolResult],
    hook_ctx: HookContext,
) -> list[ToolResult]:
    """Run ``after_tool`` hooks sequentially over executed tool results."""
    for pos, call in enumerate(executable_calls):
        current_result = exec_results[pos]
        for hook in hooks:
            updated_result = await maybe_await(hook.after_tool(call, current_result, hook_ctx))
            if updated_result is not None:
                current_result = updated_result
        exec_results[pos] = current_result
    return exec_results


async def run_on_tool_error_hooks(
    hooks: Sequence[RuntimeHook],
    executable_calls: Sequence[ToolCall],
    error: Exception,
    hook_ctx: HookContext,
) -> list[ToolResult] | None:
    """Attempt to recover every call in a failed tool batch via ``on_tool_error`` hooks."""
    if not hooks:
        return None
    recovered_results: list[ToolResult] = []
    for call in executable_calls:
        recovered: ToolResult | None = None
        for hook in hooks:
            candidate = await maybe_await(hook.on_tool_error(call, error, hook_ctx))
            if candidate is not None:
                recovered = candidate
                break
        if recovered is None:
            return None
        recovered_results.append(recovered)
    return recovered_results
