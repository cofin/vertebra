"""Tool-call confirmation authorization, ticket verification, and dangling call sealing."""

from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from functools import partial
from typing import Any

import msgspec

from vertebra.agent import confirmation as confirmation_module
from vertebra.agent.agents import Agent, AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool, ToolCall, ToolResult
from vertebra.agent.runtime._relay import TurnCancelled, TurnState

__all__ = ()


def clear_pending(message: AgentMessage) -> AgentMessage:
    """Strip pending confirmation markers from an assistant message."""
    return msgspec.structs.replace(message, pending_agent=None, pending_confirmation=None, pending_approvals=())


def tool_message(result: ToolResult) -> AgentMessage:
    """Wrap a ``ToolResult`` into a role ``"tool"`` ``AgentMessage``."""
    return AgentMessage(
        role="tool",
        content=str(result.output) if result.output is not None else result.error or "",
        name=result.name,
        tool_call_id=result.call_id,
        tool_result=result,
    )


def unexecuted_call(call: ToolCall, *, reason: str = "Tool call was not executed.") -> ToolResult:
    """Build an error ``ToolResult`` for a tool call that did not execute."""
    return ToolResult(
        call_id=call.id,
        name=call.name,
        is_error=True,
        error=reason,
    )


def seal_dangling_tool_calls(
    state: TurnState,
    reason: str = "Tool execution cancelled.",
) -> None:
    """Append synthetic cancelled ``ToolResult`` messages for unclosed tool calls and clear pending flags."""
    closed_call_ids: set[str] = set()
    for index, message in enumerate(state.messages):
        if message.pending_agent or message.pending_confirmation or message.pending_approvals:
            state.messages[index] = clear_pending(message)
        if message.role == "tool":
            if message.tool_call_id is not None:
                closed_call_ids.add(message.tool_call_id)
            if message.tool_result is not None:
                closed_call_ids.add(message.tool_result.call_id)

    recorded_result_ids = {result.call_id for result in state.results}
    pending_seals: list[ToolResult] = []
    for message in state.messages:
        if message.role != "assistant" or not message.tool_calls:
            continue
        for call in message.tool_calls:
            if call.id in closed_call_ids:
                continue
            closed_call_ids.add(call.id)
            sealed = ToolResult(
                call_id=call.id,
                name=call.name,
                is_error=True,
                error=reason,
            )
            pending_seals.append(sealed)
            if call.id not in recorded_result_ids:
                state.results.append(sealed)
                recorded_result_ids.add(call.id)

    for sealed in pending_seals:
        state.messages.append(tool_message(sealed))
    state.pending = None


async def pending_ticket(
    gate: confirmation_module.AsyncConfirmationGate,
    pending: AgentMessage | None,
    owner_id: str | None,
    session_id: str,
) -> confirmation_module.ConfirmationTicket | None:
    """Look up the confirmation ticket bound to a pending assistant message if owner and session match."""
    if pending is None or pending.pending_confirmation is None:
        return None
    ticket = await gate.get_ticket(pending.pending_confirmation)
    if ticket is not None and (ticket.owner_id, ticket.agent_name, ticket.session_id) == (
        owner_id,
        pending.pending_agent,
        session_id,
    ):
        return ticket
    return None


async def confirm_step_calls(
    gate: confirmation_module.AsyncConfirmationGate,
    active_agent: Agent,
    step_tool_calls: Sequence[ToolCall],
    *,
    tools_by_name: Mapping[str, Tool] | None = None,
    confirmation_token: str | None,
    retained_approvals: tuple[str, ...],
    pending_ticket_obj: confirmation_module.ConfirmationTicket | None,
    owner_id: str | None,
    session_id: str,
    context: AgentContext | None = None,
    forced_confirm_ids: Collection[str] = (),
    confirm_reasons: Mapping[str, str] | None = None,
) -> tuple[confirmation_module.ConfirmationTicket | None, tuple[str, ...]]:
    """Consume approvals for every gated tool call in a step or issue the next pending ticket."""
    candidates = dict.fromkeys(retained_approvals)
    if confirmation_token is not None:
        candidates[confirmation_token] = None
    matched: dict[str, ToolCall] = {}
    missing: ToolCall | None = None
    for call in step_tool_calls:
        target_tool = tools_by_name.get(call.name) if tools_by_name is not None else active_agent.get_tool(call.name)
        needs_confirm = call.id in forced_confirm_ids or (
            target_tool is not None and await target_tool.should_confirm(call.arguments, context)
        )
        if not needs_confirm:
            continue
        for token in candidates:
            if token not in matched and await gate.can_consume_call_approval(
                token,
                tool_name=call.name,
                arguments=call.arguments,
                owner_id=owner_id,
                scope=(active_agent.name, session_id, call.id),
            ):
                matched[token] = call
                break
        else:
            if missing is None:
                missing = call
    if missing is None:
        if await gate.consume_call_approvals(
            [
                (token, call.name, call.arguments, (active_agent.name, session_id, call.id))
                for token, call in matched.items()
            ],
            owner_id=owner_id,
        ):
            return None, ()
        missing = next(iter(matched.values()))
    if (
        pending_ticket_obj is not None
        and pending_ticket_obj.status in ("pending", "approved")
        and pending_ticket_obj.call_id == missing.id
        and pending_ticket_obj.tool_name == missing.name
        and gate.arguments_equal(pending_ticket_obj.arguments, missing.arguments)
    ):
        return pending_ticket_obj, tuple(matched)
    return (
        await gate.request_confirmation(
            missing.name,
            missing.id,
            missing.arguments,
            owner_id=owner_id,
            reason=confirm_reasons.get(missing.id, "") if confirm_reasons is not None else "",
            agent_name=active_agent.name,
            session_id=session_id,
        ),
        tuple(matched),
    )


async def authorize_step_calls(
    gate: confirmation_module.AsyncConfirmationGate,
    state: TurnState,
    tools: Sequence[Tool],
    step_calls: list[ToolCall],
    *,
    await_operation: Callable[[Callable[[], Awaitable[Any]], float, AgentContext | None], Awaitable[Any]],
    forced_confirm_ids: Collection[str] = (),
    confirm_reasons: Mapping[str, str] | None = None,
) -> str | None:
    """Authorize a step's tool calls via inline approval handler or pause-and-resume confirmation tickets."""
    tools_by_name = {tool.name: tool for tool in tools}
    calls_by_id = {call.id: call for call in step_calls}
    pending = state.pending
    resolved_ticket = await pending_ticket(gate, pending, state.owner_id, state.session_id)
    if resolved_ticket is not None and resolved_ticket.status == "rejected":
        return "Tool batch was rejected."
    if (
        pending is not None
        and pending.pending_confirmation is not None
        and (resolved_ticket is None or resolved_ticket.status in ("expired", "consumed"))
    ):
        return "The previous approval is no longer available."

    retained_approvals = pending.pending_approvals if pending is not None else ()
    confirmation_token = state.confirmation_token

    if state.approval_handler is not None:
        while True:
            ticket, retained_approvals = await confirm_step_calls(
                gate,
                state.active_agent,
                step_calls,
                tools_by_name=tools_by_name,
                confirmation_token=confirmation_token,
                retained_approvals=retained_approvals,
                pending_ticket_obj=resolved_ticket,
                owner_id=state.owner_id,
                session_id=state.session_id,
                context=state.context,
                forced_confirm_ids=forced_confirm_ids,
                confirm_reasons=confirm_reasons,
            )
            if ticket is None:
                return None
            target_tool = tools_by_name.get(ticket.tool_name)
            target_call = calls_by_id.get(ticket.call_id)
            if target_tool is None or target_call is None:
                await gate.reject(ticket.token, owner_id=state.owner_id)
                return "Tool batch was rejected."
            try:
                decision = await await_operation(
                    partial(state.approval_handler, ticket, target_tool, target_call),
                    state.deadline,
                    state.context,
                )
            except (TimeoutError, TurnCancelled) as exc:
                await gate.reject(ticket.token, owner_id=state.owner_id)
                state.status = "cancelled" if isinstance(exc, TurnCancelled) else "budget_exceeded"
                return "Turn cancelled." if isinstance(exc, TurnCancelled) else "Turn budget exceeded."
            if decision == "approve":
                if not await gate.approve(ticket.token, owner_id=state.owner_id):
                    return "The previous approval is no longer available."
                retained_approvals = (*retained_approvals, ticket.token)
                confirmation_token = None
                resolved_ticket = None
                continue
            await gate.reject(ticket.token, owner_id=state.owner_id)
            if decision == "cancel":
                state.status = "cancelled"
                if state.cancellation is not None:
                    state.cancellation.cancel()
                return "Turn cancelled."
            return "Tool batch was rejected."

    ticket, retained_approvals = await confirm_step_calls(
        gate,
        state.active_agent,
        step_calls,
        tools_by_name=tools_by_name,
        confirmation_token=confirmation_token,
        retained_approvals=retained_approvals,
        pending_ticket_obj=resolved_ticket,
        owner_id=state.owner_id,
        session_id=state.session_id,
        context=state.context,
        forced_confirm_ids=forced_confirm_ids,
        confirm_reasons=confirm_reasons,
    )
    if ticket is not None:
        state.ticket = ticket
        state.messages[-1] = msgspec.structs.replace(
            state.messages[-1],
            pending_agent=state.active_agent.name,
            pending_confirmation=ticket.token,
            pending_approvals=retained_approvals,
        )
        state.status = "confirmation_required"
    return None
