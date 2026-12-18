"""Owner-scoped chat bot router dispatching turns, confirmations, and workflow resumes."""

import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

import msgspec

from vertebra.agent.bots.types import (
    BotActionButton,
    BotActionKind,
    BotInteraction,
    BotMessage,
    BotPlatform,
    BotResponse,
    encode_hitl_action_id,
    format_bot_owner_id,
    format_bot_session_id,
    parse_hitl_action_id,
)
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.runtime import AgentRuntime, TurnRequest, TurnResponse
from vertebra.agent.sessions import AgentSessionStore, MemorySessionStore
from vertebra.utils.serializers import to_json_builtins

__all__ = (
    "BotRouter",
    "build_request_input_response",
)


def build_request_input_response(
    run_id: str,
    interrupt: Any,
    *,
    thread_id: str | None = None,
    choices: Sequence[tuple[str, str]] = (),
) -> BotResponse:
    """Build a ``BotResponse`` prompting the user to resolve a workflow ``RequestInput`` pause."""
    normalized_run_id = run_id.strip()
    if not normalized_run_id:
        raise ValueError("Workflow run_id must not be blank")
    raw_interrupt_id = (
        interrupt.get("interrupt_id", "") if isinstance(interrupt, Mapping) else getattr(interrupt, "interrupt_id", "")
    )
    interrupt_id = str(raw_interrupt_id).strip()
    if not interrupt_id:
        raise ValueError("Workflow interrupt_id must not be blank")
    raw_message = interrupt.get("message", "") if isinstance(interrupt, Mapping) else getattr(interrupt, "message", "")
    message = str(raw_message or "").strip()
    raw_schema = (
        interrupt.get("response_schema")
        if isinstance(interrupt, Mapping)
        else getattr(interrupt, "response_schema", None)
    )
    interrupt_schema: dict[str, Any] | None
    if raw_schema is None:
        interrupt_schema = None
    elif isinstance(raw_schema, Mapping):
        interrupt_schema = dict(raw_schema)
    elif isinstance(raw_schema, type):
        interrupt_schema = msgspec.json.schema(raw_schema)
    else:
        raise TypeError(f"Unsupported interrupt response_schema type: {type(raw_schema).__name__}")

    action_id = encode_hitl_action_id("workflow_resume", normalized_run_id, interrupt_id)
    actions: tuple[BotActionButton, ...]
    if choices:
        actions = tuple(
            BotActionButton(
                action_id=action_id,
                label=label,
                value=value,
                style="primary" if index == 0 else "default",
                kind="workflow_resume",
            )
            for index, (label, value) in enumerate(choices)
        )
    elif interrupt_schema is None:
        actions = (
            BotActionButton(
                action_id=action_id,
                label="Continue",
                value="continue",
                style="primary",
                kind="workflow_resume",
            ),
        )
    else:
        actions = ()

    prompt_text = message or f"Input required for workflow '{normalized_run_id}' ({interrupt_id})."
    return BotResponse(
        text=prompt_text,
        thread_id=thread_id,
        actions=actions,
        workflow_run_id=normalized_run_id,
        interrupt_id=interrupt_id,
        interrupt_schema=interrupt_schema,
        metadata={
            "status": "input_required",
            "workflow_run_id": normalized_run_id,
            "interrupt_id": interrupt_id,
        },
    )


class BotRouter:
    """Owner- and thread-scoped router coordinating ``AgentRuntime``, HITL confirmations, and workflows."""

    def __init__(
        self,
        runtime: AgentRuntime,
        *,
        session_store: AgentSessionStore | None = None,
        workflow_engine: Any = None,
        default_agent_name: str | None = None,
        interaction_handler: Callable[[BotInteraction, AgentContext], Awaitable[BotResponse]] | None = None,
    ) -> None:
        self.runtime = runtime
        self.session_store: AgentSessionStore = session_store if session_store is not None else MemorySessionStore()
        self.workflow_engine = workflow_engine
        self.default_agent_name = default_agent_name
        self.interaction_handler = interaction_handler

    def build_context(
        self,
        *,
        platform: BotPlatform,
        workspace_id: str,
        user_id: str,
        channel_id: str,
        thread_id: str | None = None,
    ) -> AgentContext:
        """Construct an owner-scoped ``AgentContext`` bound to a chat bot caller and thread."""
        ws = workspace_id.strip() or "dm"
        user = user_id.strip()
        owner_id = format_bot_owner_id(platform, ws, user)
        session_id = format_bot_session_id(channel_id, thread_id)
        identity = CallerIdentity(
            tenant_id=f"{platform}:{ws}",
            user_id=user,
            auth_scheme="connection",
            additional_claims={
                "bot_owner": owner_id,
                "bot_platform": platform,
                "bot_channel": channel_id,
                "bot_thread": thread_id or "",
            },
        )
        return AgentContext(identity=identity, session_id=session_id)

    async def handle_message(self, message: BotMessage) -> BotResponse:
        """Execute an owner- and thread-scoped agent turn for an inbound chat message."""
        context = self.build_context(
            platform=message.platform,
            workspace_id=message.workspace_id,
            user_id=message.user_id,
            channel_id=message.channel_id,
            thread_id=message.thread_id,
        )
        owner_id = context.identity.owner_key() or format_bot_owner_id(
            message.platform,
            message.workspace_id,
            message.user_id,
        )
        session_id = format_bot_session_id(message.channel_id, message.thread_id)
        agent_name = message.agent_name if message.agent_name is not None else self.default_agent_name

        async with self.session_store.lock(owner_id, session_id):
            history = await self.session_store.load(owner_id, session_id) or []
            turn_req = TurnRequest(
                session_id=session_id,
                message=message.text,
                agent_name=agent_name,
                history=tuple(history),
                metadata=dict(message.metadata),
            )
            turn_response = await self.runtime.run_turn(turn_req, context=context)
            await self.session_store.save(owner_id, session_id, turn_response.messages)
        await _flush_session(self.session_store, owner_id, session_id)
        return _turn_response_to_bot_response(turn_response, thread_id=message.thread_id)

    async def handle_interaction(self, interaction: BotInteraction) -> BotResponse:
        """Dispatch a button click or modal submission for confirmation, workflow resume, or custom actions."""
        context = self.build_context(
            platform=interaction.platform,
            workspace_id=interaction.workspace_id,
            user_id=interaction.user_id,
            channel_id=interaction.channel_id,
            thread_id=interaction.thread_id,
        )
        owner_id = context.identity.owner_key() or format_bot_owner_id(
            interaction.platform,
            interaction.workspace_id,
            interaction.user_id,
        )
        session_id = format_bot_session_id(interaction.channel_id, interaction.thread_id)
        kind, target_id, extra, malformed = _resolve_interaction_action(interaction)
        if malformed:
            return BotResponse(
                text="Invalid or malformed action identifier.",
                thread_id=interaction.thread_id,
                ephemeral=True,
                metadata={"status": "invalid_action"},
            )

        if kind == "confirmation_approve":
            return await self._handle_confirmation_approve(
                token=target_id,
                owner_id=owner_id,
                session_id=session_id,
                thread_id=interaction.thread_id,
                context=context,
            )

        if kind == "confirmation_reject":
            return await self._handle_confirmation_reject(
                token=target_id,
                owner_id=owner_id,
                reason=interaction.reason or "Rejected via chat",
                thread_id=interaction.thread_id,
            )

        if kind == "workflow_resume":
            run_id = target_id.strip() or str(interaction.metadata.get("workflow_run_id") or "").strip()
            interrupt_id = extra.strip() or str(interaction.metadata.get("interrupt_id") or "").strip()
            return await self._handle_workflow_resume(
                run_id=run_id,
                interrupt_id=interrupt_id,
                interaction=interaction,
                context=context,
            )

        if self.interaction_handler is not None:
            return await self.interaction_handler(interaction, context)

        return await self.handle_message(
            BotMessage(
                platform=interaction.platform,
                workspace_id=interaction.workspace_id,
                channel_id=interaction.channel_id,
                user_id=interaction.user_id,
                text=interaction.value or interaction.action_id,
                thread_id=interaction.thread_id,
                message_id=interaction.message_id,
                metadata=dict(interaction.metadata),
            )
        )

    async def aclose(self) -> None:
        """Flush buffered session state when the configured session store supports flushing."""
        await _flush_session(self.session_store)

    async def _handle_confirmation_approve(
        self,
        *,
        token: str,
        owner_id: str,
        session_id: str,
        thread_id: str | None,
        context: AgentContext,
    ) -> BotResponse:
        if not token.strip():
            return BotResponse(
                text="Approval denied: missing confirmation token.",
                thread_id=thread_id,
                ephemeral=True,
                metadata={"status": "denied"},
            )
        approved = await self.runtime.confirmation_gate.aapprove(token, owner_id=owner_id)
        if not approved:
            return BotResponse(
                text="Approval denied: ticket is expired, already processed, or owned by another user.",
                thread_id=thread_id,
                ephemeral=True,
                metadata={"status": "denied"},
            )
        async with self.session_store.lock(owner_id, session_id):
            history = await self.session_store.load(owner_id, session_id) or []
            if not history or history[-1].pending_confirmation != token:
                return BotResponse(
                    text="Approval denied: confirmation request is no longer pending.",
                    thread_id=thread_id,
                    ephemeral=True,
                    metadata={"status": "denied"},
                )
            turn_req = TurnRequest(
                session_id=session_id,
                message="",
                confirmation_token=token,
                history=tuple(history),
            )
            turn_response = await self.runtime.run_turn(turn_req, context=context)
            await self.session_store.save(owner_id, session_id, turn_response.messages)
        await _flush_session(self.session_store, owner_id, session_id)
        return _turn_response_to_bot_response(turn_response, thread_id=thread_id, replace_original=True)

    async def _handle_confirmation_reject(
        self,
        *,
        token: str,
        owner_id: str,
        reason: str,
        thread_id: str | None,
    ) -> BotResponse:
        if not token.strip():
            return BotResponse(
                text="Rejection denied: missing confirmation token.",
                thread_id=thread_id,
                ephemeral=True,
                metadata={"status": "denied"},
            )
        rejected = await self.runtime.confirmation_gate.areject(token, owner_id=owner_id, reason=reason)
        if not rejected:
            return BotResponse(
                text="Rejection denied: ticket is expired, already processed, or owned by another user.",
                thread_id=thread_id,
                ephemeral=True,
                metadata={"status": "denied"},
            )
        return BotResponse(
            text=f"Action rejected: {reason}",
            thread_id=thread_id,
            replace_original=True,
            confirmation_token=token,
            metadata={"status": "rejected", "reason": reason},
        )

    async def _handle_workflow_resume(
        self,
        *,
        run_id: str,
        interrupt_id: str,
        interaction: BotInteraction,
        context: AgentContext,
    ) -> BotResponse:
        if not run_id or not interrupt_id:
            return BotResponse(
                text="Missing workflow run or interrupt identifier.",
                thread_id=interaction.thread_id,
                ephemeral=True,
                metadata={"status": "error"},
            )
        if self.workflow_engine is None:
            return BotResponse(
                text="Workflow engine is not configured.",
                thread_id=interaction.thread_id,
                ephemeral=True,
                workflow_run_id=run_id,
                interrupt_id=interrupt_id,
                metadata={"status": "error", "workflow_run_id": run_id, "interrupt_id": interrupt_id},
            )
        payload: Any = dict(interaction.form_values) if interaction.form_values else interaction.value
        try:
            wf_ctx = await self.workflow_engine.resume(run_id, interrupt_id, payload, context=context)
        except (LookupError, ValueError) as exc:
            return BotResponse(
                text=str(exc) or "Workflow resume failed.",
                thread_id=interaction.thread_id,
                ephemeral=True,
                workflow_run_id=run_id,
                interrupt_id=interrupt_id,
                metadata={"status": "error", "workflow_run_id": run_id, "interrupt_id": interrupt_id},
            )
        if wf_ctx.pending_interrupts:
            next_interrupt = next(iter(wf_ctx.pending_interrupts.values()))
            follow_up = build_request_input_response(run_id, next_interrupt, thread_id=interaction.thread_id)
            return msgspec.structs.replace(follow_up, replace_original=True)
        if wf_ctx.status == "completed":
            summary = str(wf_ctx.last_output) if wf_ctx.last_output is not None else "Workflow completed."
        elif wf_ctx.status == "failed":
            first_err = next(iter(wf_ctx.node_errors.values()), "Workflow failed.")
            summary = f"Workflow failed: {first_err}"
        else:
            summary = f"Workflow {wf_ctx.status}."
        return BotResponse(
            text=summary,
            thread_id=interaction.thread_id,
            replace_original=True,
            workflow_run_id=run_id,
            metadata={
                "status": wf_ctx.status,
                "workflow_run_id": run_id,
                "workflow_name": wf_ctx.workflow_name,
                "completed_nodes": sorted(wf_ctx.completed_nodes),
                "output": to_json_builtins(wf_ctx.last_output),
            },
        )


def _resolve_interaction_action(interaction: BotInteraction) -> tuple[BotActionKind, str, str, bool]:
    kind: BotActionKind = interaction.kind
    target_id = interaction.value
    extra = ""
    if interaction.kind == "custom" or interaction.action_id.startswith("vtb:"):
        parsed = parse_hitl_action_id(interaction.action_id)
        if parsed is not None:
            return parsed[0], parsed[1], parsed[2], False
        if interaction.action_id.startswith("vtb:"):
            return kind, target_id, extra, True
    return kind, target_id, extra, False


def _turn_response_to_bot_response(
    turn_response: TurnResponse,
    *,
    thread_id: str | None = None,
    replace_original: bool = False,
) -> BotResponse:
    if turn_response.status == "confirmation_required" and turn_response.confirmation_ticket is not None:
        ticket = turn_response.confirmation_ticket
        approve_id = encode_hitl_action_id("confirmation_approve", ticket.token)
        reject_id = encode_hitl_action_id("confirmation_reject", ticket.token)
        prompt = turn_response.text.strip()
        if not prompt:
            suffix = f": {ticket.reason}" if ticket.reason else "."
            prompt = f"Approval required for tool `{ticket.tool_name}`{suffix}"
        return BotResponse(
            text=prompt,
            thread_id=thread_id,
            replace_original=replace_original,
            actions=(
                BotActionButton(
                    action_id=approve_id,
                    label="Approve",
                    value=ticket.token,
                    style="primary",
                    kind="confirmation_approve",
                ),
                BotActionButton(
                    action_id=reject_id,
                    label="Reject",
                    value=ticket.token,
                    style="danger",
                    kind="confirmation_reject",
                ),
            ),
            confirmation_token=ticket.token,
            metadata={
                "turn_id": turn_response.turn_id,
                "agent_name": turn_response.agent_name,
                "status": turn_response.status,
                "tool_name": ticket.tool_name,
                "call_id": ticket.call_id,
            },
        )
    return BotResponse(
        text=turn_response.text,
        thread_id=thread_id,
        replace_original=replace_original,
        metadata={
            "turn_id": turn_response.turn_id,
            "agent_name": turn_response.agent_name,
            "status": turn_response.status,
        },
    )


async def _flush_session(
    session_store: Any,
    owner: str | None = None,
    session_id: str | None = None,
) -> None:
    flush = getattr(session_store, "flush", None)
    if not callable(flush):
        return
    if session_id is not None:
        params: Mapping[str, inspect.Parameter]
        try:
            params = inspect.signature(flush).parameters
        except (TypeError, ValueError):
            params = {}
        has_var_kw = any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values())
        if ("session_id" in params and "owner" in params) or has_var_kw:
            await maybe_await(flush(session_id, owner=owner))
            return
        if "session_id" in params:
            await maybe_await(flush(session_id))
            return
    await maybe_await(flush())
