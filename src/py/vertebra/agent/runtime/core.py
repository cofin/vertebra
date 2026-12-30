"""Multi-turn AgentRuntime orchestrating model generation, parallel tools, hooks, and confirmation gates."""

import asyncio
import logging
import secrets
import time
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, suppress
from copy import deepcopy
from functools import partial
from typing import Any, cast

import msgspec

from vertebra.agent import confirmation as confirmation_module
from vertebra.agent.agents import (
    TRANSFER_TOOL_NAME,
    Agent,
    AgentGroup,
    AgentMessage,
    ProviderReplay,
    bind_active_provider,
    build_finish_task_tool,
    validate_schema_payload,
)
from vertebra.agent.core.awaitables import provider_kwarg_caps
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.guards import TurnBudget
from vertebra.agent.core.schema import Tool, ToolArgumentError, ToolCall, ToolResult, execute_tool_calls
from vertebra.agent.hooks import (
    HookContext,
    ModelCallRequest,
    ModelCallResponse,
    RuntimeHook,
    bind_turn_consultation_scope,
)
from vertebra.agent.providers.types import ServiceTier
from vertebra.agent.runtime._authorization import (
    authorize_step_calls,
    clear_pending,
    seal_dangling_tool_calls,
    tool_message,
    unexecuted_call,
)
from vertebra.agent.runtime._hooks import (
    apply_on_event,
    build_hook_context,
    has_model_error_hook,
    run_after_model_hooks,
    run_after_run_hooks,
    run_after_tool_hooks,
    run_before_model_hooks,
    run_before_run_hooks,
    run_before_tool_hooks,
    run_on_model_error_hooks,
    run_on_run_error_hooks,
    run_on_tool_error_hooks,
)
from vertebra.agent.runtime._relay import (
    GENERATION_OPTIONS_CONTEXT_KEY,
    AgentStreamFrame,
    AsyncClosable,
    BatchedModelProvider,
    GenerationOptions,
    ModelAttempt,
    ModelDelta,
    ModelProvider,
    RetryPolicy,
    SyncClosable,
    ToolApprovalHandler,
    TurnCancelled,
    TurnRelay,
    TurnRequest,
    TurnResponse,
    TurnState,
)
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.concurrency import TaskGroup, fail_after, shield_cleanup
from vertebra.utils.serializers import encode_json

__all__ = ("AgentRuntime",)

_LOGGER = logging.getLogger(__name__)


class AgentRuntime:
    """Multi-turn execution runtime with parallel tools, confirmation gates, and retry backoff."""

    def __init__(
        self,
        agent: Agent | AgentGroup | None = None,
        model_provider: ModelProvider | BatchedModelProvider | None = None,
        confirmation_gate: confirmation_module.AsyncConfirmationGate | None = None,
        retry_policy: RetryPolicy | None = None,
        default_budget: TurnBudget | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        compaction_hook: Callable[[list[AgentMessage]], Sequence[AgentMessage]] | None = None,
        *,
        default_agent: Agent | None = None,
        agent_group: AgentGroup | None = None,
        model_providers: Mapping[str, ModelProvider | BatchedModelProvider] | None = None,
        hooks: Sequence[RuntimeHook] = (),
    ) -> None:
        target_agent = agent or agent_group or default_agent or Agent(name="default_agent")
        self.agent = target_agent
        self.model_provider = model_provider
        self.model_providers = dict(model_providers or {})
        self.confirmation_gate = (
            confirmation_gate if confirmation_gate is not None else confirmation_module.AsyncConfirmationGate()
        )
        self.retry_policy = retry_policy if retry_policy is not None else RetryPolicy()
        self.default_budget = default_budget if default_budget is not None else TurnBudget()
        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self.compaction_hook = compaction_hook
        self.hooks: tuple[RuntimeHook, ...] = tuple(hooks)
        self._closed = False

    async def aclose(self) -> None:
        """Close each unique managed model provider and hook once and remain idempotent on repeat calls."""
        if self._closed:
            return
        self._closed = True
        seen: set[int] = set()
        unique_closables: list[AsyncClosable | SyncClosable] = []
        for resource in (self.model_provider, *self.model_providers.values(), *self.hooks):
            if resource is None:
                continue
            resource_id = id(resource)
            if resource_id in seen:
                continue
            seen.add(resource_id)
            if isinstance(resource, (AsyncClosable, SyncClosable)):
                unique_closables.append(resource)

        async def _close_all() -> None:
            async with AsyncExitStack() as stack:
                for closable in reversed(unique_closables):
                    if isinstance(closable, AsyncClosable):
                        stack.push_async_callback(closable.aclose)
                    else:
                        stack.callback(closable.close)

        await shield_cleanup(_close_all())

    async def run_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
        extra_tools: Sequence[Tool] = (),
        approval_handler: ToolApprovalHandler | None = None,
    ) -> TurnResponse:
        """Run a conversation turn to completion or until a confirmation is required."""
        return await self._run_turn(
            request,
            context,
            None,
            streaming=False,
            extra_tools=tuple(extra_tools),
            approval_handler=approval_handler,
        )

    async def stream_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
        on_complete: Callable[[TurnResponse], Awaitable[None]] | None = None,
        extra_tools: Sequence[Tool] = (),
        approval_handler: ToolApprovalHandler | None = None,
    ) -> AsyncGenerator[AgentStreamFrame]:
        """Stream a turn and await persistence before emitting its terminal frame."""
        relay = TurnRelay()
        resolved_context = context or AgentContext.current()
        initial_ctx = build_hook_context(
            request,
            self._resolve_active_agent(request.agent_name).name,
            resolved_context,
            streaming=True,
        )
        ctx_box: list[HookContext] = [initial_ctx]
        state_holder: list[TurnState] = []
        completed_called = False

        async def produce() -> TurnResponse:
            try:
                return await self._run_turn(
                    request,
                    resolved_context,
                    relay,
                    streaming=True,
                    extra_tools=tuple(extra_tools),
                    approval_handler=approval_handler,
                    hook_ctx=initial_ctx,
                    ctx_box=ctx_box,
                    state_holder=state_holder,
                )
            finally:
                relay.close()

        producer = asyncio.create_task(produce())
        try:
            while frames := await relay.take():
                for frame in frames:
                    for emitted in await apply_on_event(self.hooks, frame, ctx_box[0]):
                        yield emitted
            response = await producer
            if on_complete is not None:
                completed_called = True
                await on_complete(response)
            for emitted in await apply_on_event(self.hooks, self._terminal_frame(response), ctx_box[0]):
                yield emitted
        finally:
            if not producer.done():
                producer.cancel()

            async def _cleanup_producer() -> None:
                nonlocal completed_called
                if not producer.done():
                    with suppress(asyncio.CancelledError):
                        await producer
                elif not producer.cancelled():
                    producer.exception()
                if not completed_called and on_complete is not None and state_holder:
                    state = state_holder[0]
                    if producer.cancelled() or state.status == "cancelled":
                        state.status = "cancelled"
                        seal_dangling_tool_calls(state)
                        cancelled_response = await run_after_run_hooks(
                            self.hooks,
                            self._finish_turn(state),
                            ctx_box[0],
                        )
                        completed_called = True
                        await on_complete(cancelled_response)

            await shield_cleanup(_cleanup_producer())

    async def _run_turn(
        self,
        request: TurnRequest,
        context: AgentContext | None,
        relay: TurnRelay | None,
        *,
        streaming: bool = False,
        extra_tools: tuple[Tool, ...] = (),
        approval_handler: ToolApprovalHandler | None = None,
        hook_ctx: HookContext | None = None,
        ctx_box: list[HookContext] | None = None,
        state_holder: list[TurnState] | None = None,
    ) -> TurnResponse:
        resolved_context = context or AgentContext.current()
        active_ctx = hook_ctx or build_hook_context(
            request,
            self._resolve_active_agent(request.agent_name).name,
            resolved_context,
            streaming=streaming,
        )
        if ctx_box is not None:
            ctx_box[0] = active_ctx
        state: TurnState | None = None
        with bind_turn_consultation_scope():
            try:
                request = await run_before_run_hooks(self.hooks, request, active_ctx)
                state = self._start_turn(
                    request,
                    resolved_context,
                    relay,
                    extra_tools=extra_tools,
                    approval_handler=approval_handler,
                    hook_ctx=active_ctx,
                    ctx_box=ctx_box,
                )
                if state_holder is not None:
                    state_holder.append(state)
                turn_outcome: dict[str, str] = {}
                with self.telemetry.span_turn(
                    state.active_agent.name, state.session_id, state.turn_id, outcome=turn_outcome
                ):
                    for step_index in range(state.budget.max_steps):
                        state.update_hook_context(step_index=step_index, agent_name=state.active_agent.name)
                        if state.cancellation is not None and state.cancellation.is_cancelled:
                            state.status = "cancelled"
                            break
                        if state.pending is not None and state.pending.pending_agent != state.active_agent.name:
                            state.status = "error"
                            break
                        if asyncio.get_running_loop().time() >= state.deadline:
                            state.status = "budget_exceeded"
                            break
                        if isinstance(self.agent, AgentGroup):
                            tools = list(self.agent.get_agent_tools(state.active_agent.name))
                        elif state.active_agent.mode == "task":
                            tools = [*state.active_agent.list_tools(), build_finish_task_tool(state.active_agent)]
                        else:
                            tools = state.active_agent.list_tools()
                        if state.extra_tools:
                            existing_names = {tool.name for tool in tools}
                            tools.extend(tool for tool in state.extra_tools if tool.name not in existing_names)

                        step_provider = self.model_providers.get(state.active_agent.name, self.model_provider)
                        with bind_active_provider(step_provider):
                            if state.pending is not None:
                                step_calls = list(state.pending.tool_calls)
                            else:
                                step_calls = await self._model_step(state, tools)
                                if state.status in ("error", "cancelled"):
                                    break

                            if self._budget_exceeded(state, step_calls):
                                state.status = "budget_exceeded"
                                if step_calls and state.pending is None:
                                    state.messages.extend(tool_message(unexecuted_call(call)) for call in step_calls)
                                break

                            if not step_calls:
                                break
                            if not await self._execute_step_calls(state, tools, step_calls):
                                break
                            if state.active_agent.mode == "single_turn":
                                break
                    else:
                        state.status = "budget_exceeded"
                    if state.status == "cancelled":
                        seal_dangling_tool_calls(state)
                    turn_outcome["status"] = state.status

                response = self._finish_turn(state)
                return await run_after_run_hooks(self.hooks, response, state.hook_ctx)
            except asyncio.CancelledError:
                if state is not None:
                    state.status = "cancelled"
                    seal_dangling_tool_calls(state)
                raise
            except Exception as exc:
                recovery_ctx = state.hook_ctx if state is not None else active_ctx
                recovered = await run_on_run_error_hooks(self.hooks, exc, recovery_ctx)
                if recovered is not None:
                    return recovered
                raise

    def _start_turn(
        self,
        request: TurnRequest,
        context: AgentContext | None,
        relay: TurnRelay | None,
        *,
        extra_tools: tuple[Tool, ...] = (),
        approval_handler: ToolApprovalHandler | None = None,
        hook_ctx: HookContext | None = None,
        ctx_box: list[HookContext] | None = None,
    ) -> TurnState:
        resolved_context = context or AgentContext.current()
        cancellation = resolved_context.cancellation_token if resolved_context is not None else None
        turn_id = (
            request.turn_id or (hook_ctx.turn_id if hook_ctx is not None else None) or f"turn-{secrets.token_hex(6)}"
        )
        session_id = (
            request.session_id
            or (hook_ctx.session_id if hook_ctx is not None else None)
            or f"sess-{secrets.token_hex(6)}"
        )
        budget = request.budget or self.default_budget
        deadline = asyncio.get_running_loop().time() + budget.timeout_seconds
        active_agent = self._resolve_active_agent(request.agent_name)
        messages = list(request.effective_messages)
        prompt = request.effective_prompt
        owner_id = resolved_context.identity.owner_key() if resolved_context is not None else None
        pending = messages[-1] if messages and messages[-1].pending_agent else None
        resume_prompt = prompt if pending is not None else ""
        if pending is not None:
            active_agent = self._resolve_active_agent(pending.pending_agent)
        elif prompt:
            messages.append(AgentMessage(role="user", content=prompt))
        resolved_hook_ctx = (
            msgspec.structs.replace(
                hook_ctx,
                turn_id=turn_id,
                session_id=session_id,
                agent_name=active_agent.name,
                agent_context=resolved_context,
            )
            if hook_ctx is not None
            else HookContext(
                turn_id=turn_id,
                session_id=session_id,
                agent_name=active_agent.name,
                streaming=relay is not None,
                agent_context=resolved_context,
            )
        )
        if pending is not None and pending.metadata:
            for key, value in pending.metadata.items():
                resolved_hook_ctx.state[key] = dict(value) if isinstance(value, Mapping) else value
        if ctx_box is not None:
            ctx_box[0] = resolved_hook_ctx
        return TurnState(
            turn_id=turn_id,
            session_id=session_id,
            budget=budget,
            deadline=deadline,
            active_agent=active_agent,
            messages=messages,
            context=resolved_context,
            cancellation=cancellation,
            owner_id=owner_id,
            pending=pending,
            resume_prompt=resume_prompt,
            confirmation_token=request.confirmation_token,
            relay=relay,
            extra_tools=extra_tools,
            approval_handler=approval_handler,
            generation_options=request.generation_options,
            service_tier=request.service_tier,
            dynamic_context=request.dynamic_context,
            hook_ctx=resolved_hook_ctx,
            ctx_box=ctx_box,
        )

    async def _model_step(self, state: TurnState, tools: list[Tool]) -> list[ToolCall]:
        if self.compaction_hook is not None:
            state.messages = list(self.compaction_hook(state.messages))
        provider = self.model_providers.get(state.active_agent.name, self.model_provider)
        state.step_text = []
        state.replay = None
        step_calls: list[ToolCall] = []
        if provider is not None:
            provider_model = getattr(provider, "model", None)
            state.model = (
                provider_model if isinstance(provider_model, str) and provider_model else state.active_agent.model
            )
            state.provider_key = getattr(provider, "replay_key", None)
            state.active_provider = provider
            provider_messages = self._filter_provider_replay(state.messages, state.provider_key, state.model)
            resolved_tier: ServiceTier | None = state.service_tier
            if resolved_tier is None and state.generation_options is not None:
                resolved_tier = state.generation_options.service_tier
            model_request = ModelCallRequest(
                messages=tuple(provider_messages),
                tools=tuple(tools),
                system_instruction=state.active_agent.system_instruction,
                generation_options=state.generation_options,
                service_tier=resolved_tier,
                dynamic_context=state.dynamic_context,
            )
            model_request = await run_before_model_hooks(self.hooks, model_request, state.hook_ctx)

            buffer_schema_deltas = (
                state.relay is not None
                and state.active_agent.mode == "single_turn"
                and state.active_agent.output_schema is not None
                and has_model_error_hook(self.hooks)
            )
            observation: dict[str, Any] = {}
            recovered_response: ModelCallResponse | None = None
            try:
                while True:
                    state.step_text = []
                    state.replay = None
                    step_calls = []
                    observation = {}
                    validation_error: ToolArgumentError | None = None
                    state.buffered_deltas = [] if buffer_schema_deltas else None
                    try:
                        with self.telemetry.span_model(
                            state.model,
                            agent_name=state.active_agent.name,
                            system=getattr(provider, "provider_name", type(provider).__name__),
                            operation=getattr(provider, "operation", "chat"),
                            streaming=True,
                        ) as observation:
                            effective_generation = model_request.generation_options
                            effective_tier = model_request.service_tier or (
                                effective_generation.service_tier if effective_generation is not None else None
                            )
                            for delta in await self._consume_model(
                                provider,
                                model_request.messages,
                                list(model_request.tools),
                                model_request.system_instruction,
                                state.context,
                                state.deadline,
                                observation,
                                state.on_delta,
                                state.relay,
                                generation_options=effective_generation,
                                service_tier=effective_tier,
                                session_id=state.session_id,
                                turn_id=state.turn_id,
                            ):
                                step_calls.append(self._tool_call_from_delta(delta))
                            if (
                                state.active_agent.mode == "single_turn"
                                and state.active_agent.output_schema is not None
                            ):
                                try:
                                    validate_schema_payload(
                                        "".join(state.step_text),
                                        state.active_agent.output_schema,
                                        param_name=state.active_agent.name,
                                    )
                                except ToolArgumentError as exc:
                                    validation_error = exc
                                    raise ValueError(str(exc)) from exc
                        if state.buffered_deltas and state.relay is not None:
                            for buffered_frame in state.buffered_deltas:
                                state.relay.push(buffered_frame)
                            if state.relay.congested:
                                await state.relay.wait_drained()
                        break
                    except TurnCancelled:
                        state.replay = None
                        state.status = "cancelled"
                        break
                    except Exception as exc:
                        recovery = await run_on_model_error_hooks(self.hooks, exc, model_request, state.hook_ctx)
                        if isinstance(recovery, ModelCallRequest):
                            state.usage = self._add_usage(state.usage, observation.get("usage"))
                            state.model_costs.append(observation.get("resolved_cost_usd"))
                            model_request = recovery
                            continue
                        if isinstance(recovery, ModelCallResponse):
                            recovered_response = recovery
                            break
                        if validation_error is not None:
                            state.usage = self._add_usage(state.usage, observation.get("usage"))
                            state.model_costs.append(observation.get("resolved_cost_usd"))
                            raise validation_error from None
                        _LOGGER.exception("Model provider step failed during turn %s", state.turn_id)
                        state.replay = None
                        state.status = (
                            "budget_exceeded" if asyncio.get_running_loop().time() >= state.deadline else "error"
                        )
                        break
            finally:
                state.buffered_deltas = None

            provider_model = getattr(provider, "model", None)
            if isinstance(provider_model, str) and provider_model:
                state.model = provider_model
            state.provider_key = getattr(provider, "replay_key", None)
            state.active_provider = None

            if recovered_response is not None:
                step_calls = list(recovered_response.tool_calls)
                state.step_text = [recovered_response.text] if recovered_response.text else []
                if recovered_response.usage is not None:
                    observation["usage"] = recovered_response.usage
                if recovered_response.finish_reason is not None:
                    observation["finish_reason"] = recovered_response.finish_reason
                if recovered_response.provider_metadata is not None and isinstance(state.provider_key, str):
                    state.replay = ProviderReplay(
                        provider_key=state.provider_key,
                        model=state.model,
                        state=recovered_response.provider_metadata,
                    )
                if state.relay is not None and recovered_response.text:
                    state.relay.push(
                        AgentStreamFrame(
                            turn_id=state.turn_id,
                            event_type="delta",
                            agent_name=state.active_agent.name,
                            text=recovered_response.text,
                        )
                    )

            state.usage = self._add_usage(state.usage, observation.get("usage"))
            state.model_costs.append(observation.get("resolved_cost_usd"))

            if state.status not in ("error", "cancelled") and self.hooks:
                model_response = ModelCallResponse(
                    text="".join(state.step_text),
                    tool_calls=tuple(step_calls),
                    usage=observation.get("usage"),
                    finish_reason=observation.get("finish_reason"),
                    provider_metadata=state.replay.state if state.replay is not None else None,
                )
                model_response = await run_after_model_hooks(self.hooks, model_response, state.hook_ctx)
                step_calls = list(model_response.tool_calls)
                state.step_text = [model_response.text] if model_response.text else []
                if model_response.provider_metadata is not None and isinstance(state.provider_key, str):
                    state.replay = ProviderReplay(
                        provider_key=state.provider_key,
                        model=state.model,
                        state=model_response.provider_metadata,
                    )

        if state.step_text or step_calls or state.replay is not None:
            assistant_metadata: dict[str, Any] = {}
            mac_keys = {getattr(hook, "metadata_key", None) for hook in self.hooks}
            mac_keys.add("tool_call_macs")
            for key in mac_keys:
                if isinstance(key, str) and key in state.hook_ctx.state:
                    raw_val = state.hook_ctx.state[key]
                    if isinstance(raw_val, Mapping):
                        assistant_metadata[key] = dict(raw_val)
            state.text.extend(state.step_text)
            state.messages.append(
                AgentMessage(
                    role="assistant",
                    content="".join(state.step_text),
                    tool_calls=tuple(step_calls),
                    metadata=assistant_metadata,
                    provider_replay=state.replay,
                )
            )
        return step_calls

    async def _execute_step_calls(
        self,
        state: TurnState,
        tools: list[Tool],
        step_calls: list[ToolCall],
    ) -> bool:
        if any(call.id in state.seen_call_ids for call in step_calls):
            state.status = "error"
            state.messages.extend(tool_message(unexecuted_call(call)) for call in step_calls)
            return False

        tools_by_name = {tool.name: tool for tool in tools}
        effective_calls, pre_results, forced_confirm_ids, confirm_reasons = await run_before_tool_hooks(
            self.hooks,
            step_calls,
            tools_by_name,
            state.hook_ctx,
        )

        state.calls.extend(effective_calls)
        state.seen_call_ids.update(call.id for call in effective_calls)
        await self._emit_tool_calls(state, effective_calls)

        if asyncio.get_running_loop().time() >= state.deadline:
            state.status = "budget_exceeded"
            if state.pending is None:
                state.messages.extend(tool_message(unexecuted_call(call)) for call in effective_calls)
            return False
        if state.cancellation is not None and state.cancellation.is_cancelled:
            state.status = "cancelled"
            if state.pending is None:
                state.messages.extend(tool_message(unexecuted_call(call)) for call in effective_calls)
            return False

        executable_indices = [idx for idx in range(len(effective_calls)) if idx not in pre_results]
        executable_calls = [effective_calls[idx] for idx in executable_indices]

        stop_reason: str | None = None
        if executable_calls:
            stop_reason = await authorize_step_calls(
                self.confirmation_gate,
                state,
                tools,
                executable_calls,
                await_operation=self._await_operation,
                forced_confirm_ids=forced_confirm_ids,
                confirm_reasons=confirm_reasons,
            )
            if state.status in ("confirmation_required", "cancelled", "budget_exceeded"):
                if state.status != "confirmation_required":
                    unexecuted = [
                        unexecuted_call(call, reason=stop_reason or "Tool call was not executed.")
                        for call in executable_calls
                    ]
                    state.results.extend(unexecuted)
                    state.messages.extend(tool_message(result) for result in unexecuted)
                return False

        if state.pending is not None:
            state.messages[-1] = clear_pending(state.pending)
            state.pending = None

        exec_results: list[ToolResult] = []
        recovered_from_error = False
        if executable_calls:
            try:
                if stop_reason is not None:
                    exec_results = [unexecuted_call(call, reason=stop_reason) for call in executable_calls]
                else:
                    dispatch = partial(
                        execute_tool_calls,
                        tools_by_name,
                        executable_calls,
                        context=state.context,
                        span_for_call=partial(self.telemetry.span_tool, agent_name=state.active_agent.name),
                    )
                    exec_results = await self._await_operation(dispatch, state.deadline, state.context)
            except (TimeoutError, TurnCancelled) as exc:
                state.status = "cancelled" if isinstance(exc, TurnCancelled) else "budget_exceeded"
                exec_results = [
                    unexecuted_call(call, reason="Tool execution stopped. Its outcome is unknown.")
                    for call in executable_calls
                ]
            except Exception as exc:
                recovered_results = await run_on_tool_error_hooks(
                    self.hooks,
                    executable_calls,
                    exc,
                    state.hook_ctx,
                )
                if recovered_results is None:
                    raise
                exec_results = recovered_results
                recovered_from_error = True

            if not recovered_from_error and state.status not in ("budget_exceeded", "cancelled") and self.hooks:
                exec_results = await run_after_tool_hooks(
                    self.hooks,
                    executable_calls,
                    exec_results,
                    state.hook_ctx,
                )

        exec_iter = iter(exec_results)
        step_results = [
            pre_results[idx] if idx in pre_results else next(exec_iter) for idx in range(len(effective_calls))
        ]
        state.results.extend(step_results)
        state.messages.extend(tool_message(result) for result in step_results)
        if state.status in ("budget_exceeded", "cancelled"):
            return False

        await self._emit_tool_results(state, step_results)
        self._apply_agent_transfer(state, step_results)
        had_resume_prompt = bool(state.resume_prompt)
        if state.resume_prompt:
            state.messages.append(AgentMessage(role="user", content=state.resume_prompt))
            state.resume_prompt = ""

        if (
            not had_resume_prompt
            and step_results
            and all(result.skip_summarization and not result.is_error for result in step_results)
        ):
            summary_parts = [text for result in step_results if (text := self._format_tool_output_text(result.output))]
            combined = "\n".join(summary_parts)
            if combined:
                state.text.append(combined)
                if state.relay is not None:
                    state.relay.push(
                        AgentStreamFrame(
                            turn_id=state.turn_id,
                            event_type="delta",
                            agent_name=state.active_agent.name,
                            text=combined,
                        )
                    )
            return False
        return True

    def _apply_agent_transfer(self, state: TurnState, step_results: Sequence[ToolResult]) -> None:
        if not (isinstance(self.agent, AgentGroup) and state.active_agent.name == self.agent.default_agent):
            return
        for result in step_results:
            if (
                result.name == TRANSFER_TOOL_NAME
                and not result.is_error
                and isinstance(result.output, dict)
                and result.output.get("transferred") is True
            ):
                target_name = result.output.get("target_agent")
                target = self.agent.get_agent(target_name) if isinstance(target_name, str) else None
                if target is not None:
                    state.active_agent = target
                    state.update_hook_context(agent_name=state.active_agent.name)
                    if state.relay is not None:
                        state.relay.push(
                            AgentStreamFrame(
                                turn_id=state.turn_id,
                                event_type="agent_transfer",
                                agent_name=state.active_agent.name,
                                text=f"Transferred to {state.active_agent.name}",
                            )
                        )
                    break

    async def _consume_model(
        self,
        provider: ModelProvider | BatchedModelProvider,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        instruction: str,
        context: AgentContext | None,
        deadline: float,
        observation: dict[str, Any],
        on_delta: Callable[[ModelDelta], None],
        relay: TurnRelay | None,
        *,
        generation_options: GenerationOptions | None = None,
        service_tier: ServiceTier | None = None,
        session_id: str = "",
        turn_id: str = "",
    ) -> list[ModelDelta]:
        """Drive one model step with retries and return its validated tool calls."""
        start_batches: Callable[..., AsyncIterator[Sequence[ModelDelta]]] | None = getattr(
            provider, "stream_chat_batches", None
        )
        target_method = start_batches if start_batches is not None else cast("ModelProvider", provider).stream_chat
        accepts_context, accepts_gen_opts, accepts_service_tier = provider_kwarg_caps(target_method)
        provider_context = (
            context
            if accepts_gen_opts
            else self._provider_context(
                context,
                generation_options,
                session_id=session_id,
                turn_id=turn_id,
            )
        )
        call_kwargs: dict[str, Any] = {}
        if accepts_context:
            call_kwargs["context"] = provider_context
        if accepts_gen_opts:
            call_kwargs["generation_options"] = generation_options
        if accepts_service_tier:
            call_kwargs["service_tier"] = service_tier

        start = time.perf_counter()
        attempt_index = 0
        while True:
            observation["attempt"] = attempt_index + 1
            attempt = ModelAttempt()
            consume = partial(
                self._consume_model_stream,
                provider,
                start_batches,
                messages,
                tools,
                instruction,
                call_kwargs,
                start,
                attempt,
                observation,
                on_delta,
                relay,
            )
            try:
                await self._await_operation(consume, deadline, context)
            except Exception as exc:
                delay = self.retry_policy.compute_delay(attempt_index)
                if (
                    attempt.progress
                    or attempt_index + 1 >= self.retry_policy.max_attempts
                    or asyncio.get_running_loop().time() + delay >= deadline
                    or not self._is_retryable(exc)
                ):
                    raise
                await self._await_operation(partial(asyncio.sleep, delay), deadline, context)
                attempt_index += 1
            else:
                return list(attempt.calls.values())

    async def _consume_model_stream(
        self,
        provider: ModelProvider | BatchedModelProvider,
        start_batches: Callable[..., AsyncIterator[Sequence[ModelDelta]]] | None,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        instruction: str,
        call_kwargs: Mapping[str, Any],
        start: float,
        attempt: ModelAttempt,
        observation: dict[str, Any],
        on_delta: Callable[[ModelDelta], None],
        relay: TurnRelay | None,
    ) -> None:
        stream: AsyncIterator[Any] = (
            cast("Any", cast("ModelProvider", provider).stream_chat)(messages, tools, instruction, **call_kwargs)
            if start_batches is None
            else cast("Any", start_batches)(messages, tools, instruction, **call_kwargs)
        )
        accept = self._accept_model_delta
        recorded_first_chunk = "time_to_first_chunk_seconds" in observation
        try:
            if start_batches is None:
                async for delta in stream:
                    if not recorded_first_chunk:
                        observation["time_to_first_chunk_seconds"] = time.perf_counter() - start
                        recorded_first_chunk = True
                    accept(delta, attempt, observation, on_delta)
                    if relay is not None and relay.congested:
                        await relay.wait_drained()
            else:
                async for batch in stream:
                    if batch and not recorded_first_chunk:
                        observation["time_to_first_chunk_seconds"] = time.perf_counter() - start
                        recorded_first_chunk = True
                    for delta in batch:
                        accept(delta, attempt, observation, on_delta)
                    if relay is not None and relay.congested:
                        await relay.wait_drained()
        finally:
            close = getattr(stream, "aclose", None)
            if close is not None:
                await shield_cleanup(close())

    def _resolve_active_agent(self, agent_name: str | None = None) -> Agent:
        if isinstance(self.agent, Agent):
            return self.agent
        if agent_name:
            ag = self.agent.get_agent(agent_name)
            if ag is not None:
                return ag
        default = self.agent.get_agent(self.agent.default_agent)
        if default is not None:
            return default
        return self.agent.list_agents()[0]

    @classmethod
    def _accept_model_delta(
        cls,
        delta: ModelDelta,
        attempt: ModelAttempt,
        observation: dict[str, Any],
        on_delta: Callable[[ModelDelta], None],
    ) -> None:
        if delta.raw_started:
            return
        if delta.usage is not None:
            observation["usage"] = cls._add_usage(observation["usage"], delta.usage)
        if delta.response_model is not None:
            observation["response_model"] = delta.response_model
        if delta.finish_reason is not None:
            observation["finish_reason"] = delta.finish_reason
        if delta.cost_usd is not None:
            observation["cost_usd"] = delta.cost_usd
        if not attempt.progress and (
            delta.text or delta.usage is not None or delta.provider_metadata is not None or delta.cost_usd is not None
        ):
            attempt.progress = True
        if delta.event_type != "tool_call":
            on_delta(delta)
            return
        if (
            not isinstance(delta.call_id, str)
            or not delta.call_id
            or not isinstance(delta.tool_name, str)
            or not delta.tool_name
            or delta.call_id in attempt.calls
        ):
            raise ValueError("Model produced an invalid or duplicate tool call")
        attempt.calls[delta.call_id] = msgspec.structs.replace(delta, provider_metadata=None)
        if delta.provider_metadata is not None:
            on_delta(ModelDelta(event_type="usage", provider_metadata=delta.provider_metadata))

    @staticmethod
    def _finish_turn(state: TurnState) -> TurnResponse:
        return TurnResponse(
            turn_id=state.turn_id,
            session_id=state.session_id,
            agent_name=state.active_agent.name,
            text="".join(state.text),
            messages=tuple(state.messages),
            tool_calls=tuple(state.calls),
            tool_results=tuple(state.results),
            confirmation_ticket=state.ticket,
            status=state.status,
            usage=state.usage,
            cost_usd=sum(cost for cost in state.model_costs if cost is not None)
            if state.model_costs and None not in state.model_costs
            else None,
        )

    @staticmethod
    def _budget_exceeded(state: TurnState, step_calls: Sequence[ToolCall]) -> bool:
        budget = state.budget
        usage = state.usage
        return (
            len(state.calls) + len(step_calls) > budget.max_tool_calls
            or asyncio.get_running_loop().time() >= state.deadline
            or (
                usage is not None
                and (
                    usage.input_tokens > budget.max_input_tokens
                    or usage.output_tokens + usage.thought_tokens > budget.max_output_tokens
                )
            )
        )

    @staticmethod
    async def _emit_tool_calls(state: TurnState, step_calls: Sequence[ToolCall]) -> None:
        relay = state.relay
        if relay is None:
            return
        for call in step_calls:
            relay.push(
                AgentStreamFrame(
                    turn_id=state.turn_id,
                    event_type="tool_call",
                    agent_name=state.active_agent.name,
                    tool_name=call.name,
                    call_id=call.id,
                    payload=deepcopy(call.arguments),
                )
            )
        if relay.congested:
            await relay.wait_drained()

    @staticmethod
    async def _emit_tool_results(state: TurnState, step_results: Sequence[ToolResult]) -> None:
        relay = state.relay
        if relay is None:
            return
        for result in step_results:
            relay.push(
                AgentStreamFrame(
                    turn_id=state.turn_id,
                    event_type="tool_result",
                    agent_name=state.active_agent.name,
                    tool_name=result.name,
                    call_id=result.call_id,
                    payload={"output": result.output, "error": result.error, "is_error": result.is_error},
                )
            )
        if relay.congested:
            await relay.wait_drained()

    @staticmethod
    async def _await_operation[T](
        operation: Callable[[], Awaitable[T]], deadline: float, context: AgentContext | None
    ) -> T:
        async with fail_after(max(0.0, deadline - asyncio.get_running_loop().time())):
            if context is None:
                return await operation()
            token = context.cancellation_token
            if token.is_cancelled:
                raise TurnCancelled
            failure: Exception | None = None
            result: T | None = None
            async with TaskGroup() as group:

                async def watch_cancellation() -> None:
                    await token.wait_cancelled()
                    group.cancel()

                group.start_soon(watch_cancellation)
                try:
                    result = await operation()
                except Exception as exc:
                    _LOGGER.debug("Agent runtime operation raised exception", exc_info=True)
                    failure = exc
                finally:
                    group.cancel()
            if token.is_cancelled:
                raise TurnCancelled
            if failure is not None:
                raise failure
            return cast("T", result)

    @staticmethod
    def _filter_provider_replay(
        messages: Sequence[AgentMessage], provider_key: str | None, model: str
    ) -> list[AgentMessage]:
        filtered: list[AgentMessage] = []
        for raw_message in messages:
            message = raw_message
            replay = message.provider_replay
            if replay is not None and (replay.provider_key != provider_key or replay.model != model):
                replay = None
            if message.pending_agent or message.pending_confirmation or message.pending_approvals:
                message = clear_pending(message)
            if replay is not message.provider_replay:
                message = msgspec.structs.replace(message, provider_replay=replay)
            filtered.append(message)
        return filtered

    @staticmethod
    def _is_retryable(error: Exception) -> bool:
        status = getattr(error, "status_code", None) or getattr(error, "code", None)
        return isinstance(error, (ConnectionError, TimeoutError)) or (
            isinstance(status, int) and (status in (408, 429) or 500 <= status < 600)
        )

    @staticmethod
    def _add_usage(total: GenAiUsage | None, step: GenAiUsage | None) -> GenAiUsage | None:
        if total is None:
            return step
        if step is None:
            return total
        return GenAiUsage(
            input_tokens=total.input_tokens + step.input_tokens,
            output_tokens=total.output_tokens + step.output_tokens,
            thought_tokens=total.thought_tokens + step.thought_tokens,
            cached_input_tokens=total.cached_input_tokens + step.cached_input_tokens,
            cache_write_input_tokens=(total.cache_write_input_tokens or 0) + (step.cache_write_input_tokens or 0)
            if total.cache_write_input_tokens is not None or step.cache_write_input_tokens is not None
            else None,
        )

    @staticmethod
    def _terminal_frame(response: TurnResponse) -> AgentStreamFrame:
        ticket = response.confirmation_ticket
        if ticket is not None:
            return AgentStreamFrame(
                turn_id=response.turn_id,
                event_type="confirmation_required",
                agent_name=response.agent_name,
                tool_name=ticket.tool_name,
                call_id=ticket.call_id,
                payload=ticket.to_dict(),
                usage=response.usage,
            )
        return AgentStreamFrame(
            turn_id=response.turn_id,
            event_type="done" if response.status == "completed" else "error",
            agent_name=response.agent_name,
            text={
                "budget_exceeded": "Turn budget exceeded",
                "cancelled": "Turn cancelled",
                "error": "Model request failed",
            }.get(response.status, ""),
            usage=response.usage,
            payload={"status": response.status} if response.status != "completed" else None,
        )

    @staticmethod
    def _tool_call_from_delta(delta: ModelDelta) -> ToolCall:
        if delta.call_id is None or delta.tool_name is None:
            msg = "Validated model tool call delta is missing call_id or tool_name"
            raise RuntimeError(msg)
        return ToolCall(
            id=delta.call_id,
            name=delta.tool_name,
            arguments=delta.arguments or {},
        )

    @staticmethod
    def _format_tool_output_text(output: Any) -> str:
        if output is None:
            return ""
        if isinstance(output, str):
            return output
        return encode_json(output)

    @staticmethod
    def _provider_context(
        context: AgentContext | None,
        generation_options: GenerationOptions | None,
        *,
        session_id: str,
        turn_id: str,
    ) -> AgentContext | None:
        if generation_options is None:
            return context
        if context is None:
            return AgentContext(
                session_id=session_id or None,
                turn_id=turn_id or None,
                metadata={GENERATION_OPTIONS_CONTEXT_KEY: generation_options},
            )
        forked = context.fork()
        forked.cancellation_token = context.cancellation_token
        forked.metadata[GENERATION_OPTIONS_CONTEXT_KEY] = generation_options
        return forked
