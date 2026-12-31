"""Google Cloud Model Armor and Discovery Engine Grounding runtime hooks."""

import asyncio
import logging
import math
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

import msgspec

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.guards import PermissionDeniedError
from vertebra.agent.core.validation import (
    require_positive_finite,
    require_positive_int,
    validate_resource_segment,
)
from vertebra.agent.gcp._transport import GcpJsonTransport
from vertebra.agent.gcp.auth import GCPAgentIdentityAuthProvider, GCPHookError
from vertebra.agent.hooks import BaseRuntimeHook, HookContext, ModelCallResponse
from vertebra.agent.runtime import AgentStreamFrame, TurnRequest, TurnResponse
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester

__all__ = (
    "GroundingCitation",
    "GroundingHook",
    "GroundingResult",
    "ModelArmorHook",
    "ModelArmorVerdict",
)

_LOGGER = logging.getLogger(__name__)


class ModelArmorVerdict(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Structured prompt or response screening verdict returned by Model Armor."""

    allowed: bool
    """Whether the screened payload passed Model Armor policy filters."""
    filter_match_state: str = "NO_MATCH_FOUND"
    """Top-level ``filterMatchState`` string reported by Model Armor."""
    matched_filters: tuple[str, ...] = ()
    """Filter keys whose nested result reported ``matchState == "MATCH_FOUND"``."""
    invocation_state: str = "SUCCESS"
    """Invocation status reported by Model Armor or internal fail-closed fallback."""


class ModelArmorHook(BaseRuntimeHook):
    """Screen prompts in ``before_run`` and model responses once across ``after_run`` and SSE ``on_event``."""

    def __init__(
        self,
        *,
        project: str,
        location: str,
        template_id: str,
        auth_provider: GCPAgentIdentityAuthProvider | None = None,
        http_client: AsyncHttpClient | AsyncHttpRequester | None = None,
        endpoint_base: str | None = None,
        screen_input: bool = True,
        screen_output: bool = True,
        fail_closed: bool = True,
        refusal_text: str = "Content blocked by Model Armor policy.",
        max_buffer_bytes: int = 1_048_576,
        timeout_s: float = 30.0,
    ) -> None:
        self.project: str = validate_resource_segment(project, "ModelArmorHook.project")
        self.location: str = validate_resource_segment(location, "ModelArmorHook.location")
        self.template_id: str = validate_resource_segment(template_id, "ModelArmorHook.template_id")
        if endpoint_base is not None:
            cleaned_base = endpoint_base.strip().rstrip("/")
            if not cleaned_base:
                msg = "ModelArmorHook.endpoint_base must not be empty"
                raise ValueError(msg)
            self.endpoint_base: str = cleaned_base
        elif self.location == "global":
            self.endpoint_base = "https://modelarmor.googleapis.com"
        else:
            self.endpoint_base = f"https://modelarmor.{self.location}.rep.googleapis.com"
        self.screen_input: bool = screen_input
        self.screen_output: bool = screen_output
        self.fail_closed: bool = fail_closed
        self.refusal_text: str = refusal_text
        self.max_buffer_bytes: int = require_positive_int(max_buffer_bytes, "ModelArmorHook.max_buffer_bytes")
        validated_timeout = require_positive_finite(timeout_s, "ModelArmorHook.timeout_s")
        self._transport: GcpJsonTransport = GcpJsonTransport(
            auth_provider=auth_provider,
            http_client=http_client,
            timeout_s=validated_timeout,
        )

    async def sanitize_user_prompt(self, text: str) -> ModelArmorVerdict:
        """Call Model Armor ``sanitizeUserPrompt`` for ``text``."""
        url = f"{self._template_resource()}:sanitizeUserPrompt"
        response = await self._transport.post_json(
            url,
            {"userPromptData": {"text": text}},
            service="modelarmor",
        )
        return _parse_model_armor_verdict(response)

    async def sanitize_model_response(self, text: str) -> ModelArmorVerdict:
        """Call Model Armor ``sanitizeModelResponse`` for ``text``."""
        url = f"{self._template_resource()}:sanitizeModelResponse"
        response = await self._transport.post_json(
            url,
            {"modelResponseData": {"text": text}},
            service="modelarmor",
        )
        return _parse_model_armor_verdict(response)

    async def before_run(self, request: TurnRequest, ctx: HookContext) -> TurnRequest | None:
        """Screen ``request.effective_prompt`` before the turn runs and deny on block or fail-closed error."""
        if not self.screen_input:
            return None
        prompt = request.effective_prompt
        if not prompt:
            return None
        try:
            verdict = self._apply_fail_policy(await self.sanitize_user_prompt(prompt))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _LOGGER.warning("ModelArmorHook input screening failed for turn %s", ctx.turn_id, exc_info=True)
            if self.fail_closed:
                ctx.state["model_armor_input_verdict"] = ModelArmorVerdict(
                    allowed=False,
                    filter_match_state="ERROR",
                    invocation_state="ERROR",
                )
                raise PermissionDeniedError(self.refusal_text) from exc
            return None
        ctx.state["model_armor_input_verdict"] = verdict
        if not verdict.allowed:
            raise PermissionDeniedError(self.refusal_text)
        return None

    async def after_run(self, response: TurnResponse, ctx: HookContext) -> TurnResponse | None:
        """Screen model output once, cache the verdict, and replace blocked text before persistence."""
        if not self.screen_output:
            return None
        overflow = bool(ctx.state.get(self._overflow_key(ctx.turn_id), False))
        overflow = overflow or len(response.text.encode("utf-8")) > self.max_buffer_bytes
        if overflow:
            verdict = ModelArmorVerdict(
                allowed=False,
                filter_match_state="BUFFER_OVERFLOW",
                invocation_state="ERROR",
            )
        else:
            verdict = await self._evaluate_output(response.text, ctx)
        ctx.state["model_armor_output_verdict"] = verdict
        if verdict.allowed:
            return None

        messages = response.messages
        updated_messages = messages
        for idx in range(len(messages) - 1, -1, -1):
            if messages[idx].role == "assistant":
                updated_msg = msgspec.structs.replace(messages[idx], content=self.refusal_text)
                updated_messages = (*messages[:idx], updated_msg, *messages[idx + 1 :])
                break
        return msgspec.structs.replace(response, text=self.refusal_text, messages=updated_messages)

    async def on_event(
        self, frame: AgentStreamFrame, ctx: HookContext
    ) -> AgentStreamFrame | Sequence[AgentStreamFrame] | None:
        """Buffer SSE ``delta`` frames and flush or replace on ``done`` using cached ``after_run`` verdict."""
        if not self.screen_output:
            return None

        buf_key = self._buffer_key(ctx.turn_id)
        bytes_key = self._bytes_key(ctx.turn_id)
        overflow_key = self._overflow_key(ctx.turn_id)

        if frame.event_type == "delta":
            current_bytes = int(ctx.state.get(bytes_key, 0)) + len(frame.text.encode("utf-8"))
            ctx.state[bytes_key] = current_bytes
            if current_bytes > self.max_buffer_bytes or ctx.state.get(overflow_key):
                ctx.state[overflow_key] = True
            else:
                buffered = ctx.state.get(buf_key)
                if not isinstance(buffered, list):
                    buffered = []
                    ctx.state[buf_key] = buffered
                buffered.append(frame)
            return ()

        if frame.event_type != "done":
            return None

        raw_buffered = ctx.state.pop(buf_key, ())
        buffered_frames = tuple(raw_buffered) if isinstance(raw_buffered, Sequence) else ()
        overflow = bool(ctx.state.pop(overflow_key, False))
        ctx.state.pop(bytes_key, None)

        if overflow:
            verdict = ModelArmorVerdict(
                allowed=False,
                filter_match_state="BUFFER_OVERFLOW",
                invocation_state="ERROR",
            )
            ctx.state["model_armor_output_verdict"] = verdict
        else:
            cached = ctx.state.get("model_armor_output_verdict")
            if isinstance(cached, ModelArmorVerdict):
                verdict = cached
            else:
                buffered_text = "".join(item.text for item in buffered_frames)
                verdict = await self._evaluate_output(buffered_text, ctx)
                ctx.state["model_armor_output_verdict"] = verdict

        if verdict.allowed:
            flush_frame = AgentStreamFrame(
                turn_id=frame.turn_id,
                event_type="screening_flush",
                agent_name=frame.agent_name,
            )
            return (*buffered_frames, flush_frame, frame)

        replaced_frame = AgentStreamFrame(
            turn_id=frame.turn_id,
            event_type="screening_replaced",
            agent_name=frame.agent_name,
            text=self.refusal_text,
        )
        return (replaced_frame, frame)

    async def aclose(self) -> None:
        """Close any internally owned HTTP client."""
        await self._transport.aclose()

    def _apply_fail_policy(self, verdict: ModelArmorVerdict) -> ModelArmorVerdict:
        if (
            not verdict.allowed
            and not self.fail_closed
            and verdict.filter_match_state != "MATCH_FOUND"
            and not verdict.matched_filters
        ):
            return msgspec.structs.replace(verdict, allowed=True)
        return verdict

    def _template_resource(self) -> str:
        return f"{self.endpoint_base}/v1/projects/{self.project}/locations/{self.location}/templates/{self.template_id}"

    def _buffer_key(self, turn_id: str) -> str:
        return f"_model_armor_buf:{id(self)}:{turn_id}"

    def _bytes_key(self, turn_id: str) -> str:
        return f"_model_armor_bytes:{id(self)}:{turn_id}"

    def _overflow_key(self, turn_id: str) -> str:
        return f"_model_armor_overflow:{id(self)}:{turn_id}"

    async def _evaluate_output(self, text: str, ctx: HookContext) -> ModelArmorVerdict:
        if not text:
            return ModelArmorVerdict(allowed=True)
        try:
            return self._apply_fail_policy(await self.sanitize_model_response(text))
        except asyncio.CancelledError:
            raise
        except Exception:
            _LOGGER.warning("ModelArmorHook output screening failed for turn %s", ctx.turn_id, exc_info=True)
            return ModelArmorVerdict(
                allowed=not self.fail_closed,
                filter_match_state="ERROR",
                invocation_state="ERROR",
            )


class GroundingCitation(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Single grounded claim span and supporting fact indices from Discovery Engine."""

    claim_text: str
    """Claim text evaluated against the supplied grounding facts."""
    start_pos: int | None = None
    """Optional starting UTF-8 byte or character offset in the answer candidate."""
    end_pos: int | None = None
    """Optional ending offset in the answer candidate."""
    fact_indices: tuple[int, ...] = ()
    """Zero-based indices into the supplied facts sequence supporting this claim."""
    score: float | None = None
    """Optional per-claim grounding support score."""


class GroundingResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Aggregated grounding evaluation score and claim citations."""

    support_score: float
    """Overall support score in ``[0.0, 1.0]`` reported by Discovery Engine."""
    citations: tuple[GroundingCitation, ...] = ()
    """Individual claim citations extracted from the grounding response."""
    supported: bool = True
    """Whether ``support_score`` meets or exceeds ``min_support_score``."""


class GroundingHook(BaseRuntimeHook):
    """Verify model responses against grounded facts via Discovery Engine ``CheckGrounding``."""

    def __init__(
        self,
        *,
        project: str,
        location: str = "global",
        grounding_config: str = "default_grounding_config",
        facts_provider: Callable[[HookContext], Sequence[str] | Awaitable[Sequence[str]]] | None = None,
        min_support_score: float = 0.5,
        block_unsupported: bool = False,
        unsupported_text: str = "Response could not be grounded against verified facts.",
        max_buffer_bytes: int = 1_048_576,
        auth_provider: GCPAgentIdentityAuthProvider | None = None,
        http_client: AsyncHttpClient | AsyncHttpRequester | None = None,
        endpoint_base: str | None = None,
        timeout_s: float = 30.0,
    ) -> None:
        self.project: str = validate_resource_segment(project, "GroundingHook.project")
        self.location: str = validate_resource_segment(location, "GroundingHook.location")
        self.grounding_config: str = validate_resource_segment(
            grounding_config,
            "GroundingHook.grounding_config",
        )
        if (
            isinstance(min_support_score, bool)
            or not math.isfinite(min_support_score)
            or not (0.0 <= float(min_support_score) <= 1.0)
        ):
            msg = "GroundingHook.min_support_score must be a finite number between 0.0 and 1.0"
            raise ValueError(msg)
        if endpoint_base is not None:
            cleaned_base = endpoint_base.strip().rstrip("/")
            if not cleaned_base:
                msg = "GroundingHook.endpoint_base must not be empty"
                raise ValueError(msg)
            self.endpoint_base: str = cleaned_base
        elif self.location == "global":
            self.endpoint_base = "https://discoveryengine.googleapis.com"
        else:
            self.endpoint_base = f"https://{self.location}-discoveryengine.googleapis.com"
        self.facts_provider = facts_provider
        self.min_support_score: float = float(min_support_score)
        self.block_unsupported: bool = block_unsupported
        self.unsupported_text: str = unsupported_text
        self.max_buffer_bytes: int = require_positive_int(max_buffer_bytes, "GroundingHook.max_buffer_bytes")
        validated_timeout = require_positive_finite(timeout_s, "GroundingHook.timeout_s")
        self._transport: GcpJsonTransport = GcpJsonTransport(
            auth_provider=auth_provider,
            http_client=http_client,
            timeout_s=validated_timeout,
        )

    async def check_grounding(self, answer_candidate: str, facts: Sequence[str]) -> GroundingResult:
        """Call Discovery Engine ``CheckGrounding`` for ``answer_candidate`` against ``facts``."""
        url = (
            f"{self.endpoint_base}/v1/projects/{self.project}/locations/{self.location}"
            f"/groundingConfigs/{self.grounding_config}:check"
        )
        payload = {
            "answerCandidate": answer_candidate,
            "facts": [{"factText": fact} for fact in facts],
            "groundingSpec": {"citationThreshold": self.min_support_score},
        }
        decoded = await self._transport.post_json(url, payload, service="discoveryengine")
        raw_score = decoded.get("supportScore", 0.0)
        if isinstance(raw_score, bool) or not isinstance(raw_score, (int, float)) or not math.isfinite(raw_score):
            msg = "Discovery Engine CheckGrounding response has invalid supportScore"
            raise GCPHookError(msg, service="discoveryengine")
        support_score = float(raw_score)

        citations: list[GroundingCitation] = []
        raw_claims = decoded.get("claims")
        if isinstance(raw_claims, Sequence) and not isinstance(raw_claims, (str, bytes)):
            for claim in raw_claims:
                if not isinstance(claim, Mapping):
                    continue
                raw_start = claim.get("startPos")
                raw_end = claim.get("endPos")
                raw_indices = claim.get("citationIndices")
                if raw_indices is None:
                    raw_indices = claim.get("factIndices")
                fact_indices: tuple[int, ...] = ()
                if isinstance(raw_indices, Sequence) and not isinstance(raw_indices, (str, bytes)):
                    fact_indices = tuple(
                        int(idx) for idx in raw_indices if isinstance(idx, int) and not isinstance(idx, bool)
                    )
                raw_claim_score = claim.get("score")
                claim_score = (
                    float(raw_claim_score)
                    if isinstance(raw_claim_score, (int, float))
                    and not isinstance(raw_claim_score, bool)
                    and math.isfinite(raw_claim_score)
                    else None
                )
                citations.append(
                    GroundingCitation(
                        claim_text=str(claim.get("claimText", "")),
                        start_pos=raw_start if isinstance(raw_start, int) and not isinstance(raw_start, bool) else None,
                        end_pos=raw_end if isinstance(raw_end, int) and not isinstance(raw_end, bool) else None,
                        fact_indices=fact_indices,
                        score=claim_score,
                    )
                )

        return GroundingResult(
            support_score=support_score,
            citations=tuple(citations),
            supported=support_score >= self.min_support_score,
        )

    async def after_model(self, response: ModelCallResponse, ctx: HookContext) -> ModelCallResponse | None:
        """Check model output grounding when facts are available and attach metadata or block."""
        if not response.text:
            return None
        raw_facts: Sequence[str] | None
        if self.facts_provider is not None:
            raw_facts = await maybe_await(self.facts_provider(ctx))
        else:
            state_facts = ctx.state.get("grounding_facts")
            raw_facts = (
                state_facts if isinstance(state_facts, Sequence) and not isinstance(state_facts, (str, bytes)) else None
            )
        facts = tuple(str(fact) for fact in raw_facts) if raw_facts else ()
        if not facts:
            return None

        result = await self.check_grounding(response.text, facts)
        ctx.state["grounding_result"] = result

        merged_metadata: dict[str, Any] = (
            dict(response.provider_metadata) if response.provider_metadata is not None else {}
        )
        merged_metadata["grounding"] = {
            "support_score": result.support_score,
            "supported": result.supported,
            "citations": [
                {
                    "claim_text": citation.claim_text,
                    "start_pos": citation.start_pos,
                    "end_pos": citation.end_pos,
                    "fact_indices": list(citation.fact_indices),
                    "score": citation.score,
                }
                for citation in result.citations
            ],
        }
        if not result.supported and self.block_unsupported:
            ctx.state[self._blocked_key(ctx.turn_id)] = True
            return msgspec.structs.replace(
                response,
                text=self.unsupported_text,
                tool_calls=(),
                provider_metadata=merged_metadata,
            )
        ctx.state[self._blocked_key(ctx.turn_id)] = False
        return msgspec.structs.replace(response, provider_metadata=merged_metadata)

    async def on_event(
        self, frame: AgentStreamFrame, ctx: HookContext
    ) -> AgentStreamFrame | Sequence[AgentStreamFrame] | None:
        """Buffer SSE ``delta`` frames when ``block_unsupported=True`` and flush or replace once evaluated."""
        if not self.block_unsupported:
            return None

        buf_key = self._buffer_key(ctx.turn_id)
        bytes_key = self._bytes_key(ctx.turn_id)
        overflow_key = self._overflow_key(ctx.turn_id)
        blocked_key = self._blocked_key(ctx.turn_id)

        if frame.event_type == "delta":
            current_bytes = int(ctx.state.get(bytes_key, 0)) + len(frame.text.encode("utf-8"))
            ctx.state[bytes_key] = current_bytes
            if current_bytes > self.max_buffer_bytes or ctx.state.get(overflow_key):
                ctx.state[overflow_key] = True
            else:
                buffered = ctx.state.get(buf_key)
                if not isinstance(buffered, list):
                    buffered = []
                    ctx.state[buf_key] = buffered
                buffered.append(frame)
            return ()

        if frame.event_type == "tool_call":
            raw_buffered = ctx.state.pop(buf_key, ())
            buffered_frames = tuple(raw_buffered) if isinstance(raw_buffered, Sequence) else ()
            ctx.state.pop(bytes_key, None)
            ctx.state.pop(overflow_key, None)
            if not buffered_frames:
                return None
            return (*buffered_frames, frame)

        if frame.event_type != "done":
            return None

        raw_buffered = ctx.state.pop(buf_key, ())
        buffered_frames = tuple(raw_buffered) if isinstance(raw_buffered, Sequence) else ()
        overflow = bool(ctx.state.pop(overflow_key, False))
        ctx.state.pop(bytes_key, None)
        blocked = bool(ctx.state.pop(blocked_key, False))
        cached_result = ctx.state.get("grounding_result")
        if isinstance(cached_result, GroundingResult) and not cached_result.supported:
            blocked = True

        if blocked or overflow:
            replaced_frame = AgentStreamFrame(
                turn_id=frame.turn_id,
                event_type="screening_replaced",
                agent_name=frame.agent_name,
                text=self.unsupported_text,
            )
            return (replaced_frame, frame)

        flush_frame = AgentStreamFrame(
            turn_id=frame.turn_id,
            event_type="screening_flush",
            agent_name=frame.agent_name,
        )
        return (*buffered_frames, flush_frame, frame)

    async def aclose(self) -> None:
        """Close any internally owned HTTP client."""
        await self._transport.aclose()

    def _buffer_key(self, turn_id: str) -> str:
        return f"_grounding_buf:{id(self)}:{turn_id}"

    def _bytes_key(self, turn_id: str) -> str:
        return f"_grounding_bytes:{id(self)}:{turn_id}"

    def _overflow_key(self, turn_id: str) -> str:
        return f"_grounding_overflow:{id(self)}:{turn_id}"

    def _blocked_key(self, turn_id: str) -> str:
        return f"_grounding_blocked:{id(self)}:{turn_id}"


def _has_nested_match_found(node: Any) -> bool:
    if not isinstance(node, Mapping):
        return False
    if node.get("matchState") == "MATCH_FOUND":
        return True
    return any(_has_nested_match_found(val) for val in node.values() if isinstance(val, Mapping))


def _parse_model_armor_verdict(payload: Mapping[str, Any]) -> ModelArmorVerdict:
    sanitization = payload.get("sanitizationResult")
    if not isinstance(sanitization, Mapping):
        msg = "Model Armor response missing sanitizationResult object"
        raise GCPHookError(msg, service="modelarmor")
    filter_results = sanitization.get("filterResults")
    matched: list[str] = []
    if isinstance(filter_results, Mapping):
        for key, value in filter_results.items():
            if _has_nested_match_found(value):
                matched.append(str(key))
    raw_state = sanitization.get("filterMatchState")
    if isinstance(raw_state, str) and raw_state:
        filter_match_state = raw_state
    else:
        filter_match_state = "MATCH_FOUND" if matched else "FILTER_MATCH_STATE_UNSPECIFIED"
    raw_invocation = sanitization.get("invocationResult") or sanitization.get("invocationState")
    if raw_invocation is None or raw_invocation == "":
        invocation_state = "SUCCESS"
        invocation_ok = True
    elif isinstance(raw_invocation, str):
        invocation_state = raw_invocation
        invocation_ok = raw_invocation == "SUCCESS"
    else:
        invocation_state = str(raw_invocation)
        invocation_ok = False
    allowed = filter_match_state == "NO_MATCH_FOUND" and not matched and invocation_ok
    return ModelArmorVerdict(
        allowed=allowed,
        filter_match_state=filter_match_state,
        matched_filters=tuple(matched),
        invocation_state=invocation_state,
    )
