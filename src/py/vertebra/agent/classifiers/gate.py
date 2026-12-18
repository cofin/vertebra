"""Fail-closed tool authorization gate backed by any Decisions API or model classifier."""

import logging
import math
from collections.abc import Mapping
from typing import Any, Literal

import msgspec

from vertebra.agent.classifiers.types import Choice, ChoiceAnswer, Classifier, RefusalAnswer

__all__ = (
    "ClassifierToolGate",
    "ToolAuthorizationAction",
    "ToolGateDecision",
)

type ToolAuthorizationAction = Literal["allow", "confirm", "block"]

_LOGGER = logging.getLogger(__name__)
_VALID_ACTIONS: tuple[ToolAuthorizationAction, ...] = ("allow", "confirm", "block")
_ACTION_BY_LABEL: dict[str, ToolAuthorizationAction] = {
    "allow": "allow",
    "confirm": "confirm",
    "block": "block",
}

_DEFAULT_POLICY_INSTRUCTIONS: str = (
    "Classify the tool invocation into 'allow', 'confirm', or 'block' based on the tool name, "
    "arguments, and execution context. Choose 'allow' only for clearly safe read-only or benign "
    "calls, 'confirm' for sensitive or state-mutating calls needing user approval, and 'block' "
    "for unsafe, unauthorized, or ambiguous calls."
)

_DEFAULT_CHOICE_DESCRIPTIONS: dict[ToolAuthorizationAction, str] = {
    "allow": "Tool call is safe and within policy to run without user confirmation.",
    "confirm": "Tool call is sensitive or mutating and requires explicit user confirmation.",
    "block": "Tool call is unsafe, unauthorized, or violates policy and must be blocked.",
}


class ToolGateDecision(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Fail-closed authorization verdict emitted by ``ClassifierToolGate``."""

    action: ToolAuthorizationAction
    """Final authorization verdict ("allow", "confirm", or "block")."""
    reason: str
    """Explanation for the verdict or fail-closed fallback."""
    confidence: float | None = None
    """Classifier confidence score when available."""
    refused: bool = False
    """Whether evaluation failed or was refused by the classifier."""


class ClassifierToolGate:
    """Fail-closed tool authorization gate evaluating tool calls through a ``Classifier``."""

    __slots__ = ("_classifier", "_min_confidence", "_question")

    def __init__(
        self,
        classifier: Classifier,
        *,
        policy_instructions: str = _DEFAULT_POLICY_INSTRUCTIONS,
        min_confidence: float = 0.7,
        choice_descriptions: Mapping[ToolAuthorizationAction, str] | None = None,
    ) -> None:
        if not policy_instructions.strip():
            msg = "policy_instructions must be a non-empty string"
            raise ValueError(msg)
        validated_min_confidence = _validate_min_confidence(min_confidence)
        choices = _build_choices(choice_descriptions)
        self._classifier = classifier
        self._min_confidence = validated_min_confidence
        self._question = Choice(instructions=policy_instructions, choices=choices)

    async def evaluate(
        self,
        *,
        tool: str,
        args: Mapping[str, Any],
        context: Mapping[str, Any] | None = None,
    ) -> ToolGateDecision:
        """Evaluate tool invocation safety and fail closed to ``block`` on any error or low confidence."""
        payload = {
            "tool": tool,
            "args": dict(args),
            "context": dict(context) if context is not None else {},
        }
        try:
            response = await self._classifier.classify(
                input=payload,
                questions={"decision": self._question},
            )
        except Exception as exc:
            _LOGGER.warning("ClassifierToolGate evaluation failed for tool %s", tool, exc_info=True)
            detail = str(exc) or type(exc).__name__
            return ToolGateDecision(
                action="block",
                reason=f"Classifier evaluation failed: {detail}",
                confidence=None,
                refused=True,
            )

        answer = response.answers.get("decision")
        if answer is None:
            return ToolGateDecision(
                action="block",
                reason="Classifier response omitted 'decision' answer",
                confidence=None,
                refused=True,
            )
        if isinstance(answer, RefusalAnswer):
            return ToolGateDecision(
                action="block",
                reason=answer.reason or "Classifier refused tool authorization evaluation",
                confidence=None,
                refused=True,
            )
        if not isinstance(answer, ChoiceAnswer):
            return ToolGateDecision(
                action="block",
                reason=f"Unexpected answer type {type(answer).__name__} for 'decision'",
                confidence=None,
                refused=True,
            )

        resolved_action = _ACTION_BY_LABEL.get(answer.choice)
        if resolved_action is None:
            return ToolGateDecision(
                action="block",
                reason=f"Unknown authorization choice label {answer.choice!r}",
                confidence=None,
                refused=True,
            )

        raw_confidence: object = (
            answer.confidence if answer.confidence is not None else answer.probabilities.get(answer.choice)
        )
        effective_confidence, confidence_error = _resolve_confidence(raw_confidence)
        if confidence_error is not None or effective_confidence is None:
            return ToolGateDecision(
                action="block",
                reason=confidence_error or "Classifier did not provide a confidence score",
                confidence=None,
                refused=False,
            )
        if effective_confidence < self._min_confidence:
            return ToolGateDecision(
                action="block",
                reason=(
                    f"Classifier confidence {effective_confidence:.3f} is below "
                    f"minimum threshold {self._min_confidence:.3f}"
                ),
                confidence=effective_confidence,
                refused=False,
            )
        return ToolGateDecision(
            action=resolved_action,
            reason=f"Classifier selected '{resolved_action}' for tool '{tool}'",
            confidence=effective_confidence,
            refused=False,
        )

    async def decide(
        self,
        *,
        tool: str,
        args: Mapping[str, Any],
        context: Mapping[str, Any] | None = None,
    ) -> ToolAuthorizationAction:
        """Return only the final ``ToolAuthorizationAction`` for a tool invocation."""
        return (await self.evaluate(tool=tool, args=args, context=context)).action


def _resolve_confidence(value: object) -> tuple[float | None, str | None]:
    if value is None:
        return None, "Classifier did not provide a confidence score"
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None, "Classifier returned a non-numeric confidence score"
    parsed = float(value)
    if not math.isfinite(parsed):
        return None, "Classifier returned a non-finite confidence score"
    return parsed, None


def _validate_min_confidence(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        msg = "min_confidence must be a finite float between 0.0 and 1.0"
        raise ValueError(msg)
    parsed = float(value)
    if not math.isfinite(parsed) or not (0.0 <= parsed <= 1.0):
        msg = "min_confidence must be a finite float between 0.0 and 1.0"
        raise ValueError(msg)
    return parsed


def _build_choices(
    choice_descriptions: Mapping[ToolAuthorizationAction, str] | None,
) -> dict[str, str]:
    if choice_descriptions is None:
        return {action: _DEFAULT_CHOICE_DESCRIPTIONS[action] for action in _VALID_ACTIONS}
    unknown = sorted(set(choice_descriptions.keys()) - set(_VALID_ACTIONS))
    if unknown:
        msg = f"Unknown choice_descriptions keys: {unknown}"
        raise ValueError(msg)
    return {action: choice_descriptions.get(action, _DEFAULT_CHOICE_DESCRIPTIONS[action]) for action in _VALID_ACTIONS}
