"""Unit tests for ClassifierToolGate fail-closed authorization and classifier lazy exports."""

import asyncio
import os
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

import vertebra.agent
import vertebra.agent.classifiers
from vertebra.agent.classifiers.gate import (
    ClassifierToolGate,
    ToolAuthorizationAction,
    ToolGateDecision,
)
from vertebra.agent.classifiers.types import (
    BinaryAnswer,
    Choice,
    ChoiceAnswer,
    ClassifierError,
    ClassifierInput,
    ClassifierResponse,
    Question,
    RefusalAnswer,
    ScoreAnswer,
)

_CLASSIFIER_EXPORTS: tuple[str, ...] = (
    "Answer",
    "Binary",
    "BinaryAnswer",
    "Choice",
    "ChoiceAnswer",
    "Classifier",
    "ClassifierError",
    "ClassifierInput",
    "ClassifierInputPart",
    "ClassifierResponse",
    "ClassifierToolGate",
    "GeminiDecisionsClassifier",
    "LLMClassifier",
    "OpenAIDecisionsClassifier",
    "Question",
    "RefusalAnswer",
    "Score",
    "ScoreAnswer",
    "ToolAuthorizationAction",
    "ToolGateDecision",
    "TypesafeDecisionsClassifier",
)


class _StubClassifier:
    """Deterministic in-memory Classifier stub recording forwarded requests."""

    def __init__(self, outcome: ClassifierResponse | BaseException) -> None:
        self.outcome = outcome
        self.calls: list[tuple[ClassifierInput, dict[str, Question]]] = []

    async def classify(
        self,
        *,
        input: ClassifierInput,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse:
        self.calls.append((input, dict(questions)))
        if isinstance(self.outcome, BaseException):
            raise self.outcome
        return self.outcome


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("action", "answer", "context", "expected_context", "expected_confidence"),
    [
        (
            "allow",
            ChoiceAnswer(choice="allow", confidence=0.95),
            {"user": "dana", "role": "reader"},
            {"user": "dana", "role": "reader"},
            0.95,
        ),
        (
            "confirm",
            ChoiceAnswer(choice="confirm", probabilities={"allow": 0.1, "confirm": 0.70, "block": 0.2}),
            None,
            {},
            0.70,
        ),
        (
            "block",
            ChoiceAnswer(choice="block", confidence=0.88),
            {"env": "prod"},
            {"env": "prod"},
            0.88,
        ),
    ],
    ids=["allow-direct-confidence", "confirm-probability-fallback", "block-explicit"],
)
async def test_classifier_tool_gate_valid_decisions_and_payload(
    action: ToolAuthorizationAction,
    answer: ChoiceAnswer,
    context: dict[str, Any] | None,
    expected_context: dict[str, Any],
    expected_confidence: float,
) -> None:
    """Valid ChoiceAnswer verdicts above min_confidence return the selected action and forward tool payload."""
    classifier = _StubClassifier(ClassifierResponse(answers={"decision": answer}))
    gate = ClassifierToolGate(classifier, min_confidence=0.70)

    decision = await gate.evaluate(tool="read_file", args={"path": "/tmp/log"}, context=context)
    verdict = await gate.decide(tool="read_file", args={"path": "/tmp/log"}, context=context)

    assert isinstance(decision, ToolGateDecision)
    assert decision.action == action
    assert decision.confidence == pytest.approx(expected_confidence)
    assert decision.refused is False
    assert verdict == action
    assert len(classifier.calls) == 2

    recorded_input, recorded_questions = classifier.calls[0]
    assert recorded_input == {
        "tool": "read_file",
        "args": {"path": "/tmp/log"},
        "context": expected_context,
    }
    question = recorded_questions["decision"]
    assert isinstance(question, Choice)
    assert question.labels() == ("allow", "confirm", "block")


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("outcome", "expected_refused", "expected_confidence"),
    [
        (
            ClassifierResponse(answers={"decision": RefusalAnswer(reason="unsafe prompt", code="safety")}),
            True,
            None,
        ),
        (
            ClassifierResponse(answers={"decision": RefusalAnswer(reason="", code=None)}),
            True,
            None,
        ),
        (
            ClassifierResponse(answers={}),
            True,
            None,
        ),
        (
            ClassifierResponse(answers={"decision": BinaryAnswer(probability=0.95, confidence=0.95)}),
            True,
            None,
        ),
        (
            ClassifierResponse(answers={"decision": ScoreAnswer(score=1.0, confidence=0.9)}),
            True,
            None,
        ),
        (
            ClassifierResponse(answers={"decision": ChoiceAnswer(choice="sudo", confidence=0.99)}),
            True,
            None,
        ),
        (
            ClassifierResponse(answers={"decision": ChoiceAnswer(choice="allow", confidence=0.69)}),
            False,
            0.69,
        ),
        (
            ClassifierResponse(answers={"decision": ChoiceAnswer(choice="allow", confidence=float("nan"))}),
            False,
            None,
        ),
        (
            ClassifierResponse(answers={"decision": ChoiceAnswer(choice="allow", confidence=float("inf"))}),
            False,
            None,
        ),
        (
            ClassifierResponse(answers={"decision": ChoiceAnswer(choice="allow", confidence=None, probabilities={})}),
            False,
            None,
        ),
        (
            ClassifierError("transport failure", status_code=503, provider="decisions"),
            True,
            None,
        ),
        (
            RuntimeError("unexpected runtime error"),
            True,
            None,
        ),
    ],
    ids=[
        "refusal-with-reason",
        "refusal-empty-reason",
        "missing-decision-key",
        "unexpected-binary-answer",
        "unexpected-score-answer",
        "unknown-choice-label",
        "confidence-below-threshold",
        "nan-confidence",
        "inf-confidence",
        "missing-confidence",
        "raised-classifier-error",
        "raised-runtime-error",
    ],
)
async def test_classifier_tool_gate_fails_closed_to_block(
    outcome: ClassifierResponse | BaseException,
    expected_refused: bool,
    expected_confidence: float | None,
) -> None:
    """Any refusal, invalid answer shape, low or missing confidence, or Exception fails closed to block."""
    classifier = _StubClassifier(outcome)
    gate = ClassifierToolGate(classifier, min_confidence=0.70)

    decision = await gate.evaluate(tool="shell_exec", args={"cmd": "rm -rf /"}, context={"user": "alex"})
    verdict = await gate.decide(tool="shell_exec", args={"cmd": "rm -rf /"}, context={"user": "alex"})

    assert decision.action == "block"
    assert decision.refused is expected_refused
    assert decision.reason
    if expected_confidence is None:
        assert decision.confidence is None
    else:
        assert decision.confidence == pytest.approx(expected_confidence)
    assert verdict == "block"


@pytest.mark.anyio
async def test_classifier_tool_gate_propagates_cancelled_error() -> None:
    """``asyncio.CancelledError`` propagates out of ``evaluate()`` without being converted to ``block``."""
    classifier = _StubClassifier(asyncio.CancelledError())
    gate = ClassifierToolGate(classifier)

    with pytest.raises(asyncio.CancelledError):
        await gate.evaluate(tool="read_file", args={"path": "README.md"})


@pytest.mark.parametrize(
    ("policy_instructions", "min_confidence", "choice_descriptions"),
    [
        ("", 0.7, None),
        ("   ", 0.7, None),
        ("\t\n", 0.7, None),
        ("Evaluate tool safety", -0.1, None),
        ("Evaluate tool safety", 1.1, None),
        ("Evaluate tool safety", float("nan"), None),
        ("Evaluate tool safety", float("inf"), None),
        ("Evaluate tool safety", True, None),
        ("Evaluate tool safety", False, None),
        ("Evaluate tool safety", 0.7, {"allow": "ok", "invalid_action": "bad"}),
    ],
    ids=[
        "empty-policy",
        "whitespace-policy",
        "tab-newline-policy",
        "negative-min-confidence",
        "above-one-min-confidence",
        "nan-min-confidence",
        "inf-min-confidence",
        "bool-true-min-confidence",
        "bool-false-min-confidence",
        "unknown-choice-description-key",
    ],
)
def test_classifier_tool_gate_rejects_invalid_constructor_args(
    policy_instructions: str,
    min_confidence: Any,
    choice_descriptions: Any,
) -> None:
    """Constructor rejects blank policy instructions, out-of-range/bool confidence, and unknown action keys."""
    classifier = _StubClassifier(ClassifierResponse(answers={}))
    with pytest.raises(ValueError):
        ClassifierToolGate(
            classifier,
            policy_instructions=policy_instructions,
            min_confidence=min_confidence,
            choice_descriptions=choice_descriptions,
        )


def test_classifier_tool_gate_custom_choice_descriptions() -> None:
    """Custom ``choice_descriptions`` populate the underlying ``Choice`` question while keeping exact labels."""
    classifier = _StubClassifier(ClassifierResponse(answers={}))
    gate = ClassifierToolGate(
        classifier,
        policy_instructions="Check tool call",
        min_confidence=0.0,
        choice_descriptions={"allow": "Safe", "confirm": "Ask user", "block": "Deny"},
    )
    assert gate._question.labels() == ("allow", "confirm", "block")
    assert gate._question.label_descriptions() == (
        ("allow", "Safe"),
        ("confirm", "Ask user"),
        ("block", "Deny"),
    )


def test_classifiers_package_all_matches_expected_exports() -> None:
    """``vertebra.agent.classifiers.__all__`` exposes the exact sorted 21-symbol public API."""
    assert tuple(vertebra.agent.classifiers.__all__) == _CLASSIFIER_EXPORTS
    assert len(vertebra.agent.classifiers.__all__) == 21


@pytest.mark.parametrize("symbol_name", _CLASSIFIER_EXPORTS)
def test_classifier_exports_resolve_on_classifiers_and_agent(symbol_name: str) -> None:
    """Every public classifier symbol resolves identically on ``vertebra.agent.classifiers`` and ``vertebra.agent``."""
    from_classifiers = getattr(vertebra.agent.classifiers, symbol_name)
    from_agent = getattr(vertebra.agent, symbol_name)
    assert from_classifiers is not None
    assert from_agent is from_classifiers


def test_classifiers_unknown_attribute_raises_attribute_error() -> None:
    """Accessing an unknown attribute on ``vertebra.agent.classifiers`` raises ``AttributeError``."""
    with pytest.raises(AttributeError, match="no_such_classifier_symbol"):
        _ = vertebra.agent.classifiers.no_such_classifier_symbol


def test_agent_import_keeps_classifiers_strictly_lazy() -> None:
    """Importing ``vertebra.agent`` does not eagerly import ``vertebra.agent.classifiers`` until accessed."""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[4])
    code = (
        "import sys\n"
        "import vertebra.agent\n"
        "assert 'vertebra.agent.classifiers' not in sys.modules\n"
        "gate_cls = vertebra.agent.ClassifierToolGate\n"
        "assert gate_cls.__name__ == 'ClassifierToolGate'\n"
        "assert 'vertebra.agent.classifiers' in sys.modules\n"
        "assert 'vertebra.agent.classifiers.gate' in sys.modules\n"
        "assert 'vertebra.agent.classifiers.gemini' not in sys.modules\n"
    )
    subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
        check=True,
        timeout=60,
    )
