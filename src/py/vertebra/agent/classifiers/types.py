"""Core typed question, answer, input, validation, and protocol contracts for classifiers."""

from collections.abc import Mapping, Sequence
from typing import Any, Literal, Protocol, cast, runtime_checkable

import msgspec

from vertebra.agent.core.validation import require_positive_int
from vertebra.telemetry.genai import GenAiUsage
from vertebra.typing import VertebraError

__all__ = (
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
    "ClassifierTruncationError",
    "Question",
    "RefusalAnswer",
    "Score",
    "ScoreAnswer",
    "validate_questions",
)

_MAX_CHOICES: int = 255


class ClassifierError(VertebraError):
    """Error raised when a classifier request, transport, or configuration fails."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        code: str | None = None,
        provider: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.provider = provider


class ClassifierTruncationError(ClassifierError):
    """Error raised when a classifier response is truncated by token limits."""

    def __init__(
        self,
        message: str,
        *,
        finish_reason: str,
        thought_tokens: int = 0,
        usage: GenAiUsage | None = None,
        raw_text: str = "",
        model: str | None = None,
        code: str = "max_tokens",
    ) -> None:
        super().__init__(message, code=code)
        self.finish_reason = finish_reason
        self.thought_tokens = thought_tokens
        self.usage = usage
        self.raw_text = raw_text
        self.model = model


class ClassifierInputPart(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Typed multimodal input block passed to a classifier."""

    kind: Literal["text", "bytes", "uri"]
    """Discriminator identifying text, inline bytes, or URI media content."""
    text: str | None = None
    """Text content when `kind` is `"text"`."""
    mime_type: str | None = None
    """IANA media type for `"bytes"` or `"uri"` input blocks."""
    data: bytes | None = None
    """Raw payload bytes when `kind` is `"bytes"`."""
    uri: str | None = None
    """Media URI when `kind` is `"uri"`."""

    def __post_init__(self) -> None:
        """Validate required fields and mutual exclusivity for the part kind."""
        raw_kind = cast("object", self.kind)
        if raw_kind == "text":
            if self.text is None:
                msg = "ClassifierInputPart with kind='text' requires text"
                raise ValueError(msg)
            if self.data is not None or self.uri is not None or self.mime_type is not None:
                msg = "ClassifierInputPart with kind='text' cannot set data, uri, or mime_type"
                raise ValueError(msg)
        elif raw_kind == "bytes":
            if self.data is None or not self.mime_type or not self.mime_type.strip():
                msg = "ClassifierInputPart with kind='bytes' requires data and non-empty mime_type"
                raise ValueError(msg)
            if self.text is not None or self.uri is not None:
                msg = "ClassifierInputPart with kind='bytes' cannot set text or uri"
                raise ValueError(msg)
        elif raw_kind == "uri":
            if not self.uri or not self.uri.strip() or not self.mime_type or not self.mime_type.strip():
                msg = "ClassifierInputPart with kind='uri' requires non-empty uri and non-empty mime_type"
                raise ValueError(msg)
            if self.text is not None or self.data is not None:
                msg = "ClassifierInputPart with kind='uri' cannot set text or data"
                raise ValueError(msg)
        else:
            msg = f"Unsupported ClassifierInputPart kind: {raw_kind!r}"
            raise ValueError(msg)


type ClassifierInput = str | Mapping[str, Any] | Sequence[str | ClassifierInputPart | Mapping[str, Any]]


class Choice(msgspec.Struct, frozen=True, kw_only=True):
    """Single-select categorical classification question."""

    instructions: str
    """Prompt or classification criteria describing how to choose a label."""
    choices: tuple[str, ...] | dict[str, str]
    """Allowed choice labels as a tuple or mapping of label to description."""

    def __post_init__(self) -> None:
        """Validate non-empty instructions, label count bounds, and non-empty unique labels."""
        if not self.instructions.strip():
            msg = "Choice.instructions must be a non-empty string"
            raise ValueError(msg)
        raw_choices = cast("object", self.choices)
        if isinstance(raw_choices, dict):
            count = len(raw_choices)
            if count < 2 or count > _MAX_CHOICES:
                msg = f"Choice.choices must contain between 2 and {_MAX_CHOICES} entries"
                raise ValueError(msg)
            for label in raw_choices:
                if not isinstance(label, str) or not label.strip():
                    msg = "Choice.choices labels must be non-empty strings"
                    raise ValueError(msg)
            return
        if not isinstance(raw_choices, tuple):
            msg = "Choice.choices must be a tuple of strings or a dict[str, str]"
            raise TypeError(msg)
        count = len(raw_choices)
        if count < 2 or count > _MAX_CHOICES:
            msg = f"Choice.choices must contain between 2 and {_MAX_CHOICES} entries"
            raise ValueError(msg)
        seen: set[str] = set()
        for label in raw_choices:
            if not isinstance(label, str) or not label.strip():
                msg = "Choice.choices labels must be non-empty strings"
                raise ValueError(msg)
            if label in seen:
                msg = f"Choice.choices contains duplicate label: {label!r}"
                raise ValueError(msg)
            seen.add(label)

    def labels(self) -> tuple[str, ...]:
        """Return the ordered tuple of allowed choice labels."""
        if isinstance(self.choices, dict):
            return tuple(self.choices.keys())
        return tuple(self.choices)

    def label_descriptions(self) -> tuple[tuple[str, str | None], ...]:
        """Return ordered ``(label, description)`` pairs for all choices."""
        if isinstance(self.choices, dict):
            return tuple((label, desc) for label, desc in self.choices.items())
        return tuple((label, None) for label in self.choices)


class Binary(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Boolean yes/no classification question."""

    instructions: str
    """Prompt or classification criteria describing the true/false decision."""
    true_description: str | None = None
    """Optional description of conditions that indicate a true outcome."""
    false_description: str | None = None
    """Optional description of conditions that indicate a false outcome."""

    def __post_init__(self) -> None:
        """Validate non-empty instructions."""
        if not self.instructions.strip():
            msg = "Binary.instructions must be a non-empty string"
            raise ValueError(msg)


class Score(msgspec.Struct, frozen=True, kw_only=True):
    """Ordered ordinal-scale scoring classification question."""

    instructions: str
    """Prompt or scoring rubric describing how to assign a level."""
    levels: tuple[str, ...]
    """Ordered descriptions for each discrete score level."""

    def __post_init__(self) -> None:
        """Validate non-empty instructions, level count bounds, and non-empty level strings."""
        if not self.instructions.strip():
            msg = "Score.instructions must be a non-empty string"
            raise ValueError(msg)
        raw_levels = cast("object", self.levels)
        if not isinstance(raw_levels, tuple):
            msg = "Score.levels must be a tuple of strings"
            raise TypeError(msg)
        count = len(raw_levels)
        if count < 2 or count > _MAX_CHOICES:
            msg = f"Score.levels must contain between 2 and {_MAX_CHOICES} entries"
            raise ValueError(msg)
        for level in raw_levels:
            if not isinstance(level, str) or not level.strip():
                msg = "Score.levels entries must be non-empty strings"
                raise ValueError(msg)


type Question = Choice | Binary | Score


class ChoiceAnswer(msgspec.Struct, frozen=True, kw_only=True):
    """Decoded answer for a ``Choice`` question."""

    choice: str
    """Selected choice label."""
    probabilities: dict[str, float] = msgspec.field(default_factory=dict)
    """Optional per-label probability distribution."""
    confidence: float | None = None
    """Optional confidence score reported for the selection."""


class BinaryAnswer(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Decoded answer for a ``Binary`` question."""

    probability: float
    """Probability that the binary predicate is true."""
    confidence: float | None = None
    """Optional confidence score reported for the binary decision."""

    @property
    def value(self) -> bool:
        """Return True when ``probability`` is at least ``0.5``."""
        return self.probability >= 0.5


class ScoreAnswer(msgspec.Struct, frozen=True, kw_only=True):
    """Decoded answer for a ``Score`` question."""

    score: float
    """Assigned numeric score along the ordered rubric."""
    probabilities: dict[str, float] = msgspec.field(default_factory=dict)
    """Optional per-level probability distribution."""
    confidence: float | None = None
    """Optional confidence score reported for the score assignment."""
    legend: tuple[str, ...] = ()
    """Ordered level descriptions associated with the score rubric."""


class RefusalAnswer(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Decoded or fail-closed refusal answer for a classifier question."""

    reason: str = ""
    """Human-readable explanation for the refusal or failure."""
    code: str | None = None
    """Normalized machine-readable refusal or error code."""


type Answer = ChoiceAnswer | BinaryAnswer | ScoreAnswer | RefusalAnswer


class ClassifierResponse(msgspec.Struct, frozen=True, kw_only=True):
    """Complete classification response keyed by question name."""

    answers: dict[str, Answer]
    """Mapping from question name to decoded answer or refusal."""
    model: str | None = None
    """Resolved model identifier returned by the classifier backend."""
    usage: GenAiUsage | None = None
    """Token consumption metrics for the classification call."""
    raw_response: dict[str, Any] | None = None
    """Optional decoded raw payload from the underlying backend."""
    thought_tokens: int = 0
    """Reasoning token count reported by the classifier backend."""
    finish_reason: str | None = None
    """Provider terminal finish reason reported for the classification call."""


def validate_questions(
    questions: Mapping[str, Question],
    *,
    max_questions: int | None = None,
    max_score_levels: int | None = None,
) -> None:
    """Validate a mapping of named classifier questions and optional provider bounds."""
    raw_questions = cast("object", questions)
    if not isinstance(raw_questions, Mapping) or not raw_questions:
        msg = "questions must be a non-empty mapping"
        raise ValueError(msg)
    if max_questions is not None:
        require_positive_int(max_questions, "max_questions")
        if len(raw_questions) > max_questions:
            msg = f"questions count {len(raw_questions)} exceeds maximum of {max_questions}"
            raise ValueError(msg)
    if max_score_levels is not None:
        require_positive_int(max_score_levels, "max_score_levels")
    for raw_key, raw_question in raw_questions.items():
        if not isinstance(raw_key, str) or not raw_key.strip():
            msg = "question keys must be non-empty strings"
            raise ValueError(msg)
        if not isinstance(raw_question, (Choice, Binary, Score)):
            msg = f"Invalid question object for key {raw_key!r}: expected Choice, Binary, or Score"
            raise TypeError(msg)
        if (
            isinstance(raw_question, Score)
            and max_score_levels is not None
            and len(raw_question.levels) > max_score_levels
        ):
            msg = (
                f"Score question {raw_key!r} has {len(raw_question.levels)} levels, "
                f"exceeding maximum of {max_score_levels}"
            )
            raise ValueError(msg)


@runtime_checkable
class Classifier(Protocol):
    """Protocol for structured Decisions API and model-backed classifiers."""

    async def classify(
        self,
        *,
        input: ClassifierInput,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse:
        """Classify ``input`` against the named ``questions`` mapping."""
        ...
