"""Native Decisions API and model-backed classifiers for Vertebra agents."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.classifiers.gate import (
        ClassifierToolGate,
        ToolAuthorizationAction,
        ToolGateDecision,
    )
    from vertebra.agent.classifiers.gemini import GeminiDecisionsClassifier
    from vertebra.agent.classifiers.llm import LLMClassifier
    from vertebra.agent.classifiers.openai import OpenAIDecisionsClassifier
    from vertebra.agent.classifiers.types import (
        Answer,
        Binary,
        BinaryAnswer,
        Choice,
        ChoiceAnswer,
        Classifier,
        ClassifierError,
        ClassifierInput,
        ClassifierInputPart,
        ClassifierResponse,
        ClassifierTruncationError,
        Question,
        RefusalAnswer,
        Score,
        ScoreAnswer,
    )
    from vertebra.agent.classifiers.typesafe import TypesafeDecisionsClassifier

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
    "ClassifierToolGate",
    "ClassifierTruncationError",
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

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "Answer": ("vertebra.agent.classifiers.types", "Answer"),
    "Binary": ("vertebra.agent.classifiers.types", "Binary"),
    "BinaryAnswer": ("vertebra.agent.classifiers.types", "BinaryAnswer"),
    "Choice": ("vertebra.agent.classifiers.types", "Choice"),
    "ChoiceAnswer": ("vertebra.agent.classifiers.types", "ChoiceAnswer"),
    "Classifier": ("vertebra.agent.classifiers.types", "Classifier"),
    "ClassifierError": ("vertebra.agent.classifiers.types", "ClassifierError"),
    "ClassifierInput": ("vertebra.agent.classifiers.types", "ClassifierInput"),
    "ClassifierInputPart": ("vertebra.agent.classifiers.types", "ClassifierInputPart"),
    "ClassifierResponse": ("vertebra.agent.classifiers.types", "ClassifierResponse"),
    "ClassifierToolGate": ("vertebra.agent.classifiers.gate", "ClassifierToolGate"),
    "ClassifierTruncationError": ("vertebra.agent.classifiers.types", "ClassifierTruncationError"),
    "GeminiDecisionsClassifier": ("vertebra.agent.classifiers.gemini", "GeminiDecisionsClassifier"),
    "LLMClassifier": ("vertebra.agent.classifiers.llm", "LLMClassifier"),
    "OpenAIDecisionsClassifier": ("vertebra.agent.classifiers.openai", "OpenAIDecisionsClassifier"),
    "Question": ("vertebra.agent.classifiers.types", "Question"),
    "RefusalAnswer": ("vertebra.agent.classifiers.types", "RefusalAnswer"),
    "Score": ("vertebra.agent.classifiers.types", "Score"),
    "ScoreAnswer": ("vertebra.agent.classifiers.types", "ScoreAnswer"),
    "ToolAuthorizationAction": ("vertebra.agent.classifiers.gate", "ToolAuthorizationAction"),
    "ToolGateDecision": ("vertebra.agent.classifiers.gate", "ToolGateDecision"),
    "TypesafeDecisionsClassifier": ("vertebra.agent.classifiers.typesafe", "TypesafeDecisionsClassifier"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
