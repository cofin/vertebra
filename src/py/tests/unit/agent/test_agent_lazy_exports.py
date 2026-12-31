"""Tests for PEP 562 lazy export resolution across agent packages."""

import importlib
import sys
import types
from typing import Any

import pytest

import vertebra.agent
import vertebra.agent.a2a
import vertebra.agent.agents
import vertebra.agent.artifacts
import vertebra.agent.bots
import vertebra.agent.bridges
import vertebra.agent.classifiers
import vertebra.agent.controller
import vertebra.agent.environments
import vertebra.agent.eval
import vertebra.agent.gcp
import vertebra.agent.hooks
import vertebra.agent.live
import vertebra.agent.mcp
import vertebra.agent.mcp.client
import vertebra.agent.providers
import vertebra.agent.runtime
import vertebra.agent.sessions
import vertebra.agent.workflow
from vertebra.agent.lazy import agent_lazy_exports
from vertebra.typing import MissingDependencyError

_AGENT_PACKAGES: tuple[types.ModuleType, ...] = (
    vertebra.agent,
    vertebra.agent.bots,
    vertebra.agent.classifiers,
    vertebra.agent.mcp,
    vertebra.agent.providers,
)


@pytest.mark.parametrize(
    "package",
    _AGENT_PACKAGES,
    ids=[
        "vertebra.agent",
        "vertebra.agent.bots",
        "vertebra.agent.classifiers",
        "vertebra.agent.mcp",
        "vertebra.agent.providers",
    ],
)
def test_all_exports_resolve_and_cache(package: types.ModuleType) -> None:
    """Every symbol in ``__all__`` resolves without error and caches in module globals."""
    exports = getattr(package, "__all__", ())
    assert len(exports) > 0
    for name in exports:
        value = getattr(package, name)
        assert value is not None
        assert package.__dict__[name] is value


@pytest.mark.parametrize(
    ("attr_name", "expected_module_name"),
    [
        ("tools", "vertebra.agent.tools"),
        ("a2a", "vertebra.agent.a2a"),
        ("acp", "vertebra.agent.acp"),
        ("artifacts", "vertebra.agent.artifacts"),
        ("bots", "vertebra.agent.bots"),
        ("bridges", "vertebra.agent.bridges"),
        ("classifiers", "vertebra.agent.classifiers"),
        ("environments", "vertebra.agent.environments"),
        ("eval", "vertebra.agent.eval"),
        ("gcp", "vertebra.agent.gcp"),
        ("hooks", "vertebra.agent.hooks"),
        ("mcp", "vertebra.agent.mcp"),
        ("ui", "vertebra.agent.ui"),
        ("live", "vertebra.agent.live"),
    ],
)
def test_agent_submodule_attributes_return_modules(attr_name: str, expected_module_name: str) -> None:
    """Submodule exports on ``vertebra.agent`` resolve directly to module objects."""
    submodule = getattr(vertebra.agent, attr_name)
    assert isinstance(submodule, types.ModuleType)
    assert submodule.__name__ == expected_module_name


@pytest.mark.parametrize(
    "package",
    _AGENT_PACKAGES,
    ids=[
        "vertebra.agent",
        "vertebra.agent.bots",
        "vertebra.agent.classifiers",
        "vertebra.agent.mcp",
        "vertebra.agent.providers",
    ],
)
def test_unknown_attribute_raises_attribute_error(package: types.ModuleType) -> None:
    """Unknown attribute lookups raise ``AttributeError`` rather than ``MissingDependencyError``."""
    with pytest.raises(AttributeError, match="missing"):
        _ = package.missing


@pytest.mark.parametrize(
    "package",
    _AGENT_PACKAGES,
    ids=[
        "vertebra.agent",
        "vertebra.agent.bots",
        "vertebra.agent.classifiers",
        "vertebra.agent.mcp",
        "vertebra.agent.providers",
    ],
)
def test_dir_includes_all_exports(package: types.ModuleType) -> None:
    """``dir()`` includes every public name declared in ``__all__``."""
    mod_dir = set(dir(package))
    for name in getattr(package, "__all__", ()):
        assert name in mod_dir, f"{name!r} missing from dir({package.__name__})"


@pytest.mark.parametrize(
    ("package", "attr_name", "submodule_name"),
    [
        (vertebra.agent, "a2a", "vertebra.agent.a2a"),
        (vertebra.agent, "bots", "vertebra.agent.bots"),
        (vertebra.agent, "tools", "vertebra.agent.tools"),
        (vertebra.agent, "classifiers", "vertebra.agent.classifiers"),
        (vertebra.agent.classifiers, "ClassifierToolGate", "vertebra.agent.classifiers.gate"),
        (vertebra.agent.mcp, "MRTRManager", "vertebra.agent.mcp.mrtr"),
        (vertebra.agent.providers, "BedrockProvider", "vertebra.agent.providers.bedrock"),
    ],
    ids=[
        "agent.a2a",
        "agent.bots",
        "agent.tools",
        "agent.classifiers",
        "classifiers.ClassifierToolGate",
        "mcp.MRTRManager",
        "providers.BedrockProvider",
    ],
)
def test_missing_optional_submodule_raises_missing_dependency_error(
    monkeypatch: pytest.MonkeyPatch,
    package: types.ModuleType,
    attr_name: str,
    submodule_name: str,
) -> None:
    """A failed submodule import raises ``MissingDependencyError`` catchable as ``ImportError``."""
    monkeypatch.delitem(package.__dict__, attr_name, raising=False)
    monkeypatch.setitem(sys.modules, submodule_name, None)

    with pytest.raises(MissingDependencyError) as exc_info:
        getattr(package, attr_name)

    err = exc_info.value
    assert err.package == submodule_name
    assert submodule_name in str(err)
    assert isinstance(err, ImportError)
    assert isinstance(err.__cause__, ImportError)

    caught_as_import_error: ImportError | None = None
    try:
        getattr(package, attr_name)
    except ImportError as exc:
        caught_as_import_error = exc

    assert isinstance(caught_as_import_error, MissingDependencyError)
    assert caught_as_import_error.package == submodule_name


def test_agent_lazy_exports_preserves_existing_missing_dependency_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An existing ``MissingDependencyError`` raised inside a submodule propagates unchanged."""
    original_error = MissingDependencyError("custom-sdk", extra="agent")

    def fake_import_module(name: str, package: str | None = None) -> Any:
        _ = name, package
        raise original_error

    monkeypatch.setattr(importlib, "import_module", fake_import_module)
    getattr_fn, _dir_fn = agent_lazy_exports(
        "vertebra.agent._synthetic_test",
        ("CustomExport",),
        {"CustomExport": ("vertebra.agent._synthetic_missing", "CustomExport")},
    )

    with pytest.raises(MissingDependencyError) as exc_info:
        getattr_fn("CustomExport")

    assert exc_info.value is original_error
    assert exc_info.value.package == "custom-sdk"
    assert exc_info.value.install_package == "vertebra-core[agent]"


@pytest.mark.parametrize("removed_name", ["WorkflowStep", "WorkflowStepResult"])
@pytest.mark.parametrize("package", [vertebra.agent, vertebra.agent.workflow], ids=["agent", "agent.workflow"])
def test_removed_legacy_workflow_exports_raise_attribute_error(
    package: types.ModuleType,
    removed_name: str,
) -> None:
    """Legacy barrier workflow symbols are absent from __all__ and raise AttributeError."""
    assert removed_name not in getattr(package, "__all__", ())
    with pytest.raises(AttributeError, match=removed_name):
        getattr(package, removed_name)


@pytest.mark.parametrize(
    "moved_name",
    [
        "AnthropicProvider",
        "Button",
        "Card",
        "ClassifierToolGate",
        "Form",
        "GoogleGenAIProvider",
        "HubStreamBroker",
        "MemorySessionStore",
        "SlackBotAdapter",
        "Surface",
        "agent_to_mcp",
    ],
)
def test_moved_flat_exports_raise_attribute_error_on_agent_root(moved_name: str) -> None:
    """Subpackage-scoped symbols are no longer re-exported flat on ``vertebra.agent``."""
    assert moved_name not in vertebra.agent.__all__
    with pytest.raises(AttributeError, match=moved_name):
        getattr(vertebra.agent, moved_name)


@pytest.mark.parametrize(
    ("package", "symbol_name"),
    [
        (vertebra.agent, "Agent"),
        (vertebra.agent, "AgentRuntime"),
        (vertebra.agent, "AgentPlugin"),
        (vertebra.agent, "AgentPluginConfig"),
        (vertebra.agent, "MCPServer"),
        (vertebra.agent, "A2AService"),
        (vertebra.agent, "ACPMount"),
        (vertebra.agent, "Workflow"),
        (vertebra.agent, "hooks"),
        (vertebra.agent, "artifacts"),
        (vertebra.agent, "environments"),
        (vertebra.agent, "eval"),
        (vertebra.agent, "gcp"),
        (vertebra.agent, "bots"),
        (vertebra.agent.agents, "FINISH_TASK_TOOL_NAME"),
        (vertebra.agent.controller, "WorkflowResumeRequest"),
        (vertebra.agent.runtime, "GenerationOptions"),
        (vertebra.agent.hooks, "RuntimeHook"),
        (vertebra.agent.hooks, "BaseRuntimeHook"),
        (vertebra.agent.hooks, "HookContext"),
        (vertebra.agent.hooks, "ModelCallRequest"),
        (vertebra.agent.hooks, "ModelCallResponse"),
        (vertebra.agent.hooks, "ToolHookVerdict"),
        (vertebra.agent.hooks, "ReflectAndRetryHook"),
        (vertebra.agent.hooks, "ToolCallIntegrityHook"),
        (vertebra.agent.hooks, "ContextFilterHook"),
        (vertebra.agent.hooks, "CompactionHook"),
        (vertebra.agent.hooks, "OutputScreeningHook"),
        (vertebra.agent.hooks, "ModelConsultTool"),
        (vertebra.agent.hooks, "ClassifierToolGateHook"),
        (vertebra.agent.sessions, "BufferedSessionStore"),
        (vertebra.agent.sessions, "ScopedSessionStore"),
        (vertebra.agent.sessions, "SessionRevisionConflictError"),
        (vertebra.agent.sessions, "APP_STATE_PREFIX"),
        (vertebra.agent.sessions, "USER_STATE_PREFIX"),
        (vertebra.agent.sessions, "TEMP_STATE_PREFIX"),
        (vertebra.agent.artifacts, "DEFAULT_ARTIFACT_PREFIX"),
        (vertebra.agent.artifacts, "USER_ARTIFACT_PREFIX"),
        (vertebra.agent.artifacts, "AgentArtifactService"),
        (vertebra.agent.artifacts, "ArtifactMetadata"),
        (vertebra.agent.artifacts, "ArtifactPayload"),
        (vertebra.agent.environments, "AgentEnvironment"),
        (vertebra.agent.environments, "EnvironmentFileEntry"),
        (vertebra.agent.environments, "EnvironmentPathError"),
        (vertebra.agent.environments, "EnvironmentScope"),
        (vertebra.agent.environments, "ExecResult"),
        (vertebra.agent.environments, "LocalEnvironment"),
        (vertebra.agent.gcp, "BigQueryAgentAnalytics"),
        (vertebra.agent.gcp, "BigQueryAnalyticsRecord"),
        (vertebra.agent.gcp, "GCPAgentIdentityAuthProvider"),
        (vertebra.agent.gcp, "GCPHookError"),
        (vertebra.agent.gcp, "GroundingCitation"),
        (vertebra.agent.gcp, "GroundingHook"),
        (vertebra.agent.gcp, "GroundingResult"),
        (vertebra.agent.gcp, "ModelArmorHook"),
        (vertebra.agent.gcp, "ModelArmorVerdict"),
        (vertebra.agent.eval, "PassAtKResult"),
        (vertebra.agent.eval, "ThresholdSample"),
        (vertebra.agent.eval, "ThresholdTuneResult"),
        (vertebra.agent.eval, "ToolArgsMatchResult"),
        (vertebra.agent.eval, "ToolArgsMatcher"),
        (vertebra.agent.eval, "evaluate_pass_at_k"),
        (vertebra.agent.eval, "evaluate_pass_pow_k"),
        (vertebra.agent.eval, "tune_classifier_threshold"),
        (vertebra.agent.providers, "ServiceTier"),
        (vertebra.agent.providers, "GenerationOptions"),
        (vertebra.agent.providers, "ModelCapabilities"),
        (vertebra.agent.providers, "TextPart"),
        (vertebra.agent.providers, "BinaryPart"),
        (vertebra.agent.providers, "FileUriPart"),
        (vertebra.agent.providers, "ContentPart"),
        (vertebra.agent.providers, "FallbackModelProvider"),
        (vertebra.agent.bridges, "a2a_to_tools"),
        (vertebra.agent.bridges, "workflow_to_mcp"),
        (vertebra.agent.mcp.client, "MAX_OUTPUT_SCHEMA_CHARS"),
        (vertebra.agent.a2a, "DisallowedAction"),
        (vertebra.agent.a2a, "FileUriPolicy"),
        (vertebra.agent.a2a, "FileUriPolicyError"),
        (vertebra.agent.a2a, "InteractionsAPITransport"),
        (vertebra.agent.live, "GeminiLiveSession"),
        (vertebra.agent.live, "LiveContextUpdate"),
        (vertebra.agent.bots, "BotActionButton"),
        (vertebra.agent.bots, "BotActionKind"),
        (vertebra.agent.bots, "BotActionStyle"),
        (vertebra.agent.bots, "BotAdapter"),
        (vertebra.agent.bots, "BotError"),
        (vertebra.agent.bots, "BotInteraction"),
        (vertebra.agent.bots, "BotMessage"),
        (vertebra.agent.bots, "BotPlatform"),
        (vertebra.agent.bots, "BotResponse"),
        (vertebra.agent.bots, "BotRouter"),
        (vertebra.agent.bots, "BotVerificationStatus"),
        (vertebra.agent.bots, "BotWebhookResponse"),
        (vertebra.agent.bots, "DiscordBotAdapter"),
        (vertebra.agent.bots, "DiscordBotConfig"),
        (vertebra.agent.bots, "GOOGLE_CHAT_API_BASE_URL"),
        (vertebra.agent.bots, "GOOGLE_CHAT_BOT_SCOPE"),
        (vertebra.agent.bots, "GOOGLE_CHAT_ISSUER"),
        (vertebra.agent.bots, "GOOGLE_CHAT_JWKS_URL"),
        (vertebra.agent.bots, "GoogleChatBotAdapter"),
        (vertebra.agent.bots, "GoogleChatBotConfig"),
        (vertebra.agent.bots, "SlackBotAdapter"),
        (vertebra.agent.bots, "SlackBotConfig"),
        (vertebra.agent.bots, "build_discord_components"),
        (vertebra.agent.bots, "build_discord_modal"),
        (vertebra.agent.bots, "build_gchat_card_v2"),
        (vertebra.agent.bots, "build_gchat_message"),
        (vertebra.agent.bots, "build_request_input_response"),
        (vertebra.agent.bots, "build_slack_blocks"),
        (vertebra.agent.bots, "encode_hitl_action_id"),
        (vertebra.agent.bots, "format_bot_owner_id"),
        (vertebra.agent.bots, "format_bot_session_id"),
        (vertebra.agent.bots, "parse_hitl_action_id"),
    ],
)
def test_agent_runtime_lazy_exports_resolve_and_cache(
    monkeypatch: pytest.MonkeyPatch,
    package: types.ModuleType,
    symbol_name: str,
) -> None:
    """Every runtime export across agent subpackages resolves and caches in module globals."""
    assert symbol_name in getattr(package, "__all__", ())
    lazy_map = getattr(package, "_EXPORT_MAP", getattr(package, "_EXPORTS", ()))
    if symbol_name in lazy_map:
        monkeypatch.delitem(package.__dict__, symbol_name, raising=False)
    value = getattr(package, symbol_name)
    assert value is not None
    assert package.__dict__[symbol_name] is value


@pytest.mark.parametrize(
    "package",
    [vertebra.agent, vertebra.agent.bots],
    ids=["vertebra.agent", "vertebra.agent.bots"],
)
def test_agent_and_bots_all_exports_are_sorted(package: types.ModuleType) -> None:
    """Public ``__all__`` exports on ``vertebra.agent`` and ``vertebra.agent.bots`` are canonically sorted."""
    assert list(package.__all__) == sorted(
        package.__all__,
        key=lambda name: (0 if name.isupper() else (1 if name[0].isupper() else 2), name),
    )
