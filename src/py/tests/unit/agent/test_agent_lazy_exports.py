"""Tests for PEP 562 lazy export resolution across agent packages."""

import importlib
import os
import subprocess
import sys
import types
from pathlib import Path
from typing import Any

import pytest

import vertebra.agent
import vertebra.agent.a2a
import vertebra.agent.bots
import vertebra.agent.bridges
import vertebra.agent.classifiers
import vertebra.agent.live
import vertebra.agent.mcp
import vertebra.agent.mcp.client
import vertebra.agent.providers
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


def test_agent_import_keeps_ui_and_live_subpackages_strictly_lazy() -> None:
    """Importing vertebra.agent and instantiating default AgentPlugin never loads ui or live."""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[3])
    code = (
        "import sys\n"
        "import vertebra.agent\n"
        "assert 'vertebra.agent.ui' not in sys.modules\n"
        "assert 'vertebra.agent.live' not in sys.modules\n"
        "assert 'vertebra.agent.artifacts' not in sys.modules\n"
        "assert 'vertebra.agent.environments' not in sys.modules\n"
        "assert 'vertebra.agent.eval' not in sys.modules\n"
        "assert 'vertebra.agent.gcp' not in sys.modules\n"
        "from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig\n"
        "AgentPlugin(AgentPluginConfig(live=None))\n"
        "assert 'vertebra.agent.ui' not in sys.modules\n"
        "assert 'vertebra.agent.live' not in sys.modules\n"
        "assert 'vertebra.agent.artifacts' not in sys.modules\n"
        "assert 'vertebra.agent.environments' not in sys.modules\n"
        "assert 'vertebra.agent.eval' not in sys.modules\n"
        "assert 'vertebra.agent.gcp' not in sys.modules\n"
        "assert vertebra.agent.Surface.__name__ == 'Surface'\n"
        "assert vertebra.agent.GeminiLiveBridge.__name__ == 'GeminiLiveBridge'\n"
        "assert 'vertebra.agent.ui' in sys.modules\n"
        "assert 'vertebra.agent.live' in sys.modules\n"
    )
    subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )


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
    ("package", "symbol_name"),
    [
        (vertebra.agent, "FINISH_TASK_TOOL_NAME"),
        (vertebra.agent, "WorkflowResumeRequest"),
        (vertebra.agent, "hooks"),
        (vertebra.agent, "ServiceTier"),
        (vertebra.agent, "GenerationOptions"),
        (vertebra.agent, "ModelCapabilities"),
        (vertebra.agent, "TextPart"),
        (vertebra.agent, "BinaryPart"),
        (vertebra.agent, "FileUriPart"),
        (vertebra.agent, "ContentPart"),
        (vertebra.agent, "FallbackModelProvider"),
        (vertebra.agent, "RuntimeHook"),
        (vertebra.agent, "BaseRuntimeHook"),
        (vertebra.agent, "HookContext"),
        (vertebra.agent, "ModelCallRequest"),
        (vertebra.agent, "ModelCallResponse"),
        (vertebra.agent, "ToolHookVerdict"),
        (vertebra.agent, "ReflectAndRetryHook"),
        (vertebra.agent, "ToolCallIntegrityHook"),
        (vertebra.agent, "ContextFilterHook"),
        (vertebra.agent, "CompactionHook"),
        (vertebra.agent, "OutputScreeningHook"),
        (vertebra.agent, "ModelConsultTool"),
        (vertebra.agent, "ClassifierToolGateHook"),
        (vertebra.agent, "BufferedSessionStore"),
        (vertebra.agent, "ScopedSessionStore"),
        (vertebra.agent, "SessionRevisionConflictError"),
        (vertebra.agent, "APP_STATE_PREFIX"),
        (vertebra.agent, "USER_STATE_PREFIX"),
        (vertebra.agent, "TEMP_STATE_PREFIX"),
        (vertebra.agent.providers, "ServiceTier"),
        (vertebra.agent.providers, "GenerationOptions"),
        (vertebra.agent.providers, "ModelCapabilities"),
        (vertebra.agent.providers, "TextPart"),
        (vertebra.agent.providers, "BinaryPart"),
        (vertebra.agent.providers, "FileUriPart"),
        (vertebra.agent.providers, "ContentPart"),
        (vertebra.agent.providers, "FallbackModelProvider"),
    ],
)
def test_ch03_lazy_exports_resolve_and_cache(
    monkeypatch: pytest.MonkeyPatch,
    package: types.ModuleType,
    symbol_name: str,
) -> None:
    """Every ch03 export on vertebra.agent and vertebra.agent.providers resolves and caches in globals."""
    assert symbol_name in getattr(package, "__all__", ())
    monkeypatch.delitem(package.__dict__, symbol_name, raising=False)
    value = getattr(package, symbol_name)
    assert value is not None
    assert package.__dict__[symbol_name] is value


@pytest.mark.parametrize(
    ("package", "symbol_name"),
    [
        (vertebra.agent, "DisallowedAction"),
        (vertebra.agent, "FileUriPolicy"),
        (vertebra.agent, "FileUriPolicyError"),
        (vertebra.agent, "GeminiLiveSession"),
        (vertebra.agent, "InteractionsApiTransport"),
        (vertebra.agent, "LiveContextUpdate"),
        (vertebra.agent, "a2a_to_tools"),
        (vertebra.agent, "workflow_to_mcp"),
        (vertebra.agent.bridges, "a2a_to_tools"),
        (vertebra.agent.bridges, "workflow_to_mcp"),
        (vertebra.agent.mcp.client, "MAX_OUTPUT_SCHEMA_CHARS"),
        (vertebra.agent.a2a, "DisallowedAction"),
        (vertebra.agent.a2a, "FileUriPolicy"),
        (vertebra.agent.a2a, "FileUriPolicyError"),
        (vertebra.agent.a2a, "InteractionsApiTransport"),
        (vertebra.agent.live, "GeminiLiveSession"),
        (vertebra.agent.live, "LiveContextUpdate"),
    ],
)
def test_ch04_lazy_exports_resolve_and_cache(
    monkeypatch: pytest.MonkeyPatch,
    package: types.ModuleType,
    symbol_name: str,
) -> None:
    """Every ch04 export resolves and caches in globals across agent, bridges, mcp.client, a2a, and live."""
    assert symbol_name in getattr(package, "__all__", ())
    lazy_map = getattr(package, "_EXPORT_MAP", getattr(package, "_EXPORTS", ()))
    if symbol_name in lazy_map:
        monkeypatch.delitem(package.__dict__, symbol_name, raising=False)
    value = getattr(package, symbol_name)
    assert value is not None
    assert package.__dict__[symbol_name] is value


@pytest.mark.parametrize(
    "symbol_name",
    [
        "artifacts",
        "environments",
        "eval",
        "gcp",
        "DEFAULT_ARTIFACT_PREFIX",
        "USER_ARTIFACT_PREFIX",
        "AgentArtifactService",
        "ArtifactMetadata",
        "ArtifactPayload",
        "AgentEnvironment",
        "EnvironmentFileEntry",
        "EnvironmentPathError",
        "EnvironmentScope",
        "ExecResult",
        "LocalEnvironment",
        "BigQueryAgentAnalytics",
        "BigQueryAnalyticsRecord",
        "GcpAgentIdentityAuthProvider",
        "GcpHookError",
        "GroundingCitation",
        "GroundingHook",
        "GroundingResult",
        "ModelArmorHook",
        "ModelArmorVerdict",
        "PassAtKResult",
        "ThresholdSample",
        "ThresholdTuneResult",
        "ToolArgsMatchResult",
        "ToolArgsMatcher",
        "evaluate_pass_at_k",
        "evaluate_pass_pow_k",
        "tune_classifier_threshold",
    ],
)
def test_ch05_lazy_exports_resolve_and_cache(
    monkeypatch: pytest.MonkeyPatch,
    symbol_name: str,
) -> None:
    """Every ch05 export on vertebra.agent resolves and caches in module globals."""
    assert symbol_name in vertebra.agent.__all__
    monkeypatch.delitem(vertebra.agent.__dict__, symbol_name, raising=False)
    value = getattr(vertebra.agent, symbol_name)
    assert value is not None
    assert vertebra.agent.__dict__[symbol_name] is value


@pytest.mark.parametrize(
    ("package", "symbol_name"),
    [
        (vertebra.agent, "bots"),
        (vertebra.agent, "BotActionButton"),
        (vertebra.agent, "BotAdapter"),
        (vertebra.agent, "BotConfig"),
        (vertebra.agent, "BotInteraction"),
        (vertebra.agent, "BotMessage"),
        (vertebra.agent, "BotPlatform"),
        (vertebra.agent, "BotResponse"),
        (vertebra.agent, "BotRouter"),
        (vertebra.agent, "BotWebhookResponse"),
        (vertebra.agent, "DiscordBotAdapter"),
        (vertebra.agent, "DiscordBotConfig"),
        (vertebra.agent, "GoogleChatBotAdapter"),
        (vertebra.agent, "GoogleChatBotConfig"),
        (vertebra.agent, "SlackBotAdapter"),
        (vertebra.agent, "SlackBotConfig"),
        (vertebra.agent.bots, "BotActionButton"),
        (vertebra.agent.bots, "BotActionKind"),
        (vertebra.agent.bots, "BotActionStyle"),
        (vertebra.agent.bots, "BotAdapter"),
        (vertebra.agent.bots, "BotConfig"),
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
def test_ch06_lazy_exports_resolve_and_cache(
    monkeypatch: pytest.MonkeyPatch,
    package: types.ModuleType,
    symbol_name: str,
) -> None:
    """Every ch06 bot export on vertebra.agent and vertebra.agent.bots resolves and caches cleanly."""
    assert list(package.__all__) == sorted(
        package.__all__,
        key=lambda name: (0 if name.isupper() else (1 if name[0].isupper() else 2), name),
    )
    assert symbol_name in package.__all__
    monkeypatch.delitem(package.__dict__, symbol_name, raising=False)
    value = getattr(package, symbol_name)
    assert value is not None
    assert package.__dict__[symbol_name] is value
