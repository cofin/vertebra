"""Unit tests for consolidated chat bot CLI commands, AgentPlugin bot lifecycles, and Litestar bot mounting."""

import asyncio
import hashlib
import hmac
import importlib
import logging
import sys
import time
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import anyio
import pytest
from click.testing import CliRunner
from litestar import Litestar, get
from litestar.testing import TestClient

from vertebra.agent.bots import (
    BotError,
    BotPlatform,
    BotResponse,
    BotRouter,
    BotWebhookResponse,
    DiscordBotAdapter,
    DiscordBotConfig,
    GoogleChatBotAdapter,
    GoogleChatBotConfig,
    SlackBotAdapter,
    SlackBotConfig,
)
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.runtime import AgentRuntime
from vertebra.agent.services import AgentServices
from vertebra.cli import cli
from vertebra.cli.ai import ai, inspect
from vertebra.extensions.litestar.agent import on_litestar_app_init
from vertebra.framework.app import Vertebra
from vertebra.typing import MissingDependencyError
from vertebra.utils.serializers import decode_json, encode_json_bytes


@pytest.fixture
def runner() -> CliRunner:
    """Return a Click CLI test runner."""
    return CliRunner()


def _register_test_app(
    monkeypatch: pytest.MonkeyPatch,
    mod_name: str,
    app: Any,
) -> str:
    mod = ModuleType(mod_name)
    mod.__dict__["app"] = app
    monkeypatch.setitem(sys.modules, mod_name, mod)
    return f"{mod_name}:app"


@pytest.mark.parametrize(
    ("args", "expected_token"),
    [
        (["ai", "--help"], "inspect"),
        (["ai", "inspect", "--help"], "bots"),
        (["run", "--help"], "--bots-only"),
        (["run", "--help"], "--bot-platform"),
        (["doctor", "--help"], "--app"),
    ],
    ids=[
        "ai-lists-inspect",
        "inspect-lists-bots",
        "run-lists-bots-only",
        "run-lists-bot-platform",
        "doctor-lists-app",
    ],
)
def test_vtb_bot_help_lists_consolidated_commands(
    runner: CliRunner,
    args: list[str],
    expected_token: str,
) -> None:
    """Verify consolidated AI, run, and doctor help pages expose bot surfaces without legacy ``vtb ai bot``."""
    assert "bot" not in ai.commands
    assert ai.commands["inspect"] is inspect
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert expected_token in result.output


@pytest.mark.parametrize("as_json", [True, False], ids=["json", "table"])
def test_vtb_ai_inspect_bots_outputs_configured_adapters(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    as_json: bool,
) -> None:
    """Verify ``vtb ai inspect --only bots`` renders JSON and Rich table metadata for configured bots."""
    slack = SlackBotAdapter(
        SlackBotConfig(
            signing_secret="test-token-placeholder",
            bot_token="test-token-placeholder",
            app_token="test-token-placeholder",
            webhook_path="/bots/slack",
        )
    )
    gchat = GoogleChatBotAdapter(
        GoogleChatBotConfig(
            audience="https://example.com/bots/gchat",
            webhook_path="/bots/gchat",
        )
    )
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None, bots=(slack, gchat)))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_inspect_mod", app)

    args = ["ai", "inspect", "--only", "bots", "--app", app_target]
    if as_json:
        args.append("--json")
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output

    if as_json:
        payload = decode_json(result.output.encode("utf-8"))
        assert payload == {
            "bots": [
                {
                    "platform": "slack",
                    "webhook_path": "/bots/slack",
                    "auth_mode": "hmac-sha256",
                    "dev_loop_supported": True,
                },
                {
                    "platform": "gchat",
                    "webhook_path": "/bots/gchat",
                    "auth_mode": "jwks-bearer",
                    "dev_loop_supported": False,
                },
            ]
        }
    else:
        assert "Configured Agent Bots" in result.output
        assert "/bots/slack" in result.output
        assert "/bots/gchat" in result.output
        assert "hmac-sha256" in result.output
        assert "jwks-bearer" in result.output


def test_vtb_ai_inspect_bots_rejects_app_with_zero_bots(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai inspect --only bots`` exits non-zero when an app configures no chat bots."""
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_empty_mod", app)

    result = runner.invoke(cli, ["ai", "inspect", "--only", "bots", "--app", app_target])
    assert result.exit_code != 0
    assert "bots" in result.output
    assert "does not expose requested AI surface" in result.output


@pytest.mark.parametrize("as_json", [True, False], ids=["json", "table"])
def test_vtb_doctor_verifies_bots_dry_run_for_all_platforms(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    as_json: bool,
) -> None:
    """Verify ``vtb doctor --app`` exercises signed Slack and fail-closed Discord/GChat checks."""
    slack = SlackBotAdapter(
        SlackBotConfig(
            signing_secret="test-token-placeholder",
            bot_token="test-token-placeholder",
            webhook_path="/bots/slack",
        )
    )
    discord = DiscordBotAdapter(
        DiscordBotConfig(
            application_id="app-1",
            public_key="00" * 32,
            bot_token="test-token-placeholder",
            webhook_path="/bots/discord",
        )
    )
    gchat = GoogleChatBotAdapter(
        GoogleChatBotConfig(
            audience="https://example.com/bots/gchat",
            webhook_path="/bots/gchat",
        )
    )
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None, bots=(slack, discord, gchat)))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_verify_mod", app)

    args = ["doctor", "--project-dir", str(tmp_path), "--app", app_target]
    if as_json:
        args.append("--json")
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output

    if as_json:
        payload = decode_json(result.output.encode("utf-8"))
        assert payload["ok"] is True
        assert payload["error_count"] == 0
        assert payload["issues"] == []
    else:
        assert "All checks passed" in result.output


def test_vtb_doctor_fails_when_cryptography_is_missing_for_discord(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify ``vtb doctor --app`` fails cleanly when ``cryptography`` is absent for Discord."""
    discord = DiscordBotAdapter(
        DiscordBotConfig(
            application_id="app-1",
            public_key="00" * 32,
            webhook_path="/bots/discord",
        )
    )
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None, bots=(discord,)))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_missing_crypto_mod", app)

    helpers_mod = importlib.import_module("vertebra.cli.ai._helpers")
    original_import_optional = helpers_mod.import_optional

    def fake_import_optional(name: str) -> Any:
        if name.startswith("cryptography"):
            return None
        return original_import_optional(name)

    monkeypatch.setattr(helpers_mod, "import_optional", fake_import_optional)

    result = runner.invoke(cli, ["doctor", "--project-dir", str(tmp_path), "--app", app_target, "--json"])
    assert result.exit_code != 0
    payload = decode_json(result.output.encode("utf-8"))
    assert payload["ok"] is False
    assert payload["error_count"] == 1
    assert payload["issues"][0]["check"] == "bots:discord"
    assert "cryptography" in payload["issues"][0]["message"]


@pytest.mark.parametrize(
    ("platform", "bad_config"),
    [
        ("slack", SimpleNamespace(signing_secret=" ", bot_token="test-token-placeholder")),
        ("discord", SimpleNamespace(public_key="not-hex")),
        ("gchat", SimpleNamespace(audience=" ", jwks_url="https://example.com/jwks")),
    ],
    ids=["broken-slack-secret", "broken-discord-key", "broken-gchat-audience"],
)
def test_vtb_doctor_fails_on_broken_adapter_config(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    platform: BotPlatform,
    bad_config: Any,
) -> None:
    """Verify ``vtb doctor --app`` exits non-zero when a bot adapter has invalid credentials or keys."""

    class BrokenBotAdapter:
        def __init__(self, target_platform: BotPlatform, cfg: Any) -> None:
            self._platform: BotPlatform = target_platform
            self.config = cfg

        @property
        def platform(self) -> BotPlatform:
            return self._platform

        @property
        def webhook_path(self) -> str:
            return f"/bots/{self._platform}"

        async def verify_request(self, headers: Any, body: bytes) -> bool:
            _ = (headers, body)
            return False

        async def handle_webhook(self, headers: Any, body: bytes, router: BotRouter) -> BotWebhookResponse:
            _ = (headers, body, router)
            return BotWebhookResponse(status_code=401)

        async def send_response(
            self,
            channel_id: str,
            response: BotResponse,
            *,
            thread_id: str | None = None,
        ) -> dict[str, Any]:
            _ = (channel_id, response, thread_id)
            return {}

        async def run_dev_loop(self, router: BotRouter, *, stop_event: anyio.Event | None = None) -> None:
            _ = (router, stop_event)

        async def aclose(self) -> None:
            return None

    fake_app = SimpleNamespace(state={})
    router = BotRouter(AgentRuntime())
    AgentServices.register(fake_app, bots=(BrokenBotAdapter(platform, bad_config),), bot_router=router)
    app_target = _register_test_app(monkeypatch, f"vertebra_test_cli_bot_broken_{platform}", fake_app)

    result = runner.invoke(cli, ["doctor", "--project-dir", str(tmp_path), "--app", app_target, "--json"])
    assert result.exit_code != 0
    payload = decode_json(result.output.encode("utf-8"))
    assert payload["ok"] is False
    assert any(issue["check"] == f"bots:{platform}" and issue["severity"] == "error" for issue in payload["issues"])


def test_vtb_run_bots_only_runs_adapters_concurrently_and_closes_on_exit(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb run --bots-only`` runs enabled adapters concurrently, skips HTTP-only bots, and closes on exit."""
    events: list[str] = []
    slack_started = anyio.Event()
    discord_started = anyio.Event()

    class FakeDevAdapter:
        def __init__(self, target_platform: BotPlatform, *, dev_loop: bool) -> None:
            self._platform: BotPlatform = target_platform
            self.dev_loop_supported = dev_loop

        @property
        def platform(self) -> BotPlatform:
            return self._platform

        @property
        def webhook_path(self) -> str:
            return f"/bots/{self._platform}"

        async def verify_request(self, headers: Any, body: bytes) -> bool:
            _ = (headers, body)
            return True

        async def handle_webhook(self, headers: Any, body: bytes, router: BotRouter) -> BotWebhookResponse:
            _ = (headers, body, router)
            return BotWebhookResponse(status_code=200)

        async def send_response(
            self,
            channel_id: str,
            response: BotResponse,
            *,
            thread_id: str | None = None,
        ) -> dict[str, Any]:
            _ = (channel_id, response, thread_id)
            return {}

        async def run_dev_loop(self, router: BotRouter, *, stop_event: anyio.Event | None = None) -> None:
            _ = (router, stop_event)
            events.append(f"start:{self._platform}")
            if self._platform == "slack":
                slack_started.set()
                await discord_started.wait()
            elif self._platform == "discord":
                discord_started.set()
                await slack_started.wait()
            events.append(f"done:{self._platform}")

        async def aclose(self) -> None:
            events.append(f"aclose:{self._platform}")

    slack_dev = FakeDevAdapter("slack", dev_loop=True)
    discord_dev = FakeDevAdapter("discord", dev_loop=True)
    gchat_http = GoogleChatBotAdapter(
        GoogleChatBotConfig(audience="https://example.com/bots/gchat", webhook_path="/bots/gchat")
    )
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None, bots=(slack_dev, discord_dev, gchat_http)))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_dev_mod", app)

    result = runner.invoke(cli, ["run", app_target, "--bots-only"])
    assert result.exit_code == 0, result.output
    assert "Skipping gchat adapter" in result.output
    assert "start:slack" in events
    assert "start:discord" in events
    assert "done:slack" in events
    assert "done:discord" in events
    assert "aclose:slack" in events
    assert "aclose:discord" in events


def test_vtb_run_bots_only_filters_by_bot_platform(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb run --bots-only --bot-platform`` runs only the selected platform adapters."""
    events: list[str] = []

    class PlatformAdapter:
        def __init__(self, target_platform: BotPlatform) -> None:
            self._platform: BotPlatform = target_platform
            self.dev_loop_supported = True

        @property
        def platform(self) -> BotPlatform:
            return self._platform

        @property
        def webhook_path(self) -> str:
            return f"/bots/{self._platform}"

        async def verify_request(self, headers: Any, body: bytes) -> bool:
            _ = (headers, body)
            return True

        async def handle_webhook(self, headers: Any, body: bytes, router: BotRouter) -> BotWebhookResponse:
            _ = (headers, body, router)
            return BotWebhookResponse(status_code=200)

        async def send_response(
            self,
            channel_id: str,
            response: BotResponse,
            *,
            thread_id: str | None = None,
        ) -> dict[str, Any]:
            _ = (channel_id, response, thread_id)
            return {}

        async def run_dev_loop(self, router: BotRouter, *, stop_event: anyio.Event | None = None) -> None:
            _ = (router, stop_event)
            events.append(f"run:{self._platform}")

        async def aclose(self) -> None:
            events.append(f"aclose:{self._platform}")

    app = Vertebra(
        plugins=[AgentPlugin(AgentPluginConfig(mcp=None, bots=(PlatformAdapter("slack"), PlatformAdapter("discord"))))]
    )
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_platform_filter_mod", app)

    result = runner.invoke(cli, ["run", app_target, "--bots-only", "--bot-platform", "slack"])
    assert result.exit_code == 0, result.output
    assert "run:slack" in events
    assert "run:discord" not in events
    assert "aclose:slack" in events

    missing_flag = runner.invoke(cli, ["run", app_target, "--bot-platform", "slack"])
    assert missing_flag.exit_code == 2
    assert "--bots-only" in missing_flag.output


def test_vtb_run_bots_only_handles_keyboard_interrupt_and_closes(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb run --bots-only`` closes adapters cleanly when interrupted via KeyboardInterrupt."""
    closed: list[str] = []

    class InterruptingSlackAdapter(SlackBotAdapter):
        async def run_dev_loop(self, router: BotRouter, *, stop_event: anyio.Event | None = None) -> None:
            _ = (router, stop_event)
            raise KeyboardInterrupt

        async def aclose(self) -> None:
            closed.append("slack")
            await super().aclose()

    slack = InterruptingSlackAdapter(
        SlackBotConfig(
            signing_secret="test-token-placeholder",
            bot_token="test-token-placeholder",
            app_token="test-token-placeholder",
        )
    )
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None, bots=(slack,)))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_interrupt_mod", app)

    result = runner.invoke(cli, ["run", app_target, "--bots-only"])
    assert result.exit_code == 0, result.output
    assert "Bot loop stopped." in result.output
    assert closed
    assert set(closed) == {"slack"}


def test_vtb_run_bots_only_fails_when_only_http_adapters_configured(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb run --bots-only`` exits non-zero with guidance when only HTTP-only bots are configured."""
    gchat = GoogleChatBotAdapter(
        GoogleChatBotConfig(
            audience="https://example.com/bots/gchat",
            webhook_path="/bots/gchat",
        )
    )
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None, bots=(gchat,)))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_http_only_mod", app)

    result = runner.invoke(cli, ["run", app_target, "--bots-only"])
    assert result.exit_code != 0
    assert "No runnable outbound bot adapters found" in result.output


def test_vtb_run_bots_only_converts_taskgroup_bot_error_and_signals_siblings(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb run --bots-only`` converts task-group ``BotError`` into ``CLIError`` and stops siblings."""
    events: list[str] = []

    class FailingSlackAdapter(SlackBotAdapter):
        async def run_dev_loop(self, router: BotRouter, *, stop_event: anyio.Event | None = None) -> None:
            _ = (router, stop_event)
            events.append("fail:start")
            raise BotError("boom inside taskgroup")

        async def aclose(self) -> None:
            events.append("aclose:slack")
            await super().aclose()

    class SiblingDiscordAdapter(DiscordBotAdapter):
        async def run_dev_loop(self, router: BotRouter, *, stop_event: anyio.Event | None = None) -> None:
            _ = router
            events.append("sibling:start")
            if stop_event is not None:
                await stop_event.wait()
                events.append("sibling:stopped")

        async def aclose(self) -> None:
            events.append("aclose:discord")
            await super().aclose()

    slack = FailingSlackAdapter(
        SlackBotConfig(
            signing_secret="test-token-placeholder",
            bot_token="test-token-placeholder",
            app_token="test-token-placeholder",
        )
    )
    discord = SiblingDiscordAdapter(
        DiscordBotConfig(
            application_id="123456",
            public_key="0" * 64,
            bot_token="test-token-placeholder",
        )
    )
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None, bots=(slack, discord)))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_tg_err_mod", app)

    result = runner.invoke(cli, ["run", app_target, "--bots-only"])
    assert result.exit_code != 0
    assert "Bot loop failed: boom inside taskgroup" in result.output
    assert "aclose:slack" in events
    assert "aclose:discord" in events


@pytest.mark.parametrize(
    ("bad_flags", "needs_file"),
    [
        (["--bots-only", "--worker-only"], None),
        (["--bots-only", "--stdio"], None),
        (["--bots-only", "--oneshot-job", "job1"], None),
        (["--bots-only", "--with-workers"], None),
        (["--bots-only", "--workers", "2"], None),
        (["--bots-only", "--zpages"], None),
        (["--bots-only", "--mount", "/sub=pkg:app"], None),
        (["--bots-only", "--tls-cert"], "cert.pem"),
    ],
    ids=[
        "worker-only",
        "stdio",
        "oneshot-job",
        "with-workers",
        "workers",
        "zpages",
        "mount",
        "tls-cert",
    ],
)
def test_vtb_run_bots_only_rejects_conflicting_flags(
    runner: CliRunner,
    tmp_path: Path,
    bad_flags: list[str],
    needs_file: str | None,
) -> None:
    """Verify ``vtb run --bots-only`` rejects mutually exclusive server, stdio, worker, and TLS flags."""
    args = ["run", "demo:app", *bad_flags]
    if needs_file is not None:
        fixture_file = tmp_path / needs_file
        fixture_file.write_text("placeholder", encoding="utf-8")
        args.append(str(fixture_file))
    result = runner.invoke(cli, args)
    assert result.exit_code == 2
    assert "--bots-only" in result.output


@pytest.mark.anyio
@pytest.mark.parametrize("env_value", ["0", "1"], ids=["disabled", "enabled"])
async def test_agent_plugin_start_bot_loops_and_aclose_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
    env_value: str,
) -> None:
    """Verify AgentPlugin.start_bot_loops respects VERTEBRA_BOT_LOOPS and aclose stops and closes adapters."""
    events: list[str] = []
    loop_entered = asyncio.Event()

    class LifecycleAdapter:
        def __init__(self, target_platform: BotPlatform, *, dev_loop: bool) -> None:
            self._platform: BotPlatform = target_platform
            self.dev_loop_supported = dev_loop

        @property
        def platform(self) -> BotPlatform:
            return self._platform

        @property
        def webhook_path(self) -> str:
            return f"/bots/{self._platform}"

        async def verify_request(self, headers: Any, body: bytes) -> bool:
            _ = (headers, body)
            return True

        async def handle_webhook(self, headers: Any, body: bytes, router: BotRouter) -> BotWebhookResponse:
            _ = (headers, body, router)
            return BotWebhookResponse(status_code=200)

        async def send_response(
            self,
            channel_id: str,
            response: BotResponse,
            *,
            thread_id: str | None = None,
        ) -> dict[str, Any]:
            _ = (channel_id, response, thread_id)
            return {}

        async def run_dev_loop(self, router: BotRouter, *, stop_event: anyio.Event | None = None) -> None:
            _ = router
            events.append(f"start:{self._platform}")
            loop_entered.set()
            try:
                if stop_event is not None:
                    await stop_event.wait()
            finally:
                events.append(f"stop:{self._platform}")

        async def aclose(self) -> None:
            events.append(f"aclose:{self._platform}")

    monkeypatch.setenv("VERTEBRA_BOT_LOOPS", env_value)
    slack = LifecycleAdapter("slack", dev_loop=True)
    gchat = LifecycleAdapter("gchat", dev_loop=False)
    plugin = AgentPlugin(AgentPluginConfig(mcp=None, bots=(slack, gchat)))

    await plugin.start_bot_loops()
    if env_value == "0":
        assert plugin._bot_loop_tasks == []
        assert events == []
    else:
        await asyncio.wait_for(loop_entered.wait(), timeout=2.0)
        assert len(plugin._bot_loop_tasks) == 1
        assert "start:slack" in events
        assert "start:gchat" not in events

    await plugin.aclose()
    assert plugin._bot_loop_tasks == []
    assert "aclose:slack" in events
    assert "aclose:gchat" in events
    if env_value == "1":
        assert "stop:slack" in events


@pytest.mark.anyio
async def test_agent_plugin_start_bot_loops_logs_warning_when_websockets_missing(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify missing ``websockets`` dependency in a bot dev loop logs a warning without crashing startup."""

    class MissingWsAdapter:
        dev_loop_supported = True

        @property
        def platform(self) -> BotPlatform:
            return "slack"

        @property
        def webhook_path(self) -> str:
            return "/bots/slack"

        async def verify_request(self, headers: Any, body: bytes) -> bool:
            _ = (headers, body)
            return True

        async def handle_webhook(self, headers: Any, body: bytes, router: BotRouter) -> BotWebhookResponse:
            _ = (headers, body, router)
            return BotWebhookResponse(status_code=200)

        async def send_response(
            self,
            channel_id: str,
            response: BotResponse,
            *,
            thread_id: str | None = None,
        ) -> dict[str, Any]:
            _ = (channel_id, response, thread_id)
            return {}

        async def run_dev_loop(self, router: BotRouter, *, stop_event: anyio.Event | None = None) -> None:
            _ = (router, stop_event)
            raise MissingDependencyError("websockets", extra="bots", install_package="websockets")

        async def aclose(self) -> None:
            return None

    monkeypatch.setenv("VERTEBRA_BOT_LOOPS", "1")
    plugin = AgentPlugin(AgentPluginConfig(mcp=None, bots=(MissingWsAdapter(),)))
    with caplog.at_level(logging.WARNING, logger="vertebra.agent.plugin"):
        await plugin.start_bot_loops()
        assert len(plugin._bot_loop_tasks) == 1
        await asyncio.gather(*plugin._bot_loop_tasks)

    await plugin.aclose()
    assert any("Skipping bot dev loop for slack" in rec.message for rec in caplog.records)


def test_litestar_agent_plugin_registers_bots_mounts_webhooks_and_runs_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Litestar AgentPlugin registers bots/bot_router, serves webhook routes, and triggers lifecycle."""
    lifecycle_events: list[str] = []

    class TrackingSlackAdapter(SlackBotAdapter):
        @property
        def dev_loop_supported(self) -> bool:
            return True

        async def run_dev_loop(self, router: BotRouter, *, stop_event: anyio.Event | None = None) -> None:
            _ = router
            lifecycle_events.append("dev_loop:start")
            try:
                if stop_event is not None:
                    await stop_event.wait()
            finally:
                lifecycle_events.append("dev_loop:stop")

        async def aclose(self) -> None:
            lifecycle_events.append("adapter:aclose")
            await super().aclose()

    slack = TrackingSlackAdapter(
        SlackBotConfig(
            signing_secret="test-token-placeholder",
            bot_token="test-token-placeholder",
            app_token="test-token-placeholder",
            webhook_path="/bots/slack",
        )
    )
    plugin = AgentPlugin(AgentPluginConfig(mcp=None, bots=(slack,)))

    @get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    monkeypatch.setenv("VERTEBRA_BOT_LOOPS", "1")
    litestar_app = Litestar(route_handlers=[health], plugins=[plugin])

    services = AgentServices.from_app(litestar_app)
    assert services is not None
    assert services.bots == (slack,)
    assert services.bot_router is plugin.bot_router
    assert litestar_app.state["agent_bots"] == (slack,)
    assert litestar_app.state["agent_bot_router"] is plugin.bot_router
    assert plugin.start_bot_loops in litestar_app.on_startup
    assert plugin.aclose in litestar_app.on_shutdown

    on_litestar_app_init(
        plugin, SimpleNamespace(on_startup=litestar_app.on_startup, on_shutdown=litestar_app.on_shutdown)
    )
    assert litestar_app.on_startup.count(plugin.start_bot_loops) == 1
    assert litestar_app.on_shutdown.count(plugin.aclose) == 1

    timestamp = str(int(time.time()))
    body = encode_json_bytes({"type": "url_verification", "challenge": "litestar-bot-ok"})
    basestring = b"v0:" + timestamp.encode("ascii") + b":" + body
    signature = "v0=" + hmac.new(b"test-token-placeholder", basestring, hashlib.sha256).hexdigest()

    with TestClient(app=litestar_app) as client:
        resp = client.post(
            "/bots/slack",
            content=body,
            headers={
                "x-slack-signature": signature,
                "x-slack-request-timestamp": timestamp,
                "content-type": "application/json",
            },
        )
        assert resp.status_code == 200
        assert resp.json() == {"challenge": "litestar-bot-ok"}

    assert "dev_loop:start" in lifecycle_events
    assert "dev_loop:stop" in lifecycle_events
    assert "adapter:aclose" in lifecycle_events
