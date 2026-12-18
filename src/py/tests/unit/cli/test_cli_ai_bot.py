"""Unit tests for the ``vtb ai bot`` CLI command group."""

import importlib
import sys
from types import ModuleType, SimpleNamespace
from typing import Any

import anyio
import pytest
from click.testing import CliRunner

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
from vertebra.cli.ai import ai, bot
from vertebra.framework.app import Vertebra
from vertebra.utils.serializers import decode_json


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
        (["ai", "--help"], "bot"),
        (["ai", "bot", "--help"], "dev"),
        (["ai", "bot", "--help"], "inspect"),
        (["ai", "bot", "--help"], "verify"),
    ],
    ids=["ai-lists-bot", "bot-lists-dev", "bot-lists-inspect", "bot-lists-verify"],
)
def test_vtb_ai_bot_help_lists_expected_commands(
    runner: CliRunner,
    args: list[str],
    expected_token: str,
) -> None:
    """Verify ``vtb ai --help`` lists ``bot`` and ``vtb ai bot --help`` lists all subcommands."""
    assert ai.commands["bot"] is bot
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert expected_token in result.output


@pytest.mark.parametrize("as_json", [True, False], ids=["json", "table"])
def test_vtb_ai_bot_inspect_outputs_configured_adapters(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    as_json: bool,
) -> None:
    """Verify ``vtb ai bot inspect`` renders JSON and Rich table metadata for configured bots."""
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

    args = ["ai", "bot", "inspect", "--app", app_target]
    if as_json:
        args.append("--json")
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output

    if as_json:
        payload = decode_json(result.output.encode("utf-8"))
        assert payload == [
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
    else:
        assert "Configured Agent Bots" in result.output
        assert "/bots/slack" in result.output
        assert "/bots/gchat" in result.output
        assert "hmac-sha256" in result.output
        assert "jwks-bearer" in result.output


def test_vtb_ai_bot_inspect_rejects_app_with_zero_bots(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai bot inspect`` exits non-zero when an app configures no chat bots."""
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_empty_mod", app)

    result = runner.invoke(cli, ["ai", "bot", "inspect", "--app", app_target])
    assert result.exit_code != 0
    assert "does not expose any configured chat bots" in result.output


@pytest.mark.parametrize(
    ("platform", "expected_auth_mode"),
    [
        ("slack", "hmac-sha256"),
        ("discord", "ed25519"),
        ("gchat", "jwks-bearer"),
    ],
    ids=["slack", "discord", "gchat"],
)
@pytest.mark.parametrize("as_json", [True, False], ids=["json", "table"])
def test_vtb_ai_bot_verify_dry_run_passes_for_all_platforms(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    platform: str,
    expected_auth_mode: str,
    as_json: bool,
) -> None:
    """Verify ``vtb ai bot verify --dry-run`` exercises signed Slack and fail-closed Discord/GChat checks."""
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

    args = ["ai", "bot", "verify", "--app", app_target, "--platform", platform, "--dry-run"]
    if as_json:
        args.append("--json")
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output

    if as_json:
        payload = decode_json(result.output.encode("utf-8"))
        assert len(payload) == 1
        assert payload[0]["platform"] == platform
        assert payload[0]["auth_mode"] == expected_auth_mode
        assert payload[0]["ok"] is True
    else:
        assert "Bot Verification Results" in result.output
        assert platform in result.output
        assert "ok" in result.output


def test_vtb_ai_bot_verify_fails_when_cryptography_is_missing(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai bot verify --platform discord`` fails cleanly when ``cryptography`` is absent."""
    discord = DiscordBotAdapter(
        DiscordBotConfig(
            application_id="app-1",
            public_key="00" * 32,
            webhook_path="/bots/discord",
        )
    )
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None, bots=(discord,)))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_missing_crypto_mod", app)

    bot_cli_mod = importlib.import_module("vertebra.cli.ai.bot")
    original_import_optional = bot_cli_mod.import_optional

    def fake_import_optional(name: str) -> Any:
        if name.startswith("cryptography"):
            return None
        return original_import_optional(name)

    monkeypatch.setattr(bot_cli_mod, "import_optional", fake_import_optional)

    result = runner.invoke(
        cli, ["ai", "bot", "verify", "--app", app_target, "--platform", "discord", "--dry-run", "--json"]
    )
    assert result.exit_code != 0
    json_part = result.output.split("Error:", 1)[0]
    payload = decode_json(json_part.encode("utf-8"))
    assert payload[0]["platform"] == "discord"
    assert payload[0]["ok"] is False
    assert "cryptography" in payload[0]["detail"]


@pytest.mark.parametrize(
    ("platform", "bad_config"),
    [
        ("slack", SimpleNamespace(signing_secret=" ", bot_token="test-token-placeholder")),
        ("discord", SimpleNamespace(public_key="not-hex")),
        ("gchat", SimpleNamespace(audience=" ", jwks_url="https://example.com/jwks")),
    ],
    ids=["broken-slack-secret", "broken-discord-key", "broken-gchat-audience"],
)
def test_vtb_ai_bot_verify_fails_on_broken_adapter_config(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    platform: BotPlatform,
    bad_config: Any,
) -> None:
    """Verify ``vtb ai bot verify`` exits non-zero when an adapter has invalid credentials or keys."""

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

    result = runner.invoke(cli, ["ai", "bot", "verify", "--app", app_target, "--json"])
    assert result.exit_code != 0
    json_part = result.output.split("Error:", 1)[0]
    payload = decode_json(json_part.encode("utf-8"))
    assert payload[0]["platform"] == platform
    assert payload[0]["ok"] is False


def test_vtb_ai_bot_dev_runs_adapters_concurrently_and_closes_on_exit(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai bot dev`` runs enabled adapters concurrently, skips HTTP-only bots, and closes on exit."""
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

    result = runner.invoke(cli, ["ai", "bot", "dev", "--app", app_target])
    assert result.exit_code == 0, result.output
    assert "Skipping gchat adapter" in result.output
    assert "start:slack" in events
    assert "start:discord" in events
    assert "done:slack" in events
    assert "done:discord" in events
    assert "aclose:slack" in events
    assert "aclose:discord" in events


def test_vtb_ai_bot_dev_handles_keyboard_interrupt_and_closes(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai bot dev`` closes adapters cleanly when interrupted via KeyboardInterrupt."""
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

    result = runner.invoke(cli, ["ai", "bot", "dev", "--app", app_target])
    assert result.exit_code == 0, result.output
    assert "Bot dev loop stopped." in result.output
    assert closed == ["slack"]


def test_vtb_ai_bot_dev_fails_when_only_http_adapters_configured(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai bot dev`` exits non-zero with guidance when only HTTP-only bots are configured."""
    gchat = GoogleChatBotAdapter(
        GoogleChatBotConfig(
            audience="https://example.com/bots/gchat",
            webhook_path="/bots/gchat",
        )
    )
    app = Vertebra(plugins=[AgentPlugin(AgentPluginConfig(mcp=None, bots=(gchat,)))])
    app_target = _register_test_app(monkeypatch, "vertebra_test_cli_bot_http_only_mod", app)

    result = runner.invoke(cli, ["ai", "bot", "dev", "--app", app_target])
    assert result.exit_code != 0
    assert "No runnable dev-loop bot adapters found" in result.output


def test_vtb_ai_bot_dev_converts_taskgroup_bot_error_and_signals_siblings(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai bot dev`` converts task-group ``BotError`` into ``ClickException`` and stops siblings."""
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

    result = runner.invoke(cli, ["ai", "bot", "dev", "--app", app_target])
    assert result.exit_code != 0
    assert "Bot dev loop failed: boom inside taskgroup" in result.output
    assert "aclose:slack" in events
    assert "aclose:discord" in events
