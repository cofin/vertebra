"""Unit tests for the consolidated vtb ai CLI command group."""

import hashlib
import importlib
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import click
import pytest
from click.testing import CliRunner

from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import AgentCard, AgentSkill, Artifact, Message, TaskStatus, TextPart
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.core.schema import tool as mcp_tool
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import FilesystemSkillSource, SkillCatalog
from vertebra.agent.mcp.stdio_bridge import run_stdio_http_bridge
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.services import AgentServices
from vertebra.cli import cli
from vertebra.cli.ai import (
    ModelBundleManifest,
    ai,
    bridge,
    call,
    export,
    inspect,
    install,
    models,
    send,
)
from vertebra.cli.ai._helpers import (
    fetch_remote_json,
    http_json_request,
    redact_url,
)
from vertebra.framework.app import Vertebra
from vertebra.framework.queues import QueueConfig, QueuePlugin
from vertebra.utils.concurrency import run_async
from vertebra.utils.http_client import HttpClientError
from vertebra.utils.serializers import decode_json, encode_json_bytes


@pytest.fixture
def runner() -> CliRunner:
    """Return a Click CLI test runner."""
    return CliRunner()


def test_vtb_ai_help_and_mcp_removed_from_root(runner: CliRunner) -> None:
    """Verify vtb ai lists consolidated commands without legacy sub-groups and top-level vtb mcp is removed."""
    root_help = runner.invoke(cli, ["--help"])
    assert root_help.exit_code == 0, root_help.output
    assert "ai" in root_help.output
    assert "mcp" not in cli.commands

    ai_help = runner.invoke(cli, ["ai", "--help"])
    assert ai_help.exit_code == 0, ai_help.output
    for expected_cmd in ("inspect", "call", "send", "bridge", "install", "export", "models"):
        assert expected_cmd in ai.commands
        assert expected_cmd in ai_help.output
    for legacy_cmd in ("mcp", "a2a", "acp", "bot"):
        assert legacy_cmd not in ai.commands
    assert "workers" not in cli.commands


@pytest.mark.parametrize(
    ("args", "subcmd"),
    [
        (["ai", "models", "--help"], "list"),
        (["ai", "models", "--help"], "pull"),
        (["ai", "models", "--help"], "stage"),
        (["ai", "models", "--help"], "warm"),
        (["ai", "inspect", "--help"], "--only"),
        (["ai", "inspect", "--help"], "--url"),
        (["ai", "inspect", "--help"], "--protocol"),
        (["ai", "call", "--help"], "--args"),
        (["ai", "send", "--help"], "--tenant"),
        (["ai", "send", "--help"], "--cwd"),
        (["ai", "install", "--help"], "--host"),
        (["ai", "export", "--help"], "--target"),
        (["ai", "bridge", "--help"], "--audience"),
    ],
    ids=[
        "models-list",
        "models-pull",
        "models-stage",
        "models-warm",
        "inspect-only",
        "inspect-url",
        "inspect-protocol",
        "call-args",
        "send-tenant",
        "send-cwd",
        "install-host",
        "export-target",
        "bridge-audience",
    ],
)
def test_vtb_ai_subcommand_help_lists_expected_command(runner: CliRunner, args: list[str], subcmd: str) -> None:
    """Verify vtb ai subcommand --help outputs list each expected command or option."""
    help_result = runner.invoke(cli, args)
    assert help_result.exit_code == 0, help_result.output
    assert subcmd in help_result.output


def test_vtb_ai_models_list_json_and_provider_filter(runner: CliRunner, tmp_path: Path) -> None:
    """Verify vtb ai models list --json outputs the built-in ModelSpec catalog and provider filter."""
    result = runner.invoke(cli, ["ai", "models", "list", "--json", "--cache-dir", str(tmp_path)])
    assert result.exit_code == 0, result.output
    entries = decode_json(result.output.encode("utf-8"))
    assert isinstance(entries, list)

    gemma_only = runner.invoke(
        cli,
        ["ai", "models", "list", "--provider", "gemma", "--json", "--cache-dir", str(tmp_path)],
    )
    assert gemma_only.exit_code == 0, gemma_only.output
    gemma_entries = decode_json(gemma_only.output.encode("utf-8"))
    assert {item["name"] for item in gemma_entries} == {"embeddinggemma-2-270m", "embeddinggemma-300m"}


@pytest.mark.parametrize(
    "expected_model",
    [
        "gemini-embedding-001",
        "gemini-embedding-2",
        "text-embedding-005",
        "embeddinggemma-2-270m",
        "embeddinggemma-300m",
        "BAAI/bge-small-en-v1.5",
        "nomic-ai/nomic-embed-text-v1.5",
        "minishlab/potion-base-8M",
    ],
    ids=[
        "gemini-embedding-001",
        "gemini-embedding-2",
        "text-embedding-005",
        "embeddinggemma-2-270m",
        "embeddinggemma-300m",
        "bge-small-en-v1.5",
        "nomic-embed-text-v1.5",
        "potion-base-8M",
    ],
)
def test_vtb_ai_models_list_includes_builtin_model(runner: CliRunner, tmp_path: Path, expected_model: str) -> None:
    """Verify vtb ai models list --json includes each built-in ModelSpec entry."""
    result = runner.invoke(cli, ["ai", "models", "list", "--json", "--cache-dir", str(tmp_path)])
    assert result.exit_code == 0, result.output
    entries = decode_json(result.output.encode("utf-8"))
    assert isinstance(entries, list)
    names = {item["name"] for item in entries}
    assert expected_model in names


def test_vtb_ai_models_pull_stage_and_warm_shm_roundtrip(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify vtb ai models pull, stage, and warm --shm verify SHA-256 digests and populate /dev/shm."""
    mirror_dir = tmp_path / "mirror"
    (mirror_dir / "onnx").mkdir(parents=True)
    tok_bytes = b'{"version":"1.0","model":{"vocab":{"hello":1}}}'
    onnx_bytes = b"ONNX-QUANTIZED-WEIGHTS-PAYLOAD-270M"
    (mirror_dir / "tokenizer.json").write_bytes(tok_bytes)
    (mirror_dir / "onnx" / "model_quantized.onnx").write_bytes(onnx_bytes)

    cache_dir = tmp_path / "cache"
    staging_dir = tmp_path / "staging"
    shm_dir = tmp_path / "shm"
    shm_dir.mkdir(parents=True)
    monkeypatch.setenv("VERTEBRA_SHM_DIR", str(shm_dir))

    pull_res = runner.invoke(
        cli,
        [
            "ai",
            "models",
            "pull",
            "embeddinggemma-2-270m",
            "--quant",
            "int8",
            "--cache-dir",
            str(cache_dir),
            "--source",
            mirror_dir.as_uri(),
        ],
    )
    assert pull_res.exit_code == 0, pull_res.output
    local_manifest_path = cache_dir / "embeddinggemma-2-270m" / "manifest.json"
    assert local_manifest_path.is_file()
    manifest = decode_json(local_manifest_path.read_bytes(), type=ModelBundleManifest)
    assert manifest.model == "embeddinggemma-2-270m"
    assert manifest.quantization == "int8"
    assert len(manifest.files) == 2
    by_path = {entry.path: entry for entry in manifest.files}
    assert by_path["tokenizer.json"].sha256 == hashlib.sha256(tok_bytes).hexdigest()
    assert by_path["onnx/model_quantized.onnx"].sha256 == hashlib.sha256(onnx_bytes).hexdigest()

    stage_res = runner.invoke(
        cli,
        [
            "ai",
            "models",
            "stage",
            "embeddinggemma-2-270m",
            "--to",
            staging_dir.as_uri(),
            "--quant",
            "int8",
            "--cache-dir",
            str(cache_dir),
        ],
    )
    assert stage_res.exit_code == 0, stage_res.output
    assert (staging_dir / "manifest.json").is_file()
    assert (staging_dir / "onnx" / "model_quantized.onnx").read_bytes() == onnx_bytes

    warm_cache_dir = tmp_path / "warm_cache"
    warm_res = runner.invoke(
        cli,
        [
            "ai",
            "models",
            "warm",
            "embeddinggemma-2-270m",
            "--from",
            staging_dir.as_uri(),
            "--shm",
            "--cache-dir",
            str(warm_cache_dir),
        ],
    )
    assert warm_res.exit_code == 0, warm_res.output
    shm_model_dir = shm_dir / "vtb-model-embeddinggemma-2-270m"
    assert (shm_model_dir / "manifest.json").is_file()
    assert (shm_model_dir / "onnx" / "model_quantized.onnx").read_bytes() == onnx_bytes

    list_res = runner.invoke(
        cli,
        [
            "ai",
            "models",
            "list",
            "--provider",
            "gemma",
            "--json",
            "--cache-dir",
            str(warm_cache_dir),
        ],
    )
    assert list_res.exit_code == 0, list_res.output
    listed = {item["name"]: item for item in decode_json(list_res.output.encode("utf-8"))}
    assert listed["embeddinggemma-2-270m"]["cached"] is True
    assert listed["embeddinggemma-2-270m"]["shm_warmed"] is True


def test_vtb_ai_models_warm_rejects_corrupted_sha256(
    runner: CliRunner,
    tmp_path: Path,
) -> None:
    """Verify vtb ai models warm fails when a staged artifact violates its manifest SHA-256 digest."""
    staging_dir = tmp_path / "corrupt_staging"
    staging_dir.mkdir(parents=True)
    bad_manifest = (
        '{"model":"minishlab/potion-base-8M","provider":"static","quantization":"fp32","dimensions":256,'
        '"files":[{"path":"tokenizer.json","size":5,"sha256":"0000000000000000000000000000000000000000000000000000000000000000"}]}'
    )
    (staging_dir / "manifest.json").write_text(bad_manifest, encoding="utf-8")
    (staging_dir / "tokenizer.json").write_bytes(b"hello")

    res = runner.invoke(
        cli,
        [
            "ai",
            "models",
            "warm",
            "minishlab/potion-base-8M",
            "--from",
            staging_dir.as_uri(),
            "--cache-dir",
            str(tmp_path / "cache"),
        ],
    )
    assert res.exit_code != 0
    assert "sha-256" in res.output.lower() or "digest" in res.output.lower()


def test_vtb_ai_bridge_and_run_stdio_commands(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify vtb ai bridge and vtb run --stdio invoke the unified stdio entrypoints."""
    assert ai.commands["models"] is models
    assert ai.commands["inspect"] is inspect
    assert ai.commands["call"] is call
    assert ai.commands["send"] is send
    assert ai.commands["install"] is install
    assert ai.commands["export"] is export
    assert ai.commands["bridge"] is bridge

    headers = mcp_request_headers(b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search"}}')
    assert headers["Mcp-Method"] == "tools/call"
    assert headers["Mcp-Name"] == "search"
    assert callable(run_stdio_http_bridge)

    bridge_calls: dict[str, Any] = {}

    def fake_bridge(
        *,
        url: str,
        bearer_token: str | None,
        audience: str | None = None,
        timeout_s: float = 30.0,
    ) -> int:
        bridge_calls["url"] = url
        bridge_calls["bearer_token"] = bearer_token
        bridge_calls["audience"] = audience
        bridge_calls["timeout_s"] = timeout_s
        return 0

    monkeypatch.setattr(importlib.import_module("vertebra.cli.ai.commands"), "run_stdio_bridge", fake_bridge)
    res_bridge = runner.invoke(
        cli,
        [
            "ai",
            "bridge",
            "http://127.0.0.1:8000/mcp",
            "--token",
            "tok-123",
            "--timeout",
            "12",
        ],
    )
    assert res_bridge.exit_code == 0, res_bridge.output
    assert bridge_calls == {
        "url": "http://127.0.0.1:8000/mcp",
        "bearer_token": "tok-123",
        "audience": None,
        "timeout_s": 12.0,
    }

    app_core = MCPCore(config=MCPConfig(server_name="test-mcp"))
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="test-mcp")))
    plugin.mcp_service = app_core
    serve_mod = ModuleType("vertebra_test_ai_serve_app")
    serve_mod.__dict__["app"] = Vertebra(plugins=[plugin])
    monkeypatch.setitem(sys.modules, serve_mod.__name__, serve_mod)

    serve_called: list[MCPCore] = []

    async def fake_stdio_server(svc: MCPCore, **_kwargs: Any) -> int:
        serve_called.append(svc)
        return 0

    monkeypatch.setattr("vertebra.agent.mcp.stdio.run_stdio_server", fake_stdio_server)
    res_serve = runner.invoke(
        cli,
        ["run", f"{serve_mod.__name__}:app", "--stdio"],
        input='{"jsonrpc":"2.0","id":1,"method":"tools/list"}\n',
    )
    assert res_serve.exit_code == 0, res_serve.output
    assert serve_called == [app_core]


def test_vtb_ai_a2a_local_card_and_send(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai inspect --only a2a`` and ``vtb ai send`` against a local A2AService app."""

    async def echo_executor(
        message: Message,
        context_id: str | None,
        task_id: str,
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        _ = (context_id, task_id)
        incoming = "".join(part.text for part in message.parts if isinstance(part, TextPart))
        return (
            TaskStatus(state="completed"),
            (Artifact(artifact_id="art-1", parts=(TextPart(text=f"echo:{incoming}"),)),),
        )

    card = AgentCard(
        name="Ops Agent",
        description="Handles operations tasks",
        version="1.2",
        skills=(AgentSkill(id="status", name="Status Check", description="Checks service health"),),
    )
    service = A2AService(config=A2AConfig(agent_card=card, base_url="https://ops.example.com"), executor=echo_executor)
    plugin = AgentPlugin(AgentPluginConfig(a2a=service.config))
    plugin.a2a_service = service
    app = Vertebra(plugins=[plugin])

    services = AgentServices.from_app(app)
    assert services is not None
    assert services.a2a is service
    assert AgentServices.from_app(services) is services
    assert AgentServices.from_app(None) is None

    mod_name = "vertebra_test_ai_a2a_local_mod"
    a2a_mod = ModuleType(mod_name)
    a2a_mod.__dict__["app"] = app
    monkeypatch.setitem(sys.modules, mod_name, a2a_mod)

    card_res = runner.invoke(cli, ["ai", "inspect", "--only", "a2a", "--app", f"{mod_name}:app"])
    assert card_res.exit_code == 0, card_res.output
    assert "Ops Agent (v1.2)" in card_res.output
    assert "status (Status Check)" in card_res.output

    card_json = runner.invoke(cli, ["ai", "inspect", "--only", "a2a", "--app", f"{mod_name}:app", "--json"])
    assert card_json.exit_code == 0, card_json.output
    decoded_card = decode_json(card_json.output.encode("utf-8"))
    assert decoded_card["a2a"]["name"] == "Ops Agent"
    assert decoded_card["a2a"]["skills"][0]["id"] == "status"

    send_res = runner.invoke(
        cli,
        ["ai", "send", "ping", "--app", f"{mod_name}:app", "--context-id", "ctx-1", "--skill-id", "status"],
    )
    assert send_res.exit_code == 0, send_res.output
    assert "completed" in send_res.output
    assert "echo:ping" in send_res.output

    send_json = runner.invoke(
        cli,
        ["ai", "send", "ping", "--app", f"{mod_name}:app", "--tenant", "acme", "--json"],
    )
    assert send_json.exit_code == 0, send_json.output
    decoded_task = decode_json(send_json.output.encode("utf-8"))
    assert decoded_task["status"]["state"] == "completed"

    cwd_rejected = runner.invoke(
        cli,
        ["ai", "send", "ping", "--app", f"{mod_name}:app", "--cwd", "/tmp"],
    )
    assert cwd_rejected.exit_code == 2
    assert "--cwd" in cwd_rejected.output


def test_vtb_ai_a2a_remote_card_and_send(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai inspect --only a2a --url`` and ``vtb ai send --url`` build proper A2A 1.0 HTTP requests."""
    requests_log: list[dict[str, Any]] = []

    class FakeHttpResponse:
        def __init__(self, payload: dict[str, Any]) -> None:
            self.content = encode_json_bytes(payload)

        def raise_for_status(self) -> None:
            return None

    class FakeAsyncHttpClient:
        def __init__(self, *, follow_redirects: bool = False) -> None:
            self.follow_redirects = follow_redirects

        async def request(
            self,
            method: str,
            url: str,
            *,
            headers: dict[str, str] | None = None,
            body: bytes | None = None,
            timeout_s: float | None = None,
        ) -> FakeHttpResponse:
            requests_log.append(
                {
                    "method": method,
                    "url": url,
                    "headers": dict(headers or {}),
                    "body": decode_json(body) if body else None,
                    "timeout_s": timeout_s,
                }
            )
            if method == "GET":
                return FakeHttpResponse({"name": "Remote Agent", "version": "2.0", "skills": []})
            return FakeHttpResponse(
                {
                    "jsonrpc": "2.0",
                    "id": "1",
                    "result": {
                        "task": {
                            "id": "task-99",
                            "status": {"state": "TASK_STATE_COMPLETED"},
                            "artifacts": [{"artifactId": "a1", "parts": [{"text": "remote-reply"}]}],
                        }
                    },
                }
            )

        def close(self) -> None:
            return None

    monkeypatch.setattr(importlib.import_module("vertebra.cli.ai.inspect"), "AsyncHttpClient", FakeAsyncHttpClient)
    monkeypatch.setattr(importlib.import_module("vertebra.cli.ai.send"), "AsyncHttpClient", FakeAsyncHttpClient)

    card_res = runner.invoke(cli, ["ai", "inspect", "--only", "a2a", "--url", "https://agent.example.com"])
    assert card_res.exit_code == 0, card_res.output
    assert "Remote Agent (v2.0)" in card_res.output
    assert requests_log[0]["url"] == "https://agent.example.com/.well-known/agent-card.json"

    direct_res = runner.invoke(
        cli,
        ["ai", "inspect", "--url", "https://agent.example.com/custom-card.json", "--json"],
    )
    assert direct_res.exit_code == 0, direct_res.output
    assert requests_log[1]["url"] == "https://agent.example.com/custom-card.json"
    assert decode_json(direct_res.output.encode("utf-8"))["a2a"]["name"] == "Remote Agent"

    send_res = runner.invoke(
        cli,
        [
            "ai",
            "send",
            "deploy",
            "--url",
            "https://agent.example.com/a2a",
            "--tenant",
            "acme",
            "--token",
            "test-token-placeholder",
            "--context-id",
            "ctx-7",
            "--skill-id",
            "ops",
            "--timeout",
            "15",
        ],
    )
    assert send_res.exit_code == 0, send_res.output
    assert "Task task-99: TASK_STATE_COMPLETED" in send_res.output
    assert "remote-reply" in send_res.output
    send_req = requests_log[2]
    assert send_req["method"] == "POST"
    assert send_req["url"] == "https://agent.example.com/a2a"
    assert send_req["headers"]["A2A-Version"] == "1.0"
    assert send_req["headers"]["X-A2A-Tenant"] == "acme"
    assert send_req["headers"]["Authorization"] == "Bearer test-token-placeholder"
    assert send_req["body"]["method"] == "SendMessage"
    assert send_req["body"]["params"]["tenant"] == "acme"
    assert send_req["body"]["params"]["message"]["role"] == "ROLE_USER"
    assert send_req["body"]["params"]["message"]["contextId"] == "ctx-7"
    assert send_req["body"]["params"]["message"]["metadata"] == {"skill_id": "ops"}

    cwd_rejected = runner.invoke(
        cli,
        ["ai", "send", "deploy", "--url", "https://agent.example.com/a2a", "--cwd", "/tmp"],
    )
    assert cwd_rejected.exit_code == 2
    assert "--cwd" in cwd_rejected.output

    conflict = runner.invoke(
        cli,
        ["ai", "inspect", "--only", "a2a", "--url", "https://agent.example.com", "--app", "pkg:app"],
    )
    assert conflict.exit_code != 0


def test_vtb_ai_inspect_mcp_awaits_async_litestar_mcp_catalog(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai inspect --only mcp`` awaits async litestar-mcp 0.22.0 SkillCatalog.list_skills()."""

    class AsyncSkillCatalog:
        async def list_skills(self) -> list[Any]:
            return [SimpleNamespace(name="async-ops", description="Async skill guide", files=("SKILL.md",))]

    litestar_plugin = type("LitestarMCP", (), {"skill_catalog": AsyncSkillCatalog()})()
    type(litestar_plugin).__module__ = "litestar_mcp.plugin"
    fake_app = SimpleNamespace(state={"litestar_mcp_plugin": litestar_plugin}, plugins=(litestar_plugin,))

    mod_name = "vertebra_test_litestar_async_skills_mod"
    fake_mod = ModuleType(mod_name)
    fake_mod.__dict__["app"] = fake_app
    monkeypatch.setitem(sys.modules, mod_name, fake_mod)

    res = runner.invoke(cli, ["ai", "inspect", "--only", "mcp", "--app", f"{mod_name}:app", "--json"])
    assert res.exit_code == 0, res.output
    inspected = decode_json(res.output.encode("utf-8"))
    assert inspected["mcp"]["skills"] == [
        {"name": "async-ops", "description": "Async skill guide", "files": ["SKILL.md"]}
    ]


def test_a2a_http_errors_redact_url_userinfo_query_and_fragment(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify http_json_request, fetch_remote_json, and CLI inspect/send strip credentials and query params."""
    sensitive_url = "https://user:secret@host.test/a2a?token=xyz#frag"
    assert redact_url(sensitive_url) == "https://host.test/a2a"

    class NonObjectHttpResponse:
        content = b"[]"

        def raise_for_status(self) -> None:
            return None

    class NonObjectClient:
        def __init__(self, *, follow_redirects: bool = False) -> None:
            self.follow_redirects = follow_redirects

        async def request(self, *_args: Any, **_kwargs: Any) -> NonObjectHttpResponse:
            return NonObjectHttpResponse()

        def close(self) -> None:
            return None

    async def _call_http() -> dict[str, Any]:
        return await http_json_request("POST", sensitive_url, headers={}, client_cls=cast("Any", NonObjectClient))

    with pytest.raises(ValueError) as val_exc:
        run_async(_call_http())
    val_msg = str(val_exc.value)
    assert "https://host.test/a2a" in val_msg
    assert "secret" not in val_msg
    assert "token=xyz" not in val_msg

    class FailingClient:
        def __init__(self, *, follow_redirects: bool = False) -> None:
            self.follow_redirects = follow_redirects

        async def request(self, *_args: Any, **_kwargs: Any) -> Any:
            raise HttpClientError("connection refused")

        def close(self) -> None:
            return None

    with pytest.raises(click.ClickException) as click_exc:
        fetch_remote_json("POST", sensitive_url, headers={}, client_cls=cast("Any", FailingClient))
    click_msg = str(click_exc.value)
    assert "https://host.test/a2a" in click_msg
    assert "secret" not in click_msg
    assert "token=xyz" not in click_msg

    monkeypatch.setattr(importlib.import_module("vertebra.cli.ai.inspect"), "AsyncHttpClient", FailingClient)
    inspect_fail = runner.invoke(cli, ["ai", "inspect", "--only", "a2a", "--url", sensitive_url])
    assert inspect_fail.exit_code != 0
    assert "https://host.test/a2a" in inspect_fail.output
    assert "secret" not in inspect_fail.output
    assert "token=xyz" not in inspect_fail.output

    monkeypatch.setattr(importlib.import_module("vertebra.cli.ai.send"), "AsyncHttpClient", FailingClient)
    send_fail = runner.invoke(cli, ["ai", "send", "hi", "--url", sensitive_url])
    assert send_fail.exit_code != 0
    assert "https://host.test/a2a" in send_fail.output
    assert "secret" not in send_fail.output
    assert "token=xyz" not in send_fail.output


@pytest.mark.parametrize(
    "removed_args",
    [
        ["workers", "run"],
        ["queues", "run"],
        ["ai", "mcp"],
        ["ai", "a2a"],
        ["ai", "acp"],
        ["ai", "bot"],
    ],
    ids=["workers-run", "queues-run", "ai-mcp", "ai-a2a", "ai-acp", "ai-bot"],
)
def test_removed_cli_commands_report_no_such_command(
    runner: CliRunner,
    monkeypatch: pytest.MonkeyPatch,
    removed_args: list[str],
) -> None:
    """Removed legacy worker and AI subgroup commands fail with Click 'No such command' and no aliases."""
    monkeypatch.delenv("VERTEBRA_APP", raising=False)
    monkeypatch.delenv("LITESTAR_APP", raising=False)
    result = runner.invoke(cli, removed_args)
    assert result.exit_code == 2
    assert "No such command" in result.output


def test_app_options_precedence_across_commands(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Command --app overrides root --app, VERTEBRA_APP, and [tool.vertebra].app across CLI groups."""

    @mcp_tool(name="cmd_only_tool")
    def cmd_only_tool() -> str:
        return "cmd"

    @mcp_tool(name="root_only_tool")
    def root_only_tool() -> str:
        return "root"

    cmd_app = Vertebra(
        plugins=[
            AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="cmd-app")), tools=[cmd_only_tool]),
            QueuePlugin(QueueConfig(backend_url="memory://"), auto_register_tasks=False),
        ]
    )
    root_app = Vertebra(
        plugins=[
            AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="root-app")), tools=[root_only_tool]),
            QueuePlugin(QueueConfig(backend_url="memory://"), auto_register_tasks=False),
        ]
    )
    mod = ModuleType("vertebra_test_app_precedence_mod")
    mod.__dict__["cmd_app"] = cmd_app
    mod.__dict__["root_app"] = root_app
    monkeypatch.setitem(sys.modules, mod.__name__, mod)

    (tmp_path / "pyproject.toml").write_text(
        f'[tool.vertebra]\napp = "{mod.__name__}:root_app"\n',
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("VERTEBRA_APP", f"{mod.__name__}:root_app")

    ai_res = runner.invoke(
        cli,
        [
            "--app",
            f"{mod.__name__}:root_app",
            "ai",
            "inspect",
            "--only",
            "mcp",
            "--app",
            f"{mod.__name__}:cmd_app",
            "--json",
        ],
    )
    assert ai_res.exit_code == 0, ai_res.output
    tools = decode_json(ai_res.output.encode("utf-8"))["mcp"]["tools"]
    assert [item["name"] for item in tools] == ["cmd_only_tool"]

    info_res = runner.invoke(
        cli,
        ["--app", f"{mod.__name__}:root_app", "info", "--app", f"{mod.__name__}:cmd_app", "--json"],
    )
    assert info_res.exit_code == 0, info_res.output
    assert decode_json(info_res.output.encode("utf-8"))["app_path"] == f"{mod.__name__}:cmd_app"

    queues_res = runner.invoke(
        cli,
        ["--app", f"{mod.__name__}:root_app", "queues", "status", "--app", f"{mod.__name__}:cmd_app", "--json"],
    )
    assert queues_res.exit_code == 0, queues_res.output

    sec_res = runner.invoke(
        cli,
        ["--app", f"{mod.__name__}:root_app", "routes", "--security", "--app", f"{mod.__name__}:cmd_app", "--json"],
    )
    assert sec_res.exit_code == 0, sec_res.output


@pytest.mark.parametrize(
    "bad_path",
    [
        "../evil.txt",
        "/tmp/evil.txt",
        "nested/../../evil.txt",
        "sub\\evil.txt",
        "bad\x00.txt",
    ],
    ids=["parent-rel", "absolute", "nested-parent", "backslash", "nul-byte"],
)
def test_vtb_ai_models_pull_rejects_path_traversal_manifest_entries(
    runner: CliRunner,
    tmp_path: Path,
    bad_path: str,
) -> None:
    """Remote manifest entries escaping target_dir fail with ClickException and write zero files outside target_dir."""
    staging_dir = tmp_path / "malicious_staging"
    staging_dir.mkdir(parents=True)
    payload = b"pwned"
    digest = hashlib.sha256(payload).hexdigest()
    manifest_bytes = encode_json_bytes(
        {
            "model": "minishlab/potion-base-8M",
            "provider": "static",
            "quantization": "fp32",
            "dimensions": 256,
            "files": [{"path": bad_path, "size": len(payload), "sha256": digest}],
        }
    )
    (staging_dir / "manifest.json").write_bytes(manifest_bytes)
    cache_dir = tmp_path / "cache"
    escaped_file = cache_dir / "evil.txt"

    res = runner.invoke(
        cli,
        [
            "ai",
            "models",
            "pull",
            "minishlab/potion-base-8M",
            "--source",
            staging_dir.as_uri(),
            "--cache-dir",
            str(cache_dir),
        ],
    )
    assert res.exit_code != 0
    assert not escaped_file.exists()
    assert not (tmp_path / "evil.txt").exists()


def test_ai_install_atomic_write_preserves_existing_config_on_crash(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai install`` leaves existing host config intact and cleans up temp files on write crash."""
    cfg_path = tmp_path / "mcp.json"
    original = '{"mcpServers": {"existing": {"command": "echo"}}}\n'
    cfg_path.write_text(original, encoding="utf-8")

    def _fail_replace(_self: Path, _target: Any) -> Path:
        msg = "simulated crash"
        raise OSError(msg)

    monkeypatch.setattr(Path, "replace", _fail_replace)
    res = runner.invoke(
        cli,
        [
            "ai",
            "install",
            "--host",
            "cursor",
            "--name",
            "demo",
            "--command",
            "vtb run app:app --stdio",
            "--config-path",
            str(cfg_path),
        ],
    )
    assert res.exit_code != 0
    assert cfg_path.read_text(encoding="utf-8") == original
    assert list(tmp_path.glob("*.tmp")) == []


def _write_test_skill(root: Path, slug: str, description: str) -> None:
    skill_dir = root / slug
    skill_dir.mkdir(parents=True, exist_ok=True)
    (skill_dir / "SKILL.md").write_text(
        f"---\nname: {slug}\ndescription: {description}\n---\n\n# {slug}\n\nInstructions for {slug}.\n",
        encoding="utf-8",
    )


def _build_skills_target(kind: str, catalog: SkillCatalog) -> Any:
    if kind == "catalog":
        return catalog
    if kind == "mcp":
        plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="skills-export-test")))
        plugin.mcp_service = MCPCore(config=MCPConfig(server_name="skills-export-test"), skill_catalog=catalog)
        return Vertebra(plugins=[plugin])
    app = Vertebra()
    app.state["skill_catalog"] = catalog
    return app


@pytest.mark.parametrize(
    "source_kind",
    ["catalog", "mcp", "state"],
    ids=["direct-catalog", "mcp-core", "app-state"],
)
def test_vtb_ai_export_skills_discovery_and_json(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_kind: str,
) -> None:
    """Verify ``vtb ai export --target skills`` discovers catalogs across direct, MCP, and app.state targets."""
    skills_root = tmp_path / "skills"
    _write_test_skill(skills_root, "alpha-skill", "Alpha helper")
    _write_test_skill(skills_root, "beta-skill", "Beta helper")
    _write_test_skill(skills_root, "skip-one", "Excluded one")
    _write_test_skill(skills_root, "skip-two", "Excluded two")
    catalog = SkillCatalog(sources=(FilesystemSkillSource([skills_root]),))

    mod_name = f"vertebra_test_ai_export_skills_{source_kind}"
    mod = ModuleType(mod_name)
    mod.__dict__["app"] = _build_skills_target(source_kind, catalog)
    monkeypatch.setitem(sys.modules, mod_name, mod)

    out_dir = tmp_path / "exports"
    res = runner.invoke(
        cli,
        [
            "ai",
            "export",
            f"{mod_name}:app",
            "--target",
            "skills",
            "--out",
            str(out_dir),
            "--exclude-skill",
            "skip-one",
            "--exclude-skill",
            "skip-two",
            "--json",
        ],
    )
    assert res.exit_code == 0, res.output
    payload = decode_json(res.output)
    assert payload["output_dir"] == str(out_dir)
    assert payload["excluded"] == ["skip-one", "skip-two"]
    assert [entry["name"] for entry in payload["skills"]] == ["alpha-skill", "beta-skill"]
    for entry in payload["skills"]:
        archive_path = Path(entry["path"])
        assert archive_path.is_file()
        assert archive_path.parent == out_dir
        assert archive_path.name == f"{entry['name']}.zip"
        assert entry["archive_bytes"] == len(archive_path.read_bytes())

    no_force = runner.invoke(
        cli,
        [
            "ai",
            "export",
            f"{mod_name}:app",
            "--target",
            "skills",
            "--out",
            str(out_dir),
            "--exclude-skill",
            "skip-one",
            "--exclude-skill",
            "skip-two",
        ],
    )
    assert no_force.exit_code != 0

    forced = runner.invoke(
        cli,
        [
            "ai",
            "export",
            f"{mod_name}:app",
            "--target",
            "skills",
            "--out",
            str(out_dir),
            "--exclude-skill",
            "skip-one",
            "--exclude-skill",
            "skip-two",
            "--force",
        ],
    )
    assert forced.exit_code == 0, forced.output
    assert f"Exported 2 skill archive(s) to {out_dir}" in forced.output


@pytest.mark.parametrize(
    ("args", "expected_message"),
    [
        (
            ["--target", "aistudio", "--exclude-skill", "skip-one", "--out", "out"],
            "--exclude-skill is only supported with --target skills.",
        ),
        (
            ["--target", "skills", "--out", "bundle.zip"],
            "--target skills writes one <name>.zip per skill into a directory; pass a directory path to --out.",
        ),
    ],
    ids=["exclude-with-aistudio", "zip-out-with-skills"],
)
def test_vtb_ai_export_skills_rejects_invalid_flags(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    args: list[str],
    expected_message: str,
) -> None:
    """Verify invalid flag combinations for ``vtb ai export --target skills`` fail with clear usage errors."""
    skills_root = tmp_path / "skills"
    _write_test_skill(skills_root, "alpha-skill", "Alpha helper")
    mod_name = "vertebra_test_ai_export_skills_invalid"
    mod = ModuleType(mod_name)
    mod.__dict__["app"] = SkillCatalog(sources=(FilesystemSkillSource([skills_root]),))
    monkeypatch.setitem(sys.modules, mod_name, mod)

    res = runner.invoke(cli, ["ai", "export", f"{mod_name}:app", *args])
    assert res.exit_code != 0
    assert expected_message in res.output


def test_vtb_ai_export_skills_errors_without_catalog_or_file_out(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb ai export --target skills`` reports missing catalogs and non-directory outputs cleanly."""
    empty_mod = "vertebra_test_ai_export_no_catalog"
    mod = ModuleType(empty_mod)
    mod.__dict__["app"] = Vertebra()
    monkeypatch.setitem(sys.modules, empty_mod, mod)

    missing_res = runner.invoke(
        cli,
        ["ai", "export", f"{empty_mod}:app", "--target", "skills", "--out", str(tmp_path / "out")],
    )
    assert missing_res.exit_code != 0
    assert "No MCP SkillCatalog is configured on this application." in missing_res.output

    skills_root = tmp_path / "skills"
    _write_test_skill(skills_root, "alpha-skill", "Alpha helper")
    catalog_mod = "vertebra_test_ai_export_file_out"
    mod_with_catalog = ModuleType(catalog_mod)
    mod_with_catalog.__dict__["app"] = SkillCatalog(sources=(FilesystemSkillSource([skills_root]),))
    monkeypatch.setitem(sys.modules, catalog_mod, mod_with_catalog)

    existing_file = tmp_path / "not-a-dir"
    existing_file.write_text("occupied", encoding="utf-8")
    file_out_res = runner.invoke(
        cli,
        ["ai", "export", f"{catalog_mod}:app", "--target", "skills", "--out", str(existing_file)],
    )
    assert file_out_res.exit_code != 0
    assert "not a directory" in file_out_res.output
