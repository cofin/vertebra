"""Consolidated vtb ai CLI group for embedding models (vtb ai models), MCP (vtb ai mcp), and A2A (vtb ai a2a)."""

from __future__ import annotations

import hashlib
import inspect
import mmap
import os
import re
import sys
from collections.abc import Awaitable, Mapping
from pathlib import Path
from typing import Any, TextIO
from urllib.parse import urlparse, urlsplit, urlunsplit
from uuid import uuid4

import anyio
import click
import msgspec

from vertebra.agent.a2a.models import Message, TextPart
from vertebra.agent.a2a.service import A2AService, serialize_struct
from vertebra.agent.core.schema import validate_tool_descriptions
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.stdio import run_stdio_server
from vertebra.agent.mcp.stdio_bridge import run_stdio_http_bridge
from vertebra.cli.errors import CLIError
from vertebra.cli.plugin_registry import VertebraEnv
from vertebra.embeddings._models import ModelSpec, get_model_spec, list_model_specs
from vertebra.storage import SyncObjectStore
from vertebra.utils.http_client import AsyncHttpClient, HttpClientError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes, format_json

__all__ = (
    "ModelBundleManifest",
    "ModelFileEntry",
    "a2a",
    "a2a_card",
    "a2a_send",
    "ai",
    "bridge",
    "export_tool_spec",
    "extract_mcp_headers_from_jsonrpc",
    "is_litestar_mcp_app",
    "list_mcp_resources",
    "list_mcp_skills",
    "list_mcp_tools",
    "list_models",
    "mcp",
    "models",
    "pull_model",
    "resolve_app_a2a_service",
    "resolve_app_mcp_core",
    "run_mcp_stdio_bridge",
    "serve",
    "stage_model",
    "warm_model",
)

_SLUG_RE = re.compile(r"[^a-zA-Z0-9._-]+")


class ModelFileEntry(msgspec.Struct, frozen=True, gc=False):
    """Metadata and SHA-256 digest for a single file within a model bundle."""

    path: str
    size: int
    sha256: str


class ModelBundleManifest(msgspec.Struct, frozen=True, gc=False):
    """Deterministic manifest describing a pulled or staged embedding model bundle."""

    model: str
    provider: str
    quantization: str
    dimensions: int
    files: tuple[ModelFileEntry, ...]


def extract_mcp_headers_from_jsonrpc(payload: bytes) -> dict[str, str]:
    """Extract Mcp-Method, Mcp-Name, and MCP-Protocol-Version headers from a JSON-RPC frame."""
    return mcp_request_headers(payload)


def run_mcp_stdio_bridge(
    *,
    url: str,
    bearer_token: str | None = None,
    audience: str | None = None,
    timeout_s: float = 30.0,
    max_message_bytes: int = 4_194_304,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    transport: Any = None,
) -> int:
    """Forward newline-delimited JSON-RPC frames from stdin to an HTTP MCP endpoint."""
    return run_stdio_http_bridge(
        url=url,
        bearer_token=bearer_token,
        audience=audience,
        timeout_s=timeout_s,
        max_message_bytes=max_message_bytes,
        stdin=stdin,
        stdout=stdout,
        transport=transport,
    )


def resolve_app_mcp_core(target: Any) -> MCPCore | None:
    """Discover an attached MCPCore from an application, plugin, state, or mounted carrier."""
    if isinstance(target, MCPCore):
        return target
    if target is None:
        return None

    for attr in ("core", "mcp_core", "mcp_service", "mcp_app"):
        candidate = getattr(target, attr, None)
        if isinstance(candidate, MCPCore):
            return candidate
        nested_core = getattr(candidate, "core", None) if candidate is not None else None
        if isinstance(nested_core, MCPCore):
            return nested_core

    state = getattr(target, "state", None)
    if state is not None:
        for key in ("mcp_service", "mcp_core", "mcp_app"):
            candidate = (
                state.get(key) if isinstance(state, dict) or hasattr(state, "get") else getattr(state, key, None)
            )
            if isinstance(candidate, MCPCore):
                return candidate
            nested_core = getattr(candidate, "core", None) if candidate is not None else None
            if isinstance(nested_core, MCPCore):
                return nested_core

    extensions = getattr(target, "extensions", None)
    if isinstance(extensions, dict):
        ext_app = extensions.get("vertebra_mcp_app")
        ext_core = getattr(ext_app, "core", None) if ext_app is not None else None
        if isinstance(ext_core, MCPCore):
            return ext_core

    plugins = getattr(target, "plugins", ()) or ()
    for plugin in plugins:
        if isinstance(plugin, MCPCore):
            return plugin
        for attr in ("mcp_service", "mcp_core", "core"):
            candidate = getattr(plugin, attr, None)
            if isinstance(candidate, MCPCore):
                return candidate
    return None


def resolve_app_a2a_service(target: Any) -> A2AService | None:
    """Discover an attached A2AService from an application, plugin, state, or carrier."""
    if isinstance(target, A2AService):
        return target
    if target is None:
        return None

    for attr in ("a2a_service", "service", "a2a"):
        candidate = getattr(target, attr, None)
        if isinstance(candidate, A2AService):
            return candidate
        nested = getattr(candidate, "service", None) if candidate is not None else None
        if isinstance(nested, A2AService):
            return nested
        nested_a2a = getattr(candidate, "a2a_service", None) if candidate is not None else None
        if isinstance(nested_a2a, A2AService):
            return nested_a2a

    state = getattr(target, "state", None)
    if state is not None:
        for key in ("a2a_service", "a2a"):
            candidate = (
                state.get(key) if isinstance(state, dict) or hasattr(state, "get") else getattr(state, key, None)
            )
            if isinstance(candidate, A2AService):
                return candidate
            nested = getattr(candidate, "service", None) if candidate is not None else None
            if isinstance(nested, A2AService):
                return nested

    plugins = getattr(target, "plugins", ()) or ()
    for plugin in plugins:
        if isinstance(plugin, A2AService):
            return plugin
        for attr in ("a2a_service", "service"):
            candidate = getattr(plugin, attr, None)
            if isinstance(candidate, A2AService):
                return candidate
    return None


def is_litestar_mcp_app(target: Any) -> bool:
    """Return True when target is a Litestar application configured with LitestarMCP."""
    if target is None:
        return False
    state = getattr(target, "state", None)
    if state is not None and hasattr(state, "get") and state.get("litestar_mcp_plugin") is not None:
        return True
    plugins = getattr(target, "plugins", ()) or ()
    return any(type(plugin).__module__.startswith("litestar_mcp") for plugin in plugins)


@click.group()
def ai() -> None:
    """AI embedding model management, Model Context Protocol (MCP), and Agent-to-Agent (A2A) tooling."""


@ai.group()
def models() -> None:
    """List, pull, stage, and warm local or cloud-staged embedding models."""


@models.command("list")
@click.option(
    "--provider",
    type=click.Choice(["vertex", "gemini", "gemma", "fastembed", "static"], case_sensitive=False),
    default=None,
    help="Filter models by provider",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit catalog as JSON")
@click.option("--cache-dir", type=click.Path(), default=None, help="Local model cache directory")
def list_models(provider: str | None, as_json: bool, cache_dir: str | None) -> None:
    """Display the built-in embedding model catalog and local cache / SHM status."""
    resolved_cache = _resolve_cache_dir(cache_dir)
    shm_root = _resolve_shm_root(resolved_cache)
    specs = list_model_specs(provider)

    records: list[dict[str, Any]] = []
    for spec in specs:
        slug = _model_slug(spec.name)
        is_cached = (resolved_cache / slug / "manifest.json").is_file()
        is_shm = (shm_root / f"vtb-model-{slug}" / "manifest.json").is_file()
        records.append(
            {
                "name": spec.name,
                "provider": spec.provider,
                "default_dimensions": spec.default_dimensions,
                "supported_dimensions": list(spec.supported_dimensions),
                "max_tokens": spec.max_tokens,
                "quantizations": list(spec.quantizations),
                "mirror_url": spec.mirror_url,
                "cached": is_cached,
                "shm_warmed": is_shm,
            }
        )

    if as_json:
        click.echo(format_json(records))
        return

    for item in records:
        dims = ",".join(str(d) for d in item["supported_dimensions"])
        quants = ",".join(item["quantizations"])
        status = "shm" if item["shm_warmed"] else ("cached" if item["cached"] else "remote")
        click.echo(f"{item['name']} ({item['provider']}) dims=[{dims}] quant=[{quants}] status={status}")


@models.command("pull")
@click.argument("model")
@click.option(
    "--quant",
    type=click.Choice(["int8", "q4", "bf16", "fp32"], case_sensitive=False),
    default=None,
    help="Target model quantization",
)
@click.option("--cache-dir", type=click.Path(), default=None, help="Local model cache directory")
@click.option("--source", "source_uri", default=None, help="Override source mirror or bucket URI")
def pull_model(
    model: str,
    quant: str | None,
    cache_dir: str | None,
    source_uri: str | None,
) -> None:
    """Pull model artifacts from an unauthenticated mirror or cloud bucket into the local cache."""
    spec = _require_model_spec(model)
    resolved_quant = _resolve_quantization(spec, quant)
    resolved_cache = _resolve_cache_dir(cache_dir)
    effective_source = source_uri or os.environ.get("VERTEBRA_MODEL_SOURCE") or spec.mirror_url
    if not effective_source:
        msg = f"Model {model!r} is a zero-weight cloud model and has no local artifacts to pull."
        raise click.ClickException(msg)

    target_dir, manifest = _pull_bundle_to_cache(
        spec=spec,
        quantization=resolved_quant,
        source_uri=effective_source,
        cache_dir=resolved_cache,
    )
    click.echo(f"Pulled {manifest.model} ({manifest.quantization}) to {target_dir}")


@models.command("stage")
@click.argument("model")
@click.option("--to", "to_uri", required=True, help="Destination cloud or local store URI (gs://, s3://, file://)")
@click.option(
    "--quant",
    type=click.Choice(["int8", "q4", "bf16", "fp32"], case_sensitive=False),
    default=None,
    help="Target model quantization",
)
@click.option("--cache-dir", type=click.Path(), default=None, help="Local model cache directory")
@click.option("--source", "source_uri", default=None, help="Optional source mirror URI when not yet pulled")
def stage_model(
    model: str,
    to_uri: str,
    quant: str | None,
    cache_dir: str | None,
    source_uri: str | None,
) -> None:
    """Stage a verified model bundle and deterministic manifest.json to a cloud bucket."""
    spec = _require_model_spec(model)
    resolved_quant = _resolve_quantization(spec, quant)
    resolved_cache = _resolve_cache_dir(cache_dir)
    slug = _model_slug(spec.name)
    local_dir = resolved_cache / slug
    manifest_path = local_dir / "manifest.json"

    if not manifest_path.is_file():
        effective_source = source_uri or os.environ.get("VERTEBRA_MODEL_SOURCE") or spec.mirror_url
        if not effective_source:
            msg = f"Model {model!r} is not present in {local_dir} and no --source URI was provided."
            raise click.ClickException(msg)
        local_dir, manifest = _pull_bundle_to_cache(
            spec=spec,
            quantization=resolved_quant,
            source_uri=effective_source,
            cache_dir=resolved_cache,
        )
    else:
        manifest = _verify_local_bundle(local_dir)

    dst_store, dst_prefix = _open_uri_store(to_uri)
    for entry in manifest.files:
        payload = (local_dir / entry.path).read_bytes()
        dst_store.put(_join_store_key(dst_prefix, entry.path), payload)
    dst_store.put(_join_store_key(dst_prefix, "manifest.json"), encode_json_bytes(manifest))
    click.echo(f"Staged {manifest.model} ({len(manifest.files)} files) to {to_uri}")


@models.command("warm")
@click.argument("model")
@click.option(
    "--from", "from_uri", default=None, help="Staged cloud or local store URI (defaults to VERTEBRA_MODEL_SOURCE)"
)
@click.option(
    "--shm", is_flag=True, default=False, help="Map verified model artifacts into /dev/shm (1x RAM across workers)"
)
@click.option("--cache-dir", type=click.Path(), default=None, help="Local model cache directory")
def warm_model(
    model: str,
    from_uri: str | None,
    shm: bool,
    cache_dir: str | None,
) -> None:
    """Fetch a staged model bundle, verify SHA-256 digests, and optionally warm /dev/shm."""
    spec = _require_model_spec(model)
    resolved_cache = _resolve_cache_dir(cache_dir)
    slug = _model_slug(spec.name)
    local_dir = resolved_cache / slug
    effective_source = from_uri or os.environ.get("VERTEBRA_MODEL_SOURCE")

    if effective_source:
        local_dir, manifest = _pull_bundle_to_cache(
            spec=spec,
            quantization=spec.quantizations[0],
            source_uri=effective_source,
            cache_dir=resolved_cache,
        )
    else:
        manifest = _verify_local_bundle(local_dir)

    if shm:
        shm_root = _resolve_shm_root(resolved_cache)
        shm_target = shm_root / f"vtb-model-{slug}"
        shm_target.mkdir(parents=True, exist_ok=True)
        for entry in manifest.files:
            src_file = local_dir / entry.path
            dst_file = shm_target / entry.path
            dst_file.parent.mkdir(parents=True, exist_ok=True)
            dst_file.write_bytes(src_file.read_bytes())
            if dst_file.stat().st_size > 0:
                with dst_file.open("rb") as handle, mmap.mmap(handle.fileno(), 0, access=mmap.ACCESS_READ) as mm:
                    _ = mm[0]
        (shm_target / "manifest.json").write_bytes(encode_json_bytes(manifest))
        click.echo(f"Warmed {manifest.model} into shared memory at {shm_target}")
        return

    click.echo(f"Warmed {manifest.model} in local cache at {local_dir}")


@ai.group()
def mcp() -> None:
    """Model Context Protocol (MCP) utilities, server, and stdio bridge."""


@mcp.command()
@click.option("--url", required=True, help="Remote MCP HTTP/SSE endpoint URL")
@click.option("--token", "bearer_token", default=None, help="Bearer / OAuth2 / OIDC access token")
@click.option("--audience", default=None, help="Target OIDC audience URL for AsyncGcpIdTokenCache")
@click.option("--timeout", "timeout_s", type=float, default=30.0, help="Per-request HTTP timeout in seconds")
def bridge(url: str, bearer_token: str | None, audience: str | None, timeout_s: float) -> None:
    """Bridge local newline-delimited JSON-RPC 2.0 stdio to a remote HTTP/SSE MCP endpoint."""
    if bearer_token is not None and audience is not None:
        msg = "Options '--token' and '--audience' are mutually exclusive."
        raise click.UsageError(msg)
    kwargs: dict[str, Any] = {
        "url": url,
        "bearer_token": bearer_token,
        "timeout_s": timeout_s,
    }
    if audience is not None:
        kwargs["audience"] = audience
    exit_code = run_mcp_stdio_bridge(**kwargs)
    if exit_code != 0:
        sys.exit(exit_code)


@mcp.command()
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format")
@click.option(
    "--app-dir",
    type=click.Path(file_okay=False, dir_okay=True),
    default=None,
    help="Working directory for application autodiscovery",
)
def serve(app_path: str | None, app_dir: str | None) -> None:
    """Serve a discovered application MCP surface over standard input/output (stdio)."""
    resolved_dir = Path(app_dir) if app_dir is not None else None
    try:
        env = VertebraEnv.from_env(app_path=app_path, app_dir=resolved_dir)
    except (CLIError, Exception) as exc:
        msg = str(exc)
        raise click.ClickException(msg) from exc

    core = resolve_app_mcp_core(env.app)
    if core is not None:
        exit_code = anyio.run(lambda: run_stdio_server(core))
        if exit_code != 0:
            sys.exit(exit_code)
        return

    if is_litestar_mcp_app(env.app):
        litestar_stdio = ensure_module(
            "litestar_mcp.mcp.stdio",
            package="litestar-mcp",
            install_package="litestar-mcp>=0.22.0",
        )
        exit_code = anyio.run(lambda: litestar_stdio.run_stdio(env.app))
        if exit_code != 0:
            sys.exit(exit_code)
        return

    msg = f"Application {env.app_path!r} does not expose an MCP service."
    raise click.ClickException(msg)


@mcp.command("list-tools")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format")
@click.option(
    "--app-dir",
    type=click.Path(file_okay=False, dir_okay=True),
    default=None,
    help="Working directory for application autodiscovery",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit tool descriptors as JSON")
def list_mcp_tools(app_path: str | None, app_dir: str | None, as_json: bool) -> None:
    """List MCP tools registered on the discovered application."""
    env = _load_mcp_env(app_path, app_dir)
    tools = _collect_mcp_tools(env.app, env.app_path)
    if as_json:
        click.echo(format_json(tools))
        return
    if not tools:
        click.echo("No MCP tools registered.")
        return
    for entry in tools:
        desc = entry.get("description") or ""
        first_line = desc.splitlines()[0].strip() if desc else ""
        click.echo(f"{entry['name']}: {first_line}" if first_line else str(entry["name"]))


@mcp.command("list-resources")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format")
@click.option(
    "--app-dir",
    type=click.Path(file_okay=False, dir_okay=True),
    default=None,
    help="Working directory for application autodiscovery",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit resource descriptors as JSON")
def list_mcp_resources(app_path: str | None, app_dir: str | None, as_json: bool) -> None:
    """List MCP resources registered on the discovered application."""
    env = _load_mcp_env(app_path, app_dir)
    resources = _collect_mcp_resources(env.app, env.app_path)
    if as_json:
        click.echo(format_json(resources))
        return
    if not resources:
        click.echo("No MCP resources registered.")
        return
    for entry in resources:
        mime = entry.get("mimeType") or ""
        suffix = f" ({mime})" if mime else ""
        click.echo(f"{entry['uri']}{suffix}")


@mcp.command("list-skills")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format")
@click.option(
    "--app-dir",
    type=click.Path(file_okay=False, dir_okay=True),
    default=None,
    help="Working directory for application autodiscovery",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit skill descriptors as JSON")
def list_mcp_skills(app_path: str | None, app_dir: str | None, as_json: bool) -> None:
    """List MCP skill packages registered on the discovered application."""
    env = _load_mcp_env(app_path, app_dir)
    skills = _collect_mcp_skills(env.app, env.app_path)
    if as_json:
        click.echo(format_json(skills))
        return
    if not skills:
        click.echo("No MCP skills registered.")
        return
    for entry in skills:
        desc = entry.get("description") or ""
        first_line = desc.splitlines()[0].strip() if desc else ""
        click.echo(f"{entry['name']}: {first_line}" if first_line else str(entry["name"]))


@mcp.command("export-tool-spec")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format")
@click.option(
    "--app-dir",
    type=click.Path(file_okay=False, dir_okay=True),
    default=None,
    help="Working directory for application autodiscovery",
)
@click.option("--compact", is_flag=True, default=False, help="Emit compact single-line JSON output")
@click.option(
    "--strict-bounds",
    is_flag=True,
    default=False,
    help="Fail when any tool or nested JSON Schema description exceeds default character limits",
)
@click.option(
    "--output",
    "output_path",
    type=click.Path(dir_okay=False),
    default=None,
    help="Write exported specification to a file instead of stdout",
)
def export_tool_spec(
    app_path: str | None,
    app_dir: str | None,
    compact: bool,
    strict_bounds: bool,
    output_path: str | None,
) -> None:
    """Export registered MCP tool specifications as JSON."""
    env = _load_mcp_env(app_path, app_dir)
    tools = _collect_mcp_tools(env.app, env.app_path)
    if strict_bounds:
        violations = validate_tool_descriptions(tools)
        if violations:
            msg = "Tool description bounds exceeded:\n" + "\n".join(f"- {item}" for item in violations)
            raise click.ClickException(msg)
    payload = {"tools": tools}
    rendered = encode_json(payload) if compact else format_json(payload)
    if output_path is not None:
        Path(output_path).write_text(rendered + "\n", encoding="utf-8")
        return
    click.echo(rendered)


@ai.group()
def a2a() -> None:
    """Agent-to-Agent (A2A) 1.0 discovery and messaging utilities."""


@a2a.command("card")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format")
@click.option(
    "--app-dir",
    type=click.Path(file_okay=False, dir_okay=True),
    default=None,
    help="Working directory for application autodiscovery",
)
@click.option("--url", default=None, help="Remote A2A server base URL or direct Agent Card JSON URL")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit raw Agent Card JSON")
@click.option("--timeout", "timeout_s", type=float, default=30.0, help="HTTP request timeout in seconds for --url")
def a2a_card(
    app_path: str | None,
    app_dir: str | None,
    url: str | None,
    as_json: bool,
    timeout_s: float,
) -> None:
    """Inspect an A2A 1.0 Agent Card from a local application or remote URL."""
    if url is not None and (app_path is not None or app_dir is not None):
        msg = "Options '--url' and '--app'/'--app-dir' are mutually exclusive."
        raise click.UsageError(msg)

    if url is not None:
        card_url = _resolve_a2a_card_url(url)
        card_dict = _fetch_remote_json(
            "GET",
            card_url,
            headers={"Accept": "application/json"},
            timeout_s=timeout_s,
        )
    else:
        env = _load_mcp_env(app_path, app_dir)
        service = resolve_app_a2a_service(env.app)
        if service is None:
            msg = f"Application {env.app_path!r} does not expose an A2A service."
            raise click.ClickException(msg)
        card = service.resolve_agent_card()
        if card is None:
            msg = f"Application {env.app_path!r} exposes an A2A service without a configured AgentCard."
            raise click.ClickException(msg)
        card_dict = serialize_struct(card)

    if as_json:
        click.echo(format_json(card_dict))
        return
    _render_a2a_card(card_dict)


@a2a.command("send")
@click.argument("message")
@click.option("--app", "app_path", default=None, help="Application import path in MODULE:ATTR format")
@click.option(
    "--app-dir",
    type=click.Path(file_okay=False, dir_okay=True),
    default=None,
    help="Working directory for application autodiscovery",
)
@click.option("--url", default=None, help="Remote A2A 1.0 JSON-RPC endpoint URL")
@click.option("--tenant", default=None, help="Optional A2A tenant identifier (sent via X-A2A-Tenant)")
@click.option("--token", "bearer_token", default=None, help="Optional Bearer access token for remote calls")
@click.option("--context-id", default=None, help="Optional conversation context identifier")
@click.option("--skill-id", default=None, help="Optional skill identifier attached in message metadata")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit raw JSON response")
@click.option("--timeout", "timeout_s", type=float, default=30.0, help="HTTP request timeout in seconds for --url")
def a2a_send(
    message: str,
    app_path: str | None,
    app_dir: str | None,
    url: str | None,
    tenant: str | None,
    bearer_token: str | None,
    context_id: str | None,
    skill_id: str | None,
    as_json: bool,
    timeout_s: float,
) -> None:
    """Send a text message to a local or remote A2A 1.0 agent via SendMessage."""
    if url is not None and (app_path is not None or app_dir is not None):
        msg = "Options '--url' and '--app'/'--app-dir' are mutually exclusive."
        raise click.UsageError(msg)

    if url is not None:
        wire_message: dict[str, Any] = {
            "messageId": str(uuid4()),
            "role": "ROLE_USER",
            "parts": [{"text": message}],
        }
        if context_id:
            wire_message["contextId"] = context_id
        if skill_id:
            wire_message["metadata"] = {"skill_id": skill_id}
        params: dict[str, Any] = {"message": wire_message}
        if tenant:
            params["tenant"] = tenant
        rpc_body = {
            "jsonrpc": "2.0",
            "id": str(uuid4()),
            "method": "SendMessage",
            "params": params,
        }
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "A2A-Version": "1.0",
        }
        if tenant:
            headers["X-A2A-Tenant"] = tenant
        if bearer_token:
            headers["Authorization"] = f"Bearer {bearer_token}"

        envelope = _fetch_remote_json(
            "POST",
            url,
            headers=headers,
            body=encode_json_bytes(rpc_body),
            timeout_s=timeout_s,
        )
        error_obj = envelope.get("error")
        if error_obj is not None:
            err_msg = str(error_obj.get("message") or error_obj) if isinstance(error_obj, Mapping) else str(error_obj)
            msg = f"A2A JSON-RPC error: {err_msg}"
            raise click.ClickException(msg)
        raw_result = envelope.get("result")
        payload: dict[str, Any] = dict(raw_result) if isinstance(raw_result, Mapping) else envelope
    else:
        env = _load_mcp_env(app_path, app_dir)
        service = resolve_app_a2a_service(env.app)
        if service is None:
            msg = f"Application {env.app_path!r} does not expose an A2A service."
            raise click.ClickException(msg)
        a2a_message = Message(
            message_id=str(uuid4()),
            role="user",
            parts=(TextPart(text=message),),
            context_id=context_id,
            metadata={"skill_id": skill_id} if skill_id else None,
        )
        try:
            task = anyio.run(_send_local_a2a_message, service, a2a_message, tenant or "")
        except Exception as exc:
            msg = f"A2A SendMessage failed: {exc}"
            raise click.ClickException(msg) from exc
        payload = serialize_struct(task)

    if as_json:
        click.echo(format_json(payload))
        return
    _render_a2a_send_result(payload)


def _load_mcp_env(app_path: str | None, app_dir: str | None) -> VertebraEnv:
    """Load the target application environment, surfacing discovery errors as ClickException."""
    resolved_dir = Path(app_dir) if app_dir is not None else None
    try:
        return VertebraEnv.from_env(app_path=app_path, app_dir=resolved_dir)
    except (CLIError, Exception) as exc:
        msg = str(exc)
        raise click.ClickException(msg) from exc


def _resolve_litestar_mcp_plugin(target: Any) -> Any | None:
    """Return the attached LitestarMCP plugin instance when present."""
    state = getattr(target, "state", None)
    if state is not None and hasattr(state, "get"):
        plugin = state.get("litestar_mcp_plugin")
        if plugin is not None:
            return plugin
    for plugin in getattr(target, "plugins", ()) or ():
        if type(plugin).__module__.startswith("litestar_mcp"):
            return plugin
    return None


def _serialize_tool_item(item: Any) -> dict[str, Any]:
    """Normalize a native ``Tool`` or ``LitestarMCP`` tool metadata entry into a wire descriptor."""
    if isinstance(item, Mapping):
        return dict(item)
    entry: dict[str, Any] = {
        "name": str(getattr(item, "name", "")),
        "description": str(getattr(item, "description", "") or ""),
        "inputSchema": dict(getattr(item, "input_schema", None) or getattr(item, "inputSchema", None) or {}),
    }
    title = getattr(item, "title", None)
    if title:
        entry["title"] = str(title)
    output_schema = getattr(item, "output_schema", None)
    if output_schema is None:
        output_schema = getattr(item, "outputSchema", None)
    if output_schema is not None:
        entry["outputSchema"] = dict(output_schema)
    spec = getattr(item, "spec", None)
    annotations_obj = getattr(spec, "annotations", None) if spec is not None else getattr(item, "annotations", None)
    if annotations_obj is not None and hasattr(annotations_obj, "to_mcp_dict"):
        ann_dict = annotations_obj.to_mcp_dict()
        if ann_dict:
            entry["annotations"] = ann_dict
    elif isinstance(annotations_obj, Mapping) and annotations_obj:
        entry["annotations"] = dict(annotations_obj)
    meta = getattr(item, "meta", None)
    if isinstance(meta, Mapping) and meta:
        entry["_meta"] = dict(meta)
    return entry


def _collect_mcp_tools(target: Any, app_label: str) -> list[dict[str, Any]]:
    """Collect serialized MCP tool descriptors from a native ``MCPCore`` or ``LitestarMCP`` app."""
    core = resolve_app_mcp_core(target)
    if core is not None:
        return [_serialize_tool_item(item) for item in core.registry.list_tools()]
    if is_litestar_mcp_app(target):
        plugin = _resolve_litestar_mcp_plugin(target)
        for attr in ("discovered_tools", "tools"):
            raw = getattr(plugin, attr, None)
            if isinstance(raw, Mapping):
                return [_serialize_tool_item(val) for val in raw.values()]
            if isinstance(raw, (list, tuple)):
                return [_serialize_tool_item(val) for val in raw]
        return []
    msg = f"Application {app_label!r} does not expose an MCP service."
    raise click.ClickException(msg)


def _collect_mcp_resources(target: Any, app_label: str) -> list[dict[str, Any]]:
    """Collect serialized MCP resource descriptors from a native ``MCPCore`` or ``LitestarMCP`` app."""
    core = resolve_app_mcp_core(target)
    if core is not None:
        items = list(core.registry.list_resources())
        if core.config.skills_enabled and core.skill_catalog is not None:
            seen = {entry.uri for entry in items}
            items.extend(skill_res for skill_res in core.skill_catalog.resource_entries() if skill_res.uri not in seen)
        items.sort(key=lambda entry: entry.uri)
        return [
            {
                "uri": entry.uri,
                "name": entry.name,
                "description": entry.description,
                "mimeType": entry.mimeType,
            }
            for entry in items
        ]
    if is_litestar_mcp_app(target):
        plugin = _resolve_litestar_mcp_plugin(target)
        for attr in ("discovered_resources", "resources"):
            raw = getattr(plugin, attr, None)
            values = (
                list(raw.values())
                if isinstance(raw, Mapping)
                else (list(raw) if isinstance(raw, (list, tuple)) else None)
            )
            if values is not None:
                return [
                    dict(item)
                    if isinstance(item, Mapping)
                    else {
                        "uri": str(getattr(item, "uri", "")),
                        "name": str(getattr(item, "name", "")),
                        "description": str(getattr(item, "description", "") or ""),
                        "mimeType": str(getattr(item, "mimeType", None) or getattr(item, "mime_type", "") or ""),
                    }
                    for item in values
                ]
        return []
    msg = f"Application {app_label!r} does not expose an MCP service."
    raise click.ClickException(msg)


def _collect_mcp_skills(target: Any, app_label: str) -> list[dict[str, Any]]:
    """Collect serialized MCP skill descriptors from a native ``MCPCore`` or ``LitestarMCP`` app."""
    core = resolve_app_mcp_core(target)
    if core is not None:
        if core.skill_catalog is None:
            return []
        return [
            {
                "name": skill.name,
                "description": skill.description,
                "files": sorted(skill.files.keys()),
                **({"title": skill.title} if skill.title else {}),
                **({"tags": list(skill.tags)} if skill.tags else {}),
            }
            for skill in core.skill_catalog.list_skills()
        ]
    if is_litestar_mcp_app(target):
        plugin = _resolve_litestar_mcp_plugin(target)
        catalog = getattr(plugin, "skill_catalog", None)
        if catalog is not None and callable(getattr(catalog, "list_skills", None)):
            raw_skills = catalog.list_skills()
            if inspect.isawaitable(raw_skills):
                raw_skills = anyio.run(_await_value, raw_skills)
        elif catalog is not None and callable(getattr(catalog, "preloaded_skills", None)):
            raw_skills = catalog.preloaded_skills()
            if inspect.isawaitable(raw_skills):
                raw_skills = anyio.run(_await_value, raw_skills)
        else:
            raw_skills = getattr(plugin, "skills", ()) or ()
        raw_skills = raw_skills or ()
        values = list(raw_skills.values()) if isinstance(raw_skills, Mapping) else list(raw_skills)
        return [
            dict(item)
            if isinstance(item, Mapping)
            else {
                "name": str(getattr(item, "name", "")),
                "description": str(getattr(item, "description", "") or ""),
                "files": sorted(getattr(item, "files", ()) or ()),
            }
            for item in values
        ]
    msg = f"Application {app_label!r} does not expose an MCP service."
    raise click.ClickException(msg)


def _model_slug(name: str) -> str:
    """Convert a canonical model identifier into a filesystem and /dev/shm safe slug."""
    return _SLUG_RE.sub("-", name.strip()).strip("-").lower()


def _resolve_cache_dir(cache_dir: str | None) -> Path:
    """Resolve the local embedding model cache directory."""
    raw = cache_dir or os.environ.get("VERTEBRA_MODEL_CACHE_DIR")
    if raw:
        return Path(raw).expanduser().resolve()
    return Path.home() / ".cache" / "vertebra" / "models"


def _resolve_shm_root(cache_dir: Path) -> Path:
    """Resolve the shared-memory root directory (/dev/shm on Linux or cache fallback)."""
    override = os.environ.get("VERTEBRA_SHM_DIR")
    if override:
        return Path(override).expanduser().resolve()
    dev_shm = Path("/dev/shm")
    if dev_shm.is_dir():
        return dev_shm
    return cache_dir / ".shm"


def _require_model_spec(model: str) -> ModelSpec:
    """Return the registered ModelSpec for model or raise a ClickException."""
    spec = get_model_spec(model)
    if spec is None:
        msg = f"Unknown model {model!r}. Run 'vtb ai models list' to see supported models."
        raise click.ClickException(msg)
    return spec


def _resolve_quantization(spec: ModelSpec, requested: str | None) -> str:
    """Validate and resolve the requested quantization for a ModelSpec."""
    quant = (requested or spec.quantizations[0]).lower()
    if spec.forbid_fp16 and quant == "fp16":
        msg = f"Model {spec.name!r} forbids fp16 quantization due to activation overflow; use int8, q4, bf16, or fp32."
        raise click.ClickException(msg)
    return quant


def _open_uri_store(uri: str) -> tuple[SyncObjectStore, str]:
    """Open a SyncObjectStore and relative key prefix for a cloud or local URI."""
    if "://" not in uri:
        return SyncObjectStore.from_local(Path(uri).expanduser().resolve()), ""
    parsed = urlparse(uri)
    scheme = parsed.scheme.lower()
    if scheme == "file":
        root = Path(parsed.netloc + parsed.path if parsed.netloc else parsed.path)
        return SyncObjectStore.from_local(root), ""
    if scheme in {"gs", "gcs"}:
        return SyncObjectStore.from_gcs(parsed.netloc), parsed.path.strip("/")
    if scheme == "s3":
        return SyncObjectStore.from_s3(parsed.netloc), parsed.path.strip("/")
    if scheme in {"http", "https"}:
        return SyncObjectStore.from_http(uri), ""
    base_url = f"{scheme}://{parsed.netloc}" if parsed.netloc else uri
    return SyncObjectStore(base_url), parsed.path.strip("/")


def _join_store_key(prefix: str, rel_path: str) -> str:
    """Join an optional bucket prefix and relative artifact path."""
    clean_rel = rel_path.lstrip("/")
    return f"{prefix}/{clean_rel}" if prefix else clean_rel


def _pull_bundle_to_cache(
    *,
    spec: ModelSpec,
    quantization: str,
    source_uri: str,
    cache_dir: Path,
) -> tuple[Path, ModelBundleManifest]:
    """Download model artifacts from source_uri into cache_dir, verifying SHA-256 digests."""
    store, prefix = _open_uri_store(source_uri)
    slug = _model_slug(spec.name)
    target_dir = cache_dir / slug
    target_dir.mkdir(parents=True, exist_ok=True)

    manifest_key = _join_store_key(prefix, "manifest.json")
    remote_manifest: ModelBundleManifest | None = None
    try:
        raw_manifest = store.get(manifest_key)
        remote_manifest = decode_json(raw_manifest, type=ModelBundleManifest)
    except (FileNotFoundError, OSError, msgspec.DecodeError):
        remote_manifest = None

    if remote_manifest is not None:
        for entry in remote_manifest.files:
            try:
                data = store.get(_join_store_key(prefix, entry.path))
            except (FileNotFoundError, OSError) as exc:
                msg = f"Failed to fetch {entry.path!r} from {source_uri}: {exc}"
                raise click.ClickException(msg) from exc
            actual_sha = hashlib.sha256(data).hexdigest()
            if actual_sha != entry.sha256 or len(data) != entry.size:
                msg = (
                    f"SHA-256 digest mismatch for {entry.path!r}: "
                    f"expected {entry.sha256} ({entry.size}B), got {actual_sha} ({len(data)}B)"
                )
                raise click.ClickException(msg)
            dst_path = target_dir / entry.path
            dst_path.parent.mkdir(parents=True, exist_ok=True)
            dst_path.write_bytes(data)
        (target_dir / "manifest.json").write_bytes(encode_json_bytes(remote_manifest))
        return target_dir, remote_manifest

    files_to_pull = spec.default_files or ("tokenizer.json", "model.onnx")
    entries: list[ModelFileEntry] = []
    for rel_path in files_to_pull:
        try:
            data = store.get(_join_store_key(prefix, rel_path))
        except (FileNotFoundError, OSError) as exc:
            msg = f"Failed to pull {rel_path!r} from {source_uri}: {exc}"
            raise click.ClickException(msg) from exc
        digest = hashlib.sha256(data).hexdigest()
        dst_path = target_dir / rel_path
        dst_path.parent.mkdir(parents=True, exist_ok=True)
        dst_path.write_bytes(data)
        entries.append(ModelFileEntry(path=rel_path, size=len(data), sha256=digest))

    manifest = ModelBundleManifest(
        model=spec.name,
        provider=spec.provider,
        quantization=quantization,
        dimensions=spec.default_dimensions,
        files=tuple(entries),
    )
    (target_dir / "manifest.json").write_bytes(encode_json_bytes(manifest))
    return target_dir, manifest


def _verify_local_bundle(local_dir: Path) -> ModelBundleManifest:
    """Verify that a local model directory contains manifest.json and matching SHA-256 files."""
    manifest_path = local_dir / "manifest.json"
    if not manifest_path.is_file():
        msg = f"Model bundle manifest not found at {manifest_path}"
        raise click.ClickException(msg)
    manifest: ModelBundleManifest = decode_json(manifest_path.read_bytes(), type=ModelBundleManifest)
    for entry in manifest.files:
        file_path = local_dir / entry.path
        if not file_path.is_file():
            msg = f"Missing model artifact {entry.path!r} in {local_dir}"
            raise click.ClickException(msg)
        data = file_path.read_bytes()
        actual_sha = hashlib.sha256(data).hexdigest()
        if actual_sha != entry.sha256 or len(data) != entry.size:
            msg = f"SHA-256 digest mismatch for local artifact {entry.path!r}"
            raise click.ClickException(msg)
    return manifest


async def _await_value(awaitable: Awaitable[Any]) -> Any:
    """Await a coroutine or awaitable inside an anyio event loop."""
    return await awaitable


async def _send_local_a2a_message(service: A2AService, message: Message, tenant: str) -> Any:
    """Dispatch a local A2A SendMessage invocation against an in-process A2AService."""
    return await service.send_message(message, tenant=tenant)


def _redact_url(raw: str) -> str:
    """Strip userinfo, query string, and fragment from *raw* before embedding in error messages."""
    parts = urlsplit(raw)
    if not parts.scheme and not parts.netloc:
        return parts.path
    hostname = parts.hostname or ""
    if ":" in hostname and not hostname.startswith("["):
        hostname = f"[{hostname}]"
    try:
        port = parts.port
    except ValueError:
        port = None
    netloc = f"{hostname}:{port}" if port is not None else hostname
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


async def _http_json_request(
    method: str,
    url: str,
    *,
    headers: dict[str, str],
    body: bytes | None = None,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    """Execute an HTTP JSON request using ``AsyncHttpClient`` and return the decoded JSON object."""
    client = AsyncHttpClient(follow_redirects=False)
    try:
        response = await client.request(
            method,
            url,
            headers=headers,
            body=body,
            timeout_s=timeout_s,
        )
        response.raise_for_status()
        decoded = decode_json(response.content)
    finally:
        client.close()
    if not isinstance(decoded, dict):
        msg = f"Expected JSON object response from {_redact_url(url)}"
        raise ValueError(msg)
    return decoded


def _fetch_remote_json(
    method: str,
    url: str,
    *,
    headers: dict[str, str],
    body: bytes | None = None,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    """Run an HTTP JSON request synchronously via anyio, converting transport failures into ClickException."""

    async def _run() -> dict[str, Any]:
        return await _http_json_request(method, url, headers=headers, body=body, timeout_s=timeout_s)

    try:
        return anyio.run(_run)
    except (HttpClientError, ValueError, msgspec.DecodeError, OSError) as exc:
        msg = f"A2A HTTP request failed ({_redact_url(url)}): {exc}"
        raise click.ClickException(msg) from exc


def _resolve_a2a_card_url(url: str) -> str:
    """Normalize a base URL or explicit JSON card URL to the Agent Card discovery endpoint."""
    parsed = urlparse(url)
    path = parsed.path or ""
    if path.endswith(".json") or "/.well-known/" in path:
        return url
    return f"{url.rstrip('/')}/.well-known/agent-card.json"


def _render_a2a_card(card: Mapping[str, Any]) -> None:
    """Render a human-readable summary of an A2A Agent Card."""
    name = str(card.get("name") or "(unnamed)")
    version = str(card.get("version") or "")
    header = f"{name} (v{version})" if version else name
    click.echo(header)
    description = str(card.get("description") or "").strip()
    if description:
        click.echo(f"Description: {description}")

    interfaces = card.get("supportedInterfaces") or card.get("supported_interfaces") or ()
    if isinstance(interfaces, (list, tuple)) and interfaces:
        click.echo("Interfaces:")
        for iface in interfaces:
            if isinstance(iface, Mapping):
                binding = iface.get("protocolBinding") or iface.get("protocol_binding") or "JSONRPC"
                proto_ver = iface.get("protocolVersion") or iface.get("protocol_version") or "1.0"
                iface_url = iface.get("url") or ""
                click.echo(f"  - {binding} {proto_ver}: {iface_url}")

    skills = card.get("skills") or ()
    if isinstance(skills, (list, tuple)) and skills:
        click.echo("Skills:")
        for skill in skills:
            if isinstance(skill, Mapping):
                sid = str(skill.get("id") or "")
                sname = str(skill.get("name") or sid)
                sdesc = str(skill.get("description") or "").strip()
                line = f"  - {sid} ({sname}): {sdesc}" if sdesc else f"  - {sid} ({sname})"
                click.echo(line)


def _extract_text_parts(parts: Any) -> list[str]:
    """Extract text strings from a sequence of A2A message or artifact parts."""
    if not isinstance(parts, (list, tuple)):
        return []
    return [
        part["text"]
        for part in parts
        if isinstance(part, Mapping) and isinstance(part.get("text"), str) and part["text"]
    ]


def _render_a2a_send_result(payload: Mapping[str, Any]) -> None:
    """Render an A2A SendMessage task or direct message response to stdout."""
    if isinstance(payload.get("task"), Mapping):
        task_obj: Mapping[str, Any] = payload["task"]
    elif isinstance(payload.get("message"), Mapping) and "status" not in payload:
        direct_texts = _extract_text_parts(payload["message"].get("parts"))
        click.echo("\n".join(direct_texts) if direct_texts else format_json(dict(payload)))
        return
    else:
        task_obj = payload

    task_id = task_obj.get("id") or task_obj.get("taskId") or task_obj.get("task_id") or ""
    status_obj = task_obj.get("status")
    state = ""
    status_texts: list[str] = []
    if isinstance(status_obj, Mapping):
        state = str(status_obj.get("state") or "")
        status_msg = status_obj.get("message")
        if isinstance(status_msg, Mapping):
            status_texts = _extract_text_parts(status_msg.get("parts"))

    if task_id or state:
        summary = f"Task {task_id}: {state}" if task_id else f"Status: {state}"
        click.echo(summary)

    for line in status_texts:
        click.echo(line)

    artifacts = task_obj.get("artifacts") or ()
    if isinstance(artifacts, (list, tuple)):
        for artifact in artifacts:
            if not isinstance(artifact, Mapping):
                continue
            artifact_texts = _extract_text_parts(artifact.get("parts"))
            for text in artifact_texts:
                click.echo(text)
