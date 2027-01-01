"""Shared AI surface discovery, MCP collection, HTTP JSON, and bot runtime helpers."""

import asyncio
import hashlib
import hmac
import inspect
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, cast
from urllib.parse import urlparse, urlsplit, urlunsplit

import click
import msgspec

from vertebra.agent.bots import (
    BotAdapter,
    BotPlatform,
    BotRouter,
    BotVerificationStatus,
)
from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.mcp.routes import MCPBindingsConfig
from vertebra.agent.mcp.server import MCPServer
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.services import AgentServices
from vertebra.agent.stdio import is_litestar_mcp_app
from vertebra.framework._app_introspection import get_state_attr, iter_app_plugins
from vertebra.framework.security import JWKSConfig
from vertebra.typing import MissingDependencyError, VertebraError
from vertebra.utils.concurrency import TaskGroup, run_async, shield_cleanup
from vertebra.utils.http_client import AsyncHttpClient, HttpClientError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "adapter_auth_mode",
    "adapter_dev_loop_supported",
    "collect_litestar_mcp_prompts",
    "collect_mcp_resources",
    "collect_mcp_skills",
    "collect_mcp_tools",
    "fetch_remote_json",
    "find_mcp_target",
    "flatten_exception_leaves",
    "http_json_request",
    "redact_url",
    "remote_options",
    "resolve_a2a_card_url",
    "resolve_litestar_mcp_plugin",
    "resolve_mcp_target",
    "run_bot_dev_loops",
    "validate_exclusive_ai_sources",
    "verify_bot_adapters",
)

_DEFAULT_AUTH_MODES: dict[str, str] = {
    "slack": "hmac-sha256",
    "discord": "ed25519",
    "gchat": "jwks-bearer",
}


def find_mcp_target(app: Any) -> tuple[MCPCore, MCPBindingsConfig | None] | None:
    """Discover an ``MCPCore`` and optional ``MCPBindingsConfig`` on ``app``, returning ``None`` if absent."""
    if isinstance(app, MCPServer):
        return app.core, app.bindings
    if isinstance(app, MCPCore):
        return app, None

    services = AgentServices.from_app(app)
    if services is not None and services.mcp is not None:
        bindings = _discover_mcp_bindings(app, services.mcp)
        if bindings is None:
            mcp_server = state_attr(app, "mcp_server")
            if isinstance(mcp_server, MCPServer) and mcp_server.core is services.mcp:
                bindings = mcp_server.bindings
        return services.mcp, bindings

    mcp_server = state_attr(app, "mcp_server")
    if isinstance(mcp_server, MCPServer):
        return mcp_server.core, mcp_server.bindings

    mcp_service = state_attr(app, "mcp_service")
    if isinstance(mcp_service, MCPCore):
        return mcp_service, _discover_mcp_bindings(app, mcp_service)

    if is_litestar_mcp_app(app):
        plugin = resolve_litestar_mcp_plugin(app)
        if plugin is not None:
            for attr in ("core", "mcp_service"):
                candidate = getattr(plugin, attr, None)
                if isinstance(candidate, MCPCore):
                    return candidate, _discover_mcp_bindings(app, candidate)

    return None


def resolve_mcp_target(app: Any, app_path: str) -> tuple[MCPCore, MCPBindingsConfig | None]:
    """Resolve an ``MCPCore`` and optional ``MCPBindingsConfig`` or raise ``click.ClickException``."""
    target = find_mcp_target(app)
    if target is None:
        msg = f"Application {app_path!r} does not expose an MCP service."
        raise click.ClickException(msg)
    return target


def resolve_litestar_mcp_plugin(target: Any) -> Any | None:
    """Return the ``LitestarMCP`` plugin instance attached to ``target``, if present."""
    state = getattr(target, "state", None)
    if state is not None and hasattr(state, "get"):
        plugin = state.get("litestar_mcp_plugin")
        if plugin is not None:
            return plugin
    for plugin in getattr(target, "plugins", ()) or ():
        if type(plugin).__module__.startswith("litestar_mcp"):
            return plugin
    return None


def validate_exclusive_ai_sources(
    ctx: click.Context,
    *,
    has_app_opt: bool,
    url: str | None = None,
    command: str | None = None,
) -> None:
    """Validate that ``--url``, ``--command``, and ``--app``/``--app-dir`` are mutually exclusive."""
    _ = ctx
    selected_sources = sum(bool(flag) for flag in (url is not None, command is not None, has_app_opt))
    if selected_sources > 1:
        msg = "Options '--url', '--command', and '--app'/'--app-dir' are mutually exclusive."
        raise click.UsageError(msg)


def _extract_attr_collection(obj: Any, attrs: tuple[str, ...]) -> list[Any] | None:
    for attr in attrs:
        raw = getattr(obj, attr, None)
        if isinstance(raw, Mapping):
            return list(raw.values())
        if isinstance(raw, (list, tuple)):
            return list(raw)
    return None


def collect_mcp_tools(app: Any, app_path: str) -> list[dict[str, Any]]:
    """Collect serialized MCP tool descriptors from ``app`` or raise ``click.ClickException``."""
    target = find_mcp_target(app)
    if target is not None:
        core, _bindings = target
        return [_serialize_tool_item(item) for item in core.registry.list_tools()]
    if is_litestar_mcp_app(app):
        plugin = resolve_litestar_mcp_plugin(app)
        values = _extract_attr_collection(plugin, ("discovered_tools", "tools"))
        return [_serialize_tool_item(val) for val in values] if values is not None else []
    msg = f"Application {app_path!r} does not expose an MCP service."
    raise click.ClickException(msg)


def collect_mcp_resources(app: Any, app_path: str) -> list[dict[str, Any]]:
    """Collect serialized MCP resource descriptors from ``app`` or raise ``click.ClickException``."""
    target = find_mcp_target(app)
    if target is not None:
        core, _bindings = target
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
    if is_litestar_mcp_app(app):
        plugin = resolve_litestar_mcp_plugin(app)
        values = _extract_attr_collection(plugin, ("discovered_resources", "resources"))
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
    msg = f"Application {app_path!r} does not expose an MCP service."
    raise click.ClickException(msg)


def collect_mcp_skills(app: Any, app_path: str) -> list[dict[str, Any]]:
    """Collect serialized MCP skill descriptors from ``app`` or raise ``click.ClickException``."""
    target = find_mcp_target(app)
    if target is not None:
        core, _bindings = target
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
    if is_litestar_mcp_app(app):
        plugin = resolve_litestar_mcp_plugin(app)
        catalog = getattr(plugin, "skill_catalog", None)
        if catalog is not None and callable(getattr(catalog, "list_skills", None)):
            raw_skills = catalog.list_skills()
            if inspect.isawaitable(raw_skills):
                raw_skills = run_async(_await_value(raw_skills))
        elif catalog is not None and callable(getattr(catalog, "preloaded_skills", None)):
            raw_skills = catalog.preloaded_skills()
            if inspect.isawaitable(raw_skills):
                raw_skills = run_async(_await_value(raw_skills))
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
    msg = f"Application {app_path!r} does not expose an MCP service."
    raise click.ClickException(msg)


def collect_litestar_mcp_prompts(target: Any) -> list[dict[str, Any]]:
    """Collect serialized prompt descriptors from a ``LitestarMCP`` plugin app."""
    plugin = resolve_litestar_mcp_plugin(target)
    if plugin is None:
        return []
    values = _extract_attr_collection(plugin, ("discovered_prompts", "prompts"))
    if values is None:
        return []
    return [
        dict(item)
        if isinstance(item, Mapping)
        else {
            "name": str(getattr(item, "name", "")),
            "description": str(getattr(item, "description", "") or ""),
        }
        for item in values
    ]


def adapter_auth_mode(adapter: BotAdapter) -> str:
    """Return the inbound verification mechanism label for ``adapter``."""
    raw = getattr(adapter, "auth_mode", None)
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return _DEFAULT_AUTH_MODES.get(adapter.platform, "unknown")


def adapter_dev_loop_supported(adapter: BotAdapter) -> bool:
    """Return whether ``adapter`` exposes a runnable local WebSocket or Socket Mode loop."""
    return bool(getattr(adapter, "dev_loop_supported", False))


async def verify_bot_adapters(
    adapters: Sequence[BotAdapter],
    router: BotRouter,
    *,
    dry_run: bool = True,
) -> list[BotVerificationStatus]:
    """Verify every selected bot adapter in sequence and return status structs."""
    return [await _verify_single_adapter(adapter, router, dry_run=dry_run) for adapter in adapters]


async def run_bot_dev_loops(adapters: Sequence[BotAdapter], router: BotRouter) -> None:
    """Run all enabled dev-loop bot adapters concurrently and close them on exit."""
    stop_event = asyncio.Event()
    try:
        async with TaskGroup() as tg:
            for adapter in adapters:
                tg.start_soon(_run_single_dev_loop, adapter, router, stop_event)
    finally:
        stop_event.set()

        async def _close_all() -> None:
            for adapter in adapters:
                await aclose_quietly(adapter)
            await aclose_quietly(router)

        await shield_cleanup(_close_all())


def flatten_exception_leaves(exc: BaseException) -> list[BaseException]:
    """Flatten nested ``BaseExceptionGroup`` instances into leaf exceptions."""
    if isinstance(exc, BaseExceptionGroup):
        leaves: list[BaseException] = []
        for sub in exc.exceptions:
            leaves.extend(flatten_exception_leaves(sub))
        return leaves
    return [exc]


def redact_url(raw: str) -> str:
    """Strip userinfo, query parameters, and fragments from a URL before error reporting."""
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


async def http_json_request(
    method: str,
    url: str,
    *,
    headers: dict[str, str],
    body: bytes | None = None,
    timeout_s: float = 30.0,
    client_cls: type[AsyncHttpClient] = AsyncHttpClient,
) -> dict[str, Any]:
    """Perform an async HTTP request and decode a JSON object response."""
    client = client_cls(follow_redirects=False)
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
        msg = f"Expected JSON object response from {redact_url(url)}"
        raise ValueError(msg)
    return decoded


def fetch_remote_json(
    method: str,
    url: str,
    *,
    headers: dict[str, str],
    body: bytes | None = None,
    timeout_s: float = 30.0,
    client_cls: type[AsyncHttpClient] = AsyncHttpClient,
    error_prefix: str = "HTTP request failed",
) -> dict[str, Any]:
    """Execute ``http_json_request`` synchronously via ``run_async`` with redacted Click errors."""

    async def _run() -> dict[str, Any]:
        return await http_json_request(
            method,
            url,
            headers=headers,
            body=body,
            timeout_s=timeout_s,
            client_cls=client_cls,
        )

    try:
        return run_async(_run())
    except (HttpClientError, ValueError, msgspec.DecodeError, OSError) as exc:
        msg = f"{error_prefix} ({redact_url(url)}): {exc}"
        raise click.ClickException(msg) from exc


def resolve_a2a_card_url(url: str) -> str:
    """Resolve an A2A Agent Card URL from either a base URL or a direct ``.json``/well-known path."""
    parsed = urlparse(url)
    path = parsed.path or ""
    if path.endswith(".json") or "/.well-known/" in path:
        return url
    return f"{url.rstrip('/')}/.well-known/agent-card.json"


def state_attr(target: Any, key: str) -> Any:
    """Read ``key`` from ``target.state`` whether it is a mapping or attribute container."""
    return get_state_attr(target, key, unwrap_app=True)


def _discover_mcp_bindings(app: Any, core: MCPCore) -> MCPBindingsConfig | None:
    for plugin in iter_app_plugins(app):
        handler = getattr(plugin, "mcp_http_handler", None)
        if handler is not None and getattr(handler, "service", None) is core:
            bindings: MCPBindingsConfig | None = getattr(handler, "bindings", None)
            if bindings is not None:
                return bindings
        cfg = getattr(plugin, "config", None)
        cfg_bindings: MCPBindingsConfig | None = getattr(cfg, "mcp_bindings", None)
        if cfg_bindings is not None and getattr(plugin, "mcp_service", None) is core:
            return cfg_bindings
    return None


def _serialize_tool_item(item: Any) -> dict[str, Any]:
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


async def _await_value(awaitable: Awaitable[Any]) -> Any:
    return await awaitable


async def _verify_single_adapter(
    adapter: BotAdapter,
    router: BotRouter,
    *,
    dry_run: bool,
) -> BotVerificationStatus:
    auth_mode = adapter_auth_mode(adapter)
    dev_loop_supported = adapter_dev_loop_supported(adapter)
    if adapter.platform == "slack":
        return await _verify_slack(
            adapter,
            router,
            dry_run=dry_run,
            auth_mode=auth_mode,
            dev_loop_supported=dev_loop_supported,
        )
    if adapter.platform == "discord":
        return await _verify_discord(
            adapter,
            router,
            dry_run=dry_run,
            auth_mode=auth_mode,
            dev_loop_supported=dev_loop_supported,
        )
    return await _verify_gchat(
        adapter,
        router,
        dry_run=dry_run,
        auth_mode=auth_mode,
        dev_loop_supported=dev_loop_supported,
    )


async def _verify_slack(
    adapter: BotAdapter,
    router: BotRouter,
    *,
    dry_run: bool,
    auth_mode: str,
    dev_loop_supported: bool,
) -> BotVerificationStatus:
    config: Any = getattr(adapter, "config", None)
    if config is None:
        return _status(
            "slack",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail="SlackBotConfig requires a non-blank signing_secret",
            dev_loop_supported=dev_loop_supported,
        )
    signing_secret = config.signing_secret
    bot_token = config.bot_token
    if not isinstance(signing_secret, str) or not signing_secret.strip():
        return _status(
            "slack",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail="SlackBotConfig requires a non-blank signing_secret",
            dev_loop_supported=dev_loop_supported,
        )
    if not isinstance(bot_token, str) or not bot_token.strip():
        return _status(
            "slack",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail="SlackBotConfig requires a non-blank bot_token",
            dev_loop_supported=dev_loop_supported,
        )
    if not dry_run:
        return _status(
            "slack",
            adapter.webhook_path,
            auth_mode,
            ok=True,
            detail="Signing secret and bot token configured",
            dev_loop_supported=dev_loop_supported,
        )

    clock_fn = getattr(adapter, "_clock", None)
    now_s = int(cast("Callable[[], float]", clock_fn)()) if callable(clock_fn) else int(time.time())
    timestamp = str(now_s)
    challenge = "vtb-verify-challenge"
    body = encode_json_bytes({"type": "url_verification", "challenge": challenge})
    basestring = b"v0:" + timestamp.encode("ascii") + b":" + body
    digest = hmac.new(signing_secret.encode("utf-8"), basestring, hashlib.sha256).hexdigest()
    headers = {
        "x-slack-signature": f"v0={digest}",
        "x-slack-request-timestamp": timestamp,
        "content-type": "application/json",
    }
    resp = await adapter.handle_webhook(headers, body, router)
    if resp.status_code != 200:
        return _status(
            "slack",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail=f"Signed url_verification dry-run returned HTTP {resp.status_code}",
            dev_loop_supported=dev_loop_supported,
        )
    try:
        decoded = decode_json(resp.body)
    except (ValueError, TypeError):
        decoded = None
    if not isinstance(decoded, dict) or decoded.get("challenge") != challenge:
        return _status(
            "slack",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail="Signed url_verification dry-run did not echo challenge",
            dev_loop_supported=dev_loop_supported,
        )
    return _status(
        "slack",
        adapter.webhook_path,
        auth_mode,
        ok=True,
        detail="Signing secret, bot token, and signed url_verification dry-run passed",
        dev_loop_supported=dev_loop_supported,
    )


async def _verify_discord(
    adapter: BotAdapter,
    router: BotRouter,
    *,
    dry_run: bool,
    auth_mode: str,
    dev_loop_supported: bool,
) -> BotVerificationStatus:
    config: Any = getattr(adapter, "config", None)
    if config is None:
        return _status(
            "discord",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail="DiscordBotConfig requires a 32-byte hex public_key",
            dev_loop_supported=dev_loop_supported,
        )
    raw_key = config.public_key
    key_ok = False
    if isinstance(raw_key, str):
        cleaned = raw_key.strip()
        if len(cleaned) == 64:
            try:
                key_ok = len(bytes.fromhex(cleaned)) == 32
            except ValueError:
                key_ok = False
    if not key_ok:
        return _status(
            "discord",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail="DiscordBotConfig requires a 32-byte hex public_key",
            dev_loop_supported=dev_loop_supported,
        )
    if import_optional("cryptography.hazmat.primitives.asymmetric.ed25519") is None:
        return _status(
            "discord",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail="Missing optional dependency 'cryptography' for Ed25519 verification",
            dev_loop_supported=dev_loop_supported,
        )
    if not dry_run:
        return _status(
            "discord",
            adapter.webhook_path,
            auth_mode,
            ok=True,
            detail="Ed25519 public key and cryptography dependency configured",
            dev_loop_supported=dev_loop_supported,
        )

    try:
        resp = await adapter.handle_webhook(
            {"content-type": "application/json"},
            encode_json_bytes({"type": 1}),
            router,
        )
    except MissingDependencyError as exc:
        return _status(
            "discord",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail=str(exc),
            dev_loop_supported=dev_loop_supported,
        )
    if resp.status_code != 401:
        return _status(
            "discord",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail=f"Unsigned Discord PING dry-run expected HTTP 401, got {resp.status_code}",
            dev_loop_supported=dev_loop_supported,
        )
    return _status(
        "discord",
        adapter.webhook_path,
        auth_mode,
        ok=True,
        detail="Ed25519 public key, cryptography, and fail-closed 401 dry-run passed",
        dev_loop_supported=dev_loop_supported,
    )


async def _verify_gchat(
    adapter: BotAdapter,
    router: BotRouter,
    *,
    dry_run: bool,
    auth_mode: str,
    dev_loop_supported: bool,
) -> BotVerificationStatus:
    config: Any = getattr(adapter, "config", None)
    if config is None:
        return _status(
            "gchat",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail="GoogleChatBotConfig requires a non-blank audience",
            dev_loop_supported=dev_loop_supported,
        )
    audience = config.audience
    jwks_url = config.jwks_url
    if not isinstance(audience, str) or not audience.strip():
        return _status(
            "gchat",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail="GoogleChatBotConfig requires a non-blank audience",
            dev_loop_supported=dev_loop_supported,
        )
    if not isinstance(jwks_url, str) or not jwks_url.strip():
        return _status(
            "gchat",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail="GoogleChatBotConfig requires a non-blank jwks_url",
            dev_loop_supported=dev_loop_supported,
        )
    issuer = config.issuer
    timeout_s = config.request_timeout_s
    allow_loopback_http = bool(config.allow_loopback_http)
    try:
        JWKSConfig(
            jwks_url=jwks_url,
            issuer=issuer if isinstance(issuer, str) and issuer.strip() else None,
            audience=audience,
            algorithms=("RS256",),
            request_timeout_seconds=float(timeout_s),
            allow_loopback_http=allow_loopback_http,
            subject_required=False,
        )
    except (ValueError, TypeError, VertebraError) as exc:
        return _status(
            "gchat",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail=f"Invalid Google Chat JWKSConfig: {exc}",
            dev_loop_supported=dev_loop_supported,
        )

    if not dry_run:
        return _status(
            "gchat",
            adapter.webhook_path,
            auth_mode,
            ok=True,
            detail="Audience and JWKSConfig URL configured",
            dev_loop_supported=dev_loop_supported,
        )

    payload = encode_json_bytes(
        {
            "type": "MESSAGE",
            "message": {"text": "verify"},
            "space": {"name": "spaces/verify"},
            "user": {"name": "users/verify"},
        }
    )
    resp = await adapter.handle_webhook({"content-type": "application/json"}, payload, router)
    if resp.status_code != 401:
        return _status(
            "gchat",
            adapter.webhook_path,
            auth_mode,
            ok=False,
            detail=f"Unauthenticated Google Chat dry-run expected HTTP 401, got {resp.status_code}",
            dev_loop_supported=dev_loop_supported,
        )
    return _status(
        "gchat",
        adapter.webhook_path,
        auth_mode,
        ok=True,
        detail="Audience, JWKSConfig URL, and fail-closed 401 dry-run passed",
        dev_loop_supported=dev_loop_supported,
    )


def remote_options[F: Callable[..., Any]](
    *,
    url_help: str | None = None,
    token_help: str = "Optional Bearer token for remote --url requests",
    timeout_help: str = "Request timeout in seconds",
    show_timeout_default: bool = True,
    json_help: str | None = None,
) -> Callable[[F], F]:
    """Attach shared ``--url``, ``--token``, ``--timeout``, and ``--json`` Click options for ``vtb ai`` commands."""

    def _decorator(func: F) -> F:
        opts: list[Callable[[Any], Any]] = []
        if json_help is not None:
            opts.append(click.option("--json", "as_json", is_flag=True, default=False, help=json_help))
        opts.append(
            click.option(
                "--timeout",
                "timeout_s",
                type=float,
                default=30.0,
                show_default=show_timeout_default,
                help=timeout_help,
            )
        )
        opts.append(click.option("--token", "bearer_token", default=None, help=token_help))
        if url_help is not None:
            opts.append(click.option("--url", default=None, help=url_help))
        decorated: Any = func
        for opt in opts:
            decorated = opt(decorated)
        return cast("F", decorated)

    return _decorator


def _status(
    platform: BotPlatform,
    webhook_path: str,
    auth_mode: str,
    *,
    ok: bool,
    detail: str,
    dev_loop_supported: bool,
) -> BotVerificationStatus:
    return BotVerificationStatus(
        platform=platform,
        webhook_path=webhook_path,
        auth_mode=auth_mode,
        ok=ok,
        detail=detail,
        dev_loop_supported=dev_loop_supported,
    )


async def _run_single_dev_loop(
    adapter: BotAdapter,
    router: BotRouter,
    stop_event: asyncio.Event,
) -> None:
    try:
        await adapter.run_dev_loop(router, stop_event=stop_event)
    except BaseException:
        stop_event.set()
        raise
