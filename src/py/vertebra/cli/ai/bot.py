"""CLI commands for inspecting, verifying, and running chat bot adapters (vtb ai bot)."""

import hashlib
import hmac
import time
from collections.abc import Callable, Sequence
from typing import cast

import anyio
import click
from rich.table import Table

from vertebra.agent.bots import (
    BotAdapter,
    BotError,
    BotPlatform,
    BotRouter,
    BotVerificationStatus,
)
from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.services import AgentServices
from vertebra.cli.plugin_registry import VertebraGroup, app_options, resolve_command_env
from vertebra.cli.theme import console
from vertebra.framework.security import JWKSConfig
from vertebra.typing import MissingDependencyError, VertebraError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes, format_json

__all__ = (
    "bot",
    "bot_dev",
    "bot_inspect",
    "bot_verify",
)

_DEFAULT_AUTH_MODES: dict[str, str] = {
    "slack": "hmac-sha256",
    "discord": "ed25519",
    "gchat": "jwks-bearer",
}


@click.group(cls=VertebraGroup)
def bot() -> None:
    """Native Slack, Discord, and Google Chat bot inspection, verification, and dev runners."""


@bot.command("inspect")
@app_options
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit configured bot adapters as JSON")
def bot_inspect(ctx: click.Context, as_json: bool) -> None:
    """Inspect configured Slack, Discord, and Google Chat bot adapters on the application."""
    adapters, _router = _resolve_app_bots(ctx)
    entries = [
        {
            "platform": adapter.platform,
            "webhook_path": adapter.webhook_path,
            "auth_mode": _adapter_auth_mode(adapter),
            "dev_loop_supported": _adapter_dev_loop_supported(adapter),
        }
        for adapter in adapters
    ]
    if as_json:
        click.echo(format_json(entries))
        return

    table = Table(title="Configured Agent Bots", show_header=True)
    table.add_column("Platform")
    table.add_column("Webhook Route")
    table.add_column("Auth Mode")
    table.add_column("Dev Loop")
    for entry in entries:
        table.add_row(
            str(entry["platform"]),
            str(entry["webhook_path"]),
            str(entry["auth_mode"]),
            "yes" if entry["dev_loop_supported"] else "no",
        )
    console.raw(table)


@bot.command("verify")
@app_options
@click.option(
    "--platform",
    type=click.Choice(["slack", "discord", "gchat"]),
    default=None,
    help="Verify only adapters matching the specified chat platform",
)
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Run an in-process webhook verification check against each adapter",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit verification results as JSON")
def bot_verify(
    ctx: click.Context,
    platform: str | None,
    dry_run: bool,
    as_json: bool,
) -> None:
    """Verify configured chat bot credentials, signing keys, and webhook handling."""
    adapters, router = _resolve_app_bots(ctx)
    selected = tuple(adapter for adapter in adapters if platform is None or adapter.platform == platform)
    if not selected:
        msg = f"No {platform!r} bot adapter is configured on this application."
        raise click.ClickException(msg)

    statuses = anyio.run(_verify_all_adapters, selected, router, dry_run)
    if as_json:
        click.echo(format_json(statuses))
    else:
        table = Table(title="Bot Verification Results", show_header=True)
        table.add_column("Platform")
        table.add_column("Webhook Route")
        table.add_column("Auth Mode")
        table.add_column("Status")
        table.add_column("Detail")
        for status in statuses:
            table.add_row(
                status.platform,
                status.webhook_path,
                status.auth_mode,
                "ok" if status.ok else "failed",
                status.detail,
            )
        console.raw(table)

    if any(not status.ok for status in statuses):
        msg = "One or more chat bot adapters failed verification."
        raise click.ClickException(msg)


@bot.command("dev")
@app_options
@click.option(
    "--platform",
    type=click.Choice(["slack", "discord"]),
    default=None,
    help="Run local dev loop only for the specified chat platform",
)
def bot_dev(ctx: click.Context, platform: str | None) -> None:
    """Start local Socket Mode or Gateway development loops for configured chat bots."""
    adapters, router = _resolve_app_bots(ctx)
    selected = tuple(adapter for adapter in adapters if platform is None or adapter.platform == platform)
    if not selected:
        msg = f"No {platform!r} bot adapter is configured on this application."
        raise click.ClickException(msg)

    runnable: list[BotAdapter] = []
    for adapter in selected:
        if _adapter_dev_loop_supported(adapter):
            runnable.append(adapter)
        else:
            console.warning(
                f"Skipping {adapter.platform} adapter ({adapter.webhook_path}): "
                "HTTP-only or missing local dev-loop token."
            )

    if not runnable:
        msg = (
            "No runnable dev-loop bot adapters found. "
            "Slack requires app_token, Discord requires bot_token, and Google Chat is HTTP-only."
        )
        raise click.ClickException(msg)

    platforms_label = ", ".join(adapter.platform for adapter in runnable)
    console.info(f"Starting bot dev loop for: {platforms_label}")
    try:
        anyio.run(_run_dev_loops, runnable, router)
    except* KeyboardInterrupt:
        console.info("Bot dev loop stopped.")
    except* (BotError, MissingDependencyError, NotImplementedError, ValueError, RuntimeError, OSError) as exc_group:
        leaves = _flatten_exception_leaves(exc_group)
        detail = "; ".join(str(exc) for exc in leaves)
        msg = f"Bot dev loop failed: {detail}"
        raise click.ClickException(msg) from leaves[0]


def _resolve_app_bots(ctx: click.Context) -> tuple[tuple[BotAdapter, ...], BotRouter]:
    """Discover registered bot adapters and shared ``BotRouter`` from the CLI target app."""
    env = resolve_command_env(ctx)
    services = AgentServices.from_app(env.app)
    if services is None or not services.bots:
        msg = f"Application {env.app_path!r} does not expose any configured chat bots."
        raise click.ClickException(msg)
    if services.bot_router is None:
        msg = f"Application {env.app_path!r} exposes chat bots without a BotRouter."
        raise click.ClickException(msg)
    return services.bots, services.bot_router


def _adapter_auth_mode(adapter: BotAdapter) -> str:
    """Return the inbound verification mechanism label for ``adapter``."""
    raw = getattr(adapter, "auth_mode", None)
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return _DEFAULT_AUTH_MODES.get(adapter.platform, "unknown")


def _adapter_dev_loop_supported(adapter: BotAdapter) -> bool:
    """Return whether ``adapter`` exposes a runnable local WebSocket or Socket Mode loop."""
    return bool(getattr(adapter, "dev_loop_supported", False))


async def _verify_all_adapters(
    adapters: Sequence[BotAdapter],
    router: BotRouter,
    dry_run: bool,
) -> list[BotVerificationStatus]:
    """Verify every selected bot adapter in sequence and return status structs."""
    return [await _verify_single_adapter(adapter, router, dry_run=dry_run) for adapter in adapters]


async def _verify_single_adapter(
    adapter: BotAdapter,
    router: BotRouter,
    *,
    dry_run: bool,
) -> BotVerificationStatus:
    """Validate configuration and optional dry-run webhook behavior for one adapter."""
    auth_mode = _adapter_auth_mode(adapter)
    dev_loop_supported = _adapter_dev_loop_supported(adapter)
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
    config = getattr(adapter, "config", None)
    signing_secret = getattr(config, "signing_secret", "")
    bot_token = getattr(config, "bot_token", "")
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
    config = getattr(adapter, "config", None)
    raw_key = getattr(config, "public_key", "")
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
    config = getattr(adapter, "config", None)
    audience = getattr(config, "audience", "")
    jwks_url = getattr(config, "jwks_url", "")
    issuer = getattr(config, "issuer", None)
    timeout_s = getattr(config, "request_timeout_s", 15.0)
    allow_loopback_http = bool(getattr(config, "allow_loopback_http", False))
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


def _flatten_exception_leaves(exc: BaseException) -> list[BaseException]:
    if isinstance(exc, BaseExceptionGroup):
        leaves: list[BaseException] = []
        for sub in exc.exceptions:
            leaves.extend(_flatten_exception_leaves(sub))
        return leaves
    return [exc]


async def _run_dev_loops(runnable: Sequence[BotAdapter], router: BotRouter) -> None:
    """Run all enabled dev-loop bot adapters concurrently and close them on exit."""
    stop_event = anyio.Event()
    try:
        async with anyio.create_task_group() as tg:
            for adapter in runnable:
                tg.start_soon(_run_single_dev_loop, adapter, router, stop_event)
    finally:
        stop_event.set()
        with anyio.CancelScope(shield=True):
            for adapter in runnable:
                await aclose_quietly(adapter)
            await aclose_quietly(router)


async def _run_single_dev_loop(
    adapter: BotAdapter,
    router: BotRouter,
    stop_event: anyio.Event,
) -> None:
    try:
        await adapter.run_dev_loop(router, stop_event=stop_event)
    except BaseException:
        stop_event.set()
        raise
