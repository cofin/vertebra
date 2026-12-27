"""Run command."""

import contextlib
import io
import logging
import os
import sys
import tomllib
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any, BinaryIO, cast

import click
import msgspec

from vertebra.agent.bots import BotAdapter, BotError
from vertebra.agent.services import AgentServices
from vertebra.agent.stdio import run_agent_stdio
from vertebra.build import BuildConfig
from vertebra.cli import workers as cli_workers_mod
from vertebra.cli.ai import adapter_dev_loop_supported, flatten_exception_leaves, run_bot_dev_loops
from vertebra.cli.banner import StartupSummary, inspect_app_summary, render_banner
from vertebra.cli.errors import EXIT_CONFIG_ERROR, EXIT_STARTUP_FAILURE, CLIError
from vertebra.cli.launch import (
    TLS_PROFILE_CHOICES,
    ServerLaunchEnv,
    export_tls_profile,
    is_free_threaded_runtime,
    load_logging_pyproject_config,
    resolve_worker_lanes,
    server_options,
)
from vertebra.cli.plugin_registry import (
    app_options,
    resolve_cli_app_dir,
    resolve_cli_app_path,
)
from vertebra.cli.theme import console
from vertebra.server.lanes import WorkerRunner
from vertebra.server.mounts.spec import (
    MOUNT_ENTRYPOINT_APP_PATH,
    MountSpec,
    load_mounts_pyproject_config,
    merge_mount_specs,
    parse_mount_spec,
    resolve_mount_target,
)
from vertebra.supervisor import build_server_command, resolve_shutdown_timeout_ms, run_supervisor
from vertebra.supervisor.integration import enter_app_server_lifespan
from vertebra.telemetry.logging_setup import configure_logging
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.concurrency import run_async, run_sync, shield_cleanup
from vertebra.utils.config_tools import get_env
from vertebra.utils.serializers import decode_json

__all__ = (
    "build_startup_summary",
    "load_config",
    "preflight_colocated_workers",
    "resolve_logging_options",
    "run",
)

logger = logging.getLogger("vertebra.cli.run")


@click.command()
@click.argument("app", required=False, default=None)
@app_options
@server_options
@click.option("--workers", type=int, default=None, help="Number of worker processes")
@click.option("--threads", type=int, default=None, help="Number of threads per process")
@click.option(
    "--topology",
    type=click.Choice(["auto", "embedded", "shm"], case_sensitive=False),
    default=None,
    help="Runtime topology (auto, embedded, or shm)",
)
@click.option(
    "--jit/--no-jit",
    default=None,
    help="Enable or disable CPython experimental JIT (PYTHON_JIT)",
)
@click.option("--config", "config_path", type=click.Path(exists=True), help="Path to application config")
@click.option("--drain-timeout", type=int, default=5000, help="Drain timeout in milliseconds")
@click.option(
    "--shutdown-timeout",
    type=int,
    default=None,
    help="Shutdown timeout in milliseconds (default: max(30000, drain_timeout + 5000))",
)
@click.option("--tls-cert", type=click.Path(exists=True), help="Path to PEM certificate for HTTPS")
@click.option("--tls-key", type=click.Path(exists=True), help="Path to PEM private key for HTTPS")
@click.option(
    "--tls-profile",
    type=click.Choice(TLS_PROFILE_CHOICES, case_sensitive=False),
    default="compatible",
    envvar="VERTEBRA_TLS_PROFILE",
    show_default=True,
    help="TLS profile for HTTPS: compatible (TLS 1.2 and 1.3) or strict "
    "(TLS 1.3 with X25519MLKEM768, SECP384R1MLKEM1024, or SECP384R1 key exchange)",
)
@click.option(
    "--worker-only",
    is_flag=True,
    default=False,
    help="Run background worker lanes with health probes only",
)
@click.option(
    "--health-host",
    default=None,
    help="Host for the --worker-only health probe (default: --host)",
)
@click.option(
    "--health-port",
    type=click.IntRange(min=0, max=65535),
    default=None,
    help="Port for the --worker-only health probe (default: --port)",
)
@click.option(
    "--oneshot-job",
    default=None,
    help="Execute a single registered job inside the app lifespan and exit",
)
@click.option(
    "--payload",
    "payload_json",
    default=None,
    help="Optional JSON payload passed to --oneshot-job",
)
@click.option(
    "--stdio",
    is_flag=True,
    default=False,
    help="Serve the app's agent protocol (ACP or MCP) over standard input/output",
)
@click.option(
    "--bots-only",
    is_flag=True,
    default=False,
    help="Run outbound Slack Socket Mode and Discord Gateway chat bot loops without binding HTTP",
)
@click.option(
    "--bot-platform",
    "bot_platforms",
    type=click.Choice(["slack", "discord"], case_sensitive=False),
    multiple=True,
    help="Limit --bots-only to specific chat platforms (repeatable)",
)
@click.option(
    "--concurrency",
    type=click.IntRange(min=1),
    default=None,
    help="Concurrency limit for every worker lane without a --lane-concurrency entry",
)
@click.option(
    "--zpages",
    is_flag=True,
    default=False,
    help="Enable HTTP diagnostic Z-Pages (/taskz, /statusz, /varz, /rpcz, /brokerz)",
)
@click.option(
    "--zpages-token",
    default=None,
    help="Bearer token required for HTTP diagnostic Z-Pages",
)
@click.option(
    "--mount",
    "mount_specs_raw",
    multiple=True,
    help="Mount a sub-application as PREFIX=MODULE:ATTR[@PROTOCOL] (repeatable)",
)
@click.option("--no-banner", is_flag=True, help="Disable startup banner")
def run(
    app: str | None,
    host: str,
    port: int,
    workers: int | None,
    threads: int | None,
    topology: str | None,
    jit: bool | None,
    config_path: str | None,
    log_level: str | None,
    log_format: str | None,
    access_log: bool | None,
    access_log_format: str | None,
    stream_queue_depth: int | None,
    drain_timeout: int,
    shutdown_timeout: int | None,
    asgi: bool,
    interface: str,
    loop: str | None,
    tls_cert: str | None,
    tls_key: str | None,
    tls_profile: str,
    worker_only: bool,
    health_host: str | None,
    health_port: int | None,
    oneshot_job: str | None,
    payload_json: str | None,
    stdio: bool,
    bots_only: bool,
    bot_platforms: tuple[str, ...],
    with_workers: bool | None,
    worker_queues: str | None,
    lane_concurrency: str | None,
    concurrency: int | None,
    zpages: bool,
    zpages_token: str | None,
    mount_specs_raw: tuple[str, ...],
    no_banner: bool,
) -> None:
    """Run the Vertebra server.

    Auto-reload on source changes is provided by `vtb dev`; `vtb run` starts a fixed set of processes.
    """
    try:
        effective_log_level, effective_log_format, effective_access_log, effective_access_log_format = (
            resolve_logging_options(
                log_level=log_level,
                log_format=log_format,
                access_log=access_log,
                access_log_format=access_log_format,
            )
        )
        configure_logging(level=effective_log_level, mode="prod", log_format=effective_log_format)
    except ValueError as exc:
        raise CLIError(str(exc), exit_code=EXIT_CONFIG_ERROR) from exc

    if bot_platforms and not bots_only:
        raise click.UsageError("--bot-platform requires --bots-only")

    app_dir = resolve_cli_app_dir()

    if stdio:
        _validate_stdio_flags(
            worker_only=worker_only,
            oneshot_job=oneshot_job,
            payload_json=payload_json,
            bots_only=bots_only,
            bot_platforms=bot_platforms,
            tls_cert=tls_cert,
            tls_key=tls_key,
            mount_specs_raw=mount_specs_raw,
            with_workers=with_workers,
            workers=workers,
            zpages=zpages,
            zpages_token=zpages_token,
            health_host=health_host,
            health_port=health_port,
            concurrency=concurrency,
            worker_queues=worker_queues,
            lane_concurrency=lane_concurrency,
            config_path=config_path,
        )
        resolved_app = resolve_cli_app_path(app)
        exit_code = _execute_stdio_mode(resolved_app, app_dir=app_dir, native=not asgi)
        if exit_code != 0:
            sys.exit(exit_code)
        return

    if bots_only:
        _validate_bots_only_flags(
            worker_only=worker_only,
            oneshot_job=oneshot_job,
            payload_json=payload_json,
            tls_cert=tls_cert,
            tls_key=tls_key,
            mount_specs_raw=mount_specs_raw,
            with_workers=with_workers,
            workers=workers,
            zpages=zpages,
            zpages_token=zpages_token,
            health_host=health_host,
            health_port=health_port,
            concurrency=concurrency,
            worker_queues=worker_queues,
            lane_concurrency=lane_concurrency,
            config_path=config_path,
        )
        resolved_app = resolve_cli_app_path(app)
        _execute_bots_only_mode(
            resolved_app,
            platforms=tuple(p.lower() for p in bot_platforms),
            app_dir=app_dir,
            native=not asgi,
        )
        return

    try:
        pyproject_mounts = load_mounts_pyproject_config(Path.cwd())
        cli_mounts = tuple(parse_mount_spec(raw) for raw in mount_specs_raw)
        effective_mounts: tuple[MountSpec, ...] = merge_mount_specs(pyproject_mounts, cli_mounts)
    except ValueError as exc:
        raise CLIError(str(exc), exit_code=EXIT_CONFIG_ERROR) from exc

    base_app_path: str | None = None
    if effective_mounts:
        if app is not None:
            base_app_path = resolve_cli_app_path(app)
        resolved_app = MOUNT_ENTRYPOINT_APP_PATH
    else:
        resolved_app = resolve_cli_app_path(app)

    try:
        effective_shutdown_timeout = resolve_shutdown_timeout_ms(drain_timeout, shutdown_timeout)
    except ValueError as exc:
        raise CLIError(str(exc), exit_code=EXIT_CONFIG_ERROR) from exc

    if worker_only and oneshot_job:
        raise CLIError(
            "--worker-only cannot be combined with --oneshot-job",
            exit_code=EXIT_CONFIG_ERROR,
        )

    if payload_json is not None and not oneshot_job:
        raise CLIError(
            "--payload requires --oneshot-job",
            exit_code=EXIT_CONFIG_ERROR,
        )

    if worker_only and with_workers:
        raise CLIError(
            "--worker-only cannot be combined with --with-workers",
            exit_code=EXIT_CONFIG_ERROR,
        )

    if worker_only and zpages_token is not None:
        raise CLIError(
            "--zpages-token cannot be combined with --worker-only",
            exit_code=EXIT_CONFIG_ERROR,
        )

    if not worker_only and (health_host is not None or health_port is not None):
        raise CLIError(
            "--health-host and --health-port require --worker-only",
            exit_code=EXIT_CONFIG_ERROR,
        )

    if oneshot_job:
        parsed_payload: Any = None
        if payload_json is not None:
            try:
                parsed_payload = decode_json(payload_json.encode("utf-8"))
            except msgspec.DecodeError as exc:
                raise CLIError(
                    f"Invalid JSON passed to --payload: {exc}",
                    exit_code=EXIT_CONFIG_ERROR,
                ) from exc
        sys.exit(
            cli_workers_mod.execute_worker_cli(
                resolved_app,
                oneshot_job=oneshot_job,
                payload=parsed_payload,
            )
        )

    effective_with_workers, resolved_queues, effective_lanes = resolve_worker_lanes(
        with_workers=with_workers,
        worker_queues=worker_queues,
        lane_concurrency=lane_concurrency,
        concurrency=concurrency,
    )

    if worker_only:
        queues_str = ",".join(resolved_queues)
        concurrency_str = ",".join(str(effective_lanes.get(q, 10)) for q in resolved_queues)
        probe_host = health_host if health_host is not None else host
        probe_port = health_port if health_port is not None else port
        if not no_banner:
            url_host = f"[{probe_host}]" if ":" in probe_host and not probe_host.startswith("[") else probe_host
            worker_summary = StartupSummary(
                app_path=resolved_app,
                url=f"http://{url_host}:{probe_port}",
                mode="worker",
                topology="worker",
                workers=1,
                threads=1,
                interface="worker",
                loop="auto",
            )
            render_banner(
                mode="worker",
                host=probe_host,
                port=probe_port,
                workers=1,
                summary=worker_summary,
                log_level=effective_log_level,
            )
        worker_exit = cli_workers_mod.execute_worker_cli(
            resolved_app,
            queues=queues_str,
            concurrency=concurrency_str,
            drain_timeout_s=drain_timeout / 1000.0,
            run_until_stopped=True,
            health_probe=(probe_host, probe_port),
        )
        sys.exit(worker_exit)

    resolved_jit = _resolve_jit_setting(jit)

    try:
        launch_env = ServerLaunchEnv(
            app_path=resolved_app,
            host=host,
            port=port,
            workers=workers,
            log_level=effective_log_level,
            log_format=effective_log_format,
            access_log=effective_access_log,
            access_log_format=effective_access_log_format,
            dev=False,
            native=not asgi,
            topology=topology,
            threads=threads,
            jit=resolved_jit,
            loop=loop,
            with_workers=effective_with_workers,
            worker_queues=resolved_queues,
            worker_lane_concurrency=effective_lanes,
            zpages=zpages,
            zpages_token=zpages_token,
            mounts=effective_mounts,
            base_app_path=base_app_path,
            stream_queue_depth=stream_queue_depth,
            app_dir=app_dir,
        )
    except ValueError as exc:
        raise CLIError(str(exc), exit_code=EXIT_CONFIG_ERROR) from exc
    env = launch_env.to_environ()
    resolved_interface = "asgi" if asgi and interface.lower() == "auto" else interface.lower()
    env["VERTEBRA_INTERFACE"] = resolved_interface

    if tls_cert and tls_key:
        env["VERTEBRA_TLS_CERT"] = str(Path(tls_cert).resolve())
        env["VERTEBRA_TLS_KEY"] = str(Path(tls_key).resolve())
    elif tls_cert or tls_key:
        raise CLIError(
            "Both --tls-cert and --tls-key must be provided together",
            exit_code=EXIT_CONFIG_ERROR,
        )
    export_tls_profile(env, tls_profile, cert_option="--tls-cert", key_option="--tls-key")

    static_dir = _resolve_static_dir(Path.cwd())
    if static_dir:
        env["VERTEBRA_STATIC_DIR"] = str(static_dir)

    if config_path:
        env["VERTEBRA_CONFIG"] = config_path
        try:
            load_config(Path(config_path))
        except (FileNotFoundError, OSError, ValueError, tomllib.TOMLDecodeError, msgspec.DecodeError) as exc:
            raise CLIError(
                f"Invalid config file {config_path!r}: {exc}",
                exit_code=EXIT_CONFIG_ERROR,
            ) from exc

    try:
        server_cmd = build_server_command()
    except SystemExit as e:
        raise CLIError(
            str(e),
            hint="Ensure vertebra-server binary is available/built.",
            exit_code=EXIT_CONFIG_ERROR,
        ) from e

    lifespan_target = base_app_path or resolved_app
    resolved_holder: list[Any] = []
    lifespan_entered = False
    try:
        with enter_app_server_lifespan(
            lifespan_target,
            app_path=lifespan_target,
            app_dir=app_dir,
            native=not asgi,
            on_app_resolved=resolved_holder.append,
        ) as offload_json:
            lifespan_entered = True
            if effective_with_workers and resolved_holder:
                preflight_colocated_workers(resolved_holder[0], mounts=effective_mounts)
            if offload_json:
                env["VERTEBRA_OFFLOAD_CONFIG"] = offload_json
            if not no_banner:
                summary = build_startup_summary(
                    mode="serve",
                    app_path=lifespan_target,
                    host=host,
                    port=port,
                    env=env,
                    tls=bool(tls_cert and tls_key),
                    app=resolved_holder[0] if resolved_holder else None,
                )
                render_banner(
                    mode="serve",
                    host=host,
                    port=port,
                    workers=summary.workers,
                    summary=summary,
                    log_level=effective_log_level,
                )
            try:
                exit_code = run_supervisor(
                    server_cmd=server_cmd,
                    env=env,
                    drain_timeout_ms=drain_timeout,
                    shutdown_timeout_ms=effective_shutdown_timeout,
                )
            except SystemExit as e:
                raise CLIError(
                    str(e),
                    hint="Ensure shared libpython is available or set VERTEBRA_SERVER_BINARY.",
                    exit_code=EXIT_CONFIG_ERROR,
                ) from e
    except CLIError:
        raise
    except Exception as exc:
        if lifespan_entered:
            raise
        detail = str(exc)
        logger.exception("Application startup failed: %s", detail)
        sys.exit(EXIT_STARTUP_FAILURE)
    sys.exit(exit_code)


def resolve_logging_options(
    *,
    log_level: str | None,
    log_format: str | None,
    access_log: bool | None,
    access_log_format: str | None,
    project_dir: Path | None = None,
) -> tuple[str, str, bool | None, str | None]:
    """Resolve the effective log level, log format, access-log switch, and access-log format.

    Each CLI flag wins over ``[tool.vertebra.logging]``. The level and format then fall back to
    the inherited ``VERTEBRA_LOG_LEVEL`` and ``VERTEBRA_LOG_FORMAT`` values before ``"info"`` and
    ``"auto"``. The access-log values stay ``None`` when neither source sets them so an inherited
    ``VERTEBRA_ACCESS_LOG`` value or the server default applies.
    """
    pyproject_logging = load_logging_pyproject_config(project_dir or Path.cwd())
    raw_level = log_level or pyproject_logging.get("level") or os.environ.get("VERTEBRA_LOG_LEVEL") or ""
    raw_format = log_format or pyproject_logging.get("log_format") or os.environ.get("VERTEBRA_LOG_FORMAT") or ""
    effective_access_log = access_log
    if effective_access_log is None and "access_log_enabled" in pyproject_logging:
        effective_access_log = bool(pyproject_logging["access_log_enabled"])
    effective_access_log_format = (access_log_format or "").strip() or pyproject_logging.get("access_log_format")
    return (
        str(raw_level).strip().lower() or "info",
        str(raw_format).strip().lower() or "auto",
        effective_access_log,
        effective_access_log_format,
    )


def build_startup_summary(
    *,
    mode: str,
    app_path: str,
    host: str,
    port: int,
    env: dict[str, str],
    tls: bool = False,
    app: Any = None,
) -> StartupSummary:
    """Build the banner summary from the assembled launch environment and the resolved application."""
    scheme = "https" if tls else "http"
    url_host = f"[{host}]" if ":" in host and not host.startswith("[") else host
    interface = env.get("VERTEBRA_INTERFACE", "auto")
    if interface == "auto":
        interface = "native" if env.get("VERTEBRA_NATIVE", "1") == "1" else "asgi"
    route_count, plugins = inspect_app_summary(app)
    return StartupSummary(
        app_path=app_path,
        url=f"{scheme}://{url_host}:{port}",
        mode=mode,
        topology=env.get("VERTEBRA_TOPOLOGY", "embedded"),
        workers=_parse_positive_int(env.get("VERTEBRA_WORKERS"), default=1),
        threads=_parse_positive_int(env.get("VERTEBRA_THREADS"), default=1),
        interface=interface,
        loop=env.get("VERTEBRA_LOOP", "auto"),
        route_count=route_count,
        plugins=plugins,
    )


def load_config(path: Path) -> dict[str, Any]:
    """Load a Vertebra config file into a dict."""
    if not path.exists():
        msg = f"Config file not found: {path}"
        raise FileNotFoundError(msg)
    if path.suffix in {".toml", ".tml"}:
        with path.open("rb") as f:
            return tomllib.load(f)
    if path.suffix == ".json":
        data: dict[str, Any] = decode_json(path.read_bytes())
        return data
    msg = f"Unsupported config format: {path.suffix}"
    raise ValueError(msg)


def preflight_colocated_workers(app: Any, *, mounts: Sequence[MountSpec] = ()) -> None:
    """Validate that a QueueService is resolvable before binding the TCP listener for co-located workers."""
    try:
        WorkerRunner.resolve_queue_service(app)
    except ImproperConfigurationError as exc:
        try:
            has_mount_queue = _mounts_provide_queue_service(app, mounts)
        except (ValueError, RuntimeError, OSError) as mount_exc:
            raise CLIError(
                f"Failed to resolve mounted application during worker preflight: {mount_exc}",
                hint="Fix the mount specification or application factory, or pass --no-workers.",
                exit_code=EXIT_CONFIG_ERROR,
            ) from mount_exc
        if has_mount_queue:
            return
        raise CLIError(
            str(exc),
            hint="Register QueuePlugin() or an app-scoped QueueService dependency, or pass --no-workers.",
            exit_code=EXIT_CONFIG_ERROR,
        ) from exc


def _validate_stdio_flags(
    *,
    worker_only: bool,
    oneshot_job: str | None,
    payload_json: str | None,
    bots_only: bool,
    bot_platforms: tuple[str, ...],
    tls_cert: str | None,
    tls_key: str | None,
    mount_specs_raw: tuple[str, ...],
    with_workers: bool | None,
    workers: int | None,
    zpages: bool,
    zpages_token: str | None,
    health_host: str | None,
    health_port: int | None,
    concurrency: int | None,
    worker_queues: str | None,
    lane_concurrency: str | None,
    config_path: str | None,
) -> None:
    """Reject server, TLS, worker, bot, and diagnostic flags that conflict with ``--stdio``."""
    conflicts: list[str] = []
    if worker_only:
        conflicts.append("--worker-only")
    if oneshot_job:
        conflicts.append("--oneshot-job")
    if payload_json is not None:
        conflicts.append("--payload")
    if bots_only:
        conflicts.append("--bots-only")
    if bot_platforms:
        conflicts.append("--bot-platform")
    if tls_cert:
        conflicts.append("--tls-cert")
    if tls_key:
        conflicts.append("--tls-key")
    if mount_specs_raw:
        conflicts.append("--mount")
    if with_workers is True:
        conflicts.append("--with-workers")
    elif with_workers is False:
        conflicts.append("--no-workers")
    if workers is not None:
        conflicts.append("--workers")
    if zpages:
        conflicts.append("--zpages")
    if zpages_token is not None:
        conflicts.append("--zpages-token")
    if health_host is not None:
        conflicts.append("--health-host")
    if health_port is not None:
        conflicts.append("--health-port")
    if concurrency is not None:
        conflicts.append("--concurrency")
    if worker_queues is not None:
        conflicts.append("--queues")
    if lane_concurrency is not None:
        conflicts.append("--lane-concurrency")
    if config_path is not None:
        conflicts.append("--config")
    if conflicts:
        msg = f"--stdio cannot be combined with {', '.join(conflicts)}"
        raise click.UsageError(msg)


def _validate_bots_only_flags(
    *,
    worker_only: bool,
    oneshot_job: str | None,
    payload_json: str | None,
    tls_cert: str | None,
    tls_key: str | None,
    mount_specs_raw: tuple[str, ...],
    with_workers: bool | None,
    workers: int | None,
    zpages: bool,
    zpages_token: str | None,
    health_host: str | None,
    health_port: int | None,
    concurrency: int | None,
    worker_queues: str | None,
    lane_concurrency: str | None,
    config_path: str | None,
) -> None:
    """Reject HTTP server, TLS, worker, and diagnostic flags that conflict with ``--bots-only``."""
    conflicts: list[str] = []
    if worker_only:
        conflicts.append("--worker-only")
    if oneshot_job:
        conflicts.append("--oneshot-job")
    if payload_json is not None:
        conflicts.append("--payload")
    if tls_cert:
        conflicts.append("--tls-cert")
    if tls_key:
        conflicts.append("--tls-key")
    if mount_specs_raw:
        conflicts.append("--mount")
    if with_workers is True:
        conflicts.append("--with-workers")
    elif with_workers is False:
        conflicts.append("--no-workers")
    if workers is not None:
        conflicts.append("--workers")
    if zpages:
        conflicts.append("--zpages")
    if zpages_token is not None:
        conflicts.append("--zpages-token")
    if health_host is not None:
        conflicts.append("--health-host")
    if health_port is not None:
        conflicts.append("--health-port")
    if concurrency is not None:
        conflicts.append("--concurrency")
    if worker_queues is not None:
        conflicts.append("--queues")
    if lane_concurrency is not None:
        conflicts.append("--lane-concurrency")
    if config_path is not None:
        conflicts.append("--config")
    if conflicts:
        msg = f"--bots-only cannot be combined with {', '.join(conflicts)}"
        raise click.UsageError(msg)


async def _run_app_bots_only(app: Any, app_path: str, platforms: tuple[str, ...]) -> None:
    """Enter application startup hooks, run configured outbound bot loops, and shut down cleanly."""
    prev_bot_loops = os.environ.get("VERTEBRA_BOT_LOOPS")
    os.environ["VERTEBRA_BOT_LOOPS"] = "0"
    startup_fn = getattr(app, "startup", None)
    shutdown_fn = getattr(app, "shutdown", None)
    started = False
    try:
        if callable(startup_fn):
            await cast("Awaitable[Any]", startup_fn())
            started = True
        services = AgentServices.from_app(app)
        if services is None or not services.bots:
            raise CLIError(
                f"Application {app_path!r} does not expose any configured chat bots.",
                exit_code=EXIT_CONFIG_ERROR,
            )
        if services.bot_router is None:
            raise CLIError(
                f"Application {app_path!r} exposes chat bots without a BotRouter.",
                exit_code=EXIT_CONFIG_ERROR,
            )
        selected = tuple(adapter for adapter in services.bots if not platforms or adapter.platform.lower() in platforms)
        if not selected:
            requested = ", ".join(platforms)
            raise CLIError(
                f"No chat bot adapter matching {requested!r} is configured on this application.",
                exit_code=EXIT_CONFIG_ERROR,
            )
        runnable: list[BotAdapter] = []
        for adapter in selected:
            if adapter_dev_loop_supported(adapter):
                runnable.append(adapter)
            else:
                console.warning(
                    f"Skipping {adapter.platform} adapter ({adapter.webhook_path}): "
                    "HTTP-only or missing local dev-loop token."
                )
        if not runnable:
            raise CLIError(
                "No runnable outbound bot adapters found. "
                "Slack requires app_token, Discord requires bot_token, and Google Chat is HTTP-only.",
                exit_code=EXIT_CONFIG_ERROR,
            )
        platforms_label = ", ".join(adapter.platform for adapter in runnable)
        console.info(f"Starting bot loop for: {platforms_label}")
        await run_bot_dev_loops(runnable, services.bot_router)
    finally:
        if prev_bot_loops is None:
            os.environ.pop("VERTEBRA_BOT_LOOPS", None)
        else:
            os.environ["VERTEBRA_BOT_LOOPS"] = prev_bot_loops
        if started and callable(shutdown_fn):
            await shield_cleanup(cast("Awaitable[Any]", shutdown_fn()))


def _run_bots_session(app_path: str, holder: list[Any], platforms: tuple[str, ...]) -> None:
    if not holder:
        raise CLIError(
            f"Failed to load application {app_path!r}.",
            exit_code=EXIT_CONFIG_ERROR,
        )
    try:
        run_async(_run_app_bots_only(holder[0], app_path, platforms))
    except* KeyboardInterrupt:
        console.info("Bot loop stopped.")
    except* CLIError as cli_exc_group:
        raise flatten_exception_leaves(cli_exc_group)[0] from None
    except* (BotError, MissingDependencyError, NotImplementedError, ValueError, RuntimeError, OSError) as exc_grp:
        leaves = flatten_exception_leaves(exc_grp)
        detail = "; ".join(str(exc) for exc in leaves)
        raise CLIError(f"Bot loop failed: {detail}", exit_code=EXIT_STARTUP_FAILURE) from leaves[0]


def _execute_bots_only_mode(
    app_path: str,
    *,
    platforms: tuple[str, ...],
    app_dir: Path | None,
    native: bool,
) -> None:
    """Enter the application lifespan and run configured outbound chat bot loops."""
    holder: list[Any] = []
    lifespan_entered = False
    try:
        with enter_app_server_lifespan(
            app_path,
            app_path=app_path,
            app_dir=app_dir,
            native=native,
            on_app_resolved=holder.append,
        ):
            lifespan_entered = True
            _run_bots_session(app_path, holder, platforms)
    except CLIError:
        raise
    except Exception as exc:
        if lifespan_entered:
            raise
        detail = str(exc)
        logger.exception("Application startup failed: %s", detail)
        raise CLIError(
            f"Failed to load application {app_path!r}: {exc}",
            exit_code=EXIT_STARTUP_FAILURE,
        ) from exc


def _open_protocol_stdout_stream() -> BinaryIO | None:
    """Duplicate fd 1 for JSON-RPC framing when running on real process stdout."""
    try:
        stdout_fd = sys.stdout.fileno()
    except (AttributeError, io.UnsupportedOperation, OSError, ValueError):
        return None
    if stdout_fd != 1:
        return None
    sys.stdout.flush()
    return os.fdopen(os.dup(stdout_fd), "wb")


def _build_protocol_stdout_writer(stream: BinaryIO) -> Callable[[bytes], Awaitable[None]]:
    """Build an async writer emitting newline-delimited protocol frames onto ``stream``."""

    async def _write_frame(data: bytes) -> None:
        def _write() -> None:
            stream.write(data)
            stream.write(b"\n")
            stream.flush()

        await run_sync(_write)

    return _write_frame


def _run_stdio_session(app_path: str, stdio_holder: list[Any], stdout_writer: Any) -> int:
    if not stdio_holder:
        raise CLIError(
            f"Failed to load application {app_path!r}.",
            exit_code=EXIT_CONFIG_ERROR,
        )
    try:
        return run_async(run_agent_stdio(stdio_holder[0], stdout=stdout_writer))
    except ImproperConfigurationError as exc:
        raise CLIError(str(exc), exit_code=EXIT_CONFIG_ERROR) from exc


def _execute_stdio_mode(app_path: str, *, app_dir: Path | None = None, native: bool) -> int:
    """Enter the application lifespan and serve ACP or MCP over stdin/stdout."""
    proto_stream = _open_protocol_stdout_stream()
    prev_stdout = sys.stdout
    stdout_writer = _build_protocol_stdout_writer(proto_stream) if proto_stream is not None else None
    if proto_stream is not None:
        sys.stdout = sys.stderr
    try:
        stdio_holder: list[Any] = []
        lifespan_entered = False
        try:
            with enter_app_server_lifespan(
                app_path,
                app_path=app_path,
                app_dir=app_dir,
                native=native,
                on_app_resolved=stdio_holder.append,
            ):
                lifespan_entered = True
                return _run_stdio_session(app_path, stdio_holder, stdout_writer)
        except CLIError:
            raise
        except Exception as exc:
            if lifespan_entered:
                raise
            detail = str(exc)
            logger.exception("Application startup failed: %s", detail)
            raise CLIError(
                f"Failed to load application {app_path!r}: {exc}",
                exit_code=EXIT_STARTUP_FAILURE,
            ) from exc
    finally:
        sys.stdout = prev_stdout
        if proto_stream is not None:
            proto_stream.close()


def _resolve_jit_setting(jit_flag: bool | None) -> bool | None:
    """Resolve the requested JIT setting from CLI flag or VERTEBRA_JIT, skipping free-threaded builds."""
    requested = jit_flag
    if requested is None:
        try:
            requested = get_env("VERTEBRA_JIT", None, bool)
        except ValueError:
            requested = None

    if requested is True and is_free_threaded_runtime():
        logger.warning("CPython JIT is unavailable on free-threaded builds; skipping PYTHON_JIT=1")
        return False
    return requested


def _parse_positive_int(raw: str | None, *, default: int) -> int:
    """Parse an integer string or fall back to default when missing or zero."""
    if raw is not None:
        try:
            parsed = int(raw)
        except ValueError:
            return default
        else:
            return parsed if parsed > 0 else default
    return default


def _resolve_static_dir(project_dir: Path) -> Path | None:
    """Resolve the static assets directory for production frontend serving."""
    try:
        config = BuildConfig.load(project_dir)
        if config.outdir:
            candidate = project_dir / config.outdir
            if candidate.is_dir():
                return candidate
    except (OSError, ValueError):
        pass

    for name in ("dist/static", "dist"):
        candidate = project_dir / name
        if candidate.is_dir():
            return candidate

    return None


def _mounts_provide_queue_service(app: Any, mounts: Sequence[MountSpec]) -> bool:
    """Return whether any in-app or CLI mount provides a resolvable QueueService."""
    candidates: list[tuple[str, Any]] = []
    app_mounts = getattr(app, "mounts", None)
    if isinstance(app_mounts, (list, tuple)):
        candidates.extend(
            (str(entry[0]), entry[1]) for entry in app_mounts if isinstance(entry, tuple) and len(entry) >= 2
        )
    candidates.extend((mount_spec.prefix, mount_spec.target) for mount_spec in mounts)

    for prefix, target in candidates:
        mount_target = target
        if isinstance(mount_target, str):
            try:
                mount_target = resolve_mount_target(mount_target, prefix=prefix)
            except (ImportError, AttributeError):
                logger.debug(
                    "Deferring unimportable mount %r (%s) during worker preflight",
                    prefix,
                    target,
                    exc_info=True,
                )
                return True
        with contextlib.suppress(ImproperConfigurationError):
            WorkerRunner.resolve_queue_service(mount_target)
            return True

    return False
