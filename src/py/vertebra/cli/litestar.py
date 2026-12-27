"""Litestar CLI ``run`` command launching the supervised Vertebra Rust runtime."""

import contextlib
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import click

from vertebra.cli.banner import render_banner
from vertebra.cli.errors import EXIT_CONFIG_ERROR, CLIError
from vertebra.cli.launch import (
    TLS_PROFILE_CHOICES,
    ServerLaunchEnv,
    export_tls_profile,
    load_workers_pyproject_config,
    parse_lane_concurrency_map,
)
from vertebra.extensions.litestar.plugin import register_litestar_cli_builder
from vertebra.server.loops import LOOP_BACKEND_CHOICES
from vertebra.supervisor import build_server_command, resolve_shutdown_timeout_ms, run_supervisor

if TYPE_CHECKING:
    from collections.abc import Callable

    from vertebra.extensions.litestar.plugin import VertebraPlugin

__all__ = ("build_litestar_run_command",)


def build_litestar_run_command(
    plugin: "VertebraPlugin",
    enter_lifespan: "Callable[..., contextlib.AbstractContextManager[None]]",
) -> click.Command:
    """Build the Click ``run`` command that launches a Litestar app on the Vertebra supervisor."""

    @click.command(name="run", context_settings={"auto_envvar_prefix": "LITESTAR"})
    @click.option("-r", "--reload", help="Reload server on changes", default=False, is_flag=True)
    @click.option("-p", "--port", help="Serve under this port", type=int, default=8000, show_default=True)
    @click.option(
        "-W",
        "--wc",
        "--web-concurrency",
        "--workers",
        "wc",
        help="The number of worker processes",
        type=click.IntRange(min=1),
        default=None,
    )
    @click.option("-H", "--host", help="Server under this host", default="127.0.0.1", show_default=True)
    @click.option(
        "-F",
        "--fd",
        "--file-descriptor",
        "fd",
        help="Bind to a socket from this file descriptor",
        type=int,
        default=None,
    )
    @click.option(
        "-U",
        "--uds",
        "--unix-domain-socket",
        "uds",
        help="Bind to a UNIX domain socket",
        default=None,
    )
    @click.option("-d", "--debug", help="Run app in debug mode", is_flag=True, default=False)
    @click.option("-P", "--pdb", "--use-pdb", "pdb", help="Drop into PDB on an exception", is_flag=True, default=False)
    @click.option("-R", "--reload-dir", help="Directories to watch for file changes", multiple=True, default=())
    @click.option("-I", "--reload-include", help="Glob patterns to include in reload watch", multiple=True, default=())
    @click.option(
        "-E", "--reload-exclude", help="Glob patterns to exclude from reload watch", multiple=True, default=()
    )
    @click.option(
        "--ssl-certfile",
        type=click.Path(file_okay=True, exists=False, dir_okay=False, readable=True),
        help="SSL certificate file path",
        default=None,
    )
    @click.option(
        "--ssl-keyfile",
        type=click.Path(file_okay=True, exists=False, dir_okay=False, readable=True),
        help="SSL key file path",
        default=None,
    )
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
        "--create-self-signed-cert",
        help="If certificate and key are not found at specified locations, create a self-signed certificate",
        is_flag=True,
        default=False,
    )
    @click.option(
        "--topology",
        type=click.Choice(["auto", "embedded", "shm"], case_sensitive=False),
        default=None,
        help="Vertebra runtime topology (auto, embedded, or shm)",
    )
    @click.option("--threads", type=int, default=None, help="Number of worker threads per process")
    @click.option("--jit/--no-jit", default=None, help="Enable or disable CPython experimental JIT")
    @click.option(
        "--loop",
        type=click.Choice(LOOP_BACKEND_CHOICES, case_sensitive=False),
        default=None,
        help="Event loop backend",
    )
    @click.option("--asgi", is_flag=True, default=False, help="Run in pure ASGI mode without native fastpath")
    @click.option("--log-level", default="info", help="Server log level")
    @click.option("--drain-timeout", type=int, default=5000, help="Graceful drain timeout in milliseconds")
    @click.option(
        "--shutdown-timeout",
        type=int,
        default=None,
        help="Hard shutdown timeout in milliseconds (default: max(30000, drain_timeout + 5000))",
    )
    @click.option(
        "--with-workers/--no-workers",
        default=None,
        help="Co-locate background WorkerRunner lanes inside the server process",
    )
    @click.option("--queues", "worker_queues", default=None, help="Comma-separated queue lane names")
    @click.option("--lane-concurrency", "lane_concurrency", default=None, help="Comma-separated lane=limit assignments")
    @click.option("--no-banner", is_flag=True, default=False, help="Disable startup banner")
    def run_command(
        reload: bool,
        port: int,
        wc: int | None,
        host: str,
        fd: int | None,
        uds: str | None,
        debug: bool,
        pdb: bool,
        reload_dir: tuple[str, ...],
        reload_include: tuple[str, ...],
        reload_exclude: tuple[str, ...],
        ssl_certfile: str | None,
        ssl_keyfile: str | None,
        tls_profile: str,
        create_self_signed_cert: bool,
        topology: str | None,
        threads: int | None,
        jit: bool | None,
        loop: str | None,
        asgi: bool,
        log_level: str,
        drain_timeout: int,
        shutdown_timeout: int | None,
        with_workers: bool | None,
        worker_queues: str | None,
        lane_concurrency: str | None,
        no_banner: bool,
        ctx: click.Context | None = None,
    ) -> None:
        """Run a Litestar app on the supervised Vertebra Rust runtime."""
        try:
            effective_shutdown_timeout = resolve_shutdown_timeout_ms(drain_timeout, shutdown_timeout)
        except ValueError as exc:
            raise CLIError(str(exc), exit_code=EXIT_CONFIG_ERROR) from exc

        active_ctx = ctx or click.get_current_context(silent=True)
        raw_env = active_ctx.obj if active_ctx is not None else None
        if callable(raw_env):
            raw_env = raw_env()
            if active_ctx is not None:
                active_ctx.obj = raw_env

        app = getattr(raw_env, "app", None) or plugin._finalized_app
        app_path = (
            getattr(raw_env, "app_path", None)
            or os.environ.get("LITESTAR_APP")
            or os.environ.get("VERTEBRA_APP")
            or "app:app"
        )

        _env_keys = (
            "LITESTAR_DEBUG",
            "LITESTAR_PDB",
            "LITESTAR_PORT",
            "LITESTAR_HOST",
            "LITESTAR_APP",
            "VERTEBRA_APP",
            "VERTEBRA_OFFLOAD_CONFIG",
        )
        _saved_env = {key: os.environ.get(key) for key in _env_keys}
        try:
            if (debug or getattr(raw_env, "debug", False)) and app is not None:
                with contextlib.suppress(AttributeError, TypeError):
                    app.debug = True
                os.environ["LITESTAR_DEBUG"] = "1"
            if (pdb or getattr(raw_env, "pdb", False)) and app is not None:
                with contextlib.suppress(AttributeError, TypeError):
                    app.pdb_on_exception = True
                os.environ["LITESTAR_PDB"] = "1"

            os.environ["LITESTAR_PORT"] = str(port)
            os.environ["LITESTAR_HOST"] = host
            os.environ["LITESTAR_APP"] = str(app_path)
            os.environ["VERTEBRA_APP"] = str(app_path)

            cfg_enabled, cfg_queues, cfg_lanes = load_workers_pyproject_config(Path.cwd())
            effective_with_workers = cfg_enabled if with_workers is None else with_workers
            effective_queues = (
                tuple(q.strip() for q in worker_queues.split(",") if q.strip()) if worker_queues else cfg_queues
            )
            effective_lanes = dict(cfg_lanes)
            if lane_concurrency:
                effective_lanes.update(parse_lane_concurrency_map(lane_concurrency))

            is_dev = bool(reload or debug or getattr(raw_env, "debug", False))
            launch_env = ServerLaunchEnv(
                app_path=str(app_path),
                host=host,
                port=port,
                workers=wc,
                log_level=log_level,
                dev=is_dev,
                native=not asgi,
                topology=topology,
                threads=threads,
                jit=jit,
                loop=loop,
                with_workers=effective_with_workers,
                worker_queues=effective_queues or ("default",),
                worker_lane_concurrency=effective_lanes,
            )
            env = launch_env.to_environ()
            if reload:
                env["VERTEBRA_RELOAD"] = "1"
            if reload_dir:
                env["VERTEBRA_RELOAD_DIRS"] = os.pathsep.join(reload_dir)
            if reload_include:
                env["VERTEBRA_RELOAD_INCLUDES"] = ",".join(reload_include)
            if reload_exclude:
                env["VERTEBRA_RELOAD_EXCLUDES"] = ",".join(reload_exclude)
            if fd is not None:
                env["VERTEBRA_FD"] = str(fd)
            if uds is not None:
                env["VERTEBRA_UDS"] = str(uds)
            if ssl_certfile and ssl_keyfile:
                cert_path = Path(ssl_certfile).resolve()
                key_path = Path(ssl_keyfile).resolve()
                if not create_self_signed_cert:
                    if not cert_path.is_file():
                        raise CLIError(
                            f"SSL certificate file does not exist: {cert_path}",
                            exit_code=EXIT_CONFIG_ERROR,
                        )
                    if not key_path.is_file():
                        raise CLIError(
                            f"SSL key file does not exist: {key_path}",
                            exit_code=EXIT_CONFIG_ERROR,
                        )
                env["VERTEBRA_TLS_CERT"] = str(cert_path)
                env["VERTEBRA_TLS_KEY"] = str(key_path)
            elif ssl_certfile or ssl_keyfile:
                raise CLIError(
                    "Both --ssl-certfile and --ssl-keyfile must be provided together",
                    exit_code=EXIT_CONFIG_ERROR,
                )
            export_tls_profile(env, tls_profile, cert_option="--ssl-certfile", key_option="--ssl-keyfile")
            if create_self_signed_cert:
                env["VERTEBRA_SELF_SIGNED_CERT"] = "1"

            try:
                server_cmd = build_server_command()
            except SystemExit as exc:
                raise CLIError(
                    str(exc),
                    hint="Ensure vertebra-server binary is available/built.",
                    exit_code=EXIT_CONFIG_ERROR,
                ) from exc

            if not no_banner:
                render_banner(
                    mode="dev" if is_dev else "serve",
                    host=host,
                    port=port,
                    workers=wc or 1,
                )

            with enter_lifespan(app, app_path=str(app_path)):
                state = getattr(app, "state", None)
                offload_json = (
                    state.get("vertebra_offload_config_json") if state is not None and hasattr(state, "get") else None
                )
                if isinstance(offload_json, str) and offload_json:
                    env["VERTEBRA_OFFLOAD_CONFIG"] = offload_json
                exit_code = run_supervisor(
                    server_cmd=server_cmd,
                    env=env,
                    drain_timeout_ms=drain_timeout,
                    shutdown_timeout_ms=effective_shutdown_timeout,
                )
        finally:
            for key, prev_val in _saved_env.items():
                if prev_val is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = prev_val
        if exit_code != 0:
            sys.exit(exit_code)

    return run_command


register_litestar_cli_builder(build_litestar_run_command)
