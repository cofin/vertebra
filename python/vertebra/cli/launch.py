"""Server environment assembly for CLI run and dev commands."""

import contextlib
import os
import secrets
import stat
import sys
import sysconfig
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final, cast

import click
import msgspec

from vertebra.cli.errors import EXIT_CONFIG_ERROR, CLIError
from vertebra.server.loops import LOOP_BACKEND_CHOICES
from vertebra.server.mounts.spec import MountSpec, serialize_mount_specs
from vertebra.server.platform import CgroupQuota
from vertebra.telemetry.logger import VALID_LOG_FORMATS, VALID_LOG_LEVELS, parse_strict_bool
from vertebra.utils.config_tools import read_pyproject_section

__all__ = (
    "TLS_PROFILE_CHOICES",
    "ServerLaunchEnv",
    "export_reload_env",
    "export_tls_files",
    "export_tls_profile",
    "is_free_threaded_runtime",
    "load_logging_pyproject_config",
    "load_workers_pyproject_config",
    "parse_lane_concurrency_map",
    "resolve_server_command",
    "resolve_worker_lanes",
    "server_options",
    "write_text_atomic",
)

TLS_PROFILE_CHOICES: Final = ("compatible", "strict")
"""Values accepted by ``--tls-profile`` and ``VERTEBRA_TLS_PROFILE``."""


def write_text_atomic(path: Path, text: str, *, encoding: str = "utf-8") -> None:
    """Atomically write ``text`` to ``path`` via a same-directory temporary file and ``Path.replace``.

    Preserves the permission bits of an existing target file; new files are created with mode
    ``0o666`` masked by the process umask without mutating the process-global umask.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        existing_mode: int | None = stat.S_IMODE(path.stat().st_mode)
    except FileNotFoundError:
        existing_mode = None
    open_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_BINARY", 0)
    create_mode = 0o600 if existing_mode is not None else 0o666
    for _ in range(16):
        tmp_path = path.parent / f".{path.name}.{secrets.token_hex(8)}.tmp"
        try:
            fd = os.open(tmp_path, open_flags, create_mode)
        except FileExistsError:
            continue
        break
    else:
        msg = f"Failed to allocate a unique temporary file for {path}"
        raise FileExistsError(msg)
    try:
        with os.fdopen(fd, "w", encoding=encoding) as handle:
            handle.write(text)
            handle.flush()
            if existing_mode is not None and hasattr(os, "fchmod"):
                os.fchmod(handle.fileno(), existing_mode)
            os.fsync(handle.fileno())
        if existing_mode is not None and not hasattr(os, "fchmod"):
            tmp_path.chmod(existing_mode)
        tmp_path.replace(path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise


def export_tls_files(
    env: dict[str, str],
    cert_file: str | None,
    key_file: str | None,
    *,
    cert_option: str,
    key_option: str,
    require_existing: bool = False,
) -> None:
    """Validate and write resolved TLS certificate and key paths into ``env``."""
    if cert_file and key_file:
        cert_path = Path(cert_file).resolve()
        key_path = Path(key_file).resolve()
        if require_existing:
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
    elif cert_file or key_file:
        raise CLIError(
            f"Both {cert_option} and {key_option} must be provided together",
            exit_code=EXIT_CONFIG_ERROR,
        )


def export_reload_env(
    env: dict[str, str],
    *,
    reload: bool,
    reload_dir: Sequence[str] = (),
    reload_include: Sequence[str] = (),
    reload_exclude: Sequence[str] = (),
) -> None:
    """Write ``VERTEBRA_RELOAD*`` variables into ``env`` for hot-reload execution."""
    if reload:
        env["VERTEBRA_RELOAD"] = "1"
    if reload_dir:
        env["VERTEBRA_RELOAD_DIRS"] = os.pathsep.join(reload_dir)
    if reload_include:
        env["VERTEBRA_RELOAD_INCLUDES"] = ",".join(reload_include)
    if reload_exclude:
        env["VERTEBRA_RELOAD_EXCLUDES"] = ",".join(reload_exclude)


def resolve_server_command(builder: Callable[[], list[str]]) -> list[str]:
    """Invoke ``builder`` and convert ``SystemExit`` into a configuration ``CLIError``."""
    try:
        return builder()
    except SystemExit as exc:
        raise CLIError(
            str(exc),
            hint="Ensure vertebra-server binary is available/built.",
            exit_code=EXIT_CONFIG_ERROR,
        ) from exc


def export_tls_profile(env: dict[str, str], tls_profile: str, *, cert_option: str, key_option: str) -> None:
    """Write ``VERTEBRA_TLS_PROFILE`` into the launch environment.

    Call this after the certificate and key options have been written to ``env`` so a
    certificate and key inherited from the parent environment also satisfy the check.

    Args:
        env: Launch environment passed to the server process.
        tls_profile: Profile name from ``TLS_PROFILE_CHOICES`` in any letter case.
        cert_option: Command-line option that names the certificate, used in the error message.
        key_option: Command-line option that names the private key, used in the error message.

    Raises:
        CLIError: If the ``strict`` profile is selected without both a certificate and a key.
    """
    profile = tls_profile.strip().lower()
    if profile == "strict" and not (env.get("VERTEBRA_TLS_CERT") and env.get("VERTEBRA_TLS_KEY")):
        raise CLIError(
            f"--tls-profile strict requires both {cert_option} and {key_option}",
            hint="The strict profile only applies to HTTPS listeners.",
            exit_code=EXIT_CONFIG_ERROR,
        )
    env["VERTEBRA_TLS_PROFILE"] = profile


def is_free_threaded_runtime() -> bool:
    """Return True when the active interpreter runs with Py_GIL_DISABLED."""
    gil_disabled = sysconfig.get_config_var("Py_GIL_DISABLED")
    if gil_disabled not in (None, 0, "0", ""):
        return True
    gil_check = getattr(sys, "_is_gil_enabled", None)
    if callable(gil_check):
        return not bool(gil_check())
    return False


def parse_lane_concurrency_map(raw: str | None) -> dict[str, int]:
    """Parse a comma-separated lane=concurrency specification into a dictionary."""
    if not raw:
        return {}
    result: dict[str, int] = {}
    for entry in raw.split(","):
        token = entry.strip()
        if not token or "=" not in token:
            continue
        lane_name, raw_limit = token.split("=", 1)
        lane_key = lane_name.strip()
        if not lane_key:
            continue
        try:
            result[lane_key] = max(1, int(raw_limit.strip()))
        except ValueError:
            continue
    return result


def server_options[F: Callable[..., Any]](func: F) -> F:
    """Attach the server, logging, protocol, and worker options shared by ``vtb run`` and ``vtb dev``."""
    options = (
        click.option(
            "--lane-concurrency",
            "lane_concurrency",
            default=None,
            help="Comma-separated lane=limit assignments (e.g. default=4,embeddings=1)",
        ),
        click.option(
            "--queues",
            "worker_queues",
            default=None,
            help="Comma-separated queue lane names for co-located workers (e.g. default,embeddings)",
        ),
        click.option(
            "--with-workers/--no-workers",
            default=None,
            help="Co-locate background WorkerRunner lanes inside the server process",
        ),
        click.option(
            "--loop",
            type=click.Choice(LOOP_BACKEND_CHOICES, case_sensitive=False),
            default=None,
            help="Event loop backend (auto, uvloop, winloop, rloop, zuvloop, or asyncio; inherits VERTEBRA_LOOP, default auto)",
        ),
        click.option(
            "--interface",
            type=click.Choice(["auto", "asgi", "rsgi", "rsgi-sync", "wsgi"], case_sensitive=False),
            default="auto",
            help="Gateway protocol interface (auto, asgi, rsgi, rsgi-sync, or wsgi)",
        ),
        click.option("--asgi", is_flag=True, default=False, help="Run in ASGI mode (disable native pipeline)"),
        click.option("--access-log-format", default=None, help="HTTP access log format"),
        click.option("--access-log/--no-access-log", default=None, help="Enable or disable HTTP access logs"),
        click.option(
            "--log-format",
            type=click.Choice(["auto", "plain", "json", "pretty"], case_sensitive=False),
            default=None,
            help="Log output format (auto, plain, json, or pretty)",
        ),
        click.option(
            "--log-level",
            type=click.Choice(["trace", "debug", "info", "warn", "warning", "error", "critical"], case_sensitive=False),
            default=None,
            help="Log level (default: info)",
        ),
        click.option(
            "--stream-queue-depth",
            type=int,
            default=None,
            help="Bounded per-stream response frame queue depth (minimum 1, default 64)",
        ),
        click.option("--port", type=int, default=8000, help="Port to bind to"),
        click.option("--host", default="127.0.0.1", help="Host to bind to"),
    )
    decorated: Any = func
    for opt in options:
        decorated = opt(decorated)
    return cast("F", decorated)


def resolve_worker_lanes(
    *,
    with_workers: bool | None,
    worker_queues: str | None,
    lane_concurrency: str | None,
    concurrency: int | None = None,
    project_dir: Path | None = None,
) -> tuple[bool, tuple[str, ...], dict[str, int]]:
    """Merge CLI worker flags with ``[tool.vertebra.workers]`` configuration."""
    cfg_enabled, cfg_queues, cfg_lanes = load_workers_pyproject_config(project_dir or Path.cwd())
    effective_with_workers = cfg_enabled if with_workers is None else with_workers
    effective_queues = tuple(q.strip() for q in worker_queues.split(",") if q.strip()) if worker_queues else cfg_queues
    resolved_queues = effective_queues or ("default",)
    effective_lanes = dict(cfg_lanes)
    if lane_concurrency:
        effective_lanes.update(parse_lane_concurrency_map(lane_concurrency))
    if concurrency is not None:
        effective_lanes = {**dict.fromkeys(resolved_queues, concurrency), **effective_lanes}
    return effective_with_workers, resolved_queues, effective_lanes


def load_workers_pyproject_config(
    project_dir: Path | None = None,
) -> tuple[bool, tuple[str, ...], dict[str, int]]:
    """Read [tool.vertebra.workers] settings from pyproject.toml when present."""
    root = project_dir if project_dir is not None else Path.cwd()
    pyproject_path = root / "pyproject.toml"
    if not pyproject_path.is_file():
        return False, ("default",), {}
    workers_cfg = read_pyproject_section("workers", start_path=pyproject_path)
    if not workers_cfg:
        return False, ("default",), {}

    enabled = bool(workers_cfg.get("enabled_in_run", False))
    raw_queues = workers_cfg.get("queues")
    queues: tuple[str, ...] = ("default",)
    if isinstance(raw_queues, list | tuple):
        parsed_q = tuple(str(q).strip() for q in raw_queues if str(q).strip())
        if parsed_q:
            queues = parsed_q
    elif isinstance(raw_queues, str) and raw_queues.strip():
        parsed_q = tuple(q.strip() for q in raw_queues.split(",") if q.strip())
        if parsed_q:
            queues = parsed_q

    raw_lanes = workers_cfg.get("lanes")
    lane_map: dict[str, int] = {}
    if isinstance(raw_lanes, dict):
        for k, v in raw_lanes.items():
            key = str(k).strip()
            if not key:
                continue
            try:
                lane_map[key] = max(1, int(v))
            except (TypeError, ValueError):
                continue
    return enabled, queues, lane_map


def load_logging_pyproject_config(project_dir: Path | None = None) -> dict[str, Any]:
    """Read explicitly declared [tool.vertebra.logging] overrides from pyproject.toml when present."""
    pyproject_path = (project_dir or Path.cwd()) / "pyproject.toml"
    if not pyproject_path.is_file():
        return {}
    section = read_pyproject_section("logging", start_path=pyproject_path)
    config: dict[str, Any] = {}

    if "level" in section:
        raw_level = section["level"]
        level = raw_level.strip().lower() if isinstance(raw_level, str) else str(raw_level).strip().lower()
        if level:
            if level not in VALID_LOG_LEVELS:
                msg = (
                    f"Invalid [tool.vertebra.logging] level {raw_level!r}; "
                    f"expected one of {', '.join(sorted(VALID_LOG_LEVELS))}"
                )
                raise CLIError(msg, exit_code=EXIT_CONFIG_ERROR)
            config["level"] = level

    parsed_json_format: bool | None = None
    if "json_format" in section:
        try:
            parsed_json_format = parse_strict_bool(section["json_format"], field="json_format")
        except ValueError as exc:
            raise CLIError(str(exc), exit_code=EXIT_CONFIG_ERROR) from exc

    raw_format = section.get("format")
    log_format = (
        raw_format.strip().lower()
        if isinstance(raw_format, str)
        else str(raw_format).strip().lower()
        if "format" in section
        else ""
    )
    if log_format:
        if log_format not in VALID_LOG_FORMATS:
            msg = (
                f"Invalid [tool.vertebra.logging] format {raw_format!r}; "
                f"expected one of {', '.join(sorted(VALID_LOG_FORMATS))}"
            )
            raise CLIError(msg, exit_code=EXIT_CONFIG_ERROR)
        config["log_format"] = log_format
    elif parsed_json_format is not None:
        config["log_format"] = "json" if parsed_json_format else "plain"

    if "access_log_enabled" in section:
        try:
            config["access_log_enabled"] = parse_strict_bool(
                section["access_log_enabled"],
                field="access_log_enabled",
            )
        except ValueError as exc:
            raise CLIError(str(exc), exit_code=EXIT_CONFIG_ERROR) from exc

    if "access_log_format" in section:
        access_log_format = str(section["access_log_format"]).strip()
        if access_log_format:
            config["access_log_format"] = access_log_format
    return config


class ServerLaunchEnv(msgspec.Struct, frozen=True):
    """Server environment configuration for running or developing Vertebra applications."""

    app_path: str
    host: str
    port: int
    workers: int | None = None
    log_level: str | None = None
    dev: bool = False
    native: bool = True
    topology: str | None = None
    threads: int | None = None
    jit: bool | None = None
    loop: str | None = None
    with_workers: bool = False
    worker_queues: tuple[str, ...] = ("default",)
    worker_lane_concurrency: dict[str, int] = msgspec.field(default_factory=dict)
    zpages: bool = False
    zpages_token: str | None = None
    mounts: tuple[MountSpec, ...] = ()
    base_app_path: str | None = None
    log_format: str | None = None
    access_log: bool | None = None
    access_log_format: str | None = None
    stream_queue_depth: int | None = None
    bot_loops: str | None = None
    app_dir: Path | None = None

    def __post_init__(self) -> None:
        """Validate server launch settings."""
        if self.stream_queue_depth is not None and self.stream_queue_depth < 1:
            msg = "stream_queue_depth must be >= 1"
            raise ValueError(msg)
        if self.log_level is not None and self.log_level.strip().lower() not in VALID_LOG_LEVELS:
            msg = f"Unsupported log level {self.log_level!r}; expected one of {sorted(VALID_LOG_LEVELS)}"
            raise ValueError(msg)
        if self.log_format is not None and self.log_format.strip().lower() not in VALID_LOG_FORMATS:
            msg = f"Unsupported log format {self.log_format!r}; expected one of {sorted(VALID_LOG_FORMATS)}"
            raise ValueError(msg)

    def to_environ(self, base: Mapping[str, str] | None = None) -> dict[str, str]:
        """Assemble environment variables dictionary while preserving omitted runtime overrides."""
        env = dict(base) if base is not None else os.environ.copy()
        env.update(
            {
                "VERTEBRA_SERVER_ACTIVE": "1",
                "VERTEBRA_APP": self.app_path,
                "LITESTAR_APP": self.app_path,
                "VERTEBRA_PYTHON_APP": self.app_path,
                "VERTEBRA_PYTHON_BIN": sys.executable,
                "PYTHONPATH": self._build_pythonpath(env.get("PYTHONPATH", "")),
                "VERTEBRA_HOST": self.host,
                "VERTEBRA_PORT": str(self.port),
                "VERTEBRA_NATIVE": "1" if self.native else "0",
            }
        )
        self._apply_logging_env(env)
        self._apply_runtime_env(env)
        self._apply_feature_env(env)
        return env

    def _build_pythonpath(self, existing: str) -> str:
        """Build deduplicated ``PYTHONPATH`` from ``app_dir``, cwd, site-packages, and inherited entries."""
        cwd = str(Path.cwd())
        path_entries: list[str] = []
        if self.app_dir is not None:
            path_entries.append(str(self.app_dir.resolve()))
        if cwd not in path_entries:
            path_entries.append(cwd)
        for key in ("purelib", "platlib"):
            candidate = sysconfig.get_path(key)
            if candidate and candidate not in path_entries:
                path_entries.append(candidate)
        if existing:
            for item in existing.split(os.pathsep):
                if item and item not in path_entries:
                    path_entries.append(item)
        return os.pathsep.join(path_entries)

    def _resolve_topology(self, env: Mapping[str, str]) -> str:
        """Resolve ``VERTEBRA_TOPOLOGY`` from explicit config, environment, worker count, and GIL mode."""
        raw_topology = (self.topology or env.get("VERTEBRA_TOPOLOGY") or "auto").strip().lower()
        if raw_topology not in {"", "auto"}:
            return raw_topology
        effective_workers = self.workers
        if effective_workers is None:
            raw_workers = env.get("VERTEBRA_WORKERS", "").strip()
            worker_digits = raw_workers.removeprefix("-")
            if worker_digits.isascii() and worker_digits.isdigit():
                effective_workers = int(raw_workers)
        if effective_workers is not None and effective_workers > 1 and not is_free_threaded_runtime():
            return "shm"
        return "embedded"

    def _apply_logging_env(self, env: dict[str, str]) -> None:
        resolved_log_level = (self.log_level or env.get("VERTEBRA_LOG_LEVEL") or "info").strip().lower()
        env["VERTEBRA_LOG_LEVEL"] = resolved_log_level or "info"
        resolved_log_format = (self.log_format or env.get("VERTEBRA_LOG_FORMAT") or "auto").strip().lower()
        env["VERTEBRA_LOG_FORMAT"] = resolved_log_format or "auto"
        if self.access_log is True:
            env["VERTEBRA_ACCESS_LOG"] = "1"
        elif self.access_log is False:
            env["VERTEBRA_ACCESS_LOG"] = "0"
        self._set_trimmed_env(env, "VERTEBRA_ACCESS_LOG_FORMAT", self.access_log_format)

    def _apply_runtime_env(self, env: dict[str, str]) -> None:
        raw_loop = (self.loop if self.loop is not None else env.get("VERTEBRA_LOOP") or "auto").strip()
        resolved_loop = raw_loop if ":" in raw_loop else raw_loop.lower()
        env["VERTEBRA_LOOP"] = resolved_loop or "auto"
        resolved_topology = self._resolve_topology(env)
        env["VERTEBRA_TOPOLOGY"] = resolved_topology
        if self.workers is not None:
            env["VERTEBRA_WORKERS"] = str(self.workers)
        elif not env.get("VERTEBRA_WORKERS", "").strip():
            env["VERTEBRA_WORKERS"] = "1" if resolved_topology == "shm" else "0"
        if self.threads is not None:
            env["VERTEBRA_THREADS"] = str(self.threads)
        elif not env.get("VERTEBRA_THREADS", "").strip():
            env["VERTEBRA_THREADS"] = str(CgroupQuota.effective_cpu_count())
        if self.jit is True:
            env["PYTHON_JIT"] = "1"
        elif self.jit is False:
            env["PYTHON_JIT"] = "0"

    def _apply_feature_env(self, env: dict[str, str]) -> None:
        if self.dev:
            env["VERTEBRA_DEV"] = "1"
        if self.with_workers:
            env["VERTEBRA_WITH_WORKERS"] = "1"
            queues_csv = ",".join(q for q in self.worker_queues if q) or "default"
            env["VERTEBRA_WORKER_QUEUES"] = queues_csv
            if self.worker_lane_concurrency:
                env["VERTEBRA_WORKER_LANE_CONCURRENCY"] = ",".join(
                    f"{k}={v}" for k, v in self.worker_lane_concurrency.items()
                )
        if self.zpages:
            env["VERTEBRA_ZPAGES_ENABLED"] = "1"
        self._set_trimmed_env(env, "VERTEBRA_ZPAGES_TOKEN", self.zpages_token)
        if self.mounts:
            env["VERTEBRA_MOUNTS"] = serialize_mount_specs(self.mounts)
        if self.base_app_path:
            env["VERTEBRA_BASE_APP"] = self.base_app_path
        if self.stream_queue_depth is not None:
            env["VERTEBRA_STREAM_QUEUE_DEPTH"] = str(self.stream_queue_depth)
        self._set_trimmed_env(env, "VERTEBRA_BOT_LOOPS", self.bot_loops)

    @staticmethod
    def _set_trimmed_env(env: dict[str, str], key: str, value: str | None) -> None:
        """Write ``value.strip()`` to ``env[key]`` when non-empty."""
        if value is not None:
            trimmed = value.strip()
            if trimmed:
                env[key] = trimmed
