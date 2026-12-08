"""CLI-sourced bearer token execution and output parsing for Databricks."""

from __future__ import annotations

import contextlib
import math
import os
import signal
import subprocess
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, Literal, NamedTuple

import msgspec

from vertebra._vertebra import OperationalError
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = (
    "AZURE_DATABRICKS_RESOURCE_ID",
    "DEFAULT_CLI_FALLBACK_TTL_SECONDS",
    "DEFAULT_CLI_TIMEOUT_SECONDS",
    "CliToken",
    "DatabricksCliProvider",
    "cli_argv",
    "parse_cli_output",
    "run_cli_token_command",
)

AZURE_DATABRICKS_RESOURCE_ID: Final[str] = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"
DEFAULT_CLI_TIMEOUT_SECONDS: Final[float] = 15.0
DEFAULT_CLI_FALLBACK_TTL_SECONDS: Final[float] = 300.0

type DatabricksCliProvider = Literal["databricks", "az", "gcloud"]


class CliToken(NamedTuple):
    """Bearer token and optional UTC expiration epoch timestamp parsed from CLI output."""

    token: str
    expires_at: float | None

    def __repr__(self) -> str:
        """Return a redacted representation omitting the raw bearer token."""
        return f"CliToken(token='<redacted>', expires_at={self.expires_at!r})"


def cli_argv(provider: DatabricksCliProvider, host_url: str) -> list[str]:
    """Build the argv sequence for a supported Databricks CLI token provider.

    Args:
        provider: Target CLI binary identifier (``"databricks"``, ``"az"``, or ``"gcloud"``).
        host_url: Normalized Databricks workspace URL required by the ``databricks`` CLI.

    Returns:
        Argument vector ready for ``subprocess.Popen(..., shell=False)``.

    Raises:
        ImproperConfigurationError: If ``provider`` is unsupported or ``host_url`` is invalid for ``databricks``.
    """
    if provider == "databricks":
        normalized_host = _validate_cli_host(host_url)
        return ["databricks", "auth", "token", "--host", normalized_host]
    if provider == "az":
        return [
            "az",
            "account",
            "get-access-token",
            "--resource",
            AZURE_DATABRICKS_RESOURCE_ID,
            "--output",
            "json",
        ]
    return ["gcloud", "auth", "print-access-token"]


def run_cli_token_command(argv: Sequence[str], *, timeout_s: float) -> str:
    """Execute a CLI token command with ``shell=False`` and a hard process-group timeout.

    On POSIX systems, the child runs in a new session so a timeout terminates the entire
    process group with ``SIGKILL`` and reaps the child before raising. Error messages never
    include command stdout or stderr to avoid leaking printed bearer tokens.

    Args:
        argv: Non-empty command and argument vector.
        timeout_s: Positive finite timeout in seconds.

    Returns:
        Captured standard output text from the command.

    Raises:
        ImproperConfigurationError: If ``argv`` is empty or ``timeout_s`` is not positive and finite.
        OperationalError: If the executable cannot be launched, times out, or exits non-zero.
    """
    _validate_positive_timeout(timeout_s, field_name="timeout_s")
    cmd = list(argv)
    if not cmd or not cmd[0].strip():
        msg = "CLI token command argv must begin with a non-empty executable name"
        raise ImproperConfigurationError(msg)

    cmd_name = cmd[0]
    try:
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            shell=False,
            start_new_session=(os.name == "posix"),
        )
    except OSError as exc:
        msg = f"Failed to execute CLI token command {cmd_name!r}: {type(exc).__name__}"
        raise OperationalError(msg) from exc

    with proc:
        try:
            stdout, _stderr = proc.communicate(timeout=timeout_s)
        except subprocess.TimeoutExpired as exc:
            _kill_and_reap_process_group(proc)
            msg = f"CLI token command {cmd_name!r} timed out after {timeout_s:g}s"
            raise OperationalError(msg) from exc

        if proc.returncode != 0:
            msg = f"CLI token command {cmd_name!r} exited with status {proc.returncode}"
            raise OperationalError(msg)
        return stdout


def parse_cli_output(provider: DatabricksCliProvider, stdout: str) -> CliToken:
    """Parse raw CLI stdout into a validated ``CliToken``.

    Args:
        provider: CLI provider that produced ``stdout``.
        stdout: Captured standard output text.

    Returns:
        Parsed ``CliToken`` containing the validated bearer token and optional UTC epoch expiry.

    Raises:
        ImproperConfigurationError: If the output cannot be parsed or yields an invalid token.
    """
    if provider == "databricks":
        return _parse_databricks_cli_json(stdout)
    if provider == "az":
        return _parse_az_cli_json(stdout)
    return _parse_gcloud_cli_stdout(stdout)


def _validate_positive_timeout(value: float, *, field_name: str) -> float:
    """Validate that a timeout value is finite and strictly positive."""
    if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
        msg = f"{field_name} must be a finite positive number, got {value!r}"
        raise ImproperConfigurationError(msg)
    return float(value)


def _validate_cli_host(host_url: str) -> str:
    """Validate and normalize a Databricks workspace host passed to the CLI."""
    if "\r" in host_url or "\n" in host_url or "\x00" in host_url:
        msg = "Databricks host URL must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    normalized = host_url.strip().rstrip("/")
    if not normalized:
        msg = "Databricks CLI provider requires a non-empty host_url"
        raise ImproperConfigurationError(msg)
    return normalized


def _validate_bearer_token(raw: object, *, label: str = "Databricks token") -> str:
    """Validate a bearer token string, rejecting blanks and CR/LF/NUL control characters."""
    if not isinstance(raw, str):
        msg = f"{label} must be a non-empty string"
        raise ImproperConfigurationError(msg)
    if "\r" in raw or "\n" in raw or "\x00" in raw:
        msg = f"{label} must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    cleaned = raw.strip()
    if not cleaned:
        msg = f"{label} must not be empty or whitespace-only"
        raise ImproperConfigurationError(msg)
    return cleaned


def _kill_and_reap_process_group(proc: subprocess.Popen[str]) -> None:
    """Terminate a timed-out subprocess group on POSIX and reap the child process."""
    if os.name == "posix":
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(proc.pid, signal.SIGKILL)
    with contextlib.suppress(ProcessLookupError, OSError):
        proc.kill()
    with contextlib.suppress(subprocess.TimeoutExpired, OSError):
        proc.communicate(timeout=1.0)
    if proc.poll() is None:
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=1.0)


def _decode_cli_json_object(stdout: str, *, provider: str) -> Mapping[str, Any]:
    """Decode CLI JSON stdout into a mapping without leaking raw output in error text."""
    try:
        decoded = decode_json(stdout)
    except (msgspec.DecodeError, ValueError, TypeError) as exc:
        msg = f"Malformed JSON output from {provider} CLI token command"
        raise ImproperConfigurationError(msg) from exc
    if not isinstance(decoded, Mapping):
        msg = f"Expected JSON object from {provider} CLI token command"
        raise ImproperConfigurationError(msg)
    return decoded


def _parse_timestamp_value(raw: Any, *, field_name: str) -> float:
    """Parse an epoch-seconds number, numeric string, or ISO-8601 timestamp into UTC epoch seconds."""
    if isinstance(raw, bool):
        msg = f"CLI token field {field_name!r} must be a valid timestamp"
        raise ImproperConfigurationError(msg)
    if isinstance(raw, int | float):
        ts = float(raw)
        if not math.isfinite(ts) or ts <= 0:
            msg = f"CLI token field {field_name!r} must be finite and positive"
            raise ImproperConfigurationError(msg)
        return ts
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            msg = f"CLI token field {field_name!r} must not be empty"
            raise ImproperConfigurationError(msg)
        try:
            numeric_ts = float(stripped)
        except ValueError:
            numeric_ts = None
        if numeric_ts is not None:
            if not math.isfinite(numeric_ts) or numeric_ts <= 0:
                msg = f"CLI token field {field_name!r} must be finite and positive"
                raise ImproperConfigurationError(msg)
            return numeric_ts
        try:
            dt = datetime.fromisoformat(stripped)
        except ValueError as exc:
            msg = f"CLI token field {field_name!r} must be a valid ISO-8601 timestamp"
            raise ImproperConfigurationError(msg) from exc
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        ts = dt.timestamp()
        if not math.isfinite(ts) or ts <= 0:
            msg = f"CLI token field {field_name!r} must be finite and positive"
            raise ImproperConfigurationError(msg)
        return ts
    msg = f"CLI token field {field_name!r} must be a valid timestamp"
    raise ImproperConfigurationError(msg)


def _parse_databricks_cli_json(stdout: str) -> CliToken:
    """Parse ``databricks auth token`` JSON output."""
    payload = _decode_cli_json_object(stdout, provider="databricks")
    token = _validate_bearer_token(payload.get("access_token"), label="databricks CLI access_token")
    raw_expiry = payload.get("expiry")
    expires_at = _parse_timestamp_value(raw_expiry, field_name="expiry") if raw_expiry is not None else None
    return CliToken(token=token, expires_at=expires_at)


def _parse_az_cli_json(stdout: str) -> CliToken:
    """Parse ``az account get-access-token --output json`` output."""
    payload = _decode_cli_json_object(stdout, provider="az")
    token = _validate_bearer_token(payload.get("accessToken"), label="az CLI accessToken")
    raw_expires_on = payload.get("expires_on")
    raw_expires_iso = payload.get("expiresOn")
    if raw_expires_on is not None:
        expires_at: float | None = _parse_timestamp_value(raw_expires_on, field_name="expires_on")
    elif raw_expires_iso is not None:
        expires_at = _parse_timestamp_value(raw_expires_iso, field_name="expiresOn")
    else:
        expires_at = None
    return CliToken(token=token, expires_at=expires_at)


def _parse_gcloud_cli_stdout(stdout: str) -> CliToken:
    """Parse single-line ``gcloud auth print-access-token`` stdout."""
    if "\r" in stdout:
        msg = "gcloud CLI token must not contain CR characters"
        raise ImproperConfigurationError(msg)
    single_line = stdout.removesuffix("\n")
    token = _validate_bearer_token(single_line, label="gcloud CLI token")
    return CliToken(token=token, expires_at=None)
