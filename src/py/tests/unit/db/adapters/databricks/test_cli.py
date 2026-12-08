"""Unit tests for Databricks CLI bearer token execution and output parsing."""

from __future__ import annotations

import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import pytest

from vertebra._vertebra import OperationalError
from vertebra.db.adapters.databricks._cli import (
    AZURE_DATABRICKS_RESOURCE_ID,
    DEFAULT_CLI_FALLBACK_TTL_SECONDS,
    DEFAULT_CLI_TIMEOUT_SECONDS,
    CliToken,
    DatabricksCliProvider,
    cli_argv,
    parse_cli_output,
    run_cli_token_command,
)
from vertebra.typing import ImproperConfigurationError


@pytest.mark.parametrize(
    ("provider", "host_url", "expected"),
    [
        (
            "databricks",
            "https://adb-12345.azuredatabricks.net/",
            ["databricks", "auth", "token", "--host", "https://adb-12345.azuredatabricks.net"],
        ),
        (
            "az",
            "https://adb-12345.azuredatabricks.net",
            [
                "az",
                "account",
                "get-access-token",
                "--resource",
                AZURE_DATABRICKS_RESOURCE_ID,
                "--output",
                "json",
            ],
        ),
        (
            "gcloud",
            "https://adb-12345.azuredatabricks.net",
            ["gcloud", "auth", "print-access-token"],
        ),
    ],
)
def test_cli_argv_builds_expected_command(
    provider: DatabricksCliProvider,
    host_url: str,
    expected: list[str],
) -> None:
    """Each supported CLI provider builds the exact expected non-shell argv vector."""
    assert cli_argv(provider, host_url) == expected


@pytest.mark.parametrize("bad_host", ["", "   ", "https://host\r\nEvil: 1", "https://host\x00"])
def test_cli_argv_rejects_invalid_databricks_host(bad_host: str) -> None:
    """The databricks CLI argv builder rejects empty or control-character host URLs."""
    with pytest.raises(ImproperConfigurationError):
        cli_argv("databricks", bad_host)


@pytest.mark.parametrize(
    ("provider", "stdout", "expected_token", "expected_expiry"),
    [
        (
            "databricks",
            '{"access_token": "dapi-cli-tok-1", "token_type": "Bearer", "expiry": "2030-01-02T03:04:05Z"}',
            "dapi-cli-tok-1",
            datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC).timestamp(),
        ),
        (
            "databricks",
            '{"access_token": "dapi-cli-tok-no-exp"}',
            "dapi-cli-tok-no-exp",
            None,
        ),
        (
            "az",
            '{"accessToken": "az-tok-epoch", "expires_on": 1893456000, "expiresOn": "2029-01-01 00:00:00.000000"}',
            "az-tok-epoch",
            1893456000.0,
        ),
        (
            "az",
            '{"accessToken": "az-tok-epoch-str", "expires_on": "1893456123"}',
            "az-tok-epoch-str",
            1893456123.0,
        ),
        (
            "az",
            '{"accessToken": "az-tok-iso", "expiresOn": "2030-06-15 10:20:30.000000"}',
            "az-tok-iso",
            datetime(2030, 6, 15, 10, 20, 30, tzinfo=UTC).timestamp(),
        ),
        (
            "gcloud",
            "ya29.gcloud-tok-1\n",
            "ya29.gcloud-tok-1",
            None,
        ),
        (
            "gcloud",
            "  ya29.gcloud-tok-padded  \n",
            "ya29.gcloud-tok-padded",
            None,
        ),
    ],
)
def test_parse_cli_output_parses_supported_providers(
    provider: DatabricksCliProvider,
    stdout: str,
    expected_token: str,
    expected_expiry: float | None,
) -> None:
    """CLI parsers extract tokens and optional UTC expiry timestamps for databricks, az, and gcloud."""
    parsed = parse_cli_output(provider, stdout)
    assert parsed == CliToken(token=expected_token, expires_at=expected_expiry)
    assert expected_token not in repr(parsed)


@pytest.mark.parametrize(
    ("provider", "stdout"),
    [
        ("databricks", ""),
        ("databricks", "not-json"),
        ("databricks", "[]"),
        ("databricks", '{"access_token": ""}'),
        ("databricks", '{"access_token": "   "}'),
        ("databricks", '{"access_token": "tok\\r\\nInjected: 1"}'),
        ("databricks", '{"access_token": "ok", "expiry": "not-a-date"}'),
        ("az", '{"accessToken": ""}'),
        ("az", '{"accessToken": "tok\\r\\nX: 1"}'),
        ("az", '{"accessToken": "ok", "expires_on": -10}'),
        ("gcloud", ""),
        ("gcloud", "   \n"),
        ("gcloud", "tok\r\n"),
        ("gcloud", "tok\r\nInjected: 1"),
        ("gcloud", "line1\nline2\n"),
    ],
)
def test_parse_cli_output_rejects_invalid_tokens_and_payloads(
    provider: DatabricksCliProvider,
    stdout: str,
) -> None:
    """Empty, whitespace-only, malformed, and CRLF-containing CLI outputs raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        parse_cli_output(provider, stdout)


@pytest.mark.parametrize("bad_timeout", [0, 0.0, -1.0, float("nan"), float("inf"), float("-inf"), False])
def test_run_cli_token_command_rejects_non_positive_timeout(bad_timeout: float) -> None:
    """Zero, negative, non-finite, or boolean timeouts fail before spawning any subprocess."""
    with pytest.raises(ImproperConfigurationError):
        run_cli_token_command([sys.executable, "-c", "print('ok')"], timeout_s=bad_timeout)


def test_run_cli_token_command_rejects_empty_argv() -> None:
    """An empty argv raises ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        run_cli_token_command([], timeout_s=1.0)


def test_run_cli_token_command_captures_stdout() -> None:
    """A zero-exit CLI command returns captured stdout unchanged."""
    out = run_cli_token_command([sys.executable, "-c", "print('cli-token-ok')"], timeout_s=5.0)
    assert out == "cli-token-ok\n"


def _is_process_terminated(pid: int) -> bool:
    """Return True when ``pid`` no longer exists or is a terminated zombie awaiting PID 1."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    stat_path = Path(f"/proc/{pid}/stat")
    if stat_path.is_file():
        stat_text = stat_path.read_text(encoding="utf-8")
        rparen = stat_text.rfind(")")
        if rparen != -1:
            fields = stat_text[rparen + 2 :].split()
            if fields and fields[0] == "Z":
                return True
    return False


def test_run_cli_token_command_kills_and_reaps_hung_child_and_group(tmp_path: Path) -> None:
    """A hung CLI child is reaped and its process-group grandchild is killed within the timeout."""
    pid_file = tmp_path / "pids.txt"
    script = (
        "import os, pathlib, subprocess, sys, time; "
        "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
        f"pathlib.Path({str(pid_file)!r}).write_text(f'{{os.getpid()}} {{p.pid}}', encoding='utf-8'); "
        "time.sleep(30)"
    )
    started = time.monotonic()
    with pytest.raises(OperationalError, match="timed out"):
        run_cli_token_command([sys.executable, "-c", script], timeout_s=0.25)
    elapsed = time.monotonic() - started
    assert elapsed < 2.0

    if os.name == "posix" and pid_file.is_file():
        child_pid, grandchild_pid = (int(part) for part in pid_file.read_text(encoding="utf-8").split())
        with pytest.raises(ProcessLookupError):
            os.kill(child_pid, 0)
        deadline = time.monotonic() + 1.0
        terminated = False
        while time.monotonic() < deadline:
            if _is_process_terminated(grandchild_pid):
                terminated = True
                break
            time.sleep(0.02)
        assert terminated


def test_run_cli_token_command_omits_stdout_token_on_non_zero_exit() -> None:
    """Non-zero exit raises OperationalError whose message omits any secret printed to stdout."""
    secret = "dapi_super_secret_leaked_token_999"
    script = f"import sys; print({secret!r}); sys.stderr.write({secret!r}); sys.exit(7)"
    with pytest.raises(OperationalError) as exc_info:
        run_cli_token_command([sys.executable, "-c", script], timeout_s=5.0)
    assert secret not in str(exc_info.value)
    assert "7" in str(exc_info.value)


def test_run_cli_token_command_missing_binary_raises_operational_error() -> None:
    """Launching a nonexistent CLI binary raises OperationalError."""
    with pytest.raises(OperationalError, match="Failed to execute CLI token command"):
        run_cli_token_command(["vertebra-nonexistent-cli-binary-xyz"], timeout_s=2.0)


def test_cli_constants_have_expected_defaults() -> None:
    """Public CLI resource ID and default timeout/TTL constants match the spec."""
    assert AZURE_DATABRICKS_RESOURCE_ID == "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"
    assert DEFAULT_CLI_TIMEOUT_SECONDS == 15.0
    assert DEFAULT_CLI_FALLBACK_TTL_SECONDS == 300.0
