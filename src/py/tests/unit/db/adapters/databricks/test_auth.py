"""Unit tests for DatabricksTokenProvider credential resolution, OAuth M2M, and caching."""

import base64
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs

import pytest

from vertebra._vertebra import OperationalError
from vertebra.db.adapters.databricks import _cli as cli_module
from vertebra.db.adapters.databricks import auth as auth_module
from vertebra.db.adapters.databricks._cli import DEFAULT_CLI_FALLBACK_TTL_SECONDS
from vertebra.db.adapters.databricks.auth import (
    DEFAULT_EXPIRY_MARGIN_SECONDS,
    DEFAULT_OAUTH_SCOPE,
    DEFAULT_OAUTH_TIMEOUT_SECONDS,
    DatabricksTokenProvider,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


class _OAuthServerState:
    """Shared request recorder and response sequence for the loopback OAuth server."""

    def __init__(self, responses: list[tuple[int, dict[str, Any]]]) -> None:
        self.responses = list(responses)
        self.requests: list[dict[str, Any]] = []
        self.lock = threading.Lock()


@pytest.fixture
def start_oauth_server() -> "Iterator[Any]":
    """Yield a factory that starts a loopback ``/oidc/v1/token`` HTTP server and shuts it down after the test."""
    servers: list[ThreadingHTTPServer] = []

    def _start(responses: list[tuple[int, dict[str, Any]]]) -> tuple[str, _OAuthServerState]:
        state = _OAuthServerState(responses)

        class _Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length).decode("utf-8")
                with state.lock:
                    idx = len(state.requests)
                    state.requests.append(
                        {
                            "path": self.path,
                            "authorization": self.headers.get("Authorization"),
                            "content_type": self.headers.get("Content-Type"),
                            "form": parse_qs(raw_body),
                        }
                    )
                    status, payload = state.responses[min(idx, len(state.responses) - 1)]
                body = encode_json_bytes(payload)
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                _ = (format, args)

        server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        servers.append(server)
        thread = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        thread.start()
        return f"http://127.0.0.1:{server.server_port}", state

    yield _start

    for srv in servers:
        srv.shutdown()
        srv.server_close()


def test_pat_wins_over_env_and_config_file(tmp_path: "Path") -> None:
    """Explicit PAT takes precedence over environment variables and config-file tokens."""
    cfg_file = tmp_path / ".databrickscfg"
    cfg_file.write_text("[DEFAULT]\ntoken = cfg-tok\n", encoding="utf-8")
    provider = DatabricksTokenProvider(
        host="adb-123.azuredatabricks.net",
        token="dapi-explicit-pat",
        config_file=cfg_file,
        environ={"DATABRICKS_TOKEN": "dapi-env-pat"},
    )
    assert provider.is_static() is True
    assert provider.get_token() == "dapi-explicit-pat"
    assert provider.get_token(force_refresh=True) == "dapi-explicit-pat"
    assert "dapi-explicit-pat" not in repr(provider)


@pytest.mark.parametrize("bad_token", ["", "   ", "tok\r\n", "tok\r\nInjected: 1", "tok\nnext"])
def test_pat_rejects_blank_and_crlf_tokens(bad_token: str) -> None:
    """Blank, whitespace-only, and CRLF PAT tokens raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        DatabricksTokenProvider(
            host="adb-123.azuredatabricks.net",
            token=bad_token,
            environ={},
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"cli_timeout_s": 0.0},
        {"cli_timeout_s": -5.0},
        {"oauth_timeout_s": 0.0},
        {"oauth_timeout_s": -1.0},
        {"expiry_margin_s": -1.0},
    ],
)
def test_invalid_timeouts_raise_improper_configuration(kwargs: dict[str, Any]) -> None:
    """Non-positive timeouts and negative expiry margins raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        DatabricksTokenProvider(
            host="adb-123.azuredatabricks.net",
            token="dapi-valid",
            environ={},
            **kwargs,
        )


def test_oauth_m2m_exchanges_caches_refreshes_and_bypasses(
    start_oauth_server: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OAuth M2M posts Basic auth + form body, caches within TTL, refreshes near expiry, and honors force_refresh."""
    base_url, state = start_oauth_server(
        [
            (200, {"access_token": "oauth-tok-1", "expires_in": 300}),
            (200, {"access_token": "oauth-tok-2", "expires_in": 300}),
            (200, {"access_token": "oauth-tok-3", "expires_in": 300}),
        ]
    )
    clock = [1_000_000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])

    provider = DatabricksTokenProvider(
        host=base_url,
        client_id="svc-client",
        client_secret="svc-secret",
        oauth_scope="sql-api",
        expiry_margin_s=60.0,
        environ={},
    )
    assert provider.is_static() is False
    assert "svc-secret" not in repr(provider)

    assert provider.get_token() == "oauth-tok-1"
    assert len(state.requests) == 1
    req = state.requests[0]
    assert req["path"] == "/oidc/v1/token"
    expected_basic = base64.b64encode(b"svc-client:svc-secret").decode("ascii")
    assert req["authorization"] == f"Basic {expected_basic}"
    assert req["form"] == {"grant_type": ["client_credentials"], "scope": ["sql-api"]}

    clock[0] += 100.0
    assert provider.get_token() == "oauth-tok-1"
    assert len(state.requests) == 1

    clock[0] += 150.0
    assert provider.get_token() == "oauth-tok-2"
    assert len(state.requests) == 2

    assert provider.get_token(force_refresh=True) == "oauth-tok-3"
    assert len(state.requests) == 3

    provider.clear_cache()
    assert provider.get_token() == "oauth-tok-3"
    assert len(state.requests) == 4


def test_oauth_http_error_raises_operational_error_without_secret_leak(start_oauth_server: Any) -> None:
    """Non-200 OAuth responses raise OperationalError without leaking client credentials."""
    base_url, _state = start_oauth_server([(401, {"error": "invalid_client"})])
    provider = DatabricksTokenProvider(
        host=base_url,
        client_id="my-client",
        client_secret="top-secret-value-xyz",
        environ={},
    )
    with pytest.raises(OperationalError, match="HTTP 401") as exc_info:
        provider.get_token()
    assert "top-secret-value-xyz" not in str(exc_info.value)


def test_oauth_rejects_non_loopback_plain_http() -> None:
    """OAuth M2M rejects non-loopback plain http:// hosts to protect HTTP Basic credentials."""
    with pytest.raises(ImproperConfigurationError, match="HTTPS"):
        DatabricksTokenProvider(
            host="http://adb-123.azuredatabricks.net",
            client_id="cid",
            client_secret="csec",
            environ={},
        )


def test_environ_resolution_prefers_token_then_oauth(start_oauth_server: Any) -> None:
    """Injected environ resolves DATABRICKS_TOKEN as static PAT or falls back to client credentials."""
    pat_provider = DatabricksTokenProvider(
        host="adb-123.azuredatabricks.net",
        environ={
            "DATABRICKS_TOKEN": "dapi-from-env",
            "DATABRICKS_CLIENT_ID": "ignored-id",
            "DATABRICKS_CLIENT_SECRET": "ignored-secret",
        },
    )
    assert pat_provider.is_static() is True
    assert pat_provider.get_token() == "dapi-from-env"

    base_url, state = start_oauth_server([(200, {"access_token": "env-oauth-tok", "expires_in": 600})])
    oauth_provider = DatabricksTokenProvider(
        host=base_url,
        environ={
            "DATABRICKS_CLIENT_ID": "env-cid",
            "DATABRICKS_CLIENT_SECRET": "env-csec",
        },
    )
    assert oauth_provider.is_static() is False
    assert oauth_provider.get_token() == "env-oauth-tok"
    assert len(state.requests) == 1


def test_config_file_default_and_named_profiles(tmp_path: "Path", start_oauth_server: Any) -> None:
    """Config file resolves DEFAULT PAT and named OAuth profiles without bleeding DEFAULT into named sections."""
    cfg_file = tmp_path / ".databrickscfg"
    cfg_file.write_text(
        "[DEFAULT]\n"
        "host = https://default.example.com\n"
        "token = dapi-default-profile\n\n"
        "[prod]\n"
        "client_id = prod-cid\n"
        "client_secret = prod-csec\n",
        encoding="utf-8",
    )

    default_provider = DatabricksTokenProvider(
        host="adb-123.azuredatabricks.net",
        config_file=cfg_file,
        environ={},
    )
    assert default_provider.is_static() is True
    assert default_provider.get_token() == "dapi-default-profile"

    base_url, state = start_oauth_server([(200, {"access_token": "prod-oauth-tok", "expires_in": 600})])
    prod_provider = DatabricksTokenProvider(
        host=base_url,
        config_file=cfg_file,
        config_profile="prod",
        environ={},
    )
    assert prod_provider.is_static() is False
    assert prod_provider.get_token() == "prod-oauth-tok"
    expected_basic = base64.b64encode(b"prod-cid:prod-csec").decode("ascii")
    assert state.requests[0]["authorization"] == f"Basic {expected_basic}"


@pytest.mark.parametrize("mode", ["zero_arg", "positional_arg", "kwonly_arg"])
def test_callback_zero_and_one_arg_through_make_callback(mode: str) -> None:
    """0-arg and 1-arg callbacks dispatch cleanly through get_token() and make_callback()."""
    seen: list[bool | None] = []

    if mode == "zero_arg":

        def _zero_cb() -> str:
            seen.append(None)
            return f"cb-zero-{len(seen)}"

        user_cb: Any = _zero_cb
    elif mode == "positional_arg":

        def _pos_cb(force_refresh: bool) -> str:
            seen.append(force_refresh)
            return f"cb-pos-{force_refresh}"

        user_cb = _pos_cb
    else:

        def _kw_cb(*, force_refresh: bool = False) -> str:
            seen.append(force_refresh)
            return f"cb-kw-{force_refresh}"

        user_cb = _kw_cb

    provider = DatabricksTokenProvider(
        host="adb-123.azuredatabricks.net",
        token_callback=user_cb,
        token="dapi-lower-precedence",
        environ={},
    )
    assert provider.is_static() is False
    cb = provider.make_callback()
    first = cb(False)
    second = cb(True)

    if mode == "zero_arg":
        assert (first, second) == ("cb-zero-1", "cb-zero-2")
        assert seen == [None, None]
    elif mode == "positional_arg":
        assert (first, second) == ("cb-pos-False", "cb-pos-True")
        assert seen == [False, True]
    else:
        assert (first, second) == ("cb-kw-False", "cb-kw-True")
        assert seen == [False, True]


def test_cli_provider_gcloud_caches_with_fallback_ttl(monkeypatch: pytest.MonkeyPatch) -> None:
    """Explicit cli_provider='gcloud' invokes run_cli_token_command once and caches for the fallback TTL."""
    calls: list[tuple[list[str], float]] = []
    clock = [2_000_000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])

    def _fake_run(argv: Any, *, timeout_s: float) -> str:
        calls.append((list(argv), timeout_s))
        return f"test-gcloud-token-placeholder-{len(calls)}\n"

    monkeypatch.setattr(auth_module, "run_cli_token_command", _fake_run)
    monkeypatch.setattr(cli_module, "run_cli_token_command", _fake_run)

    provider = DatabricksTokenProvider(
        host="adb-123.azuredatabricks.net",
        cli_provider="gcloud",
        cli_timeout_s=7.5,
        expiry_margin_s=30.0,
        environ={},
    )
    assert provider.is_static() is False
    assert provider.get_token() == "test-gcloud-token-placeholder-1"
    assert calls == [(["gcloud", "auth", "print-access-token"], 7.5)]

    clock[0] += DEFAULT_CLI_FALLBACK_TTL_SECONDS - 60.0
    assert provider.get_token() == "test-gcloud-token-placeholder-1"
    assert len(calls) == 1

    clock[0] += 40.0
    assert provider.get_token() == "test-gcloud-token-placeholder-2"
    assert len(calls) == 2

    assert provider.get_token(force_refresh=True) == "test-gcloud-token-placeholder-3"
    assert len(calls) == 3


def test_ambient_cli_never_runs_implicitly_in_auto_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """Auto mode raises ImproperConfigurationError instead of silently spawning any ambient CLI."""
    invoked = False

    def _fail_if_called(argv: Any, *, timeout_s: float) -> str:
        nonlocal invoked
        _ = (argv, timeout_s)
        invoked = True
        return "should-not-run\n"

    monkeypatch.setattr(auth_module, "run_cli_token_command", _fail_if_called)

    with pytest.raises(ImproperConfigurationError, match="No Databricks authentication credentials"):
        DatabricksTokenProvider(host="adb-123.azuredatabricks.net", environ={})
    assert invoked is False


def test_oauth_concurrent_cold_cache_fetches_once(start_oauth_server: Any) -> None:
    """Concurrent callers racing on a cold OAuth cache execute a single token exchange under the lock."""
    base_url, state = start_oauth_server([(200, {"access_token": "shared-oauth-tok", "expires_in": 600})])
    provider = DatabricksTokenProvider(
        host=base_url,
        client_id="cid",
        client_secret="csec",
        environ={},
    )
    workers = 6
    barrier = threading.Barrier(workers)
    results: list[str] = [""] * workers

    def _worker(idx: int) -> None:
        barrier.wait()
        results[idx] = provider.get_token()

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5.0)

    assert results == ["shared-oauth-tok"] * workers
    assert len(state.requests) == 1


def test_auth_constants_match_spec() -> None:
    """Public OAuth scope, timeout, and expiry margin defaults match the spec."""
    assert DEFAULT_OAUTH_SCOPE == "all-apis"
    assert DEFAULT_OAUTH_TIMEOUT_SECONDS == 10.0
    assert DEFAULT_EXPIRY_MARGIN_SECONDS == 60.0
