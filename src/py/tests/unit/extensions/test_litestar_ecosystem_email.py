"""Unit tests for Vertebra litestar-email SES backend with native SigV4 signing."""

from __future__ import annotations

import socket
import subprocess
import sys
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra.extensions.litestar.email import SESEmailBackend, SESEmailConfig
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module


def test_ses_email_config_attributes() -> None:
    """Verify SESEmailConfig default and custom attributes."""
    cfg = SESEmailConfig(
        region="us-west-2",
        aws_access_key_id="dummy-access-key",
        aws_secret_access_key="dummy-secret-key",
        timeout=15,
    )
    assert cfg.region == "us-west-2"
    assert cfg.aws_access_key_id == "dummy-access-key"
    assert cfg.aws_secret_access_key == "dummy-secret-key"
    assert cfg.timeout == 15
    assert SESEmailConfig().http_transport == "native"


def test_zero_botocore_dependency() -> None:
    """Verify SESEmailBackend signs headers without requiring botocore."""
    cfg = SESEmailConfig(
        aws_access_key_id="dummy-access-key",
        aws_secret_access_key="dummy-secret-key",
    )
    backend = SESEmailBackend(cfg)
    headers = backend._sign_request(
        "https://email.us-east-1.amazonaws.com/v2/email/outbound-emails",
        b"{}",
    )
    header_keys = [k.lower() for k in headers]
    assert "authorization" in header_keys
    assert "x-amz-date" in header_keys
    assert "botocore" not in sys.modules


@pytest.mark.anyio
async def test_ses_email_backend_open_close_lifecycle() -> None:
    """Verify open and close manage transport lifecycle."""
    cfg = SESEmailConfig(
        aws_access_key_id="dummy-access-key",
        aws_secret_access_key="dummy-secret-key",
    )
    backend = SESEmailBackend(cfg)
    first_open = await backend.open()
    assert first_open is True
    assert backend._transport is not None

    second_open = await backend.open()
    assert second_open is False

    await backend.close()
    assert backend._transport is None


@pytest.mark.anyio
async def test_ses_email_backend_send_messages() -> None:
    """Verify send_messages delivers Simple email payloads via mocked HTTP transport."""
    cfg = SESEmailConfig(
        aws_access_key_id="dummy-access-key",
        aws_secret_access_key="dummy-secret-key",
    )
    backend = SESEmailBackend(cfg, default_from_email="noreply@example.com")

    transport_mock = MagicMock()
    response_mock = MagicMock()
    response_mock.status_code = 200
    transport_mock.post = AsyncMock(return_value=response_mock)
    transport_mock.close = AsyncMock()

    await backend.open()
    backend._transport = transport_mock

    message = MagicMock()
    message.from_email = None
    message.from_name = None
    message.to = ["recipient@example.com"]
    message.subject = "Test Subject"
    message.body = "Hello world text body"
    message.alternatives = ()
    message.attachments = ()
    message.cc = None
    message.bcc = None
    message.reply_to = None

    sent_count = await backend.send_messages([message])
    assert sent_count == 1
    transport_mock.post.assert_awaited_once()

    await backend.close()


def test_missing_dependency_error_on_missing_email(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify MissingDependencyError with extra='email' when litestar_email is absent."""
    monkeypatch.setattr("vertebra.utils.module_loader.import_optional", lambda name: None)
    with pytest.raises(MissingDependencyError) as exc_info:
        ensure_module("litestar_email", extra="email")
    assert "email" in exc_info.value.install_package


def test_email_backend_module_imports_with_litestar_email_blocked() -> None:
    """Email backend module imports cleanly when litestar_email is blocked in sys.modules."""
    script = (
        "import importlib, sys\n"
        "for mod in ('litestar', 'litestar_email', 'litestar_email.backends', 'litestar_email.backends.base'):\n"
        "    sys.modules[mod] = None\n"
        "imported = importlib.import_module('vertebra.extensions.litestar.email.backend')\n"
        "cfg = imported.SESEmailConfig(region='us-east-1')\n"
        "assert cfg.region == 'us-east-1'\n"
        "from vertebra.typing import MissingDependencyError\n"
        "try:\n"
        "    imported.SESEmailBackend(cfg)\n"
        "except MissingDependencyError:\n"
        "    pass\n"
        "else:\n"
        "    raise AssertionError('Expected MissingDependencyError for SESEmailBackend')\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


def _message() -> MagicMock:
    message = MagicMock()
    message.from_email = None
    message.from_name = None
    message.to = ["recipient@example.com"]
    message.subject = "Subject"
    message.body = "Body"
    message.alternatives = ()
    message.attachments = ()
    message.cc = None
    message.bcc = None
    message.reply_to = None
    return message


def _backend(url: str, monkeypatch: pytest.MonkeyPatch, **options: Any) -> Any:
    backend = SESEmailBackend(
        SESEmailConfig(aws_access_key_id="AKIDEXAMPLE", aws_secret_access_key="secret", **options),
        default_from_email="noreply@example.com",
    )
    monkeypatch.setattr(backend, "_endpoint", lambda: f"{url}/v2/email/outbound-emails")
    return backend


@pytest.mark.anyio
async def test_ses_backend_sends_signed_body_over_native_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    """The exact signed bytes reach the wire with a SigV4 authorization header."""
    async with WireServer(lambda _: WireResponse(status=200, chunks=(b"{}",))) as server:
        backend = _backend(server.url, monkeypatch)
        assert await backend.send_messages([_message()]) == 1
    (request,) = server.requests
    assert request.target == "/v2/email/outbound-emails"
    assert (request.header("authorization") or "").startswith("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/")
    assert [name for name, _ in request.headers if name.lower() == "host"] == ["host"]
    signed = backend._sign_request(f"{server.url}/v2/email/outbound-emails", request.body)
    assert signed["x-amz-content-sha256"] == request.header("x-amz-content-sha256")
    assert b'"FromEmailAddress"' in request.body


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("status", "headers", "error"),
    [
        (429, (("Retry-After", "7"),), "EmailRateLimitError"),
        (403, (), "EmailAuthenticationError"),
        (500, (), "EmailDeliveryError"),
    ],
)
async def test_ses_backend_maps_429_403_and_500(
    monkeypatch: pytest.MonkeyPatch, status: int, headers: tuple[tuple[str, str], ...], error: str
) -> None:
    """SES error statuses map to the litestar-email exception hierarchy."""
    exceptions = ensure_module("litestar_email.exceptions")

    def reply(_: WireRequest) -> WireResponse:
        return WireResponse(status=status, headers=headers, chunks=(b"detail",))

    async with WireServer(reply) as server:
        backend = _backend(server.url, monkeypatch)
        with pytest.raises(getattr(exceptions, error)) as raised:
            await backend.send_messages([_message()])
    assert type(raised.value).__name__ == error
    if status == 429:
        assert raised.value.retry_after == 7


@pytest.mark.anyio
async def test_ses_native_transport_connection_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """A refused connection surfaces as EmailConnectionError."""
    exceptions = ensure_module("litestar_email.exceptions")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    backend = _backend(f"http://127.0.0.1:{port}", monkeypatch)
    with pytest.raises(exceptions.EmailConnectionError):
        await backend.send_messages([_message()])


@pytest.mark.anyio
async def test_ses_backend_named_transport_passthrough(monkeypatch: pytest.MonkeyPatch) -> None:
    """A named upstream transport is passed to litestar-email's factory as a string."""
    transports = ensure_module("litestar_email.transports")
    selected: list[object] = []
    transport = MagicMock()
    transport.open = AsyncMock()
    transport.close = AsyncMock()

    def factory(name: object) -> MagicMock:
        selected.append(name)
        return transport

    monkeypatch.setattr(transports, "get_transport", factory)
    backend = SESEmailBackend(SESEmailConfig(http_transport="aiohttp"))
    assert await backend.open() is True
    await backend.close()
    assert selected == ["aiohttp"]
