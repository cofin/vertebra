"""Unit and contract tests for transactional email transports and webhooks."""

import asyncio
import base64
import email
import email.message
import email.policy
import hashlib
import hmac
import smtplib
import ssl
import threading
from collections.abc import Mapping
from typing import Any, cast

import pytest

import vertebra.framework.email.providers as providers_mod
import vertebra.framework.email.ses as ses_mod
from tests._support.broker import FakeRedisStreamClient
from vertebra import Vertebra
from vertebra.framework.di import Provider
from vertebra.framework.email import (
    BrevoEmailTransport,
    EmailAttachment,
    EmailConfig,
    EmailDeliveryError,
    EmailMessage,
    EmailPlugin,
    EmailReceipt,
    EmailService,
    HttpResponseData,
    MailgunEmailTransport,
    MemoryEmailTransport,
    PostmarkEmailTransport,
    ResendEmailTransport,
    SendGridEmailTransport,
    SESEmailTransport,
    SMTPEmailTransport,
    SparkPostEmailTransport,
    UrllibHttpTransportClient,
    WebhookVerifier,
)
from vertebra.framework.email.providers import AsyncHttpTransportClient
from vertebra.framework.queues import (
    MemoryQueueBackend,
    QueueConfig,
    QueuePlugin,
    QueueService,
    RedisQueueBackend,
)
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.http_client import HttpClientError, HttpPoolTimeoutError
from vertebra.utils.serializers import decode_json


class MockHttpTransportClient:
    """Mock HTTP client capturing requests and returning recorded responses."""

    __slots__ = ("calls", "responses")

    def __init__(self, responses: list[HttpResponseData] | None = None) -> None:
        """Initialize mock HTTP client."""
        self.responses: list[HttpResponseData] = list(responses or [])
        self.calls: list[dict[str, Any]] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes,
        timeout_seconds: float = 10.0,
    ) -> HttpResponseData:
        """Record call and return next response or default 200 OK."""
        self.calls.append(
            {
                "method": method,
                "url": url,
                "headers": dict(headers),
                "body": body,
                "timeout_seconds": timeout_seconds,
            }
        )
        if self.responses:
            return self.responses.pop(0)
        return HttpResponseData(status_code=200, headers={}, body=b'{"id":"mock_ok"}')


class MockSmtpClient:
    """Mock SMTP client simulating connection pooling and disconnections."""

    __slots__ = ("connected", "disconnections_remaining", "sent_messages")

    def __init__(self, *, disconnections_remaining: int = 0) -> None:
        """Initialize mock SMTP client."""
        self.sent_messages: list[tuple[email.message.EmailMessage, list[str]]] = []
        self.disconnections_remaining = disconnections_remaining
        self.connected = True

    def noop(self) -> tuple[int, bytes]:
        """Simulate SMTP NOOP."""
        if not self.connected:
            raise smtplib.SMTPServerDisconnected("Disconnected")
        return (250, b"OK")

    def ehlo(self) -> tuple[int, bytes]:
        """Simulate EHLO."""
        return (250, b"OK")

    def starttls(self, context: Any = None) -> tuple[int, bytes]:
        """Simulate STARTTLS."""
        return (220, b"Ready")

    def login(self, user: str, password: str) -> tuple[int, bytes]:
        """Simulate login."""
        return (235, b"Auth successful")

    def send_message(
        self,
        msg: email.message.EmailMessage,
        to_addrs: list[str],
    ) -> dict[str, Any]:
        """Record or raise disconnect."""
        if self.disconnections_remaining > 0:
            self.disconnections_remaining -= 1
            self.connected = False
            raise smtplib.SMTPServerDisconnected("Server unexpectedly closed connection")
        self.sent_messages.append((msg, to_addrs))
        return {}

    def quit(self) -> tuple[int, bytes]:
        """Simulate quit."""
        self.connected = False
        return (221, b"Bye")

    def close(self) -> None:
        """Simulate close."""
        self.connected = False


async def test_memory_transport_idempotency_and_recipient_lookup() -> None:
    """Test MemoryEmailTransport stores outbox, enforces idempotency, and filters."""
    transport = MemoryEmailTransport()
    msg1 = EmailMessage(
        subject="Welcome",
        to=("user1@example.com",),
        cc=("manager@example.com",),
        idempotency_key="reg-user-123",
        text_body="Welcome to the platform.",
    )
    msg2 = EmailMessage(
        subject="Receipt",
        to=("user2@example.com",),
        text_body="Your receipt.",
    )

    receipt1 = await transport.send(msg1)
    receipt1_dup = await transport.send(msg1)

    assert receipt1.message_id == receipt1_dup.message_id
    outbox_after_first = transport.outbox
    receipts_after_first = transport.receipts
    assert len(outbox_after_first) == 1
    assert len(receipts_after_first) == 1

    receipt2 = await transport.send(msg2)
    assert receipt2.message_id != receipt1.message_id
    outbox_after_second = transport.outbox
    assert len(outbox_after_second) == 2

    user1_msgs = transport.find_by_recipient("user1@example.com")
    assert len(user1_msgs) == 1
    assert user1_msgs[0].subject == "Welcome"

    manager_msgs = transport.find_by_recipient("MANAGER@example.com")
    assert len(manager_msgs) == 1

    transport.clear()
    assert len(transport.outbox) == 0
    assert len(transport.receipts) == 0


async def test_smtp_transport_mime_multipart_attachments_pooling_and_header_injection_guard() -> None:
    """Test SMTPEmailTransport builds RFC 5322 MIME, reuses pool, and refuses injection."""
    config = EmailConfig(backend="smtp", pool_size=2)
    mock_clients: list[MockSmtpClient] = []

    def mock_factory() -> smtplib.SMTP:
        client = MockSmtpClient()
        mock_clients.append(client)
        return cast("smtplib.SMTP", client)

    transport = SMTPEmailTransport(config, smtp_factory=mock_factory)

    att1 = EmailAttachment(
        filename="report.pdf",
        content=b"%PDF-1.4 report content",
        content_type="application/pdf",
    )
    att2 = EmailAttachment(
        filename="logo.png",
        content=b"\x89PNG\r\n\x1a\nimage content",
        content_type="image/png",
        content_id="logo_cid",
    )
    msg = EmailMessage(
        subject="Monthly Report",
        to=("alice@example.com",),
        from_email="billing@example.com",
        cc=("bob@example.com",),
        bcc=("audit@example.com",),
        text_body="Hello Alice, please see attached report.",
        html_body="<p>Hello Alice, please see <b>attached report</b>.</p>",
        attachments=(att1, att2),
        headers={"X-Department": "Finance"},
    )

    mime = transport.build_mime_message(msg)
    assert mime["Subject"] == "Monthly Report"
    assert mime["From"] == "billing@example.com"
    assert mime["To"] == "alice@example.com"
    assert mime["Cc"] == "bob@example.com"
    assert mime["X-Department"] == "Finance"

    raw_mime = mime.as_bytes()
    parsed_mime = email.message_from_bytes(raw_mime)
    assert parsed_mime.is_multipart()

    receipt = await transport.send(msg)
    assert receipt.provider == "smtp"
    assert "alice@example.com" in receipt.accepted_recipients
    assert "bob@example.com" in receipt.accepted_recipients
    assert "audit@example.com" in receipt.accepted_recipients

    await transport.send(msg)
    await transport.send(msg)
    assert len(mock_clients) == 1

    flaky_clients: list[MockSmtpClient] = []

    def flaky_factory() -> smtplib.SMTP:
        client = MockSmtpClient(disconnections_remaining=1 if not flaky_clients else 0)
        flaky_clients.append(client)
        return cast("smtplib.SMTP", client)

    reconnect_transport = SMTPEmailTransport(config, smtp_factory=flaky_factory)
    await reconnect_transport.send(msg)
    assert len(flaky_clients) == 2

    bad_msg = EmailMessage(
        subject="Injected Subject\r\nBcc: hacker@example.com",
        to=("victim@example.com",),
        from_email="admin@example.com",
    )
    with pytest.raises(ValueError, match="contains CR or LF"):
        transport.build_mime_message(bad_msg)

    bad_hdr_msg = EmailMessage(
        subject="Clean",
        to=("victim@example.com",),
        from_email="admin@example.com",
        headers={"X-Custom": "Value\nEvil-Header: 123"},
    )
    with pytest.raises(ValueError, match="contains CR or LF"):
        transport.build_mime_message(bad_hdr_msg)

    await transport.close()
    await reconnect_transport.close()


async def test_resend_transport_single_batch_and_429_retry_after() -> None:
    """Test ResendEmailTransport single, batch, idempotency key, and 429 retry."""
    config = EmailConfig(
        backend="resend",
        api_key="re_secret_key",
        api_base_url="https://api.resend.com",
        max_retries=2,
        initial_backoff_seconds=0.01,
    )
    mock_http = MockHttpTransportClient(
        [
            HttpResponseData(status_code=429, headers={"retry-after": "0.01"}, body=b"rate limited"),
            HttpResponseData(status_code=200, headers={}, body=b'{"id":"re_single_123"}'),
            HttpResponseData(
                status_code=200,
                headers={},
                body=b'{"data":[{"id":"re_b1"},{"id":"re_b2"}]}',
            ),
        ]
    )

    transport = ResendEmailTransport(config, client=mock_http)
    msg1 = EmailMessage(
        subject="Welcome",
        to=("alice@example.com",),
        from_email="support@example.com",
        text_body="Welcome text",
        html_body="<p>Welcome html</p>",
        idempotency_key="idem-key-resend-1",
        tags={"category": "onboarding"},
    )

    receipt = await transport.send(msg1)
    assert receipt.message_id == "re_single_123"
    assert receipt.provider == "resend"

    assert len(mock_http.calls) == 2
    call1 = mock_http.calls[0]
    assert call1["headers"]["authorization"] == "Bearer re_secret_key"
    assert call1["headers"]["idempotency-key"] == "idem-key-resend-1"

    decoded_body = decode_json(call1["body"])
    assert decoded_body["to"] == ["alice@example.com"]
    assert decoded_body["tags"] == [{"name": "category", "value": "onboarding"}]

    msg2 = EmailMessage(
        subject="Update",
        to=("bob@example.com",),
        from_email="support@example.com",
        text_body="Update",
    )
    batch_receipts = await transport.send_batch([msg1, msg2])
    assert len(batch_receipts) == 2
    assert batch_receipts[0].message_id == "re_b1"
    assert batch_receipts[1].message_id == "re_b2"
    assert mock_http.calls[-1]["url"] == "https://api.resend.com/emails/batch"


async def test_sendgrid_and_mailgun_transports_contract_and_error_handling() -> None:
    """Test SendGrid and Mailgun request formation and 401 error propagation."""
    sg_config = EmailConfig(backend="sendgrid", api_key="sg_secret_key")
    sg_mock = MockHttpTransportClient(
        [
            HttpResponseData(status_code=202, headers={"x-message-id": "sg_msg_id_999"}, body=b""),
            HttpResponseData(status_code=401, headers={}, body=b'{"error":"bad_api_key"}'),
        ]
    )
    sg_transport = SendGridEmailTransport(sg_config, client=sg_mock)

    att = EmailAttachment(
        filename="test.txt",
        content=b"hello text",
        content_type="text/plain",
    )
    msg = EmailMessage(
        subject="SendGrid Test",
        to=("client@example.com",),
        from_email="info@example.com",
        text_body="Hello plain text",
        metadata={"user_id": "u123"},
        attachments=(att,),
    )
    sg_receipt = await sg_transport.send(msg)
    assert sg_receipt.message_id == "sg_msg_id_999"
    assert sg_receipt.provider == "sendgrid"

    sg_call = sg_mock.calls[0]
    assert sg_call["headers"]["authorization"] == "Bearer sg_secret_key"
    sg_payload = decode_json(sg_call["body"])
    assert sg_payload["personalizations"][0]["to"] == [{"email": "client@example.com"}]
    assert sg_payload["personalizations"][0]["custom_args"] == {"user_id": "u123"}
    assert sg_payload["attachments"][0]["filename"] == "test.txt"

    with pytest.raises(EmailDeliveryError) as exc_info:
        await sg_transport.send(msg)
    assert exc_info.value.status_code == 401
    assert not exc_info.value.retryable

    mg_config = EmailConfig(
        backend="mailgun",
        api_key="mg_key_123",
        mailgun_domain="mg.example.com",
    )
    mg_mock = MockHttpTransportClient(
        [
            HttpResponseData(
                status_code=200,
                headers={},
                body=b'{"id":"<20261022.mg123@mg.example.com>","message":"Queued."}',
            ),
        ]
    )
    mg_transport = MailgunEmailTransport(mg_config, client=mg_mock)
    mg_receipt = await mg_transport.send(msg)
    assert mg_receipt.message_id == "<20261022.mg123@mg.example.com>"
    assert mg_receipt.provider == "mailgun"

    mg_call = mg_mock.calls[0]
    expected_auth = "Basic " + base64.b64encode(b"api:mg_key_123").decode()
    assert mg_call["headers"]["authorization"] == expected_auth
    assert "multipart/form-data" in mg_call["headers"]["content-type"]
    assert b'Content-Disposition: form-data; name="to"' in mg_call["body"]


def test_webhook_verifier_resend_sendgrid_and_mailgun_signatures() -> None:
    """Test WebhookVerifier constant-time HMAC validation and expiration checks."""
    now_ts = 1_700_000_000

    secret_raw = "my_svix_secret_12345678901234567890"
    secret_b64 = base64.b64encode(secret_raw.encode()).decode()
    secret_key = f"whsec_{secret_b64}"
    resend_body = b'{"type":"email.delivered","data":{"email_id":"msg_resend_1","to":["bob@example.com"]}}'
    svix_id = "msg_resend_1"
    svix_ts = str(now_ts)
    signed_content = f"{svix_id}.{svix_ts}.".encode() + resend_body
    sig_digest = base64.b64encode(hmac.new(secret_raw.encode(), signed_content, hashlib.sha256).digest()).decode()
    resend_headers = {
        "svix-id": svix_id,
        "svix-timestamp": svix_ts,
        "svix-signature": f"v1,{sig_digest}",
    }

    event = WebhookVerifier.verify_resend(
        resend_body,
        resend_headers,
        secret_key,
        now=now_ts,
    )
    assert event.provider == "resend"
    assert event.event_type == "email.delivered"
    assert event.message_id == "msg_resend_1"
    assert event.recipient == "bob@example.com"

    with pytest.raises(ValueError, match="Invalid Resend Svix"):
        WebhookVerifier.verify_resend(
            resend_body + b"tampered",
            resend_headers,
            secret_key,
            now=now_ts,
        )

    with pytest.raises(ValueError, match="out of tolerance"):
        WebhookVerifier.verify_resend(
            resend_body,
            resend_headers,
            secret_key,
            now=now_ts + 500,
        )

    sg_secret = "sendgrid_hmac_secret"
    sg_body = b'[{"event":"processed","sg_message_id":"sg_ev_1","email":"alice@example.com","timestamp":1700000000}]'
    sg_signed = f"{now_ts}".encode() + sg_body
    sg_sig = base64.b64encode(hmac.new(sg_secret.encode(), sg_signed, hashlib.sha256).digest()).decode()
    sg_headers = {
        "X-Twilio-Email-Event-Webhook-Signature": sg_sig,
        "X-Twilio-Email-Event-Webhook-Timestamp": str(now_ts),
    }

    sg_events = WebhookVerifier.verify_sendgrid(
        sg_body,
        sg_headers,
        sg_secret,
        now=now_ts,
    )
    assert len(sg_events) == 1
    assert sg_events[0].provider == "sendgrid"
    assert sg_events[0].event_type == "processed"
    assert sg_events[0].recipient == "alice@example.com"

    mg_secret = "mailgun_api_secret_key"
    mg_token = "mg_tok_123"
    mg_sig = hmac.new(
        mg_secret.encode(),
        f"{now_ts}{mg_token}".encode(),
        hashlib.sha256,
    ).hexdigest()
    mg_payload = {
        "signature": {
            "timestamp": str(now_ts),
            "token": mg_token,
            "signature": mg_sig,
        },
        "event-data": {
            "event": "opened",
            "recipient": "carol@example.com",
            "message": {"headers": {"message-id": "<opened_msg@mg.example.com>"}},
        },
    }

    mg_event = WebhookVerifier.verify_mailgun(mg_payload, mg_secret, now=now_ts)
    assert mg_event.provider == "mailgun"
    assert mg_event.event_type == "opened"
    assert mg_event.recipient == "carol@example.com"
    assert mg_event.message_id == "<opened_msg@mg.example.com>"


async def test_ses_transport_rust_sigv4_headers_simple_and_raw_mime() -> None:
    """Test SESEmailTransport SigV4 signing, Simple body, and Raw MIME attachment payload."""
    config = EmailConfig(
        backend="ses",
        aws_region="us-east-1",
        aws_access_key_id="AKIAIOSFODNN7EXAMPLE",
        aws_secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        aws_session_token="session-tok-123",
        configuration_set_name="prod-emails",
    )
    mock_http = MockHttpTransportClient(
        [
            HttpResponseData(status_code=200, headers={}, body=b'{"MessageId":"ses-msg-001"}'),
            HttpResponseData(status_code=200, headers={}, body=b'{"MessageId":"ses-msg-002"}'),
        ]
    )
    transport = SESEmailTransport(config, client=mock_http)

    simple_msg = EmailMessage(
        subject="Simple SES",
        to=("ses-recipient@example.com",),
        from_email="ses-sender@example.com",
        text_body="Hello Simple SES",
        html_body="<p>Hello Simple SES</p>",
    )
    receipt1 = await transport.send(simple_msg, timestamp=1_700_000_000)
    assert receipt1.message_id == "ses-msg-001"
    assert receipt1.provider == "ses"

    call1 = mock_http.calls[0]
    headers1 = {k.lower(): v for k, v in call1["headers"].items()}
    auth_header = headers1["authorization"]
    assert auth_header.startswith(
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20231114/us-east-1/ses/aws4_request"
    )
    assert "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token" in auth_header
    assert headers1["x-amz-security-token"] == "session-tok-123"
    assert headers1["x-amz-date"] == "20231114T221320Z"

    simple_body = decode_json(call1["body"])
    assert "Simple" in simple_body["Content"]
    assert simple_body["ConfigurationSetName"] == "prod-emails"

    att_msg = EmailMessage(
        subject="Raw SES with Attachment",
        to=("ses-recipient@example.com",),
        from_email="ses-sender@example.com",
        text_body="Hello Raw SES",
        attachments=(
            EmailAttachment(
                filename="document.txt",
                content=b"attached file content",
                content_type="text/plain",
            ),
        ),
    )
    receipt2 = await transport.send(att_msg, timestamp=1_700_000_000)
    assert receipt2.message_id == "ses-msg-002"

    call2 = mock_http.calls[1]
    raw_body = decode_json(call2["body"])
    assert "Raw" in raw_body["Content"]
    assert "Data" in raw_body["Content"]["Raw"]
    raw_mime_bytes = base64.b64decode(raw_body["Content"]["Raw"]["Data"])
    parsed_mime = email.message_from_bytes(raw_mime_bytes, policy=email.policy.default)
    attachments = list(parsed_mime.iter_attachments())
    assert len(attachments) == 1
    assert attachments[0].get_filename() == "document.txt"
    assert attachments[0].get_payload(decode=True) == b"attached file content"


@pytest.mark.parametrize(
    ("attachments", "custom_headers", "expected_cid"),
    [
        (
            (
                EmailAttachment(
                    filename="report.pdf",
                    content=b"%PDF-1.4-data",
                    content_type="application/pdf",
                ),
            ),
            {"X-Campaign-Id": "camp-001"},
            None,
        ),
        (
            (
                EmailAttachment(
                    filename="logo.png",
                    content=b"\x89PNG\r\n\x1a\n",
                    content_type="image/png",
                    content_id="logo@example.com",
                ),
            ),
            {"X-Trace-Id": "trace-xyz", "X-Tenant": "acme"},
            "logo@example.com",
        ),
    ],
)
async def test_ses_transport_raw_mime_attachments_inline_and_headers(
    attachments: tuple[EmailAttachment, ...],
    custom_headers: dict[str, str],
    expected_cid: str | None,
) -> None:
    """Verify SESEmailTransport decodes raw MIME preserving attachments, inline CID, headers, and metadata."""
    config = EmailConfig(
        backend="ses",
        aws_region="us-east-1",
        aws_access_key_id="AKIAIOSFODNN7EXAMPLE",
        aws_secret_access_key="test-token-placeholder",
    )
    mock_http = MockHttpTransportClient(
        [HttpResponseData(status_code=200, headers={}, body=b'{"MessageId":"ses-raw-1"}')]
    )
    transport = SESEmailTransport(config, client=mock_http)

    message = EmailMessage(
        subject="SES Raw MIME Fidelity",
        to=("primary@example.com",),
        cc=("cc-user@example.com",),
        bcc=("bcc-user@example.com",),
        reply_to="reply@example.com",
        from_email="sender@example.com",
        text_body="Plain text body",
        html_body="<p>HTML body</p>",
        headers=custom_headers,
        attachments=attachments,
        tags={"env": "test", "team": "core"},
    )

    receipt = await transport.send(message, timestamp=1_700_000_000)
    assert receipt.message_id == "ses-raw-1"
    assert receipt.provider == "ses"

    payload = decode_json(mock_http.calls[0]["body"])
    assert payload["Destination"] == {
        "ToAddresses": ["primary@example.com"],
        "CcAddresses": ["cc-user@example.com"],
        "BccAddresses": ["bcc-user@example.com"],
    }
    assert payload["ReplyToAddresses"] == ["reply@example.com"]
    assert payload["EmailTags"] == [
        {"Name": "env", "Value": "test"},
        {"Name": "team", "Value": "core"},
    ]

    raw_bytes = base64.b64decode(payload["Content"]["Raw"]["Data"])
    parsed = email.message_from_bytes(raw_bytes, policy=email.policy.default)
    assert parsed["Subject"] == "SES Raw MIME Fidelity"
    assert parsed["From"] == "sender@example.com"
    assert parsed["To"] == "primary@example.com"
    assert parsed["Cc"] == "cc-user@example.com"
    assert parsed["Reply-To"] == "reply@example.com"
    for header_name, header_val in custom_headers.items():
        assert parsed[header_name] == header_val

    parsed_attachments = list(parsed.iter_attachments())
    assert len(parsed_attachments) == 1
    part = parsed_attachments[0]
    assert part.get_filename() == attachments[0].filename
    assert part.get_payload(decode=True) == attachments[0].content
    if expected_cid is not None:
        assert part["Content-ID"] == expected_cid


async def test_ses_transport_propagates_native_sigv4_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SESEmailTransport propagates native sign_aws_sigv4_headers failures instead of falling back."""
    config = EmailConfig(
        backend="ses",
        aws_region="us-east-1",
        aws_access_key_id="AKIAIOSFODNN7EXAMPLE",
        aws_secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    )
    mock_http = MockHttpTransportClient()
    transport = SESEmailTransport(config, client=mock_http)
    msg = EmailMessage(
        subject="Failing SigV4",
        to=("recipient@example.com",),
        from_email="sender@example.com",
        text_body="Hello",
    )

    def _failing_native_signer(*_args: Any, **_kwargs: Any) -> dict[str, str]:
        raise RuntimeError("native sigv4 signing failed")

    fallback_called = False

    def _unexpected_fallback(self: SESEmailTransport, *_args: Any, **_kwargs: Any) -> dict[str, str]:
        nonlocal fallback_called
        del self
        fallback_called = True
        return {}

    monkeypatch.setattr(ses_mod, "_py_sign_headers", _failing_native_signer)
    monkeypatch.setattr(SESEmailTransport, "_fallback_sigv4", _unexpected_fallback)

    with pytest.raises(RuntimeError, match="native sigv4 signing failed"):
        await transport.send(msg, timestamp=1_700_000_000)

    assert fallback_called is False
    assert mock_http.calls == []


async def test_ses_transport_uses_fallback_sigv4_when_native_signer_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SESEmailTransport uses _fallback_sigv4 only when vertebra.storage._native native signer is unavailable."""
    config = EmailConfig(
        backend="ses",
        aws_region="us-west-2",
        aws_access_key_id="AKIAIOSFODNN7EXAMPLE",
        aws_secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        aws_session_token="fallback-tok-456",
    )
    mock_http = MockHttpTransportClient(
        [HttpResponseData(status_code=200, headers={}, body=b'{"MessageId":"ses-fallback-001"}')]
    )
    transport = SESEmailTransport(config, client=mock_http)
    msg = EmailMessage(
        subject="Fallback SigV4",
        to=("recipient@example.com",),
        from_email="sender@example.com",
        text_body="Hello fallback",
    )

    fallback_calls = 0
    original_fallback = SESEmailTransport._fallback_sigv4

    def _spy_fallback(self: SESEmailTransport, *args: Any, **kwargs: Any) -> dict[str, str]:
        nonlocal fallback_calls
        fallback_calls += 1
        return original_fallback(self, *args, **kwargs)

    monkeypatch.setattr(ses_mod, "_py_sign_headers", None)
    monkeypatch.setattr(SESEmailTransport, "_fallback_sigv4", _spy_fallback)

    receipt = await transport.send(msg, timestamp=1_700_000_000)
    assert receipt.message_id == "ses-fallback-001"
    assert fallback_calls == 1
    assert len(mock_http.calls) == 1
    headers = {k.lower(): v for k, v in mock_http.calls[0]["headers"].items()}
    assert headers["authorization"].startswith(
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20231114/us-west-2/ses/aws4_request"
    )
    assert headers["x-amz-security-token"] == "fallback-tok-456"
    assert headers["x-amz-date"] == "20231114T221320Z"


@pytest.mark.parametrize("backend_url", ["memory://", "redis://localhost:6379/0"])
async def test_email_service_enqueue_and_enqueue_batch_via_queue_service(backend_url: str) -> None:
    """Test EmailService integrates with QueueService for async background delivery."""
    q_config = QueueConfig(backend_url=backend_url)
    q_service = (
        QueueService(q_config, backend=RedisQueueBackend(q_config, client=FakeRedisStreamClient()))
        if backend_url.startswith("redis")
        else QueueService(q_config)
    )

    email_config = EmailConfig(backend="memory", default_from="service@example.com")
    email_service = EmailService(email_config, queue_service=q_service)

    msg1 = EmailMessage(
        subject="Queued Email 1",
        to=("user1@example.com",),
        text_body="Body 1",
    )
    msg2 = EmailMessage(
        subject="Queued Email 2",
        to=("user2@example.com",),
        text_body="Body 2",
    )
    msg3 = EmailMessage(
        subject="Queued Email 3",
        to=("user3@example.com",),
        text_body="Body 3",
    )

    env1 = await email_service.enqueue(msg1)
    envs = await email_service.enqueue_batch([msg2, msg3])

    assert env1.task_name == "vertebra.email.send"
    assert env1.lane == "io"
    assert len(envs) == 2

    outbox_before_drain = email_service.outbox
    assert len(outbox_before_drain) == 0

    drained = await q_service.drain_once(lanes=("io",))
    assert len(drained) == 3

    assert len(email_service.outbox) == 3
    outbox_subjects = [m.subject for m in email_service.outbox]
    assert "Queued Email 1" in outbox_subjects
    assert "Queued Email 2" in outbox_subjects
    assert "Queued Email 3" in outbox_subjects
    await q_service.close()


class _RecordingEmailTransport(MemoryEmailTransport):
    """Memory email transport subclass tracking close calls."""

    def __init__(self) -> None:
        super().__init__()
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1
        await super().close()


class _RecordingQueueBackend(MemoryQueueBackend):
    """Memory queue backend subclass tracking close calls."""

    def __init__(self, config: QueueConfig | None = None) -> None:
        super().__init__(config)
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1
        await super().close()


@pytest.mark.parametrize(
    ("state_key", "dependency_key"),
    [
        ("email_service", "email_service"),
        ("custom_email_state", "custom_email_dep"),
    ],
)
async def test_email_plugin_standalone_registration_send_and_shutdown(
    state_key: str,
    dependency_key: str,
) -> None:
    """Standalone EmailPlugin registers state and DI, sends directly, and closes transport on shutdown."""
    transport = _RecordingEmailTransport()
    plugin = EmailPlugin(
        EmailConfig(default_from="noreply@vertebra.test"),
        transport=transport,
        state_key=state_key,
        dependency_key=dependency_key,
    )
    app = Vertebra(plugins=[plugin])

    service = app.state[state_key]
    assert service is plugin.service
    assert isinstance(service, EmailService)
    assert service.queue_service is None
    assert dependency_key in app.dependencies
    assert dependency_key in app.dependency_registry.providers

    provider = app.dependency_registry.providers[dependency_key]
    assert isinstance(provider, Provider)
    assert provider.scope == "app"
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(dependency_key) is service
    assert app.plugins.get(EmailPlugin) is plugin

    receipt = await service.send(
        EmailMessage(
            subject="Direct Standalone Email",
            to=("user@vertebra.test",),
            text_body="Hello standalone",
        )
    )
    assert isinstance(receipt, EmailReceipt)
    assert receipt.message_id
    assert len(service.outbox) == 1
    assert service.outbox[0].from_email == "noreply@vertebra.test"

    assert transport.close_calls == 0
    await app.shutdown()
    assert transport.close_calls == 1


async def test_email_plugin_prebuilt_service_and_lazy_property() -> None:
    """EmailPlugin reuses pre-built EmailService verbatim and builds lazily on early property access."""
    transport = _RecordingEmailTransport()
    prebuilt = EmailService(EmailConfig(default_from="prebuilt@vertebra.test"), transport=transport)
    plugin = EmailPlugin(service=prebuilt)
    app = Vertebra(plugins=[plugin])

    assert plugin.service is prebuilt
    assert app.state["email_service"] is prebuilt
    assert "email_service" in app.dependency_registry.providers
    assert app.dependency_registry.providers["email_service"].scope == "app"
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("email_service") is prebuilt
    await app.shutdown()
    assert transport.close_calls == 1

    lazy_plugin = EmailPlugin(EmailConfig(default_from="lazy@vertebra.test"))
    early_service = lazy_plugin.service
    lazy_app = Vertebra(plugins=[QueuePlugin(), lazy_plugin])
    assert lazy_app.state["email_service"] is early_service
    assert early_service.queue_service is None
    await lazy_app.shutdown()


async def test_email_plugin_composes_with_queue_plugin_and_shuts_down_both() -> None:
    """QueuePlugin followed by EmailPlugin binds queue_service and closes both services on shutdown."""
    queue_backend = _RecordingQueueBackend(QueueConfig(backend_url="memory://"))
    queue_service = QueueService(QueueConfig(backend_url="memory://"), backend=queue_backend)
    email_transport = _RecordingEmailTransport()

    app = Vertebra(
        plugins=[
            QueuePlugin(queue_service=queue_service),
            EmailPlugin(transport=email_transport),
        ]
    )

    email_service = app.state["email_service"]
    assert isinstance(email_service, EmailService)
    assert email_service.queue_service is app.state[QUEUE_SERVICE_STATE_KEY]
    assert email_service.queue_service is queue_service
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("email_service") is email_service
    assert app.dependency_context.solve_sync("queue_service") is queue_service

    await app.shutdown()
    assert queue_backend.close_calls == 1
    assert email_transport.close_calls == 1


@pytest.mark.parametrize(
    ("config", "expected_cls"),
    [
        (EmailConfig(backend="memory"), MemoryEmailTransport),
        (EmailConfig(backend="smtp"), SMTPEmailTransport),
        (EmailConfig(backend="resend", api_key="test-token-placeholder"), ResendEmailTransport),
        (EmailConfig(backend="sendgrid", api_key="test-token-placeholder"), SendGridEmailTransport),
        (
            EmailConfig(backend="mailgun", api_key="test-token-placeholder", mailgun_domain="mg.example.com"),
            MailgunEmailTransport,
        ),
        (EmailConfig(backend="ses"), SESEmailTransport),
        (EmailConfig(backend="postmark", api_key="test-token-placeholder"), PostmarkEmailTransport),
        (EmailConfig(backend="brevo", api_key="test-token-placeholder"), BrevoEmailTransport),
        (EmailConfig(backend="sparkpost", api_key="test-token-placeholder"), SparkPostEmailTransport),
    ],
)
def test_email_service_build_transport_resolves_all_backends(
    config: EmailConfig,
    expected_cls: type[Any],
) -> None:
    """EmailService._build_transport resolves every supported backend to its transport class."""
    service = EmailService(config)
    assert type(service.transport) is expected_cls


def test_email_service_build_transport_rejects_unknown_backend() -> None:
    """EmailService._build_transport raises UnsupportedBackendError for an unknown backend."""
    config = EmailConfig(backend=cast("Any", "unknown_provider"))
    with pytest.raises(UnsupportedBackendError) as exc_info:
        EmailService(config)
    assert str(exc_info.value) == "Unsupported email backend: 'unknown_provider'"


@pytest.mark.parametrize(
    ("transport_cls", "backend"),
    [
        (PostmarkEmailTransport, "postmark"),
        (BrevoEmailTransport, "brevo"),
        (SparkPostEmailTransport, "sparkpost"),
    ],
)
@pytest.mark.parametrize("api_key", [None, ""])
def test_additional_rest_transports_require_api_key(
    transport_cls: type[Any],
    backend: Any,
    api_key: str | None,
) -> None:
    """Postmark, Brevo, and SparkPost transports raise ValueError when api_key is missing."""
    config = EmailConfig(backend=backend, api_key=api_key)
    with pytest.raises(ValueError, match="api_key"):
        transport_cls(config)


@pytest.mark.parametrize(
    ("transport_cls", "backend", "custom_base", "expected_url", "auth_header", "response_body", "expected_id"),
    [
        (
            PostmarkEmailTransport,
            "postmark",
            "https://postmark.internal.test/",
            "https://postmark.internal.test/email",
            ("x-postmark-server-token", "test-token-placeholder"),
            b'{"MessageID":"pm-msg-001","ErrorCode":0,"Message":"OK"}',
            "pm-msg-001",
        ),
        (
            BrevoEmailTransport,
            "brevo",
            "https://brevo.internal.test/",
            "https://brevo.internal.test/v3/smtp/email",
            ("api-key", "test-token-placeholder"),
            b'{"messageId":"<brevo-msg-001@smtp-relay.mailin.fr>"}',
            "<brevo-msg-001@smtp-relay.mailin.fr>",
        ),
        (
            SparkPostEmailTransport,
            "sparkpost",
            "https://sparkpost.internal.test/",
            "https://sparkpost.internal.test/api/v1/transmissions",
            ("authorization", "test-token-placeholder"),
            b'{"results":{"id":"sp-msg-001","total_accepted_recipients":2}}',
            "sp-msg-001",
        ),
    ],
)
async def test_additional_rest_transports_payload_and_headers(
    transport_cls: type[Any],
    backend: Any,
    custom_base: str,
    expected_url: str,
    auth_header: tuple[str, str],
    response_body: bytes,
    expected_id: str,
) -> None:
    """Verify Postmark, Brevo, and SparkPost request payloads, headers, attachments, and base URL override."""
    config = EmailConfig(
        backend=backend,
        api_key="test-token-placeholder",
        api_base_url=custom_base,
    )
    mock_http = MockHttpTransportClient([HttpResponseData(status_code=200, headers={}, body=response_body)])
    transport = transport_cls(config, client=mock_http)

    message = EmailMessage(
        subject="Contract Test",
        to=("alice@example.com", "bob@example.com"),
        cc=("cc@example.com",),
        bcc=("bcc@example.com",),
        reply_to="reply@example.com",
        from_email="sender@example.com",
        text_body="Plain body",
        html_body="<p>HTML body</p>",
        headers={"X-Custom": "val"},
        tags={"category": "transactional"},
        metadata={"tenant": "acme"},
        attachments=(
            EmailAttachment(
                filename="invoice.txt",
                content=b"invoice-bytes",
                content_type="text/plain",
            ),
            EmailAttachment(
                filename="pixel.png",
                content=b"png-bytes",
                content_type="image/png",
                content_id="cid-pixel",
            ),
        ),
    )

    receipt = await transport.send(message)
    assert receipt.message_id == expected_id
    assert receipt.provider == backend
    assert receipt.accepted_recipients == ("alice@example.com", "bob@example.com")

    assert len(mock_http.calls) == 1
    call = mock_http.calls[0]
    assert call["method"] == "POST"
    assert call["url"] == expected_url
    assert call["headers"][auth_header[0]] == auth_header[1]
    assert call["headers"]["content-type"] == "application/json"

    payload = decode_json(call["body"])
    expected_invoice_b64 = base64.b64encode(b"invoice-bytes").decode("ascii")
    expected_pixel_b64 = base64.b64encode(b"png-bytes").decode("ascii")

    if backend == "postmark":
        assert payload["From"] == "sender@example.com"
        assert payload["To"] == "alice@example.com, bob@example.com"
        assert payload["Cc"] == "cc@example.com"
        assert payload["Bcc"] == "bcc@example.com"
        assert payload["ReplyTo"] == "reply@example.com"
        assert payload["Subject"] == "Contract Test"
        assert payload["TextBody"] == "Plain body"
        assert payload["HtmlBody"] == "<p>HTML body</p>"
        assert payload["Headers"] == [{"Name": "X-Custom", "Value": "val"}]
        assert payload["Metadata"] == {"tenant": "acme"}
        assert payload["Tag"] == "category:transactional"
        assert payload["Attachments"] == [
            {
                "Name": "invoice.txt",
                "Content": expected_invoice_b64,
                "ContentType": "text/plain",
            },
            {
                "Name": "pixel.png",
                "Content": expected_pixel_b64,
                "ContentType": "image/png",
                "ContentID": "cid:cid-pixel",
            },
        ]
    elif backend == "brevo":
        assert payload["sender"] == {"email": "sender@example.com"}
        assert payload["to"] == [{"email": "alice@example.com"}, {"email": "bob@example.com"}]
        assert payload["cc"] == [{"email": "cc@example.com"}]
        assert payload["bcc"] == [{"email": "bcc@example.com"}]
        assert payload["replyTo"] == {"email": "reply@example.com"}
        assert payload["subject"] == "Contract Test"
        assert payload["textContent"] == "Plain body"
        assert payload["htmlContent"] == "<p>HTML body</p>"
        assert payload["headers"] == {"X-Custom": "val"}
        assert payload["params"] == {"tenant": "acme"}
        assert payload["tags"] == ["category:transactional"]
        assert payload["attachment"] == [
            {"name": "invoice.txt", "content": expected_invoice_b64},
            {"name": "pixel.png", "content": expected_pixel_b64, "contentId": "cid-pixel"},
        ]
    else:
        assert payload["recipients"] == [
            {"address": {"email": "alice@example.com"}},
            {"address": {"email": "bob@example.com"}},
            {"address": {"email": "cc@example.com", "header_to": "alice@example.com"}},
            {"address": {"email": "bcc@example.com", "header_to": "alice@example.com"}},
        ]
        assert payload["content"]["from"] == "sender@example.com"
        assert payload["content"]["subject"] == "Contract Test"
        assert payload["content"]["text"] == "Plain body"
        assert payload["content"]["html"] == "<p>HTML body</p>"
        assert payload["content"]["reply_to"] == "reply@example.com"
        assert payload["content"]["headers"] == {"X-Custom": "val", "Cc": "cc@example.com"}
        assert payload["content"]["attachments"] == [
            {"name": "invoice.txt", "type": "text/plain", "data": expected_invoice_b64}
        ]
        assert payload["content"]["inline_images"] == [
            {"name": "cid-pixel", "type": "image/png", "data": expected_pixel_b64}
        ]
        assert payload["metadata"] == {"tenant": "acme"}
        assert payload["tags"] == ["category:transactional"]


@pytest.mark.parametrize(
    ("transport_cls", "backend", "expected_batch_url", "responses", "expected_ids"),
    [
        (
            PostmarkEmailTransport,
            "postmark",
            "https://api.postmarkapp.com/email/batch",
            [
                HttpResponseData(
                    status_code=200,
                    headers={},
                    body=b'[{"MessageID":"pm-b1","ErrorCode":0},{"MessageID":"pm-b2","ErrorCode":0}]',
                )
            ],
            ["pm-b1", "pm-b2"],
        ),
        (
            BrevoEmailTransport,
            "brevo",
            "https://api.brevo.com/v3/smtp/email",
            [
                HttpResponseData(status_code=201, headers={}, body=b'{"messageId":"br-b1"}'),
                HttpResponseData(status_code=201, headers={}, body=b'{"messageId":"br-b2"}'),
            ],
            ["br-b1", "br-b2"],
        ),
        (
            SparkPostEmailTransport,
            "sparkpost",
            "https://api.sparkpost.com/api/v1/transmissions",
            [
                HttpResponseData(status_code=200, headers={}, body=b'{"results":{"id":"sp-b1"}}'),
                HttpResponseData(status_code=200, headers={}, body=b'{"results":{"id":"sp-b2"}}'),
            ],
            ["sp-b1", "sp-b2"],
        ),
    ],
)
async def test_additional_rest_transports_send_batch(
    transport_cls: type[Any],
    backend: Any,
    expected_batch_url: str,
    responses: list[HttpResponseData],
    expected_ids: list[str],
) -> None:
    """Verify Postmark native /email/batch and Brevo/SparkPost sequential batch delivery."""
    config = EmailConfig(backend=backend, api_key="test-token-placeholder")
    mock_http = MockHttpTransportClient(responses)
    transport = transport_cls(config, client=mock_http)

    assert await transport.send_batch([]) == []
    assert mock_http.calls == []

    messages = [
        EmailMessage(subject="Batch 1", to=("one@example.com",), from_email="s@example.com", text_body="1"),
        EmailMessage(subject="Batch 2", to=("two@example.com",), from_email="s@example.com", text_body="2"),
    ]
    receipts = await transport.send_batch(messages)
    assert [r.message_id for r in receipts] == expected_ids
    assert all(r.provider == backend for r in receipts)
    assert mock_http.calls[-1]["url"] == expected_batch_url
    if backend == "postmark":
        assert len(mock_http.calls) == 1
        batch_payload = decode_json(mock_http.calls[0]["body"])
        assert isinstance(batch_payload, list)
        assert len(batch_payload) == 2
    else:
        assert len(mock_http.calls) == 2


@pytest.mark.parametrize(
    ("transport_cls", "backend", "success_body", "expected_id"),
    [
        (PostmarkEmailTransport, "postmark", b'{"MessageID":"pm-retry-ok"}', "pm-retry-ok"),
        (BrevoEmailTransport, "brevo", b'{"messageId":"br-retry-ok"}', "br-retry-ok"),
        (SparkPostEmailTransport, "sparkpost", b'{"results":{"id":"sp-retry-ok"}}', "sp-retry-ok"),
    ],
)
async def test_additional_rest_transports_retry_429_and_reject_401(
    transport_cls: type[Any],
    backend: Any,
    success_body: bytes,
    expected_id: str,
) -> None:
    """Verify 429 Retry-After backoff retry and non-retryable 401 EmailDeliveryError propagation."""
    config = EmailConfig(
        backend=backend,
        api_key="test-token-placeholder",
        max_retries=2,
        initial_backoff_seconds=0.01,
    )
    mock_http = MockHttpTransportClient(
        [
            HttpResponseData(status_code=429, headers={"retry-after": "0.01"}, body=b"rate limited"),
            HttpResponseData(status_code=200, headers={}, body=success_body),
            HttpResponseData(status_code=401, headers={}, body=b'{"error":"unauthorized"}'),
        ]
    )
    transport = transport_cls(config, client=mock_http)
    msg = EmailMessage(subject="Retry", to=("user@example.com",), from_email="s@example.com", text_body="hi")

    receipt = await transport.send(msg)
    assert receipt.message_id == expected_id
    assert len(mock_http.calls) == 2

    with pytest.raises(EmailDeliveryError) as exc_info:
        await transport.send(msg)
    assert exc_info.value.provider == backend
    assert exc_info.value.status_code == 401
    assert not exc_info.value.retryable


@pytest.mark.parametrize(
    "response_body",
    [
        b'{"ErrorCode":300,"Message":"Invalid \'From\' address."}',
        b'{"ErrorCode":406,"Message":"Inactive recipient"}',
        b'{"ErrorCode":"300","Message":"String error code"}',
    ],
)
async def test_postmark_send_raises_on_http_200_logical_error(response_body: bytes) -> None:
    """Verify PostmarkEmailTransport.send raises EmailDeliveryError on non-zero ErrorCode in HTTP 200."""
    config = EmailConfig(backend="postmark", api_key="test-token-placeholder")
    mock_http = MockHttpTransportClient([HttpResponseData(status_code=200, headers={}, body=response_body)])
    transport = PostmarkEmailTransport(config, client=mock_http)
    msg = EmailMessage(subject="Logical Error", to=("user@example.com",), from_email="s@example.com", text_body="hi")

    with pytest.raises(EmailDeliveryError) as exc_info:
        await transport.send(msg)
    assert exc_info.value.provider == "postmark"
    assert exc_info.value.status_code == 200
    assert not exc_info.value.retryable
    assert "ErrorCode=" in str(exc_info.value)


@pytest.mark.parametrize(
    "response_body",
    [
        b'[{"MessageID":"pm-b1","ErrorCode":0},{"ErrorCode":406,"Message":"Inactive recipient"}]',
        b'{"ErrorCode":300,"Message":"Invalid batch payload"}',
    ],
)
async def test_postmark_send_batch_raises_on_http_200_logical_error(response_body: bytes) -> None:
    """Verify PostmarkEmailTransport.send_batch raises EmailDeliveryError on non-zero ErrorCode in HTTP 200."""
    config = EmailConfig(backend="postmark", api_key="test-token-placeholder")
    mock_http = MockHttpTransportClient([HttpResponseData(status_code=200, headers={}, body=response_body)])
    transport = PostmarkEmailTransport(config, client=mock_http)
    messages = [
        EmailMessage(subject="Batch 1", to=("one@example.com",), from_email="s@example.com", text_body="1"),
        EmailMessage(subject="Batch 2", to=("two@example.com",), from_email="s@example.com", text_body="2"),
    ]

    with pytest.raises(EmailDeliveryError) as exc_info:
        await transport.send_batch(messages)
    assert exc_info.value.provider == "postmark"
    assert exc_info.value.status_code == 200
    assert not exc_info.value.retryable
    assert "ErrorCode=" in str(exc_info.value)


@pytest.mark.parametrize(
    ("raw_content_id", "expected_content_id"),
    [
        ("logo1", "cid:logo1"),
        ("<logo1>", "cid:logo1"),
        ("cid:logo1", "cid:logo1"),
        ("CID:logo1", "CID:logo1"),
        ("<cid:logo1>", "cid:logo1"),
    ],
)
async def test_postmark_normalizes_attachment_content_id(
    raw_content_id: str,
    expected_content_id: str,
) -> None:
    """Verify PostmarkEmailTransport normalizes ContentID with the cid: prefix."""
    config = EmailConfig(backend="postmark", api_key="test-token-placeholder")
    mock_http = MockHttpTransportClient(
        [HttpResponseData(status_code=200, headers={}, body=b'{"MessageID":"pm-cid","ErrorCode":0}')]
    )
    transport = PostmarkEmailTransport(config, client=mock_http)
    msg = EmailMessage(
        subject="Inline Logo",
        to=("user@example.com",),
        from_email="s@example.com",
        text_body="hi",
        attachments=(
            EmailAttachment(
                filename="logo.png",
                content=b"png",
                content_type="image/png",
                content_id=raw_content_id,
            ),
        ),
    )

    await transport.send(msg)
    payload = decode_json(mock_http.calls[0]["body"])
    assert payload["Attachments"][0]["ContentID"] == expected_content_id


@pytest.mark.parametrize(
    ("raw_content_id", "expected_name"),
    [
        ("<logo1>", "logo1"),
        ("  <logo2>  ", "logo2"),
        ("logo3", "logo3"),
    ],
)
async def test_sparkpost_and_brevo_strip_angle_brackets_from_content_id(
    raw_content_id: str,
    expected_name: str,
) -> None:
    """Verify SparkPost and Brevo normalize angle-bracketed attachment Content-IDs cleanly."""
    att = EmailAttachment(
        filename="logo.png",
        content=b"png",
        content_type="image/png",
        content_id=raw_content_id,
    )
    msg = EmailMessage(
        subject="Inline Logo",
        to=("user@example.com",),
        from_email="s@example.com",
        text_body="hi",
        metadata={"org": "vtb"},
        attachments=(att,),
    )

    sp_http = MockHttpTransportClient([HttpResponseData(status_code=200, headers={}, body=b'{"results":{"id":"sp"}}')])
    await SparkPostEmailTransport(
        EmailConfig(backend="sparkpost", api_key="test-token-placeholder"), client=sp_http
    ).send(msg)
    sp_payload = decode_json(sp_http.calls[0]["body"])
    assert sp_payload["content"]["inline_images"][0]["name"] == expected_name

    br_http = MockHttpTransportClient([HttpResponseData(status_code=200, headers={}, body=b'{"messageId":"br"}')])
    await BrevoEmailTransport(EmailConfig(backend="brevo", api_key="test-token-placeholder"), client=br_http).send(msg)
    br_payload = decode_json(br_http.calls[0]["body"])
    assert br_payload["params"] == {"org": "vtb"}
    assert br_payload["attachment"][0]["contentId"] == expected_name


@pytest.mark.parametrize(
    "bad_message",
    [
        EmailMessage(
            subject="Header Inject",
            to=("user@example.com",),
            from_email="sender@example.com",
            text_body="hi",
            headers={"X-Test\r\nInjected: 1": "val"},
        ),
        EmailMessage(
            subject="Metadata Inject",
            to=("user@example.com",),
            from_email="sender@example.com",
            text_body="hi",
            metadata={"tenant\nX": "acme"},
        ),
        EmailMessage(
            subject="Filename Inject",
            to=("user@example.com",),
            from_email="sender@example.com",
            text_body="hi",
            attachments=(
                EmailAttachment(
                    filename="evil.txt\r\nContent-Type: text/html",
                    content=b"payload",
                    content_type="text/plain",
                ),
            ),
        ),
        EmailMessage(
            subject="Content-Type Inject",
            to=("user@example.com",),
            from_email="sender@example.com",
            text_body="hi",
            attachments=(
                EmailAttachment(
                    filename="doc.txt",
                    content=b"payload",
                    content_type="text/plain\r\nX-Injected: yes",
                ),
            ),
        ),
        EmailMessage(
            subject="NUL Inject",
            to=("user@example.com",),
            from_email="sender@example.com",
            text_body="hi",
            attachments=(
                EmailAttachment(
                    filename="doc\x00.txt",
                    content=b"payload",
                    content_type="text/plain",
                ),
            ),
        ),
    ],
    ids=["header-crlf", "metadata-lf", "filename-crlf", "content-type-crlf", "filename-nul"],
)
async def test_mailgun_multipart_rejects_mime_ctl_injection(bad_message: EmailMessage) -> None:
    """MailgunEmailTransport._build_multipart raises ValueError on CR/LF/NUL in headers, filenames, or content types."""
    config = EmailConfig(backend="mailgun", api_key="key-test", mailgun_domain="mg.example.com")
    mock_http = MockHttpTransportClient()
    transport = MailgunEmailTransport(config, client=mock_http)

    with pytest.raises(ValueError, match="CR, LF, or NUL"):
        await transport.send(bad_message)
    assert mock_http.calls == []


async def test_mailgun_multipart_escapes_quotes_and_backslashes_in_filename() -> None:
    """MailgunEmailTransport escapes quotes and backslashes in Content-Disposition filename parameters per RFC 7578."""
    config = EmailConfig(backend="mailgun", api_key="key-test", mailgun_domain="mg.example.com")
    mock_http = MockHttpTransportClient([HttpResponseData(status_code=200, headers={}, body=b'{"id":"mg-esc"}')])
    transport = MailgunEmailTransport(config, client=mock_http)

    msg = EmailMessage(
        subject="Escaped",
        to=("user@example.com",),
        from_email="sender@example.com",
        text_body="hi",
        attachments=(
            EmailAttachment(
                filename='report"2026\\q1.txt',
                content=b"ok",
                content_type="text/plain",
            ),
        ),
    )
    receipt = await transport.send(msg)
    assert receipt.message_id == "mg-esc"
    body_text = mock_http.calls[0]["body"].decode("utf-8")
    assert 'Content-Disposition: form-data; name="attachment"; filename="report\\"2026\\\\q1.txt"\r\n' in body_text


@pytest.mark.parametrize(
    ("transport_cls", "config"),
    [
        (ResendEmailTransport, EmailConfig(backend="resend", api_key="re_key")),
        (SendGridEmailTransport, EmailConfig(backend="sendgrid", api_key="sg_key")),
        (
            MailgunEmailTransport,
            EmailConfig(backend="mailgun", api_key="mg_key", mailgun_domain="mg.example.com"),
        ),
        (PostmarkEmailTransport, EmailConfig(backend="postmark", api_key="pm_key")),
        (BrevoEmailTransport, EmailConfig(backend="brevo", api_key="br_key")),
        (SparkPostEmailTransport, EmailConfig(backend="sparkpost", api_key="sp_key")),
        (SESEmailTransport, EmailConfig(backend="ses")),
    ],
)
async def test_rest_and_ses_transports_default_to_pooled_async_http_client_and_close(
    transport_cls: type[Any],
    config: EmailConfig,
) -> None:
    """All seven REST/SES transports default to AsyncHttpTransportClient and close owned clients."""
    transport = transport_cls(config)
    client = transport._client
    assert not isinstance(client, UrllibHttpTransportClient)
    assert isinstance(client, AsyncHttpTransportClient)
    assert not bool(client._client.closed)

    await transport.close()
    assert client._client.closed is True
    assert "UrllibHttpTransportClient" in providers_mod.__all__
    assert "AsyncHttpTransportClient" in providers_mod.__all__


async def test_custom_injected_http_client_is_not_closed_on_transport_close() -> None:
    """Caller-injected HttpTransportClient instances remain open when transport.close() is called."""

    class _ClosableMockClient(MockHttpTransportClient):
        def __init__(self) -> None:
            super().__init__()
            self.closed = False

        async def aclose(self) -> None:
            self.closed = True

        async def close(self) -> None:
            self.closed = True

    custom_client = _ClosableMockClient()
    transport = ResendEmailTransport(EmailConfig(backend="resend", api_key="re_key"), client=custom_client)
    await transport.close()
    assert custom_client.closed is False

    pooled_wrapper = AsyncHttpTransportClient()
    ses_transport = SESEmailTransport(EmailConfig(backend="ses"), client=pooled_wrapper)
    await ses_transport.close()
    assert pooled_wrapper._client.closed is False
    await pooled_wrapper.aclose()
    assert pooled_wrapper._client.closed is True


async def test_async_http_transport_client_maps_response_and_errors() -> None:
    """AsyncHttpTransportClient normalizes headers, non-2xx statuses, and client errors."""

    class _FakeNativeResponse:
        status = 429
        headers = [("Retry-After", "0.01"), ("X-Trace", "abc")]
        content = b"rate limited"

    class _FakeNativeClient:
        def __init__(self, outcome: Any) -> None:
            self.outcome = outcome
            self.closed = False

        async def request(self, *_args: Any, **_kwargs: Any) -> Any:
            if isinstance(self.outcome, Exception):
                raise self.outcome
            return self.outcome

        def close(self) -> None:
            self.closed = True

    ok_client = AsyncHttpTransportClient(client=cast("Any", _FakeNativeClient(_FakeNativeResponse())))
    resp = await ok_client.request("POST", "https://api.example.com/send", headers={}, body=b"{}")
    assert resp == HttpResponseData(
        status_code=429,
        headers={"retry-after": "0.01", "x-trace": "abc"},
        body=b"rate limited",
    )

    pool_err_client = AsyncHttpTransportClient(client=cast("Any", _FakeNativeClient(HttpPoolTimeoutError("pool full"))))
    with pytest.raises(TimeoutError, match="pool full"):
        await pool_err_client.request("POST", "https://api.example.com/send", headers={}, body=b"{}")

    net_err_client = AsyncHttpTransportClient(client=cast("Any", _FakeNativeClient(HttpClientError("tls failure"))))
    with pytest.raises(OSError, match="tls failure"):
        await net_err_client.request("POST", "https://api.example.com/send", headers={}, body=b"{}")


async def test_rest_and_ses_send_batch_runs_concurrently_bounded_by_pool_size() -> None:
    """REST/SES send_batch runs concurrently up to pool_size while preserving input receipt order."""

    class _DelayedConcurrencyClient:
        def __init__(self) -> None:
            self.in_flight = 0
            self.max_in_flight = 0
            self._barrier = asyncio.Barrier(4)

        async def request(
            self,
            method: str,
            url: str,
            *,
            headers: Mapping[str, str],
            body: bytes,
            timeout_seconds: float = 10.0,
        ) -> HttpResponseData:
            del method, url, headers, timeout_seconds
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
            try:
                await asyncio.wait_for(self._barrier.wait(), timeout=5.0)
                payload = decode_json(body)
                subject = payload["subject"]
                return HttpResponseData(
                    status_code=201,
                    headers={},
                    body=f'{{"messageId":"id-{subject}"}}'.encode(),
                )
            finally:
                self.in_flight -= 1

    client = _DelayedConcurrencyClient()
    config = EmailConfig(backend="brevo", api_key="br_key", pool_size=4)
    transport = BrevoEmailTransport(config, client=client)
    messages = [
        EmailMessage(subject=f"m{i}", to=(f"u{i}@example.com",), from_email="s@example.com", text_body="hi")
        for i in range(8)
    ]

    receipts = await transport.send_batch(messages)

    assert [r.message_id for r in receipts] == [f"id-m{i}" for i in range(8)]
    assert client.max_in_flight == 4


async def test_smtp_no_per_send_noop_and_cached_ssl_context(monkeypatch: pytest.MonkeyPatch) -> None:
    """SMTPEmailTransport skips per-send NOOP on reused sockets and caches ssl.create_default_context()."""

    class _CountingSmtpClient(MockSmtpClient):
        def __init__(self) -> None:
            super().__init__()
            self.noop_calls = 0

        def noop(self) -> tuple[int, bytes]:
            self.noop_calls += 1
            return super().noop()

    clients: list[_CountingSmtpClient] = []

    def _factory() -> smtplib.SMTP:
        c = _CountingSmtpClient()
        clients.append(c)
        return cast("smtplib.SMTP", c)

    transport = SMTPEmailTransport(EmailConfig(backend="smtp", pool_size=2), smtp_factory=_factory)
    msg = EmailMessage(subject="Reuse", to=("a@example.com",), from_email="s@example.com", text_body="hi")
    for _ in range(5):
        await transport.send(msg)

    assert len(clients) == 1
    assert clients[0].noop_calls == 0
    await transport.close()

    ssl_calls = 0
    fake_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)

    def _fake_create_default_context() -> ssl.SSLContext:
        nonlocal ssl_calls
        ssl_calls += 1
        return fake_ctx

    class _FakeStartTlsSmtp(MockSmtpClient):
        def __init__(self, _host: str, _port: int, *, timeout: float = 10.0) -> None:
            del timeout
            super().__init__()
            self.tls_contexts: list[Any] = []

        def starttls(self, context: Any = None) -> tuple[int, bytes]:
            self.tls_contexts.append(context)
            return super().starttls(context=context)

    monkeypatch.setattr(ssl, "create_default_context", _fake_create_default_context)
    monkeypatch.setattr(smtplib, "SMTP", _FakeStartTlsSmtp)

    tls_transport = SMTPEmailTransport(EmailConfig(backend="smtp", use_starttls=True, use_tls=False, pool_size=3))
    conn1 = tls_transport._create_connection()
    conn2 = tls_transport._create_connection()
    conn3 = tls_transport._create_connection()
    assert ssl_calls == 1
    assert cast("_FakeStartTlsSmtp", conn1).tls_contexts == [fake_ctx]
    assert cast("_FakeStartTlsSmtp", conn2).tls_contexts == [fake_ctx]
    assert cast("_FakeStartTlsSmtp", conn3).tls_contexts == [fake_ctx]


async def test_smtp_reconnect_failure_raises_retryable_email_delivery_error() -> None:
    """SMTPEmailTransport wraps _create_connection errors after SMTPServerDisconnected in EmailDeliveryError."""
    attempts = 0

    def _failing_reconnect_factory() -> smtplib.SMTP:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return cast("smtplib.SMTP", MockSmtpClient(disconnections_remaining=1))
        raise OSError("connection refused during reconnect")

    transport = SMTPEmailTransport(EmailConfig(backend="smtp", pool_size=2), smtp_factory=_failing_reconnect_factory)
    msg = EmailMessage(subject="Reconnect", to=("a@example.com",), from_email="s@example.com", text_body="hi")

    with pytest.raises(EmailDeliveryError, match="connection refused during reconnect") as exc_info:
        await transport.send(msg)
    assert exc_info.value.provider == "smtp"
    assert exc_info.value.retryable is True
    assert len(transport._pool) == 0
    await transport.close()


async def test_smtp_send_batch_concurrent_and_multi_loop_safe() -> None:
    """SMTPEmailTransport.send_batch runs concurrently up to pool_size and preserves order."""
    lock = threading.Lock()
    in_flight = 0
    max_in_flight = 0
    seen = 0
    overlap_barrier = threading.Barrier(2)

    class _SlowSmtpClient(MockSmtpClient):
        def send_message(self, msg: email.message.EmailMessage, to_addrs: list[str]) -> dict[str, Any]:
            nonlocal in_flight, max_in_flight, seen
            with lock:
                in_flight += 1
                max_in_flight = max(max_in_flight, in_flight)
                seen += 1
                join_barrier = seen <= 2
            try:
                if join_barrier:
                    overlap_barrier.wait(timeout=5.0)
                return super().send_message(msg, to_addrs)
            finally:
                with lock:
                    in_flight -= 1

    transport = SMTPEmailTransport(
        EmailConfig(backend="smtp", pool_size=4),
        smtp_factory=lambda: cast("smtplib.SMTP", _SlowSmtpClient()),
    )
    assert await transport.send_batch([]) == []

    messages = [
        EmailMessage(subject=f"smtp-{i}", to=(f"u{i}@example.com",), from_email="s@example.com", text_body="hi")
        for i in range(8)
    ]
    receipts = await transport.send_batch(messages)
    assert [r.accepted_recipients for r in receipts] == [(f"u{i}@example.com",) for i in range(8)]
    assert 2 <= max_in_flight <= 4
    await transport.close()


def test_smtp_transport_semaphore_is_loop_safe_across_event_loops() -> None:
    """SMTPEmailTransport resolves its semaphore lazily per running event loop."""
    transport = SMTPEmailTransport(
        EmailConfig(backend="smtp", pool_size=2),
        smtp_factory=lambda: cast("smtplib.SMTP", MockSmtpClient()),
    )
    msg = EmailMessage(subject="MultiLoop", to=("a@example.com",), from_email="s@example.com", text_body="hi")

    r1 = asyncio.run(transport.send(msg))
    r2 = asyncio.run(transport.send(msg))
    assert r1.provider == "smtp"
    assert r2.provider == "smtp"
    asyncio.run(transport.close())


async def test_rest_send_batch_cancels_in_flight_siblings_on_failure() -> None:
    """REST send_batch cancels pending sibling tasks when one message fails."""
    sibling_started = asyncio.Event()
    sibling_cancelled = asyncio.Event()

    class _FailOneClient:
        async def request(
            self,
            method: str,
            url: str,
            *,
            headers: Mapping[str, str],
            body: bytes,
            timeout_seconds: float = 10.0,
        ) -> HttpResponseData:
            del method, url, headers, timeout_seconds
            subject = decode_json(body)["subject"]
            if subject == "slow":
                sibling_started.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    sibling_cancelled.set()
                    raise
            await asyncio.wait_for(sibling_started.wait(), timeout=2.0)
            return HttpResponseData(status_code=400, headers={}, body=b'{"message":"bad"}')

    transport = BrevoEmailTransport(
        EmailConfig(backend="brevo", api_key="br_key", pool_size=2), client=_FailOneClient()
    )
    messages = [
        EmailMessage(subject="slow", to=("a@example.com",), from_email="s@example.com", text_body="hi"),
        EmailMessage(subject="fail", to=("b@example.com",), from_email="s@example.com", text_body="hi"),
    ]
    with pytest.raises(EmailDeliveryError):
        await transport.send_batch(messages)
    assert sibling_cancelled.is_set()


@pytest.mark.parametrize(
    ("exc", "expect_retry"),
    [
        (BrokenPipeError("stale socket"), True),
        (smtplib.SMTPResponseException(550, b"mailbox unavailable"), False),
    ],
    ids=["oserror-retries", "smtp-response-no-retry"],
)
async def test_smtp_reused_connection_retries_oserror_but_not_smtp_response_exception(
    exc: Exception,
    expect_retry: bool,
) -> None:
    """SMTPEmailTransport reconnects once on OSError for reused sockets, not on SMTPResponseException."""
    created: list[MockSmtpClient] = []

    class _FlakyReusedSmtp(MockSmtpClient):
        def __init__(self, fail_on_second: bool) -> None:
            super().__init__()
            self._fail_on_second = fail_on_second
            self.calls = 0

        def send_message(self, msg: email.message.EmailMessage, to_addrs: list[str]) -> dict[str, Any]:
            self.calls += 1
            if self._fail_on_second and self.calls == 2:
                raise exc
            return super().send_message(msg, to_addrs)

    def _factory() -> smtplib.SMTP:
        client = _FlakyReusedSmtp(fail_on_second=not created)
        created.append(client)
        return cast("smtplib.SMTP", client)

    transport = SMTPEmailTransport(EmailConfig(backend="smtp", pool_size=1), smtp_factory=_factory)
    msg = EmailMessage(subject="Retry", to=("a@example.com",), from_email="s@example.com", text_body="hi")
    try:
        await transport.send(msg)
        assert len(created) == 1
        if expect_retry:
            receipt = await transport.send(msg)
            assert receipt.provider == "smtp"
            assert len(created) == 2
        else:
            with pytest.raises(EmailDeliveryError, match="mailbox unavailable"):
                await transport.send(msg)
            assert len(created) == 1
    finally:
        await transport.close()
