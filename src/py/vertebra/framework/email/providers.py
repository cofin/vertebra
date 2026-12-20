"""REST API transports and webhook verification for transactional email providers."""

import asyncio
import base64
import binascii
import hashlib
import hmac
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Mapping, Sequence
from typing import Any, ClassVar, Protocol, runtime_checkable

import msgspec

from vertebra.framework.email.base import (
    EmailBackendType,
    EmailConfig,
    EmailDeliveryError,
    EmailMessage,
    EmailReceipt,
    WebhookEvent,
)
from vertebra.utils.http_client import AsyncHttpClient, HttpClientError, HttpPoolTimeoutError
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "AsyncHttpTransportClient",
    "BrevoEmailTransport",
    "HttpResponseData",
    "HttpTransportClient",
    "MailgunEmailTransport",
    "PostmarkEmailTransport",
    "ResendEmailTransport",
    "SendGridEmailTransport",
    "SparkPostEmailTransport",
    "UrllibHttpTransportClient",
    "WebhookVerifier",
)


class HttpResponseData(msgspec.Struct, frozen=True, kw_only=True):
    """Raw HTTP response data returned by HttpTransportClient."""

    status_code: int
    headers: dict[str, str]
    body: bytes


@runtime_checkable
class HttpTransportClient(Protocol):
    """Protocol for asynchronous HTTP client execution."""

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes,
        timeout_seconds: float = 10.0,
    ) -> HttpResponseData:
        """Execute HTTP request and return status, headers, and body."""
        ...


class AsyncHttpTransportClient:
    """Pooled native AsyncHttpClient wrapper implementing HttpTransportClient."""

    __slots__ = ("_client", "_closed", "_owns_client")

    def __init__(
        self,
        *,
        client: AsyncHttpClient | None = None,
        timeout_seconds: float = 10.0,
        max_connections: int = 32,
    ) -> None:
        """Initialize transport client with a pooled native AsyncHttpClient."""
        pool_limit = max(4, max_connections)
        self._owns_client = client is None
        self._client = (
            client
            if client is not None
            else AsyncHttpClient(
                timeout_s=timeout_seconds,
                max_connections=pool_limit,
                pool_max_idle_per_host=pool_limit,
            )
        )
        self._closed = False

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes,
        timeout_seconds: float = 10.0,
    ) -> HttpResponseData:
        """Execute HTTP request on the pooled native client."""
        upper_method = method.upper()
        payload = body if upper_method in ("POST", "PUT", "PATCH") else None
        try:
            resp = await self._client.request(
                upper_method,
                url,
                headers=headers,
                body=payload,
                timeout_s=timeout_seconds,
            )
        except (OSError, TimeoutError):
            raise
        except HttpPoolTimeoutError as exc:
            raise TimeoutError(str(exc)) from exc
        except HttpClientError as exc:
            raise OSError(str(exc)) from exc
        return HttpResponseData(
            status_code=resp.status,
            headers={k.lower(): v for k, v in resp.headers},
            body=resp.content,
        )

    async def aclose(self) -> None:
        """Close the underlying native client if owned by this wrapper."""
        if not self._closed:
            self._closed = True
            if self._owns_client:
                self._client.close()

    async def close(self) -> None:
        """Alias for ``aclose()``."""
        await self.aclose()


class UrllibHttpTransportClient:
    """Standard library HTTP client executing requests in background thread."""

    __slots__ = ()

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes,
        timeout_seconds: float = 10.0,
    ) -> HttpResponseData:
        """Run blocking urllib call on worker thread."""
        return await asyncio.to_thread(self._sync_request, method, url, headers, body, timeout_seconds)

    def _sync_request(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes,
        timeout_seconds: float,
    ) -> HttpResponseData:
        """Execute blocking urllib HTTP call."""
        upper_method = method.upper()
        req = urllib.request.Request(
            url,
            data=body if upper_method in ("POST", "PUT", "PATCH") else None,
            headers=dict(headers),
            method=upper_method,
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
                return HttpResponseData(
                    status_code=resp.status,
                    headers={k.lower(): v for k, v in resp.headers.items()},
                    body=resp.read(),
                )
        except urllib.error.HTTPError as exc:
            return HttpResponseData(
                status_code=exc.code,
                headers={k.lower(): v for k, v in exc.headers.items()},
                body=exc.read(),
            )
        except urllib.error.URLError as exc:
            msg = f"Network connection failed: {exc.reason}"
            raise OSError(msg) from exc


class WebhookVerifier:
    """Constant-time HMAC cryptographic verifier for provider incoming webhooks."""

    __slots__ = ()

    @staticmethod
    def _parse_timestamp(raw: Any, label: str, *, now: int | None, tolerance_seconds: int) -> int:
        """Parse webhook timestamp and verify it falls within tolerance."""
        now_ts = int(time.time()) if now is None else now
        try:
            ts_int = int(raw)
        except (TypeError, ValueError) as exc:
            msg = f"Invalid {label} timestamp"
            raise ValueError(msg) from exc
        if abs(now_ts - ts_int) > tolerance_seconds:
            msg = f"{label} webhook timestamp expired or out of tolerance"
            raise ValueError(msg)
        return ts_int

    @staticmethod
    def verify_resend(
        payload: bytes | str,
        headers: Mapping[str, str],
        secret: str,
        *,
        now: int | None = None,
        tolerance_seconds: int = 300,
    ) -> WebhookEvent:
        """Verify Svix-signed Resend webhook using HMAC-SHA256."""
        header_map = {k.lower(): v for k, v in headers.items()}
        svix_id = header_map.get("svix-id")
        svix_timestamp = header_map.get("svix-timestamp")
        svix_signature = header_map.get("svix-signature")
        if not svix_id or not svix_timestamp or not svix_signature:
            raise ValueError("Missing required Svix webhook headers")

        ts_int = WebhookVerifier._parse_timestamp(
            svix_timestamp, "Resend", now=now, tolerance_seconds=tolerance_seconds
        )
        raw_bytes = WebhookVerifier._normalize_payload(payload)
        signed_content = f"{svix_id}.{svix_timestamp}.".encode() + raw_bytes

        clean_secret = secret.removeprefix("whsec_")
        try:
            key_bytes = base64.b64decode(clean_secret)
        except (binascii.Error, ValueError):
            key_bytes = clean_secret.encode("utf-8")

        expected_sig = _b64_encode(hmac.new(key_bytes, signed_content, hashlib.sha256).digest())
        matched = any(
            hmac.compare_digest(
                parts[1] if len(parts) == 2 and parts[0] == "v1" else token,
                expected_sig,
            )
            for token in svix_signature.split()
            for parts in (token.split(",", 1),)
        )
        if not matched:
            raise ValueError("Invalid Resend Svix webhook signature")

        body_data = decode_json(raw_bytes)
        body_dict = body_data if isinstance(body_data, dict) else {}
        data_section = body_dict.get("data")
        data_dict = data_section if isinstance(data_section, dict) else {}
        recipient = data_dict.get("to")
        return WebhookEvent(
            provider="resend",
            event_type=str(body_dict.get("type", "unknown")),
            message_id=str(data_dict.get("email_id") or svix_id),
            recipient=recipient[0] if isinstance(recipient, list) and recipient else None,
            timestamp=ts_int,
            payload=body_dict,
        )

    @staticmethod
    def verify_sendgrid(
        payload: bytes | str,
        headers: Mapping[str, str],
        secret: str,
        *,
        now: int | None = None,
        tolerance_seconds: int = 300,
    ) -> list[WebhookEvent]:
        """Verify SendGrid delivery webhook HMAC signature."""
        header_map = {k.lower(): v for k, v in headers.items()}
        signature = header_map.get("x-twilio-email-event-webhook-signature")
        timestamp = header_map.get("x-twilio-email-event-webhook-timestamp")
        if not signature or not timestamp:
            raise ValueError("Missing required SendGrid webhook headers")

        ts_int = WebhookVerifier._parse_timestamp(timestamp, "SendGrid", now=now, tolerance_seconds=tolerance_seconds)
        raw_bytes = WebhookVerifier._normalize_payload(payload)
        digest = hmac.new(secret.encode("utf-8"), timestamp.encode() + raw_bytes, hashlib.sha256).digest()
        if not (hmac.compare_digest(signature, _b64_encode(digest)) or hmac.compare_digest(signature, digest.hex())):
            raise ValueError("Invalid SendGrid webhook signature")

        data = decode_json(raw_bytes)
        items: list[Any] = data if isinstance(data, list) else [data]
        return [
            WebhookEvent(
                provider="sendgrid",
                event_type=str(item_dict.get("event", "unknown")),
                message_id=str(item_dict.get("sg_message_id", "")),
                recipient=item_dict.get("email"),
                timestamp=int(item_dict.get("timestamp") or ts_int),
                payload=item_dict,
            )
            for item in items
            for item_dict in (item if isinstance(item, dict) else {},)
        ]

    @staticmethod
    def verify_mailgun(
        body: Mapping[str, Any] | bytes | str,
        secret: str,
        *,
        now: int | None = None,
        tolerance_seconds: int = 300,
    ) -> WebhookEvent:
        """Verify Mailgun webhook signature block."""
        if isinstance(body, (bytes, str)):
            decoded = decode_json(WebhookVerifier._normalize_payload(body))
            data_dict: dict[str, Any] = decoded if isinstance(decoded, dict) else {}
        else:
            data_dict = dict(body)

        sig_data = data_dict.get("signature")
        if not isinstance(sig_data, dict):
            raise ValueError("Missing signature dictionary in Mailgun payload")

        timestamp = sig_data.get("timestamp")
        token = sig_data.get("token")
        provided_sig = sig_data.get("signature")
        if not timestamp or not token or not provided_sig:
            raise ValueError("Incomplete Mailgun signature fields")

        ts_int = WebhookVerifier._parse_timestamp(timestamp, "Mailgun", now=now, tolerance_seconds=tolerance_seconds)
        expected_sig = hmac.new(secret.encode("utf-8"), f"{timestamp}{token}".encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(str(provided_sig), expected_sig):
            raise ValueError("Invalid Mailgun webhook signature")

        event_data = data_dict.get("event-data")
        event_dict = event_data if isinstance(event_data, dict) else {}
        msg_headers = event_dict.get("message", {})
        msg_id = str(msg_headers.get("headers", {}).get("message-id", "")) if isinstance(msg_headers, dict) else ""
        return WebhookEvent(
            provider="mailgun",
            event_type=str(event_dict.get("event", "unknown")),
            message_id=msg_id or str(token),
            recipient=event_dict.get("recipient"),
            timestamp=ts_int,
            payload=data_dict,
        )

    @staticmethod
    def _normalize_payload(payload: bytes | str) -> bytes:
        """Convert payload to raw UTF-8 bytes."""
        return payload if isinstance(payload, bytes) else payload.encode("utf-8")


class _RetryableRestTransport:
    """Shared base class providing pooled HTTP, retry/backoff, and bounded concurrent batches."""

    __slots__ = ("_client", "_config", "_owns_client", "_provider_name")

    def __init__(
        self,
        config: EmailConfig,
        provider_name: EmailBackendType,
        *,
        client: HttpTransportClient | None = None,
    ) -> None:
        """Initialize transport with configuration and pooled or injected HTTP client."""
        self._config = config
        self._provider_name: EmailBackendType = provider_name
        self._owns_client = client is None
        self._client: HttpTransportClient = (
            client
            if client is not None
            else AsyncHttpTransportClient(
                timeout_seconds=config.timeout_seconds,
                max_connections=max(4, config.pool_size),
            )
        )

    async def send(self, message: EmailMessage) -> EmailReceipt:
        """Dispatch a single email message."""
        raise NotImplementedError

    async def send_batch(self, messages: Sequence[EmailMessage]) -> list[EmailReceipt]:
        """Dispatch multiple messages concurrently bounded by ``pool_size``."""
        if not messages:
            return []
        if len(messages) == 1:
            return [await self.send(messages[0])]
        semaphore = asyncio.Semaphore(max(1, self._config.pool_size))

        async def _send_one(message: EmailMessage) -> EmailReceipt:
            async with semaphore:
                return await self.send(message)

        return list(await asyncio.gather(*(_send_one(msg) for msg in messages)))

    async def close(self) -> None:
        """Close owned HTTP client resources without closing caller-injected clients."""
        if self._owns_client and isinstance(self._client, AsyncHttpTransportClient):
            await self._client.aclose()

    def _build_receipt(
        self,
        message: EmailMessage,
        raw_dict: dict[str, Any],
        message_id: str | None = None,
    ) -> EmailReceipt:
        """Construct a typed EmailReceipt for this provider."""
        return EmailReceipt(
            message_id=message_id or uuid.uuid4().hex,
            provider=self._provider_name,
            accepted_recipients=tuple(message.to),
            raw_response=raw_dict,
        )

    async def _request_with_retry(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes,
    ) -> HttpResponseData:
        """Dispatch HTTP request with bounded retry and backoff."""
        max_retries = max(0, self._config.max_retries)
        last_error: Exception | None = None

        for attempt in range(max_retries + 1):
            try:
                resp = await self._client.request(
                    method,
                    url,
                    headers=headers,
                    body=body,
                    timeout_seconds=self._config.timeout_seconds,
                )
            except (OSError, TimeoutError) as exc:
                last_error = exc
                if attempt >= max_retries:
                    raise EmailDeliveryError(
                        f"{self._provider_name} connection failed after {attempt} retries: {exc}",
                        provider=self._provider_name,
                        status_code=None,
                        retryable=True,
                    ) from exc
                await asyncio.sleep(self._config.initial_backoff_seconds * (2**attempt))
                continue

            if 200 <= resp.status_code < 300:
                return resp

            is_retryable = resp.status_code in (429, 500, 502, 503, 504)
            if not is_retryable or attempt >= max_retries:
                err_msg = (
                    f"{self._provider_name} request failed with status {resp.status_code}: "
                    f"{resp.body.decode('utf-8', errors='replace')}"
                )
                raise EmailDeliveryError(
                    err_msg,
                    provider=self._provider_name,
                    status_code=resp.status_code,
                    retryable=is_retryable,
                )

            await asyncio.sleep(self._compute_backoff(resp.headers, attempt))

        msg = f"{self._provider_name} request exhausted retry budget"
        raise EmailDeliveryError(
            msg,
            provider=self._provider_name,
            status_code=None,
            retryable=True,
        ) from last_error

    def _compute_backoff(self, headers: Mapping[str, str], attempt: int) -> float:
        """Parse Retry-After header or return exponential backoff."""
        retry_after = headers.get("retry-after")
        if retry_after:
            try:
                return max(0.0, float(retry_after.strip()))
            except ValueError:
                pass
        return float(self._config.initial_backoff_seconds * (2**attempt))


class _JsonRestEmailTransport(_RetryableRestTransport):
    """Shared base class for JSON-over-REST transactional email providers."""

    __slots__ = ("_api_key", "_base_headers", "_base_url")

    _provider: ClassVar[EmailBackendType]
    _default_base_url: ClassVar[str]
    _send_path: ClassVar[str]
    _batch_path: ClassVar[str | None] = None
    _auth_header_name: ClassVar[str] = "authorization"
    _auth_header_prefix: ClassVar[str] = "Bearer "
    _accept_json: ClassVar[bool] = False
    _message_id_keys: ClassVar[tuple[str, ...]] = ("id",)

    def __init__(
        self,
        config: EmailConfig,
        *,
        client: HttpTransportClient | None = None,
    ) -> None:
        """Initialize JSON REST transport validating API key."""
        if not config.api_key:
            msg = f"{type(self).__name__} requires EmailConfig.api_key"
            raise ValueError(msg)
        super().__init__(config, self._provider, client=client)
        self._api_key = config.api_key
        self._base_url = (config.api_base_url or self._default_base_url).rstrip("/")
        headers: dict[str, str] = {
            self._auth_header_name: f"{self._auth_header_prefix}{self._api_key}",
            "content-type": "application/json",
        }
        if self._accept_json:
            headers["accept"] = "application/json"
        self._base_headers = headers

    def _request_headers(self, message: EmailMessage) -> dict[str, str]:
        """Return HTTP headers for a single message dispatch."""
        return self._base_headers

    def _build_payload(self, message: EmailMessage) -> dict[str, Any]:
        """Convert EmailMessage into provider-specific JSON payload."""
        raise NotImplementedError

    def _validate_response_payload(self, payload: Mapping[str, Any], *, status_code: int) -> None:
        """Validate decoded JSON response for provider-specific logical errors."""

    def _extract_message_id(self, raw_dict: Mapping[str, Any]) -> str:
        """Extract provider message identifier from decoded JSON body."""
        for key in self._message_id_keys:
            val = raw_dict.get(key)
            if val:
                return str(val)
        return uuid.uuid4().hex

    def _parse_response(self, resp: HttpResponseData, message: EmailMessage) -> EmailReceipt:
        """Decode JSON response body and construct EmailReceipt."""
        data = decode_json(resp.body)
        raw_dict = data if isinstance(data, dict) else {}
        self._validate_response_payload(raw_dict, status_code=resp.status_code)
        return self._build_receipt(message, raw_dict, self._extract_message_id(raw_dict))

    async def send(self, message: EmailMessage) -> EmailReceipt:
        """Dispatch single message via provider JSON REST endpoint."""
        url = f"{self._base_url}{self._send_path}"
        resp = await self._request_with_retry(
            "POST",
            url,
            headers=self._request_headers(message),
            body=encode_json_bytes(self._build_payload(message)),
        )
        return self._parse_response(resp, message)

    async def send_batch(self, messages: Sequence[EmailMessage]) -> list[EmailReceipt]:
        """Dispatch batch via native endpoint when supported, else concurrently."""
        if self._batch_path is None:
            return await super().send_batch(messages)
        if not messages:
            return []
        url = f"{self._base_url}{self._batch_path}"
        resp = await self._request_with_retry(
            "POST",
            url,
            headers=self._base_headers,
            body=encode_json_bytes([self._build_payload(m) for m in messages]),
        )
        data = decode_json(resp.body)
        if isinstance(data, dict):
            self._validate_response_payload(data, status_code=resp.status_code)
        items: list[Any] = []
        if isinstance(data, list):
            items = data
        elif isinstance(data, dict) and isinstance(data.get("data"), list):
            items = data["data"]

        receipts: list[EmailReceipt] = []
        for idx, msg in enumerate(messages):
            item_dict = items[idx] if idx < len(items) and isinstance(items[idx], dict) else {}
            self._validate_response_payload(item_dict, status_code=resp.status_code)
            receipts.append(self._build_receipt(msg, item_dict, self._extract_message_id(item_dict)))
        return receipts


class ResendEmailTransport(_JsonRestEmailTransport):
    """Transactional email transport for Resend REST API."""

    __slots__ = ()

    _provider = "resend"
    _default_base_url = "https://api.resend.com"
    _send_path = "/emails"
    _batch_path = "/emails/batch"

    def _request_headers(self, message: EmailMessage) -> dict[str, str]:
        """Include idempotency key header when set on the message."""
        if not message.idempotency_key:
            return self._base_headers
        return {**self._base_headers, "idempotency-key": message.idempotency_key}

    def _build_payload(self, message: EmailMessage) -> dict[str, Any]:
        """Convert EmailMessage into Resend JSON payload."""
        payload: dict[str, Any] = {
            "from": message.from_email,
            "to": list(message.to),
            "subject": message.subject,
        }
        if message.cc:
            payload["cc"] = list(message.cc)
        if message.bcc:
            payload["bcc"] = list(message.bcc)
        if message.reply_to:
            payload["reply_to"] = message.reply_to
        if message.text_body:
            payload["text"] = message.text_body
        if message.html_body:
            payload["html"] = message.html_body
        if message.headers:
            payload["headers"] = dict(message.headers)
        if message.attachments:
            payload["attachments"] = [
                {"filename": a.filename, "content": _b64_encode(a.content)} for a in message.attachments
            ]
        if message.tags:
            payload["tags"] = [{"name": k, "value": v} for k, v in message.tags.items()]
        return payload


class SendGridEmailTransport(_JsonRestEmailTransport):
    """Transactional email transport for SendGrid v3 mail/send API."""

    __slots__ = ()

    _provider = "sendgrid"
    _default_base_url = "https://api.sendgrid.com"
    _send_path = "/v3/mail/send"

    def _parse_response(self, resp: HttpResponseData, message: EmailMessage) -> EmailReceipt:
        """Extract SendGrid message ID from ``x-message-id`` response header."""
        msg_id = resp.headers.get("x-message-id") or uuid.uuid4().hex
        return self._build_receipt(message, {"status_code": resp.status_code, "x_message_id": msg_id}, msg_id)

    def _build_payload(self, message: EmailMessage) -> dict[str, Any]:
        """Construct SendGrid v3 JSON payload."""
        personalization: dict[str, Any] = {"to": [{"email": addr} for addr in message.to]}
        if message.cc:
            personalization["cc"] = [{"email": addr} for addr in message.cc]
        if message.bcc:
            personalization["bcc"] = [{"email": addr} for addr in message.bcc]
        if message.metadata:
            personalization["custom_args"] = dict(message.metadata)

        contents: list[dict[str, str]] = []
        if message.text_body:
            contents.append({"type": "text/plain", "value": message.text_body})
        if message.html_body:
            contents.append({"type": "text/html", "value": message.html_body})
        if not contents:
            contents.append({"type": "text/plain", "value": ""})

        payload: dict[str, Any] = {
            "personalizations": [personalization],
            "from": {"email": message.from_email},
            "subject": message.subject,
            "content": contents,
        }
        if message.reply_to:
            payload["reply_to"] = {"email": message.reply_to}
        if message.headers:
            payload["headers"] = dict(message.headers)
        if message.attachments:
            payload["attachments"] = [
                {"content": _b64_encode(a.content), "filename": a.filename, "type": a.content_type}
                for a in message.attachments
            ]
        return payload


class MailgunEmailTransport(_RetryableRestTransport):
    """Transactional email transport for Mailgun v3 messages API."""

    __slots__ = ("_auth_header", "_base_url", "_domain")

    def __init__(
        self,
        config: EmailConfig,
        *,
        client: HttpTransportClient | None = None,
    ) -> None:
        """Initialize Mailgun transport validating API key and domain."""
        if not config.api_key:
            raise ValueError("MailgunEmailTransport requires EmailConfig.api_key")
        if not config.mailgun_domain:
            raise ValueError("MailgunEmailTransport requires EmailConfig.mailgun_domain")
        super().__init__(config, "mailgun", client=client)
        self._domain = config.mailgun_domain
        self._base_url = (config.api_base_url or "https://api.mailgun.net").rstrip("/")
        self._auth_header = f"Basic {_b64_encode(f'api:{config.api_key}'.encode())}"

    async def send(self, message: EmailMessage) -> EmailReceipt:
        """Dispatch single message via Mailgun messages endpoint."""
        url = f"{self._base_url}/v3/{self._domain}/messages"
        content_type, body = self._build_multipart(message)
        headers: dict[str, str] = {"authorization": self._auth_header, "content-type": content_type}
        resp = await self._request_with_retry("POST", url, headers=headers, body=body)
        data = decode_json(resp.body)
        raw_dict = data if isinstance(data, dict) else {}
        return self._build_receipt(message, raw_dict, str(raw_dict.get("id") or uuid.uuid4().hex))

    @staticmethod
    def _reject_mime_ctl(value: str, label: str) -> str:
        """Reject CR, LF, or NUL bytes in MIME part headers and parameters."""
        if "\r" in value or "\n" in value or "\x00" in value:
            msg = f"Invalid Mailgun {label}: must not contain CR, LF, or NUL characters"
            raise ValueError(msg)
        return value

    @classmethod
    def _escape_disposition_param(cls, value: str, label: str) -> str:
        """Validate and escape a ``Content-Disposition`` parameter per RFC 7578."""
        clean = cls._reject_mime_ctl(value, label)
        return clean.replace("\\", "\\\\").replace('"', '\\"')

    def _build_multipart(
        self,
        message: EmailMessage,
    ) -> tuple[str, bytes]:
        """Encode form fields and attachments into multipart/form-data payload."""
        boundary = f"----VertebraBoundary{uuid.uuid4().hex}"
        chunks: list[bytes] = []

        def append_field(name: str, val: str) -> None:
            safe_name = self._escape_disposition_param(name, "form field name")
            part = (f'--{boundary}\r\nContent-Disposition: form-data; name="{safe_name}"\r\n\r\n{val}\r\n').encode()
            chunks.append(part)

        append_field("from", message.from_email)
        for recipient in message.to:
            append_field("to", recipient)
        for recipient in message.cc:
            append_field("cc", recipient)
        for recipient in message.bcc:
            append_field("bcc", recipient)
        append_field("subject", message.subject)
        if message.text_body:
            append_field("text", message.text_body)
        if message.html_body:
            append_field("html", message.html_body)
        if message.reply_to:
            append_field("h:Reply-To", message.reply_to)
        if message.idempotency_key:
            append_field("h:X-Idempotency-Key", message.idempotency_key)

        for k, v in message.headers.items():
            append_field(f"h:{k}", v)
        for k, v in message.tags.items():
            append_field("o:tag", f"{k}:{v}")
        for k, v in message.metadata.items():
            append_field(f"v:{k}", v)

        for att in message.attachments:
            disp_type = "inline" if att.content_id else "attachment"
            safe_filename = self._escape_disposition_param(att.filename, "attachment filename")
            safe_content_type = self._reject_mime_ctl(att.content_type, "attachment content_type")
            part_header = (
                f"--{boundary}\r\n"
                f'Content-Disposition: form-data; name="{disp_type}"; filename="{safe_filename}"\r\n'
                f"Content-Type: {safe_content_type}\r\n\r\n"
            ).encode()
            chunks.append(part_header)
            chunks.append(att.content)
            chunks.append(b"\r\n")

        chunks.append(f"--{boundary}--\r\n".encode())
        return f"multipart/form-data; boundary={boundary}", b"".join(chunks)


class PostmarkEmailTransport(_JsonRestEmailTransport):
    """Transactional email transport for Postmark REST API."""

    __slots__ = ()

    _provider = "postmark"
    _default_base_url = "https://api.postmarkapp.com"
    _send_path = "/email"
    _batch_path = "/email/batch"
    _auth_header_name = "x-postmark-server-token"
    _auth_header_prefix = ""
    _accept_json = True
    _message_id_keys = ("MessageID", "id")

    def _validate_response_payload(self, payload: Mapping[str, Any], *, status_code: int) -> None:
        """Raise EmailDeliveryError when Postmark returns a non-zero ErrorCode on HTTP 2xx."""
        self._raise_if_logical_error(payload, status_code=status_code)

    def _raise_if_logical_error(self, payload: Mapping[str, Any], *, status_code: int) -> None:
        """Raise EmailDeliveryError when Postmark returns a non-zero ErrorCode on HTTP 2xx."""
        err_code = payload.get("ErrorCode")
        if err_code is None or isinstance(err_code, bool):
            return
        has_error = bool(err_code.strip()) and err_code.strip() != "0" if isinstance(err_code, str) else bool(err_code)
        if has_error:
            detail = payload.get("Message") or "Postmark logical delivery error"
            raise EmailDeliveryError(
                f"{self._provider_name} request failed with status {status_code} (ErrorCode={err_code}): {detail}",
                provider=self._provider_name,
                status_code=status_code,
                retryable=False,
            )

    def _build_payload(self, message: EmailMessage) -> dict[str, Any]:
        """Convert EmailMessage into Postmark JSON payload."""
        payload: dict[str, Any] = {
            "From": message.from_email,
            "To": ", ".join(message.to),
            "Subject": message.subject,
        }
        if message.cc:
            payload["Cc"] = ", ".join(message.cc)
        if message.bcc:
            payload["Bcc"] = ", ".join(message.bcc)
        if message.reply_to:
            payload["ReplyTo"] = message.reply_to
        if message.text_body:
            payload["TextBody"] = message.text_body
        if message.html_body:
            payload["HtmlBody"] = message.html_body
        if message.headers:
            payload["Headers"] = [{"Name": k, "Value": v} for k, v in message.headers.items()]
        if message.metadata:
            payload["Metadata"] = dict(message.metadata)
        if message.tags:
            payload["Tag"] = ", ".join(f"{k}:{v}" for k, v in message.tags.items())
        if message.attachments:
            attachments_payload: list[dict[str, str]] = []
            for att in message.attachments:
                entry: dict[str, str] = {
                    "Name": att.filename,
                    "Content": _b64_encode(att.content),
                    "ContentType": att.content_type,
                }
                if att.content_id:
                    content_id = _strip_content_id_brackets(att.content_id)
                    if content_id:
                        entry["ContentID"] = (
                            content_id if content_id.lower().startswith("cid:") else f"cid:{content_id}"
                        )
                attachments_payload.append(entry)
            payload["Attachments"] = attachments_payload
        return payload


class BrevoEmailTransport(_JsonRestEmailTransport):
    """Transactional email transport for Brevo v3 SMTP email API."""

    __slots__ = ()

    _provider = "brevo"
    _default_base_url = "https://api.brevo.com"
    _send_path = "/v3/smtp/email"
    _auth_header_name = "api-key"
    _auth_header_prefix = ""
    _accept_json = True
    _message_id_keys = ("messageId", "id")

    def _build_payload(self, message: EmailMessage) -> dict[str, Any]:
        """Convert EmailMessage into Brevo v3 JSON payload."""
        payload: dict[str, Any] = {
            "sender": {"email": message.from_email},
            "to": [{"email": addr} for addr in message.to],
            "subject": message.subject,
        }
        if message.cc:
            payload["cc"] = [{"email": addr} for addr in message.cc]
        if message.bcc:
            payload["bcc"] = [{"email": addr} for addr in message.bcc]
        if message.reply_to:
            payload["replyTo"] = {"email": message.reply_to}
        if message.text_body:
            payload["textContent"] = message.text_body
        if message.html_body:
            payload["htmlContent"] = message.html_body
        if message.headers:
            payload["headers"] = dict(message.headers)
        if message.metadata:
            payload["params"] = dict(message.metadata)
        if message.tags:
            payload["tags"] = [f"{k}:{v}" for k, v in message.tags.items()]
        if message.attachments:
            attachments_payload: list[dict[str, str]] = []
            for att in message.attachments:
                entry: dict[str, str] = {"name": att.filename, "content": _b64_encode(att.content)}
                if att.content_id:
                    cleaned_cid = _strip_content_id_brackets(att.content_id)
                    if cleaned_cid:
                        entry["contentId"] = cleaned_cid
                attachments_payload.append(entry)
            payload["attachment"] = attachments_payload
        return payload


class SparkPostEmailTransport(_JsonRestEmailTransport):
    """Transactional email transport for SparkPost v1 transmissions API."""

    __slots__ = ()

    _provider = "sparkpost"
    _default_base_url = "https://api.sparkpost.com"
    _send_path = "/api/v1/transmissions"
    _auth_header_name = "authorization"
    _auth_header_prefix = ""
    _accept_json = True

    def _extract_message_id(self, raw_dict: Mapping[str, Any]) -> str:
        """Extract SparkPost transmission ID from nested ``results.id`` or top-level ``id``."""
        results = raw_dict.get("results")
        results_dict = results if isinstance(results, dict) else {}
        return str(results_dict.get("id") or raw_dict.get("id") or uuid.uuid4().hex)

    def _build_payload(self, message: EmailMessage) -> dict[str, Any]:
        """Convert EmailMessage into SparkPost transmissions JSON payload."""
        recipients: list[dict[str, Any]] = [{"address": {"email": addr}} for addr in message.to]
        primary_to = message.to[0] if message.to else ""
        for addr in (*message.cc, *message.bcc):
            addr_entry: dict[str, str] = {"email": addr}
            if primary_to:
                addr_entry["header_to"] = primary_to
            recipients.append({"address": addr_entry})

        content: dict[str, Any] = {"from": message.from_email, "subject": message.subject}
        if message.text_body:
            content["text"] = message.text_body
        if message.html_body:
            content["html"] = message.html_body
        if not message.text_body and not message.html_body:
            content["text"] = ""
        if message.reply_to:
            content["reply_to"] = message.reply_to

        content_headers = dict(message.headers)
        if message.cc and not any(k.lower() == "cc" for k in content_headers):
            content_headers["Cc"] = ", ".join(message.cc)
        if content_headers:
            content["headers"] = content_headers

        if message.attachments:
            attachments_payload: list[dict[str, str]] = []
            inline_payload: list[dict[str, str]] = []
            for att in message.attachments:
                encoded = _b64_encode(att.content)
                cleaned_cid = _strip_content_id_brackets(att.content_id) if att.content_id else ""
                if cleaned_cid:
                    inline_payload.append({"name": cleaned_cid, "type": att.content_type, "data": encoded})
                else:
                    attachments_payload.append({"name": att.filename, "type": att.content_type, "data": encoded})
            if attachments_payload:
                content["attachments"] = attachments_payload
            if inline_payload:
                content["inline_images"] = inline_payload

        payload: dict[str, Any] = {"recipients": recipients, "content": content}
        if message.metadata:
            payload["metadata"] = dict(message.metadata)
        if message.tags:
            payload["tags"] = [f"{k}:{v}" for k, v in message.tags.items()]
        return payload


def _b64_encode(data: bytes) -> str:
    """Return standard base64 ASCII encoding of raw bytes."""
    return base64.b64encode(data).decode("ascii")


def _strip_content_id_brackets(raw: str) -> str:
    """Trim whitespace and surrounding angle brackets from an attachment Content-ID."""
    cleaned = raw.strip()
    if cleaned.startswith("<") and cleaned.endswith(">"):
        return cleaned[1:-1].strip()
    return cleaned
