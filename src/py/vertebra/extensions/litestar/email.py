"""Vertebra email extension using the Rust SigV4 signer and native HTTP transport by default."""

import threading
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal, Self, cast

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from types import TracebackType

    import msgspec
    from litestar_email.backends.base import BaseEmailBackend
    from litestar_email.message import EmailMessage
    from litestar_email.transports.base import HTTPTransport

    from vertebra._vertebra import HttpResponse

__all__ = (
    "SESEmailBackend",
    "SESEmailConfig",
)

_BIND_LOCK = threading.Lock()
_HOST_BINDER: "tuple[Any, Any] | None" = None


class _HttpClientResponse:
    """`litestar_email` HTTP response view over a native `HttpResponse`."""

    __slots__ = ("_response",)

    def __init__(self, response: "HttpResponse") -> None:
        self._response = response

    @property
    def status_code(self) -> int:
        """HTTP status code."""
        return self._response.status

    async def text(self) -> str:
        """Response body decoded as UTF-8."""
        return self._response.content.decode("utf-8", errors="replace")

    def get_header(self, name: str, default: str | None = None) -> str | None:
        """First header value named `name`, ignoring case."""
        return self._response.header(name, default)


class _HttpClientTransport:
    """`litestar_email` HTTP transport on the native pooled client; sends JSON or raw bytes."""

    def __init__(self) -> None:
        self._client: Any = None

    async def open(
        self,
        headers: dict[str, str] | None = None,
        timeout: float = 30.0,
        auth: tuple[str, str] | None = None,
        base_url: str | None = None,
    ) -> None:
        """Create the client with default headers and a whole-request timeout."""
        _ = (auth, base_url)
        native_mod = ensure_module("vertebra._vertebra")
        self._client = native_mod.AsyncHttpClient(timeout_s=timeout, default_headers=headers)

    async def close(self) -> None:
        """Close the client."""
        client, self._client = self._client, None
        if client is not None:
            client.close()

    async def post(
        self,
        url: str,
        *,
        json: Any = None,
        data: Any = None,
        files: Any = None,
        content: bytes | None = None,
        headers: dict[str, str] | None = None,
    ) -> _HttpClientResponse:
        """POST raw bytes, or a JSON document with a JSON content type."""
        exc_mod = ensure_module("litestar_email.exceptions", package="litestar-email")
        if data is not None or files is not None:
            msg = "The native transport sends JSON or raw bytes"
            raise NotImplementedError(msg)
        if self._client is None:
            msg = "SES transport not initialized"
            raise RuntimeError(msg)
        request_headers = dict(headers or {})
        body = content
        if body is None and json is not None:
            serializers = ensure_module("vertebra.utils.serializers")
            body = serializers.encode_json_bytes(json)
            request_headers.setdefault("Content-Type", "application/json")
        native_mod = ensure_module("vertebra._vertebra")
        try:
            response = await self._client.request("POST", url, headers=request_headers, body=body)
        except (native_mod.HttpConnectError, native_mod.HttpTimeoutError) as exc:
            raise exc_mod.EmailConnectionError(str(exc)) from exc
        return _HttpClientResponse(response)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: "TracebackType | None"
    ) -> None:
        await self.close()


class _SESEmailBackendImpl:
    """Amazon SES email backend using Rust sign_aws_sigv4_headers with zero botocore dependency."""

    fail_silently: bool
    _resolve_from: Any

    def __init__(
        self,
        config: "SESEmailConfig | None" = None,
        *,
        fail_silently: bool = False,
        default_from_email: str | None = None,
        default_from_name: str | None = None,
    ) -> None:
        """Initialize the SES email backend with optional configuration."""
        base_mod = ensure_module("litestar_email.backends.base", package="litestar-email")
        base_mod.BaseEmailBackend.__init__(
            self,
            fail_silently=fail_silently,
            default_from_email=default_from_email,
            default_from_name=default_from_name,
        )
        cfg_cls = cast(
            "type[SESEmailConfig]",
            globals()["SESEmailConfig"]
            if "SESEmailConfig" in globals()
            else globals()["__getattr__"]("SESEmailConfig"),
        )
        self._config = config if config is not None else cfg_cls()
        self._transport: HTTPTransport | None = None

    @property
    def config(self) -> "SESEmailConfig":
        """Active SESEmailConfig."""
        return self._config

    async def open(self) -> bool:
        """Open an HTTP transport for sending emails."""
        if self._transport is not None:
            return False

        trans_mod = ensure_module("litestar_email.transports", package="litestar-email")
        selected = self._config.http_transport
        transport = trans_mod.get_transport(_HttpClientTransport if selected == "native" else selected)
        self._transport = transport
        await transport.open(timeout=float(self._config.timeout))
        return True

    async def close(self) -> None:
        """Close the HTTP transport."""
        if self._transport is not None:
            try:
                await self._transport.close()
            except Exception:
                if not self.fail_silently:
                    raise
            finally:
                self._transport = None

    async def send_messages(self, messages: "list[EmailMessage]") -> int:
        """Send messages via Amazon SES API v2."""
        if not messages:
            return 0

        exc_mod = ensure_module("litestar_email.exceptions", package="litestar-email")
        new_connection = await self.open()

        try:
            num_sent = 0
            for message in messages:
                try:
                    await self._send_message(message)
                    num_sent += 1
                except (exc_mod.EmailRateLimitError, exc_mod.EmailAuthenticationError):
                    raise
                except exc_mod.EmailDeliveryError:
                    if not self.fail_silently:
                        raise
                except Exception as exc:
                    if not self.fail_silently:
                        msg = f"Failed to send email to {message.to} via Amazon SES"
                        raise exc_mod.EmailDeliveryError(msg) from exc
            return num_sent
        finally:
            if new_connection:
                await self.close()

    async def _send_message(self, message: "EmailMessage") -> None:
        """Send a single message via Amazon SES API v2 using Rust SigV4 headers."""
        if self._transport is None:
            msg = "SES transport not initialized"
            raise RuntimeError(msg)

        exc_mod = ensure_module("litestar_email.exceptions", package="litestar-email")
        if getattr(message, "attachments", None):
            msg = (
                "Amazon SES backend does not support attachments via Simple content type. Use SMTP backend or raw MIME."
            )
            raise exc_mod.EmailDeliveryError(msg)

        resolve_from = self._resolve_from
        _, _, from_formatted = resolve_from(message)
        body_section: dict[str, Any] = {}
        if getattr(message, "body", None):
            body_section["Text"] = {"Data": message.body}
        for content, mimetype in getattr(message, "alternatives", ()):
            if mimetype == "text/html":
                body_section["Html"] = {"Data": content}
                break

        if not body_section:
            msg = "Amazon SES requires either a text body or an HTML alternative"
            raise exc_mod.EmailDeliveryError(msg)

        payload: dict[str, Any] = {
            "FromEmailAddress": from_formatted,
            "Destination": {"ToAddresses": list(message.to)},
            "Content": {
                "Simple": {
                    "Subject": {"Data": message.subject},
                    "Body": body_section,
                }
            },
        }
        if getattr(message, "cc", None):
            payload["Destination"]["CcAddresses"] = list(message.cc)
        if getattr(message, "bcc", None):
            payload["Destination"]["BccAddresses"] = list(message.bcc)
        if getattr(message, "reply_to", None):
            payload["ReplyToAddresses"] = list(message.reply_to)

        url = self._endpoint()
        serializers = ensure_module("vertebra.utils.serializers")
        body = serializers.encode_json_bytes(payload)

        headers = {name: value for name, value in self._sign_request(url, body).items() if name.lower() != "host"}
        headers.setdefault("content-type", "application/json")

        response = await self._transport.post(
            url,
            content=body,
            headers=headers,
        )

        if response.status_code == 429:
            retry_after = response.get_header("Retry-After")
            retry_seconds = _parse_retry_after(retry_after)
            msg = "Amazon SES API rate limit exceeded"
            raise exc_mod.EmailRateLimitError(msg, retry_after=retry_seconds)

        if response.status_code == 403:
            error_detail = await response.text()
            msg = f"Amazon SES authentication failed: {error_detail}"
            raise exc_mod.EmailAuthenticationError(msg)

        if response.status_code >= 400:
            error_detail = await response.text()
            msg = f"Amazon SES API error: {response.status_code} - {error_detail}"
            raise exc_mod.EmailDeliveryError(msg)

    def _endpoint(self) -> str:
        """SES API v2 outbound-email endpoint for the configured region."""
        return f"https://email.{self._config.region}.amazonaws.com/v2/email/outbound-emails"

    def _sign_request(self, url: str, body: bytes) -> dict[str, str]:
        """Sign the request using native Rust SigV4 signer without botocore."""
        storage_mod = ensure_module("vertebra.storage._native", package="vertebra-storage", extra="storage")
        headers = storage_mod.sign_aws_sigv4_headers(
            "ses",
            self._config.region,
            self._config.aws_access_key_id or "",
            self._config.aws_secret_access_key or "",
            "POST",
            url,
            body,
            "application/json",
            session_token=self._config.aws_session_token,
        )
        return dict(headers)


def _parse_retry_after(value: str | None) -> int | None:
    """Parse an HTTP ``Retry-After`` header as non-negative integer seconds."""
    if not value:
        return None
    stripped = value.strip()
    if not stripped:
        return None
    try:
        return max(0, int(stripped))
    except ValueError:
        pass
    email_utils = ensure_module("email.utils")
    try:
        parsed_dt = email_utils.parsedate_to_datetime(stripped)
    except (TypeError, ValueError):
        return None
    if parsed_dt.tzinfo is None:
        parsed_dt = parsed_dt.replace(tzinfo=UTC)
    return max(0, int((parsed_dt - datetime.now(UTC)).total_seconds()))


def _get_host_binder() -> tuple[Any, Any]:
    global _HOST_BINDER
    binder = _HOST_BINDER
    if binder is not None:
        return binder
    with _BIND_LOCK:
        binder = _HOST_BINDER
        if binder is None:
            host_bind = ensure_module("vertebra.extensions.web.host_bind")
            binder = host_bind.make_host_binder(
                __name__,
                {
                    "SESEmailBackend": host_bind.HostBindingSpec(
                        impl_cls=_SESEmailBackendImpl,
                        host_module="litestar_email.backends.base",
                        host_attr="BaseEmailBackend",
                        package="litestar-email",
                        slots=(),
                    ),
                },
                exports=__all__,
            )
            _HOST_BINDER = binder
        return binder


if TYPE_CHECKING:

    class SESEmailConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
        """Configuration for the Amazon SES email backend."""

        region: str = "us-east-1"
        aws_access_key_id: str | None = None
        aws_secret_access_key: str | None = None
        aws_session_token: str | None = None
        timeout: int = 30
        http_transport: Literal["native", "httpx", "aiohttp"] = "native"

    class SESEmailBackend(_SESEmailBackendImpl, BaseEmailBackend):
        """Amazon SES email backend using Rust sign_aws_sigv4_headers with zero botocore dependency."""

else:

    def _get_ses_email_config_cls() -> type[Any]:
        cached = globals().get("SESEmailConfig")
        if isinstance(cached, type):
            return cached
        with _BIND_LOCK:
            cached = globals().get("SESEmailConfig")
            if isinstance(cached, type):
                return cached
            msgspec_mod = ensure_module("msgspec")

            class SESEmailConfig(msgspec_mod.Struct, frozen=True, gc=False, kw_only=True):
                """Configuration for the Amazon SES email backend.

                Requests are signed with the native Rust SigV4 signer. `http_transport="native"` sends them on
                the native pooled client; `"httpx"` and `"aiohttp"` select those `litestar-email` transports.
                """

                region: str = "us-east-1"
                aws_access_key_id: str | None = None
                aws_secret_access_key: str | None = None
                aws_session_token: str | None = None
                timeout: int = 30
                http_transport: Literal["native", "httpx", "aiohttp"] = "native"

            SESEmailConfig.__module__ = __name__
            SESEmailConfig.__qualname__ = "SESEmailConfig"
            globals()["SESEmailConfig"] = SESEmailConfig
            return SESEmailConfig

    def __getattr__(name: str) -> Any:
        """Lazily resolve ``SESEmailConfig`` and host-bound ``SESEmailBackend``."""
        if name == "SESEmailConfig":
            return _get_ses_email_config_cls()
        if name == "SESEmailBackend":
            binder_getattr, _ = _get_host_binder()
            return binder_getattr(name)
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)


def __dir__() -> list[str]:
    """Include lazy exports in module directory listings."""
    return sorted(set(globals()) | set(__all__))
