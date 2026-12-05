"""Django EMAIL_BACKEND implementation with synchronous and asynchronous delivery."""

from __future__ import annotations

import asyncio
import concurrent.futures
from collections.abc import Iterable, Mapping
from email.message import Message as StdlibEmailMessage
from email.mime.base import MIMEBase
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.framework.email import (
    EmailAttachment,
    EmailBackendType,
    EmailConfig,
    EmailMessage,
    EmailService,
    SMTPEmailTransport,
)
from vertebra.utils.module_loader import ensure_module, import_optional

_mail_base_module = import_optional("django.core.mail.backends.base")

if TYPE_CHECKING:
    from collections.abc import Coroutine

    from django.core.mail.backends.base import BaseEmailBackend as _BaseEmailBackend
else:
    _BaseEmailBackend = _mail_base_module.BaseEmailBackend if _mail_base_module is not None else object

__all__ = (
    "EmailAttachment",
    "EmailBackend",
    "EmailConfig",
    "EmailMessage",
)


def __getattr__(name: str) -> Any:
    """Lazily resolve optional Django BaseEmailBackend on demand."""
    if name == "BaseEmailBackend":
        return ensure_module("django.core.mail.backends.base", package="django").BaseEmailBackend
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def _run_sync[T](coro: Coroutine[Any, Any, T]) -> T:
    """Execute an async email coroutine synchronously even inside an active event loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def _configured_django_settings() -> Any | None:
    """Return ``django.conf.settings`` when Django is installed and configured."""
    django_conf = import_optional("django.conf")
    settings_obj = getattr(django_conf, "settings", None) if django_conf is not None else None
    if settings_obj is not None and getattr(settings_obj, "configured", False):
        return settings_obj
    return None


def _read_email_setting(
    django_settings: Any | None,
    setting_name: str,
    option_key: str,
    default: Any,
    *,
    alias: str | None = None,
) -> Any:
    """Read an email option from ``MAILERS`` or explicit ``EMAIL_*`` settings without deprecation warnings."""
    if django_settings is None:
        return default
    wrapped = getattr(django_settings, "_wrapped", django_settings)
    wrapped_dict = vars(wrapped) if hasattr(wrapped, "__dict__") else {}
    mailers = wrapped_dict.get("MAILERS")
    if isinstance(mailers, Mapping):
        mailer_cfg = mailers.get(alias or "default")
        if isinstance(mailer_cfg, Mapping):
            mailer_opts = mailer_cfg.get("OPTIONS")
            if isinstance(mailer_opts, Mapping) and option_key in mailer_opts and mailer_opts[option_key] is not None:
                return mailer_opts[option_key]
    if setting_name in wrapped_dict:
        return wrapped_dict[setting_name]
    default_settings = getattr(wrapped, "default_settings", None)
    if default_settings is not None:
        default_dict = vars(default_settings) if hasattr(default_settings, "__dict__") else {}
        if setting_name in default_dict:
            return default_dict[setting_name]
    return default


def _coerce_attachment(item: Any) -> EmailAttachment | None:
    """Convert a Django attachment tuple, mapping, ``MIMEBase``, or ``EmailAttachment`` into ``EmailAttachment``."""
    if isinstance(item, EmailAttachment):
        return item
    if isinstance(item, (MIMEBase, StdlibEmailMessage)):
        filename = item.get_filename() or "attachment"
        payload = item.get_payload(decode=True)
        raw_bytes = bytes(payload) if isinstance(payload, (bytes, bytearray, memoryview)) else item.as_bytes()
        content_type = item.get_content_type() or "application/octet-stream"
        content_id_raw = item.get("Content-ID")
        content_id = str(content_id_raw).strip("<>") if content_id_raw else None
        return EmailAttachment(
            filename=filename,
            content=raw_bytes,
            content_type=content_type,
            content_id=content_id,
        )
    if isinstance(item, Mapping):
        raw_content = item.get("content", b"")
        content_bytes = raw_content.encode("utf-8") if isinstance(raw_content, str) else bytes(raw_content)
        return EmailAttachment(
            filename=str(item.get("filename") or "attachment"),
            content=content_bytes,
            content_type=str(item.get("content_type") or item.get("mimetype") or "application/octet-stream"),
            content_id=str(item["content_id"]) if item.get("content_id") else None,
        )
    if isinstance(item, tuple) and len(item) >= 2:
        filename = str(item[0] or "attachment")
        raw_content = item[1]
        content_bytes = raw_content.encode("utf-8") if isinstance(raw_content, str) else bytes(raw_content)
        mimetype = str(item[2]) if len(item) >= 3 and item[2] else "application/octet-stream"
        return EmailAttachment(filename=filename, content=content_bytes, content_type=mimetype)
    return None


class EmailBackend(_BaseEmailBackend):
    """Drop-in ``EMAIL_BACKEND = "vertebra.extensions.django.mail.EmailBackend"``."""

    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        username: str | None = None,
        password: str | None = None,
        use_tls: bool | None = None,
        fail_silently: bool = False,
        use_ssl: bool | None = None,
        timeout: float | None = None,
        *,
        suppress_send: bool = False,
        alias: str | None = None,
        config: EmailConfig | None = None,
        backend: EmailBackendType | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the email backend, resolving ``None`` connection fields from Django ``EMAIL_*`` settings."""
        _ = kwargs
        if _mail_base_module is None:
            ensure_module("django.core.mail.backends.base", package="django")
        super().__init__(alias=alias)
        django_settings = _configured_django_settings()

        raw_host = (
            host
            if host is not None
            else _read_email_setting(django_settings, "EMAIL_HOST", "host", "localhost", alias=alias)
        )
        resolved_host = str(raw_host or "localhost")
        raw_port = (
            port if port is not None else _read_email_setting(django_settings, "EMAIL_PORT", "port", 25, alias=alias)
        )
        resolved_port = int(raw_port or 25)
        if username is not None:
            resolved_username: str | None = username
        else:
            raw_user = _read_email_setting(django_settings, "EMAIL_HOST_USER", "username", None, alias=alias)
            resolved_username = str(raw_user) if raw_user else None
        if password is not None:
            resolved_password: str | None = password
        else:
            raw_pass = _read_email_setting(django_settings, "EMAIL_HOST_PASSWORD", "password", None, alias=alias)
            resolved_password = str(raw_pass) if raw_pass else None
        resolved_use_tls = (
            bool(use_tls)
            if use_tls is not None
            else bool(_read_email_setting(django_settings, "EMAIL_USE_TLS", "use_tls", False, alias=alias))
        )
        resolved_use_ssl = (
            bool(use_ssl)
            if use_ssl is not None
            else bool(_read_email_setting(django_settings, "EMAIL_USE_SSL", "use_ssl", False, alias=alias))
        )
        if resolved_use_tls and resolved_use_ssl:
            msg = "EMAIL_USE_TLS/EMAIL_USE_SSL are mutually exclusive, so only set one of those settings to True."
            raise ValueError(msg)

        raw_timeout = (
            timeout
            if timeout is not None
            else _read_email_setting(django_settings, "EMAIL_TIMEOUT", "timeout", None, alias=alias)
        )
        resolved_timeout = float(raw_timeout) if raw_timeout is not None else 10.0
        raw_from = _read_email_setting(
            django_settings,
            "DEFAULT_FROM_EMAIL",
            "default_from",
            "noreply@example.com",
            alias=alias,
        )
        default_from = str(raw_from or "noreply@example.com")

        self._fail_silently = fail_silently
        self.fail_silently = fail_silently
        self.host = resolved_host
        self.port = resolved_port
        self.username = resolved_username
        self.password = resolved_password
        self.use_tls = resolved_use_tls
        self.use_ssl = resolved_use_ssl
        self.timeout = resolved_timeout
        self.suppress_send = suppress_send
        self._is_open = False
        if config is not None:
            resolved_config = (
                msgspec.structs.replace(config, backend="memory")
                if suppress_send and config.backend != "memory"
                else config
            )
        else:
            resolved_backend: EmailBackendType = "memory" if suppress_send else (backend or "smtp")
            resolved_config = EmailConfig(
                backend=resolved_backend,
                default_from=default_from,
                smtp_host=resolved_host,
                smtp_port=resolved_port,
                smtp_username=resolved_username,
                smtp_password=resolved_password,
                use_tls=resolved_use_ssl,
                use_starttls=resolved_use_tls,
                timeout_seconds=resolved_timeout,
            )
        self._service = EmailService(resolved_config)

    @property
    def outbox(self) -> list[EmailMessage]:
        """Return captured ``EmailMessage`` records."""
        return list(self._service.outbox)

    def open(self) -> bool:
        """Open a live transport connection and return ``True`` when newly opened."""
        if self.suppress_send or self._service.config.backend == "memory" or self._is_open:
            return False
        transport = self._service.transport
        if isinstance(transport, SMTPEmailTransport):
            try:
                if transport._closed:
                    transport._closed = False
                conn = transport._create_connection()
                transport._pool.append(conn)
            except Exception:
                if self.fail_silently:
                    return False
                raise
        self._is_open = True
        return True

    def close(self) -> None:
        """Close the active email transport connections."""
        self._is_open = False
        _run_sync(self._service.close())

    def _normalize_message(self, email_message: Any) -> EmailMessage:
        if isinstance(email_message, EmailMessage):
            return email_message
        if isinstance(email_message, Mapping):
            subject = str(email_message.get("subject", ""))
            raw_to = email_message.get("to") or email_message.get("recipients") or ()
            to_list = tuple(str(r) for r in raw_to)
            from_email = str(email_message.get("from_email") or email_message.get("sender") or "")
            text_body = str(email_message.get("text_body") or email_message.get("body") or "")
            html_val = email_message.get("html_body") or email_message.get("html")
            html_body = str(html_val) if html_val is not None else None
            cc_list = tuple(str(r) for r in (email_message.get("cc") or ()))
            bcc_list = tuple(str(r) for r in (email_message.get("bcc") or ()))
            reply_raw = email_message.get("reply_to")
            reply_to = str(reply_raw) if reply_raw is not None else None
            headers = {str(k): str(v) for k, v in (email_message.get("headers") or {}).items()}
            attachments = tuple(
                att
                for raw_att in (email_message.get("attachments") or ())
                if (att := _coerce_attachment(raw_att)) is not None
            )
            return EmailMessage(
                subject=subject,
                to=to_list,
                from_email=from_email,
                text_body=text_body,
                html_body=html_body,
                cc=cc_list,
                bcc=bcc_list,
                reply_to=reply_to,
                headers=headers,
                attachments=attachments,
            )

        subject = str(getattr(email_message, "subject", ""))
        text_body = str(getattr(email_message, "body", ""))
        from_raw = getattr(email_message, "from_email", None)
        from_email = str(from_raw) if from_raw else ""
        to_list = tuple(str(r) for r in (getattr(email_message, "to", None) or ()))
        cc_list = tuple(str(r) for r in (getattr(email_message, "cc", None) or ()))
        bcc_list = tuple(str(r) for r in (getattr(email_message, "bcc", None) or ()))
        raw_reply_to = getattr(email_message, "reply_to", None)
        if isinstance(raw_reply_to, (list, tuple)):
            reply_to = ", ".join(str(r) for r in raw_reply_to) if raw_reply_to else None
        else:
            reply_to = str(raw_reply_to) if raw_reply_to else None
        raw_headers = getattr(email_message, "extra_headers", None) or getattr(email_message, "headers", None) or {}
        headers = {str(k): str(v) for k, v in raw_headers.items()}

        attachments_list: list[EmailAttachment] = []
        for raw_att in getattr(email_message, "attachments", None) or ():
            coerced = _coerce_attachment(raw_att)
            if coerced is not None:
                attachments_list.append(coerced)

        resolved_html: str | None = None
        alt_index = 0
        for alt in getattr(email_message, "alternatives", None) or ():
            if isinstance(alt, tuple) and len(alt) >= 2:
                alt_content, alt_mime = alt[0], str(alt[1])
            else:
                alt_content = getattr(alt, "content", "")
                alt_mime = str(getattr(alt, "mimetype", "application/octet-stream"))
            if alt_mime == "text/html" and resolved_html is None:
                resolved_html = alt_content.decode("utf-8") if isinstance(alt_content, bytes) else str(alt_content)
            else:
                alt_index += 1
                alt_bytes = alt_content.encode("utf-8") if isinstance(alt_content, str) else bytes(alt_content)
                subtype = alt_mime.split("/", 1)[-1].split(";", 1)[0].strip() or "bin"
                attachments_list.append(
                    EmailAttachment(
                        filename=f"alternative-{alt_index}.{subtype}",
                        content=alt_bytes,
                        content_type=alt_mime,
                    )
                )

        return EmailMessage(
            subject=subject,
            to=to_list,
            from_email=from_email,
            text_body=text_body,
            html_body=resolved_html,
            cc=cc_list,
            bcc=bcc_list,
            reply_to=reply_to,
            headers=headers,
            attachments=tuple(attachments_list),
        )

    def send_messages(self, email_messages: Iterable[Any]) -> int:
        """Synchronously send a batch of Django ``EmailMessage`` objects inside one event loop run."""
        batch = list(email_messages)
        if not batch:
            return 0
        return _run_sync(self.asend_messages(batch))

    async def asend_messages(self, email_messages: Iterable[Any]) -> int:
        """Asynchronously send a batch of Django ``EmailMessage`` objects and return the count sent."""
        sent = 0
        for msg in email_messages:
            try:
                await self._service.send(self._normalize_message(msg))
                sent += 1
            except Exception:
                if not self.fail_silently:
                    raise
        return sent
