"""Transactional email subsystem supporting memory, SMTP, Resend, SendGrid, Mailgun, SES, Postmark, Brevo, and SparkPost."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.framework.email.base import (
        EmailAttachment,
        EmailBackendType,
        EmailConfig,
        EmailDeliveryError,
        EmailMessage,
        EmailReceipt,
        EmailService,
        EmailTransport,
        WebhookEvent,
    )
    from vertebra.framework.email.memory import MemoryEmailTransport
    from vertebra.framework.email.plugin import EmailPlugin
    from vertebra.framework.email.providers import (
        BrevoEmailTransport,
        HttpResponseData,
        HttpTransportClient,
        MailgunEmailTransport,
        PostmarkEmailTransport,
        ResendEmailTransport,
        SendGridEmailTransport,
        SparkPostEmailTransport,
        UrllibHttpTransportClient,
        WebhookVerifier,
    )
    from vertebra.framework.email.ses import SESEmailTransport
    from vertebra.framework.email.smtp import SMTPEmailTransport

__all__ = (
    "BrevoEmailTransport",
    "EmailAttachment",
    "EmailBackendType",
    "EmailConfig",
    "EmailDeliveryError",
    "EmailMessage",
    "EmailPlugin",
    "EmailReceipt",
    "EmailService",
    "EmailTransport",
    "HttpResponseData",
    "HttpTransportClient",
    "MailgunEmailTransport",
    "MemoryEmailTransport",
    "PostmarkEmailTransport",
    "ResendEmailTransport",
    "SESEmailTransport",
    "SMTPEmailTransport",
    "SendGridEmailTransport",
    "SparkPostEmailTransport",
    "UrllibHttpTransportClient",
    "WebhookEvent",
    "WebhookVerifier",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "BrevoEmailTransport": ("vertebra.framework.email.providers", "BrevoEmailTransport"),
    "EmailAttachment": ("vertebra.framework.email.base", "EmailAttachment"),
    "EmailBackendType": ("vertebra.framework.email.base", "EmailBackendType"),
    "EmailConfig": ("vertebra.framework.email.base", "EmailConfig"),
    "EmailDeliveryError": ("vertebra.framework.email.base", "EmailDeliveryError"),
    "EmailMessage": ("vertebra.framework.email.base", "EmailMessage"),
    "EmailPlugin": ("vertebra.framework.email.plugin", "EmailPlugin"),
    "EmailReceipt": ("vertebra.framework.email.base", "EmailReceipt"),
    "EmailService": ("vertebra.framework.email.base", "EmailService"),
    "EmailTransport": ("vertebra.framework.email.base", "EmailTransport"),
    "HttpResponseData": ("vertebra.framework.email.providers", "HttpResponseData"),
    "HttpTransportClient": ("vertebra.framework.email.providers", "HttpTransportClient"),
    "MailgunEmailTransport": ("vertebra.framework.email.providers", "MailgunEmailTransport"),
    "MemoryEmailTransport": ("vertebra.framework.email.memory", "MemoryEmailTransport"),
    "PostmarkEmailTransport": ("vertebra.framework.email.providers", "PostmarkEmailTransport"),
    "ResendEmailTransport": ("vertebra.framework.email.providers", "ResendEmailTransport"),
    "SESEmailTransport": ("vertebra.framework.email.ses", "SESEmailTransport"),
    "SMTPEmailTransport": ("vertebra.framework.email.smtp", "SMTPEmailTransport"),
    "SendGridEmailTransport": ("vertebra.framework.email.providers", "SendGridEmailTransport"),
    "SparkPostEmailTransport": ("vertebra.framework.email.providers", "SparkPostEmailTransport"),
    "UrllibHttpTransportClient": ("vertebra.framework.email.providers", "UrllibHttpTransportClient"),
    "WebhookEvent": ("vertebra.framework.email.base", "WebhookEvent"),
    "WebhookVerifier": ("vertebra.framework.email.providers", "WebhookVerifier"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
