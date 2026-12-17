"""Transactional email subsystem supporting memory, SMTP, Resend, SendGrid, Mailgun, SES, Postmark, Brevo, and SparkPost."""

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
