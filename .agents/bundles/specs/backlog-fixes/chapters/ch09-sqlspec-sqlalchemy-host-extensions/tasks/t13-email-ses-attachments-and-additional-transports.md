---
type: Task
id: "ch09:t13"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Verify SES raw MIME attachments and add Postmark, Brevo, and SparkPost email transports (#510)"
description: "Verify SES raw MIME attachment/header behavior, extend EmailBackendType and EmailConfig, and implement PostmarkEmailTransport, BrevoEmailTransport, and SparkPostEmailTransport matching EmailTransport."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/email/base.py:18-138"
  - "src/py/vertebra/framework/email/base.py:260-278"
  - "src/py/vertebra/framework/email/ses.py:83-126"
  - "src/py/vertebra/framework/email/providers.py:29-38"
  - "src/py/vertebra/framework/email/providers.py:626-726"
  - "src/py/vertebra/framework/email/__init__.py:1-49"
  - "src/py/tests/unit/framework/test_email_providers.py:483-548"
  - "src/py/tests/unit/framework/test_email_providers.py:816-844"
files:
  - src/py/vertebra/framework/email/base.py
  - src/py/vertebra/framework/email/providers.py
  - src/py/vertebra/framework/email/__init__.py
tests:
  - src/py/tests/unit/framework/test_email_providers.py
estimated_loc: 220
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: email-ses
    resource: "repo:src/py/vertebra/framework/email/ses.py::SESEmailTransport"
    title: "SES REST email transport and raw MIME encoding"
  - id: email-providers
    resource: "repo:src/py/vertebra/framework/email/providers.py::WebhookVerifier"
    title: "REST transactional email transports and webhooks"
tags:
  - email
  - ses
  - postmark
  - brevo
  - sparkpost
completed_at: 2026-12-17T00:15:04Z
blocked_reason: null
---

# Task ch09:t13 — Verify SES raw MIME attachments and add Postmark, Brevo, and SparkPost email transports (#510)

## Objective & Scope Boundary

`SESEmailTransport` (`src/py/vertebra/framework/email/ses.py`) already serializes attachments and custom headers via `Content.Raw.Data`[^email-ses]. Extend transactional email coverage by adding `PostmarkEmailTransport` (`postmark`), `BrevoEmailTransport` (`brevo`), and `SparkPostEmailTransport` (`sparkpost`) in `src/py/vertebra/framework/email/providers.py`[^email-providers], wiring them into `EmailBackendType` / `_EMAIL_TRANSPORT_PATHS` / `__init__.py`, and expanding `test_email_providers.py` to test SES decoded raw MIME attachment/inline CID/header fidelity alongside all added transports. Covers GitHub issue `#510` only.

## Bounded Read Manifest

- `src/py/vertebra/framework/email/base.py:18-138,260-278` (`EmailBackendType`, `EmailConfig`, `_EMAIL_TRANSPORT_PATHS`)
- `src/py/vertebra/framework/email/ses.py:83-126` (`_build_payload` raw MIME check)
- `src/py/vertebra/framework/email/providers.py:29-38,626-726` (`__all__`, `_RetryableRestTransport`, `MailgunEmailTransport`)
- `src/py/vertebra/framework/email/__init__.py:1-49`
- `src/py/tests/unit/framework/test_email_providers.py:483-548,816-844`

## Symbol & Signature Contracts

1. **`src/py/vertebra/framework/email/base.py`**:
   - Extend `EmailBackendType` to `Literal["memory", "smtp", "resend", "sendgrid", "mailgun", "ses", "postmark", "brevo", "sparkpost"]`.
   - Register `"postmark"`, `"brevo"`, and `"sparkpost"` in `_EMAIL_TRANSPORT_PATHS`.
2. **`src/py/vertebra/framework/email/providers.py`**:
   - Add `PostmarkEmailTransport(_RetryableRestTransport)`: requires `config.api_key`, posts JSON to `https://api.postmarkapp.com/email` (and `/email/batch` in `send_batch`) with `X-Postmark-Server-Token`, `From`, `To`, `Cc`, `Bcc`, `ReplyTo`, `Subject`, `TextBody`, `HtmlBody`, `Headers`, `Metadata`, `Tag`, and base64 `Attachments` (including `ContentID` when `content_id` is set).
   - Add `BrevoEmailTransport(_RetryableRestTransport)`: requires `config.api_key`, posts JSON to `https://api.brevo.com/v3/smtp/email` with `api-key` header, `sender`, `to`/`cc`/`bcc`, `replyTo`, `subject`, `textContent`, `htmlContent`, `headers`, `tags`, and base64 `attachment` entries.
   - Add `SparkPostEmailTransport(_RetryableRestTransport)`: requires `config.api_key`, posts JSON to `https://api.sparkpost.com/api/v1/transmissions` with `Authorization` header, `recipients`, `content` (`from`, `subject`, `text`, `html`, `reply_to`, `headers`, base64 `attachments`, `inline_images`), and `metadata`/`tags`.
   - Export all three classes in `providers.__all__` and `vertebra.framework.email.__init__`.

## Edge Cases & Error Semantics

- Each new transport validates `config.api_key` on construction (`ValueError`), propagates `EmailDeliveryError` with `provider` and `retryable` flags via `_RetryableRestTransport`, and honors `config.api_base_url` overrides.
- Update `test_email_service_build_transport_rejects_unknown_backend` in `test_email_providers.py` to test `"unknown_provider"` instead of `"postmark"`, since `"postmark"` is now a first-class supported backend.
- Verify decoded `base64.b64decode(raw_body["Content"]["Raw"]["Data"])` in `test_email_providers.py` parses cleanly with `email.message_from_bytes`, preserving attachment filename, content, `Content-ID`, and custom headers on `SESEmailTransport`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/framework/test_email_providers.py` with `@pytest.mark.parametrize` coverage over:
  - `SESEmailTransport` decoded raw MIME payload verification (attachments, inline `content_id`, custom headers, `cc`/`bcc`/`reply_to`, `EmailTags`).
  - `PostmarkEmailTransport`, `BrevoEmailTransport`, and `SparkPostEmailTransport` payload serialization, headers, attachments, `send_batch`, 429 retry, 401 `EmailDeliveryError`, and `EmailService` backend resolution.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/email/base.py src/py/vertebra/framework/email/providers.py src/py/vertebra/framework/email/__init__.py src/py/tests/unit/framework/test_email_providers.py && uv run --no-sync mypy src/py/vertebra/framework/email/base.py src/py/vertebra/framework/email/providers.py src/py/vertebra/framework/email/__init__.py && uv run --no-sync pytest src/py/tests/unit/framework/test_email_providers.py -q --tb=short
```

## Acceptance Criteria

- Issue `#510` criteria pass: SES raw MIME attachment/header fidelity is verified by unit tests, and Postmark, Brevo, and SparkPost transports pass `EmailTransport` and `EmailService` contract tests.
- `ruff`, `mypy`, and `test_email_providers.py` pass with zero errors.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md` (and `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` if applicable) once Postmark, Brevo, and SparkPost transports land.
