---
type: Task
id: "ch07:t08"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Pool email transports, parallelize send_batch, harden SMTP, and extract _JsonRestEmailTransport"
description: "Switch all seven REST/SES email transports from unpooled urllib to pooled AsyncHttpClient, add bounded concurrent send_batch(), cache SMTP SSLContext, drop per-send NOOP, wrap SMTP reconnect failures, and extract _JsonRestEmailTransport (-410 LOC = 19.5%)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch01:t08"
read_set:
  - src/py/vertebra/framework/email/base.py
  - src/py/vertebra/framework/email/providers.py
  - src/py/vertebra/framework/email/ses.py
  - src/py/vertebra/framework/email/smtp.py
files:
  - src/py/vertebra/framework/email/base.py
  - src/py/vertebra/framework/email/providers.py
  - src/py/vertebra/framework/email/ses.py
  - src/py/vertebra/framework/email/smtp.py
tests:
  - src/py/tests/unit/framework/test_email_providers.py
estimated_loc: -410
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: email-providers
    resource: repo:src/py/vertebra/framework/email/providers.py::UrllibHttpTransportClient
    title: "Unpooled urllib email client and six duplicated REST provider classes"
  - id: email-smtp
    resource: repo:src/py/vertebra/framework/email/smtp.py::SMTPEmailTransport
    title: "Per-connect SSLContext, per-send NOOP RTT, sequential batch, and unwrapped reconnect error"
  - id: email-ses
    resource: repo:src/py/vertebra/framework/email/ses.py::SESEmailTransport
    title: "Sequential SES send_batch and unpooled REST base"
  - id: email-base
    resource: repo:src/py/vertebra/framework/email/base.py::EmailService
    title: "Email transport protocol and service dispatch"
tags:
  - email
  - smtp
  - http-client
  - performance
  - debloat
---

# ch07:t08 — Pool email transports, parallelize send_batch, harden SMTP, and extract _JsonRestEmailTransport

## Objective & Scope Boundary

Replace unpooled thread-offloaded `urllib` calls across all seven REST/SES email providers with a pooled native `AsyncHttpClient`, enable bounded concurrent batch delivery, harden `SMTPEmailTransport`, and consolidate JSON REST providers onto `_JsonRestEmailTransport` (`-410` LOC = ~19.5% of `framework/email/`).

- **Pooled `AsyncHttpClient` default transport (`providers.py`, `ses.py`)**[^email-providers][^email-ses]:
  - Add an `AsyncHttpClient`-backed `HttpTransportClient` implementation (closing the owned client in `close()`) as the default for `_RetryableRestTransport` (covering Resend, SendGrid, Mailgun, Postmark, Brevo, SparkPost, and SES) instead of `UrllibHttpTransportClient`.
  - Keep `UrllibHttpTransportClient` exported in `providers.py` (`__all__`) unchanged for backward compatibility and fallback usage.
- **`_JsonRestEmailTransport` base class (`providers.py`)**[^email-providers]:
  - Extract shared JSON payload serialization, auth header construction, endpoint resolution, retryable `POST`, response JSON parsing, message ID extraction, and `EmailReceipt` assembly across `ResendEmailTransport`, `SendGridEmailTransport`, `PostmarkEmailTransport`, `BrevoEmailTransport`, and `SparkPostEmailTransport`.
  - Preserve `ch01:t08`'s Mailgun MIME header/multipart sanitization in `MailgunEmailTransport` verbatim without overlapping or weakening it.
- **Bounded concurrent `send_batch()` (`providers.py`, `ses.py`, `smtp.py`, `base.py`)**[^email-base][^email-smtp]:
  - Replace sequential `for msg in messages: await self.send(msg)` loops in `_RetryableRestTransport` (inherited by all 7 REST/SES transports) and `SMTPEmailTransport` with semaphore-bounded `asyncio.gather()` (bounded by `max(1, config.pool_size)`) while preserving input-order receipts and providers with native batch endpoints (e.g., Resend/Postmark if already implemented).
- **`SMTPEmailTransport` hardening (`smtp.py`)**[^email-smtp]:
  - Cache `ssl.create_default_context()` once per `SMTPEmailTransport` instance (lazily under a lock) instead of rebuilding it on every connection.
  - Remove the per-send `NOOP` round trip inside `_acquire_connection()`, relying on the existing reactive reconnect path on `smtplib.SMTPServerDisconnected` (and keep `_is_healthy()` intact if called directly).
  - Wrap `self._create_connection()` inside the `except smtplib.SMTPServerDisconnected:` reconnect branch so reconnect failures raise `EmailDeliveryError(..., provider="smtp", retryable=True)` instead of leaking raw `OSError`/`SMTPException`.
  - Resolve `_semaphore` lazily per running event loop so `SMTPEmailTransport` works safely across multiple loops.

Out of scope: `ch01:t08`'s Mailgun MIME sanitization (`src/py/vertebra/framework/email/providers.py::MailgunEmailTransport._build_multipart`), `email/memory.py`, and `email/plugin.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/email/base.py`
- `src/py/vertebra/framework/email/providers.py`
- `src/py/vertebra/framework/email/ses.py`
- `src/py/vertebra/framework/email/smtp.py`

## Contracts & Edge Cases

- **Custom `client` injection preserved**: Passing `client=...` (any `HttpTransportClient`) to any provider or `SESEmailTransport` uses the caller's client and does not close it on `await transport.close()`.
- **HTTP status & error parity**: Non-2xx responses from `AsyncHttpClient` map cleanly to `HttpResponseData(status_code, headers, body)` so `_RetryableRestTransport`'s 429/5xx retry and `Retry-After` logic behaves identically to `UrllibHttpTransportClient`.
- **Batch receipt ordering & partial failure**: `send_batch(messages)` returns receipts in exact input message order; empty `messages` returns `[]`; exceptions propagate cleanly without leaving leaked SMTP connections in `_pool`.
- **SMTP `SMTPServerDisconnected` retry**: On first `SMTPServerDisconnected`, close the stale socket, open a replacement connection inside `try ... except Exception as exc:` raising `EmailDeliveryError(..., provider="smtp", retryable=True)`, and release healthy connections back to `_pool`.
- **Mailgun security preservation**: All `ch01:t08` CR/LF and multipart boundary sanitization assertions remain green.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Pooled default HTTP transport | Instantiate `ResendEmailTransport` / `SESEmailTransport` without `client=` and call `close()` | Uses pooled `AsyncHttpClient` (not `UrllibHttpTransportClient`) and closes owned client on `close()` |
| Concurrent `send_batch()` | 8 messages with `pool_size=4` and mocked 20 ms latency per send | Completes in ~2 waves (~40 ms), respects concurrency cap `<= 4`, preserves receipt order |
| SMTP no per-send `NOOP` + cached SSLContext | 5 consecutive `send()` calls on mocked SMTP connection | Zero `noop()` calls on reused pooled socket; `ssl.create_default_context()` called at most once |
| SMTP reconnect failure wrapping | `send_message()` raises `SMTPServerDisconnected`, then `_create_connection()` raises `OSError` | Raises `EmailDeliveryError(provider="smtp", retryable=True)` instead of raw `OSError` |
| `_JsonRestEmailTransport` parity | All 6 REST providers + SES + Mailgun MIME sanitization tests | Exact payloads, auth headers, webhook verification, and receipts pass |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/email/base.py src/py/vertebra/framework/email/providers.py src/py/vertebra/framework/email/ses.py src/py/vertebra/framework/email/smtp.py
uv run --no-sync mypy src/py/vertebra/framework/email/base.py src/py/vertebra/framework/email/providers.py src/py/vertebra/framework/email/ses.py src/py/vertebra/framework/email/smtp.py
uv run --no-sync pytest src/py/tests/unit/framework/test_email_providers.py -q --tb=short
```

## Acceptance Criteria

- [ ] All seven REST/SES email transports default to a pooled `AsyncHttpClient` transport and close owned clients cleanly while preserving `UrllibHttpTransportClient`.
- [ ] `_JsonRestEmailTransport` consolidates the JSON REST providers, achieving ~`-410` LOC (~19.5%) reduction across `framework/email/`.
- [ ] `send_batch()` executes concurrently bounded by `pool_size` across REST, SES, and SMTP transports.
- [ ] `SMTPEmailTransport` caches `ssl.SSLContext`, drops per-send `NOOP` checks, and wraps reconnect failures in `EmailDeliveryError`.
- [ ] `ch01:t08`'s Mailgun sanitization remains intact and Ruff, Mypy, and `test_email_providers.py` pass.

[^email-providers]: `repo:src/py/vertebra/framework/email/providers.py::UrllibHttpTransportClient`
[^email-smtp]: `repo:src/py/vertebra/framework/email/smtp.py::SMTPEmailTransport`
[^email-ses]: `repo:src/py/vertebra/framework/email/ses.py::SESEmailTransport`
[^email-base]: `repo:src/py/vertebra/framework/email/base.py::EmailService`
