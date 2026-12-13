---
type: Task
id: "ch05:t33"
chapter_id: ch05-dead-code-and-dedup
title: "Delete Route.with_prefix, framework/email/base.py compat shim, and src/py/vertebra/framework/queues/memory.py::release_identity alias"
description: "Delete uncalled Route.with_prefix in framework/_router.py (removing - with_prefix from docs/reference/vertebra/application.md), replace the str-returning backward-compat EmailService.send shim in framework/email/base.py with EmailService.send -> EmailReceipt (dropping send_with_receipt), and delete the release_identity alias on MemoryQueueBackend."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch05:t21"
read_set:
  - "src/py/vertebra/framework/_router.py:200-235"
  - "docs/reference/vertebra/application.md:50-66"
  - "src/py/vertebra/framework/email/base.py:185-260"
  - "src/py/vertebra/framework/queues/memory.py:520-545"
  - "src/py/tests/unit/framework/test_email_providers.py:740-765"
  - "src/py/tests/unit/framework/test_queue_plugin.py:380-498"
  - "src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py:185-205"
  - "src/py/tests/unit/framework/test_queue_introspection_events_and_background.py:630-665"
files:
  - src/py/vertebra/framework/_router.py
  - docs/reference/vertebra/application.md
  - src/py/vertebra/framework/email/base.py
  - src/py/vertebra/framework/queues/memory.py
tests:
  - src/py/tests/unit/framework/test_email_providers.py
  - src/py/tests/unit/framework/test_queue_plugin.py
  - src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py
  - src/py/tests/unit/framework/test_queue_introspection_events_and_background.py
estimated_loc: 72
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 097ea14a
sources:
  - id: fw-router
    resource: "repo:src/py/vertebra/framework/_router.py::Route"
    title: "Dead Route.with_prefix wrapper"
  - id: docs-application-ref
    resource: "repo:docs/reference/vertebra/application.md"
    title: "mkdocstrings reference page listing Route.with_prefix"
  - id: fw-email-base
    resource: "repo:src/py/vertebra/framework/email/base.py::EmailService"
    title: "EmailService str backward-compatibility shim"
  - id: fw-queues-memory
    resource: "repo:src/py/vertebra/framework/queues/memory.py::MemoryQueueBackend"
    title: "MemoryQueueBackend release_identity alias"
tags:
  - framework
  - email
  - queues
  - dead-code
---

# ch05:t33 — Delete `Route.with_prefix`, `framework/email/base.py` Compat Shim, and `src/py/vertebra/framework/queues/memory.py::release_identity` Alias

## Objective & Scope Boundary

Remove three dead framework shims and aliases: `Route.with_prefix` in `src/py/vertebra/framework/_router.py`, the `str`-returning backward-compatibility shim on `EmailService.send` in `src/py/vertebra/framework/email/base.py` (making `EmailService.send(message) -> EmailReceipt` return `EmailReceipt` directly and removing redundant `send_with_receipt`), and the `MemoryQueueBackend.release_identity` alias in `src/py/vertebra/framework/queues/memory.py`[^fw-router][^fw-email-base][^fw-queues-memory].

Zero `src/rs` string lookups reference `with_prefix`, `send_with_receipt`, or `release_identity`. Keep `SharedQueueBackend.release_identity` in `framework/queues/backends.py` and `MemoryQueueBackend.reset_identity` intact.

## Bounded Read Manifest

- `src/py/vertebra/framework/_router.py:200-235` — `Route.with_prefix` and `Route.with_context`.
- `docs/reference/vertebra/application.md:50-66` — `::: vertebra.framework._router.Route` member list containing `- with_prefix`[^docs-application-ref].
- `src/py/vertebra/framework/email/base.py:185-260` — `EmailService.send`, `send_with_receipt`, and `_deliver_email_task`.
- `src/py/vertebra/framework/queues/memory.py:520-545` — `reset_identity` and `release_identity` alias.
- `src/py/tests/unit/framework/test_email_providers.py:740-765`, `src/py/tests/unit/framework/test_queue_plugin.py:380-498`, `src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py:185-205`, and `src/py/tests/unit/framework/test_queue_introspection_events_and_background.py:630-665` — Callers exercising `EmailService.send` / `send_with_receipt` and queue identity reset.

## Contracts & Edge Cases

- **`framework/_router.py` & `docs/reference/vertebra/application.md`**:
  - Delete `Route.with_prefix(self, prefix: str) -> "Route"`; all internal callers already use `Route.with_context(prefix=...)`.
  - Remove `- with_prefix` under `::: vertebra.framework._router.Route` in `docs/reference/vertebra/application.md:58-66` so `make docs` (mkdocstrings/Griffe) does not fail on a missing member.
- **`framework/email/base.py`**:
  - Replace `EmailService.send(self, message: EmailMessage) -> str` and `EmailService.send_with_receipt(self, message: EmailMessage) -> EmailReceipt` with a single `async def send(self, message: EmailMessage) -> EmailReceipt:` that normalizes `message` and returns `await self._transport.send(normalized)`.
  - Update `_deliver_email_task` (line 254) from `await self.send_with_receipt(msg_obj)` to `await self.send(msg_obj)`.
  - Confirm `src/py/vertebra/extensions/django/mail.py:188` (`await self._service.send(...)`) continues working unchanged because it ignores the return value.
- **`framework/queues/memory.py`**:
  - Delete `MemoryQueueBackend.release_identity` (lines 539-541); `MemoryQueueBackend` satisfies `QueueResetIdentityCapable` via `reset_identity`, which `QueueService._reset_backend_identity_async` calls directly.
- **Tests**:
  - Update `src/py/tests/unit/framework/test_email_providers.py:748` to assert `isinstance(receipt, EmailReceipt)` and `receipt.message_id`.
  - Update `test_queue_plugin.py:386, 454, 489` to assert `receipt.message_id == "msg-1"` (and `isinstance(smtp_receipt, EmailReceipt)`).
  - Update `src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py:191` from `email_service.send_with_receipt(email_msg)` to `email_service.send(email_msg)`.
  - Confirm `test_queue_introspection_events_and_background.py` continues passing (its `_LegacyReleaseMinimalBackend` test double tests `QueueService` fallback on third-party backends, independent of `MemoryQueueBackend`).

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| `EmailService.send` returns `EmailReceipt` | `src/py/tests/unit/framework/test_email_providers.py`, `src/py/tests/unit/framework/test_queue_plugin.py`, `src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py` | Direct `EmailService.send` and queued email delivery return `EmailReceipt` with populated `message_id` and `provider`; `hasattr(EmailService, "send_with_receipt")` is `False`. |
| `MemoryQueueBackend` identity reset | `src/py/tests/unit/framework/test_queue_introspection_events_and_background.py` | `MemoryQueueBackend` resets identities via `reset_identity` and `hasattr(MemoryQueueBackend, "release_identity")` is `False`. |
| `Route` prefixing & reference docs | `src/py/tests/unit/framework/test_queue_plugin.py`, `docs/reference/vertebra/application.md` | Router mounting and `Route.with_context(prefix=...)` work with `Route.with_prefix` removed, and `docs/reference/vertebra/application.md` no longer references `with_prefix`. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/_router.py src/py/vertebra/framework/email/base.py src/py/vertebra/framework/queues/memory.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py
uv run --no-sync mypy src/py/vertebra/framework/_router.py src/py/vertebra/framework/email/base.py src/py/vertebra/framework/queues/memory.py
uv run --no-sync pytest src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py src/py/tests/unit/framework/test_queue_introspection_events_and_background.py -q --tb=short
```

## Acceptance Criteria

- [ ] `Route.with_prefix` (including `- with_prefix` in `docs/reference/vertebra/application.md`), `EmailService.send_with_receipt` / `str` compat shim, and `MemoryQueueBackend.release_identity` are deleted.
- [ ] `EmailService.send(message)` returns `EmailReceipt` directly across direct, queued, and Django mail callers.
- [ ] `ruff`, `mypy`, and all four test suites pass cleanly.
