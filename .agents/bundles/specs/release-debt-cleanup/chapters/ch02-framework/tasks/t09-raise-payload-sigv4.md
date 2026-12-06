---
type: Task
id: "ch02-framework:t09"
chapter_id: ch02-framework
title: "Raise on corrupt queue payloads and SigV4 failures (PA-08)"
description: "Make decode_entry_envelope raise on a payload that fails to decode instead of returning an empty-args envelope, and stop swallowing native SigV4 signing errors in SESEmailTransport."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch02-framework:t08"
read_set:
  - "src/py/vertebra/framework/queues/_sql.py::decode_entry_envelope"
  - "src/py/vertebra/framework/email/ses.py::SESEmailTransport"
files:
  - src/py/vertebra/framework/queues/_sql.py
  - src/py/vertebra/framework/email/ses.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/framework/test_email_providers.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/framework/test_email_providers.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: a3b57741
last_reviewed_commit: null
verification_evidence: "PA-08 corrupt payload & native SigV4 propagate, 70 tests passed, 0 except Exception in targets"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: a3b57741
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and requirements R1-R9"
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
tags:
  - framework
  - queues
  - email
  - errors
  - public-change
---

# Raise on corrupt queue payloads and SigV4 failures (PA-08)

## Objective & Scope Boundary

Class `behavior_change`, public (approved PA-08) [^root-spec] [^scout-framework]. This task runs after `t08`, which removes the executor branches from `queues/_sql.py`, and before `t16` splits `queues/base.py`.

- `queues/_sql.py::decode_entry_envelope` wraps decode in `except Exception` and returns a `TaskEnvelope` with empty `args` and `kwargs`. Catch `(msgspec.DecodeError, msgspec.ValidationError)` only and raise a queue error naming `entry.job_id` and `entry.task_name`, chained from the cause. Use the existing queue exception type in `queues/base.py` if one fits; otherwise raise `msgspec.DecodeError` unchanged.
- `email/ses.py::SESEmailTransport` signs with native `py_sign_aws_sigv4_headers` and falls back to `_fallback_sigv4` on any exception. Delete the `try`/`except Exception: pass`; a native error propagates.
- `_fallback_sigv4` stays for installs where `vertebra._storage` is missing (see chapter Open Decisions).
- `CHANGELOG.md`: add one entry stating that a queue row whose payload fails to decode raises with its job id, and that a native SigV4 signing error propagates from `SESEmailTransport`.
- Knowledge: `distributed-queues-and-email.md` describes SES signing through native `sign_aws_sigv4_headers` and says nothing about the swallowed error, so it needs no edit. Confirm with `git grep -n 'decode_entry_envelope\|_fallback_sigv4' .agents/bundles/knowledge`.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/_sql.py::decode_entry_envelope` and its callers
- `src/py/vertebra/framework/email/ses.py::SESEmailTransport`
- Queue exception classes in `src/py/vertebra/framework/queues/base.py`

## Contracts & Edge Cases

- Callers that claim a batch decide whether one corrupt row fails the batch or moves to DLQ. Keep the current claim loop; the raised error reaches the worker, which applies its retry and DLQ policy.
- A valid payload decodes exactly as before, including `attempt` and `receipt_handle` overrides.

## Test Matrix

| Case | Test |
| --- | --- |
| Corrupt payload raises with job id in the message | new case in `test_queue_backends_and_channels.py` |
| Valid payload with receipt handle decodes | existing tests |
| Native signer error propagates from SES send | new case in `test_email_providers.py` |
| Missing native signer uses `_fallback_sigv4` | existing or new case |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_email_providers.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- `decode_entry_envelope` and `SESEmailTransport` have no `except Exception`.
- No code path builds an envelope with empty args from a corrupt payload.
- `CHANGELOG.md` has the PA-08 entry.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and requirements R1-R9.
[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
