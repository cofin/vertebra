---
type: Task
id: "ch04-db-adapters:t25"
chapter_id: ch04-db-adapters
title: "Cut duplication and probes in Postgres pipeline, events, and notify"
description: "Extract _PostgresPipelineBase and _PostgresNotificationSourceBase, move EventSessionRegistry helpers onto the class, and remove internal isinstance, dead _ = assignments, and driver config probes."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/postgres/pipeline.py"
  - "src/py/vertebra/db/adapters/postgres/events.py"
  - "src/py/vertebra/db/adapters/postgres/notify.py"
files:
  - src/py/vertebra/db/adapters/postgres/pipeline.py
  - src/py/vertebra/db/adapters/postgres/events.py
  - src/py/vertebra/db/adapters/postgres/notify.py
tests:
  - src/py/tests/unit/db/test_postgres_native_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_postgres_event_hooks.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: cca0214d
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: cca0214d
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - postgres
  - duplication
  - over-check
---

# Cut duplication and probes in Postgres pipeline, events, and notify

## Objective & Scope Boundary

Apply concrete R1–R5 cuts across `postgres/pipeline.py`, `postgres/events.py`, and `postgres/notify.py`. Class `equivalent` or internal `behavior_change`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/pipeline.py:176,341,434-436` plus `SyncPostgresPipeline` and `AsyncPostgresPipeline`.
- `src/py/vertebra/db/adapters/postgres/events.py`: module-level `_close_awaitable`/`_close_entry` and `EventSessionRegistry`.
- `src/py/vertebra/db/adapters/postgres/notify.py:214,228-230,561,566-568` plus `SyncPostgresNotificationSource` and `AsyncPostgresNotificationSource`.

## Contracts & Edge Cases

- `postgres/pipeline.py`:
  - Delete internal `isinstance(sql, str)` at `:434-436` (`sql` is typed `str`) and delete `_ = tb` at `:176` and `:341`.
  - Extract `_PostgresPipelineBase[ClientT, ReleaseT]` sharing `__slots__`, `__init__`, `execute`, `select`, `_enqueue`, and `_finalize_exit_errors` between `SyncPostgresPipeline` and `AsyncPostgresPipeline`.
- `postgres/events.py`:
  - Move `_close_awaitable` and `_close_entry` onto `EventSessionRegistry` as private `@staticmethod`s.
  - Keep public `register(handle, client)` probes.
- `postgres/notify.py`:
  - Extract `_PostgresNotificationSourceBase[DriverT, ListenerT]` sharing `__init__`, `change_feed`, `subscribed_channels`, `build_emit_message_sql`, `build_notify_sql`, `_validate_channel_sequence`, `_validate_direct_session_config`, `_encode_wire_payload`, and `_hydrate_payload`.
  - Remove `_ = (exc_type, exc_val, exc_tb)` at `:214` and `:561`.
  - Drop `getattr(self._driver, "config")` probes at `:228-230` and `:566-568` after verifying test fakes expose `.config`.
  - Keep `_validate_channel` (user input) and keep `_resolve_open_listener`'s `NotSupportedError` contract.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Pipeline sync/async | Existing pipeline suites | Identical enqueue, select, execute, and exit-error handling via `_PostgresPipelineBase` |
| Event session registry | `EventSessionRegistry.register` and close | Identical close behavior with private static helpers |
| Notification source | Sync and async notify suites | Identical SQL builders, channel validation, and `NotSupportedError` contract via `_PostgresNotificationSourceBase` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_pipeline.py src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py src/py/tests/unit/db/test_postgres_event_hooks.py src/py/tests/unit/db/test_postgres_notification_source.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/pipeline.py src/py/vertebra/db/adapters/postgres/events.py src/py/vertebra/db/adapters/postgres/notify.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres/pipeline.py src/py/vertebra/db/adapters/postgres/events.py src/py/vertebra/db/adapters/postgres/notify.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/pipeline.py src/py/vertebra/db/adapters/postgres/events.py src/py/vertebra/db/adapters/postgres/notify.py
```

## Acceptance Criteria

- `postgres/pipeline.py` defines `_PostgresPipelineBase[ClientT, ReleaseT]`, drops `isinstance(sql, str)` and `_ = tb`.
- `postgres/events.py` hosts `_close_awaitable` and `_close_entry` as private `@staticmethod`s on `EventSessionRegistry`.
- `postgres/notify.py` defines `_PostgresNotificationSourceBase[DriverT, ListenerT]`, drops `_ = (exc_type, exc_val, exc_tb)` and `getattr(self._driver, "config")`, and preserves `_resolve_open_listener`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
