---
type: Task
id: "ch03-data-plane:t21"
chapter_id: ch03-data-plane
title: "Cut swallowed publish errors and untyped fields in RESP queue and broker host"
description: "Remove suppress(Exception) around publish, type _notification_source, and avoid double _parse_zrange_withscores in _resp_queue.py; drop ensure_module in broker/host.py; type metrics and transport in broker/plugin.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/_resp_queue.py"
  - "src/py/vertebra/extensions/broker/host.py"
  - "src/py/vertebra/extensions/broker/plugin.py"
files:
  - src/py/vertebra/db/driver/_resp_queue.py
  - src/py/vertebra/extensions/broker/host.py
  - src/py/vertebra/extensions/broker/plugin.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/extensions/test_shm_broker.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 732a9cdb
last_reviewed_commit: null
verification_evidence: "RESP publish suppress removed, typed _notification_source, broker host/plugin typed, 212 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 732a9cdb
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: resp-queue
    resource: src/py/vertebra/db/driver/_resp_queue.py
    title: "RESP queue store"
tags:
  - queues
  - broker
  - errors
  - typing
---

# Cut swallowed publish errors and untyped fields in RESP queue and broker host

## Objective & Scope Boundary

Apply concrete R1, R2, and R4 cuts to `db/driver/_resp_queue.py`, `extensions/broker/host.py`, and `extensions/broker/plugin.py`[^scout][^root-spec]. `extensions/broker/dbrpc.py` and `extensions/broker/engines.py` are clean and out of scope. The Lua script move belongs to `t23`. Class: `equivalent` or `behavior_change`, internal.

## Bounded Read Manifest

- `db/driver/_resp_queue.py:6,708-714,857-865,885,900-901,1182-1187,1224,1239-1240,1521-1526`: `contextlib.suppress(Exception)` around `self._notification_source.publish(...)`, `Any`-typed `_notification_source`, and repeated `_parse_zrange_withscores` in `_compute_next_due_delay`[^resp-queue].
- `extensions/broker/host.py:23,273-274,276`: `ensure_module` import of `BrokerEngineDiscovery` and redundant secret check.
- `extensions/broker/plugin.py:153,179,187`: `Any`-typed metrics and transport fields.

## Contracts & Edge Cases

- `db/driver/_resp_queue.py:6,708-714,857-865,885,900-901,1182-1187,1224,1239-1240,1521-1526`: remove `suppress(Exception)` around `self._notification_source.publish(...)` and delete the unused `import contextlib`; type `_notification_source` as `SyncNotificationSource | None` on `SyncRESPQueueStore` and `AsyncNotificationSource | None` on `AsyncRESPQueueStore`; pass already-parsed `pairs` into `_compute_next_due_delay` so `_parse_zrange_withscores` runs once.
- `extensions/broker/host.py:23,273-274,276`: import `BrokerEngineDiscovery` directly instead of calling `ensure_module`; simplify the empty-secret check to `if not self._secret:`.
- `extensions/broker/plugin.py:153,179,187`: type `BrokerMetrics`, `PoolMetrics`, and `SyncSHMBrokerTransport | AsyncSHMBrokerTransport` under `TYPE_CHECKING`.
- Keep `extensions/broker/plugin.py` duck-typed `app_config` handling (keep list).
- Keep the six `except Exception` blocks in `extensions/broker/host.py`; they wrap operational callbacks (keep list).

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| RESP queue publish | Sync and async queue stores | Publish executes without `suppress(Exception)`; due-delay calculation parses pairs once. |
| Broker host startup | Secret present and absent | Direct `BrokerEngineDiscovery` import; empty secret handled by `if not self._secret:`. |
| Broker plugin typing | `BrokerMetrics`, `PoolMetrics`, transport union | Mypy passes with zero `Any` fields at `:153,179,187`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/extensions/test_shm_broker.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `db/driver/_resp_queue.py` contains no `import contextlib`, no `suppress(Exception)` around `publish(...)`, typed `_notification_source`, and single-pass `_parse_zrange_withscores`.
- `extensions/broker/host.py` imports `BrokerEngineDiscovery` directly and uses `if not self._secret:`.
- `extensions/broker/plugin.py` types `BrokerMetrics`, `PoolMetrics`, and `SyncSHMBrokerTransport | AsyncSHMBrokerTransport` under `TYPE_CHECKING`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^resp-queue]: `src/py/vertebra/db/driver/_resp_queue.py` — RESP queue store.
