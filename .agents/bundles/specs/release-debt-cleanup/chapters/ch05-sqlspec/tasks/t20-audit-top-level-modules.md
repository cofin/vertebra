---
type: Task
id: "ch05-sqlspec:t20"
chapter_id: ch05-sqlspec
title: "Clean up plugin.py and events.py"
description: "Remove dead logging and redundant default DSN in plugin.py, type _BaseProxyConfig attributes directly, and narrow JSON decode exception handling in events.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/vertebra/extensions/sqlspec/events.py
files:
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/vertebra/extensions/sqlspec/events.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
estimated_loc: 60
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: 1a9a569f
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: plugin
    resource: src/py/vertebra/extensions/sqlspec/plugin.py
    title: "SQLSpec plugin and proxied configs"
  - id: events
    resource: src/py/vertebra/extensions/sqlspec/events.py
    title: "SQLSpec top-level event helpers"
tags:
  - sqlspec
  - cleanup
  - audit
  - over-check
---

# Clean up plugin.py and events.py

## Objective & Scope Boundary

Apply the targeted R1, R2, and R4 cuts verified across the top-level SQLSpec modules [^scout]. `storage.py` and `_reconcile.py` are clean with zero actionable cuts and stay untouched. Class: `equivalent`. Requirements: R1, R2, R4.

## Bounded Read Manifest

- `plugin.py:7,60`: unused `import logging` and dead `logger` [^plugin].
- `plugin.py:103-105,235-236,351,359,365,381,383,395`: `_BaseProxyConfig` attribute probes.
- `plugin.py:404`: redundant `ProxySyncConfig._DEFAULT_DSN`.
- `events.py:90-93`: broad `except Exception:` in `_decode_wakeup_event_id` [^events].

## Contracts & Edge Cases

- `plugin.py:7,60`: delete the unused `import logging` and dead `logger`.
- `plugin.py:103-105,235-236,351,359,365,381,383,395`: annotate `broker`, `provider`, `bind_key`, `statement_config`, and `is_replica` on `_BaseProxyConfig` and read them directly via `self.<attr>`. Keep `getattr(self, "_replica_groups", None)`, `self.config` probes, and `isinstance(broker, _BaseSQLSpecProvider)` (public boundary).
- `plugin.py:404`: delete the redundant `ProxySyncConfig._DEFAULT_DSN` class attribute.
- `events.py:90-93`: narrow `except Exception:` around `from_json(text)` in `_decode_wakeup_event_id` to `except (ValueError, TypeError):`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Plugin wiring | `SQLSpecPlugin` with provider and with broker transport | Same configs as before |
| Events | Wakeup event ID decoding on valid and malformed JSON | Valid JSON decodes; malformed JSON falls back identically |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py \
  src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py \
  src/py/tests/unit/extensions/test_drop_in_names_and_generics.py \
  -q --tb=short
```

## Acceptance Criteria

- `plugin.py` has no unused `logging` import, no dead `logger`, no redundant `ProxySyncConfig._DEFAULT_DSN`, and reads `broker`, `provider`, `bind_key`, `statement_config`, and `is_replica` directly on `_BaseProxyConfig`.
- `events.py::_decode_wakeup_event_id` catches `(ValueError, TypeError)` instead of `Exception`.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^plugin]: `src/py/vertebra/extensions/sqlspec/plugin.py` — SQLSpec plugin and proxied configs.
[^events]: `src/py/vertebra/extensions/sqlspec/events.py` — SQLSpec top-level event helpers.
