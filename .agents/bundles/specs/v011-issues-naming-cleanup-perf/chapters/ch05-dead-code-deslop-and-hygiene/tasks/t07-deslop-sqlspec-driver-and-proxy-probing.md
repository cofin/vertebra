---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t07"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Remove internal getattr probing and fold helpers in SQLSpec driver and proxy config"
description: "Replace internal getattr probes in BaseSyncDriver, BaseAsyncDriver, and _BaseProxyConfig with direct typed attributes and fold single-class helpers."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:150-396"
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:890-1145"
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:1438-1504"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:82-256"
  - "src/py/tests/unit/extensions/sqlspec/test_proxy.py:770-850"
files:
  - src/py/vertebra/extensions/sqlspec/_driver/base.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
estimated_loc: 110
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-sqlspec-base
    resource: src/py/vertebra/extensions/sqlspec/_driver/base.py
    title: "SQLSpec sync and async base driver adapters"
  - id: src-sqlspec-plugin
    resource: src/py/vertebra/extensions/sqlspec/plugin.py
    title: "SQLSpec _BaseProxyConfig replica forwarding"
tags:
  - deslop
  - python
  - sqlspec
---

# Task t07: Deslop SQLSpec Base Drivers and Proxy Config

## Objective & Scope Boundary

Eliminate internal `getattr` probing in `BaseSyncDriver`, `BaseAsyncDriver` [^src-sqlspec-base], and `_BaseProxyConfig` [^src-sqlspec-plugin] for `REQ-14`, and fold single-class standalone helpers onto `BaseSyncDriver`. Chapter 05 executes in Step 3 after `ch02-auth-security-sqlspec`, so `ch02:t09` edits to `plugin.py` and `test_driver.py` finish first; do not edit `create_sqlspec_plugin` (lines 577–622 of `plugin.py`). Keep `_arrow_cursor_to_pyarrow` at module level because `spanner/driver.py` and `bigquery/driver.py` import it.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_driver/base.py:150-396` — sync `dispatch_*`, `select_to_arrow`, `stream_arrow_batches`, and `execute_stack`.
- `src/py/vertebra/extensions/sqlspec/_driver/base.py:890-1145` — async `dispatch_*`, `select_to_arrow`, `stream_arrow_batches`, and `execute_stack`.
- `src/py/vertebra/extensions/sqlspec/_driver/base.py:1438-1504` — cross-module `_arrow_cursor_to_pyarrow` and single-class `_cached_statement_config`, `_callable_accepts_param`, and `_fn_accepts_param`.
- `src/py/vertebra/extensions/sqlspec/plugin.py:82-256` — `_BaseProxyConfig` replica properties and forwarding methods.
- `src/py/tests/unit/extensions/sqlspec/test_proxy.py:770-850` — replica proxy routing tests.

## Contracts & Edge Cases

- In `src/py/vertebra/extensions/sqlspec/_driver/base.py`, replace all 12 `getattr(..., "statement_config", None) or self.statement_config` probes (lines 153, 176, 191, 249, 328, 371, 894, 917, 932, 990, 1074, 1119) with direct `statement.statement_config` (`sql_statement.statement_config` or `prepared_stmt.statement_config`). Upstream `SQL.statement_config` returns non-optional `StatementConfig` and is always populated by `prepare_statement`, so drop `or self.statement_config` to avoid mypy `[truthy-bool]`.
- Retain `raw_stack: Any = stack` before `if not isinstance(raw_stack, StatementStack):` in both sync (`execute_stack`, lines 349–351) and async (`execute_stack`, lines 1097–1099). Retaining `raw_stack` preserves public runtime `TypeError` boundary validation under Pyright `reportUnnecessaryIsInstance = "error"` and Mypy `warn_unreachable = true`.
- Fold `_cached_statement_config`, `_callable_accepts_param`, and `_fn_accepts_param` onto `BaseSyncDriver` as `@staticmethod` methods below public methods (keeping `@functools.lru_cache` on `_fn_accepts_param`) and update internal call sites (lines 515, 690).
- In `src/py/vertebra/extensions/sqlspec/plugin.py`, annotate `_replica_groups: dict[str, Any]` on `_BaseProxyConfig` to match upstream `DatabaseConfigProtocol._replica_groups: dict[str, ReplicaGroup[Any]]` across `ProxySyncConfig` and `ProxyAsyncConfig`. Replace all six `getattr(self, "_replica_groups", None)` calls (lines 144, 149, 159, 178, 208, 225) with direct `self._replica_groups`.
- Preserve `getattr(self.config, ...)` boundary lookups against arbitrary third-party wrapped configs where upstream config classes differ.
- Keep zero inline `#` comments in edited Python files.

## Test Matrix

| Case | File | Observable Assertion |
| :--- | :--- | :--- |
| Sync and async SQL statement config compilation | `src/py/tests/unit/extensions/sqlspec/test_driver.py` | Direct `statement.statement_config` resolution preserves explicit per-statement configs and driver defaults populated by `prepare_statement`. |
| Proxy replica group properties and session routing | `src/py/tests/unit/extensions/sqlspec/test_proxy.py` | `has_replicas`, `replica_groups`, `supports_read_routing`, `provide_replica_session`, `provide_replica_connection`, and `provide_routing_session` match prior behavior for both local and wrapped replicas. |

## Verification

Run focused SQLSpec unit tests and static checks:

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_proxy.py src/py/tests/unit/extensions/sqlspec/test_stacks.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/_driver/base.py src/py/vertebra/extensions/sqlspec/plugin.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/_driver/base.py src/py/vertebra/extensions/sqlspec/plugin.py
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec/_driver/base.py src/py/vertebra/extensions/sqlspec/plugin.py
```

## Acceptance Criteria

- [ ] Internal `getattr(..., "statement_config", None)` probes in `_driver/base.py` and `getattr(self, "_replica_groups", None)` probes in `_BaseProxyConfig` are replaced with direct attribute reads.
- [ ] `_cached_statement_config`, `_callable_accepts_param`, and `_fn_accepts_param` live on `BaseSyncDriver` while `_arrow_cursor_to_pyarrow` stays at module level.
- [ ] `create_sqlspec_plugin` in `plugin.py` is untouched.
- [ ] Focused `pytest`, `ruff`, `mypy`, and `pyright` commands exit `0`.

[^src-sqlspec-base]: `src/py/vertebra/extensions/sqlspec/_driver/base.py` — SQLSpec sync and async base driver adapters.
[^src-sqlspec-plugin]: `src/py/vertebra/extensions/sqlspec/plugin.py` — SQLSpec _BaseProxyConfig replica forwarding.
