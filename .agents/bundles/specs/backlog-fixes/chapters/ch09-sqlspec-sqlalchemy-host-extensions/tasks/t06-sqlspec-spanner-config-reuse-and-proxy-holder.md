---
type: Task
id: "ch09:t06"
chapter_id: ch09-sqlspec-sqlalchemy-host-extensions
title: "Stop Spanner session StatementConfig churn and strip proxy cache holders (#503 part 2)"
description: "Align Spanner dialect once at config creation so SpannerSyncDriver/SpannerAsyncDriver reuse StatementConfig across sessions, and copy driver_features minus _statement_cache_holder in Proxy*Config."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch09:t03"
  - "ch09:t05"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:185-225"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:706-745"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:1230-1244"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py:330-386"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:312-350"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py:2100-2204"
  - "src/py/tests/unit/extensions/sqlspec/test_proxy.py:1600-1729"
  - "src/py/tests/unit/extensions/sqlspec/test_cache_hit.py:67-120"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
estimated_loc: 135
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e6d18d3b0
sources:
  - id: sqlspec-spanner-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py::SpannerSyncDriver"
    title: "SQLSpec Spanner sync/async driver dialect and statement config reuse"
  - id: sqlspec-plugin
    resource: "repo:src/py/vertebra/extensions/sqlspec/plugin.py::_BaseProxyConfig"
    title: "SQLSpec ProxySyncConfig and ProxyAsyncConfig initialization"
tags:
  - sqlspec
  - spanner
  - proxy
  - cache-holder
completed_at: 2026-12-17T00:38:11Z
blocked_reason: null
---

# Task ch09:t06 — Stop Spanner session StatementConfig churn and strip proxy cache holders (#503 part 2)

## Objective & Scope Boundary

Eliminate per-session `StatementConfig` replacement in `SpannerSyncDriver` and `SpannerAsyncDriver` when config and connection dialects match (aligning dialect once at config creation in `SpannerSyncConfig` / `SpannerAsyncConfig`), and copy `driver_features` while popping `_statement_cache_holder` when `ProxySyncConfig` / `ProxyAsyncConfig` receives an explicit `statement_config` override[^sqlspec-spanner-driver][^sqlspec-plugin]. Covers part 2 of GitHub issue `#503`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py:185-225,706-745,1230-1244` (`SpannerSyncDriver.__init__`, `SpannerAsyncDriver.__init__`, `_infer_spanner_dialect`)
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py:330-386` (`_SpannerConfigMixin._initialize_from_params`)
- `src/py/vertebra/extensions/sqlspec/plugin.py:312-350` (`_BaseProxyConfig._prepare_proxy_init_kwargs`)
- `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py:2100-2204`
- `src/py/tests/unit/extensions/sqlspec/test_proxy.py:1600-1729`
- `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py:67-120`

## Symbol & Signature Contracts

1. **`_SpannerConfigMixin._initialize_from_params` (`src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py`)**:
   - Align dialect once at config creation: if a caller supplies `statement_config` whose `normalize_spanner_dialect(statement_config.dialect)` mismatches `self._spanner_dialect`, normalize once during config initialization (`default_statement_config(self._spanner_dialect)` or dialect-aligned replacement), storing the aligned config on `self.statement_config`.
2. **`SpannerSyncDriver.__init__` and `SpannerAsyncDriver.__init__` (`src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py`)**:
   - Preserve the caller/config `statement_config` object identity (including its `_statement_cache_holder` and pipeline registry reference) whenever `statement_config` is supplied and matches `inferred` (or when `connection` does not explicitly specify a conflicting dialect), avoiding per-session `default_statement_config(inferred)` replacement churn.
3. **`_BaseProxyConfig._prepare_proxy_init_kwargs` (`src/py/vertebra/extensions/sqlspec/plugin.py`)**:
   - Always copy `driver_feats` into a fresh `dict` (`dict(driver_feats) if isinstance(driver_feats, Mapping) else {}`) so `Proxy*Config` never mutates the wrapped config's `driver_features` dict.
   - When an explicit `statement_config` override is supplied (or when `derive_pool` overrides `statement_config`), `driver_feats.pop("_statement_cache_holder", None)` before calling `super().__init__(**init_kwargs)`.

## Edge Cases & Error Semantics

- Repeated `with spanner_cfg.provide_session() as s:` checkouts must reuse the same `StatementConfig` / `_statement_cache_holder` without spawning fresh cache holders per session, and closing `spanner_cfg` / `proxy_cfg` must not leave dead holders pinned.
- `SpangresSyncConfig` / `SpangresAsyncConfig` must still normalize `"spangres"` dialect cleanly when an unaligned default `statement_config` is passed at config construction.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py` verifying sync/async `SpannerSyncConfig`, `SpannerAsyncConfig`, `SpangresSyncConfig`, and `SpangresAsyncConfig` reuse the same `statement_config` and `_statement_cache_holder` across consecutive sessions without replacement churn.
- Extend `src/py/tests/unit/extensions/sqlspec/test_proxy.py` verifying `ProxySyncConfig` and `ProxyAsyncConfig` with explicit `statement_config=...` copy `driver_features` and pop `_statement_cache_holder` without mutating the wrapped config.
- Extend `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py` verifying `build_statement_config` / `StatementPipelineRegistry` holder reuse and zero dead holder leaks after config close across adapters.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py src/py/vertebra/extensions/sqlspec/plugin.py src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py src/py/tests/unit/extensions/sqlspec/test_proxy.py src/py/tests/unit/extensions/sqlspec/test_cache_hit.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py src/py/vertebra/extensions/sqlspec/plugin.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py src/py/tests/unit/extensions/sqlspec/test_proxy.py src/py/tests/unit/extensions/sqlspec/test_cache_hit.py -q --tb=short
```

## Acceptance Criteria

- Issue `#503` criteria pass: Spanner drivers preserve `StatementConfig` and cache holders across sessions, and `ProxySyncConfig`/`ProxyAsyncConfig` copy `driver_features` and strip `_statement_cache_holder` on `statement_config` overrides.
- `ruff`, `mypy`, and all three test modules pass with zero errors.

## Notes & Discoveries

- Depends on `ch09:t03` (shared `test_proxy.py`) and `ch09:t05` (MySQL/SQLite config-lambda fixes and conditional `sqlspec>=0.76.2` bump).
