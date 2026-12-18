---
type: Task
id: "ch07:t01"
chapter_id: ch07-live-cloud-and-db-tests
title: "Expand ConformanceGate engines, register live pytest markers, and update unit tests (#415)"
description: "Add bigquery, cockroachdb, databricks, and spanner to ConformanceGate.SUPPORTED_ENGINES (keeping Spangres under spanner), register live_cloud, live_gcp, and live_cockroachdb pytest markers in pyproject.toml, and update test_conformance_gate.py."
worksheet_format: compact
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/tests/integration/conformance_gate.py:20-74"
  - "pyproject.toml:463-478"
  - "src/py/tests/unit/db/test_conformance_gate.py:67-160"
files:
  - src/py/tests/integration/conformance_gate.py
  - pyproject.toml
tests:
  - src/py/tests/unit/db/test_conformance_gate.py
estimated_loc: 80
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: conformance-gate
    resource: "repo:src/py/tests/integration/conformance_gate.py::ConformanceGate"
    title: "Environment-gated multi-engine conformance selector and zero-skip check"
  - id: gate-unit-tests
    resource: "repo:src/py/tests/unit/db/test_conformance_gate.py::test_conformance_gate_from_environ_rejects_invalid_engines"
    title: "Unit tests for ConformanceGate engine allowlists and selection"
  - id: core-pyproject
    resource: "repo:pyproject.toml"
    title: "Pytest marker registrations in pyproject.toml"
tags:
  - conformance
  - pytest-markers
  - cockroachdb
  - bigquery
  - spanner
  - issue-415
---

## Objective & Scope Boundary

Expand `ConformanceGate.SUPPORTED_ENGINES` [^conformance-gate] to cover `bigquery`, `cockroachdb`, `databricks`, and `spanner` (keeping Spangres under `spanner` because `ENGINE_SPECS` registers only `"spanner"`), register opt-in live pytest markers in `pyproject.toml` [^core-pyproject], and update `test_conformance_gate.py` [^gate-unit-tests] (`Refs #415`).

Scope boundaries:
- Edit only `src/py/tests/integration/conformance_gate.py`, `pyproject.toml`, and `src/py/tests/unit/db/test_conformance_gate.py`.
- Keep PostgreSQL zero-skip delegation via `VERTEBRA_CONFORMANCE_POSTGRES_REQUIRE_ZERO_SKIPS=1` unchanged.
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/py/tests/integration/conformance_gate.py:20-74` — `ConformanceGate.SUPPORTED_ENGINES`, `from_environ`, and `selects` [^conformance-gate]
- `pyproject.toml:463-478` — `[tool.pytest.ini_options].markers` list [^core-pyproject]
- `src/py/tests/unit/db/test_conformance_gate.py:67-160` — `from_environ` valid/invalid engine test tables [^gate-unit-tests]

## Contracts & Edge Cases

1. **`ConformanceGate.SUPPORTED_ENGINES` (`src/py/tests/integration/conformance_gate.py`)**:
   - Expand `SUPPORTED_ENGINES` to:
     `{"bigquery", "cockroachdb", "databricks", "db2", "duckdb", "mariadb", "mongodb", "mssql", "mysql", "oracle", "redis", "spanner", "sqlite", "sybase", "valkey"}` (omit `"spangres"` because Spanner and Spangres share the `"spanner"` conformance lane in `test_driver_conformance.py` and an engine without tagged items would unconditionally fail `ConformanceGate.failures()`).
   - Preserve `postgres` special handling: `VERTEBRA_CONFORMANCE_ENGINES=postgres` without `VERTEBRA_CONFORMANCE_POSTGRES_REQUIRE_ZERO_SKIPS=1` still raises `pytest.UsageError`.
   - Preserve `selects(...)` behavior so unrelated unit tests and non-selected integration tests remain unaffected.
2. **Pytest Markers (`pyproject.toml`)**:
   - Append under `[tool.pytest.ini_options].markers`:
     - `"live_cloud: opt-in integration tests dialing live cloud database or IAM endpoints"`
     - `"live_gcp: opt-in integration tests calling live Google Cloud Vertex AI, Gemini, Cloud SQL, or AlloyDB endpoints"`
     - `"live_cockroachdb: opt-in integration tests running against a CockroachDB container or cluster"`

## Test Matrix

- **`src/py/tests/unit/db/test_conformance_gate.py`**:
  - Move `"cockroachdb"` from `test_conformance_gate_from_environ_rejects_invalid_engines` to `test_conformance_gate_from_environ_valid_inputs` alongside `"bigquery"`, `"databricks"`, and `"spanner"`.
  - Use `"clickhouse"` (or `"informix"`) in the single-engine invalid test case and update the expected `Allowed engines:` sorted list assertion.
  - Verify `selects()` keeps `@pytest.mark.driver_engine("cockroachdb")` when `VERTEBRA_CONFORMANCE_ENGINES=cockroachdb` and deselects it when `VERTEBRA_CONFORMANCE_ENGINES=mysql`.

## Verification

- `uv run --no-sync ruff check src/py/tests/integration/conformance_gate.py src/py/tests/unit/db/test_conformance_gate.py`
- `uv run --no-sync ruff format --check src/py/tests/integration/conformance_gate.py src/py/tests/unit/db/test_conformance_gate.py`
- `uv run --no-sync mypy src/py/tests/integration/conformance_gate.py src/py/tests/unit/db/test_conformance_gate.py`
- `uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py -q --tb=short`

## Acceptance Criteria

- `ConformanceGate.from_environ` accepts `bigquery`, `cockroachdb`, `databricks`, and `spanner` and still rejects unknown engines (`clickhouse`, `informix`) and bare `postgres`.
- `pyproject.toml` declares `live_cloud`, `live_gcp`, and `live_cockroachdb` with zero unknown-marker warnings under `--strict-markers`.
- All tests in `test_conformance_gate.py`, Ruff, and Mypy pass.
