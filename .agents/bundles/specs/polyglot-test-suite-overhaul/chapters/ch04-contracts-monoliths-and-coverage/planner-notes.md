## Files Written

- `chapters/ch04-contracts-monoliths-and-coverage/spec.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t01-sqlspec-sync-async-mode-fixture.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t02-sqlspec-adapter-contract-matrix.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t03-split-framework-testing-asgi-monoliths.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t04-split-db-sqlalchemy-monoliths.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t05-consolidate-tiny-unit-test-files.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t06-ts-vitest-coverage-config.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t07-close-build-and-sqlspec-blind-spots.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t08-close-mcp-queues-arrow-shm-blind-spots.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t09-property-equivalence-and-sqlspec-microbench.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t10-polyglot-coverage-gates-and-ci.md`
- `chapters/ch04-contracts-monoliths-and-coverage/tasks/t11-sync-testing-okf-knowledge-and-agents-md.md`

## Task Summaries

- `ch04:t01`: Define the `mode` fixture in `unit/extensions/sqlspec/conftest.py` (re-exporting canonical `tests._support.{settle,enter_context}`) and parametrize 5 core SQLSpec sync/async twin suites.
- `ch04:t02`: Extend `AdapterContractCase` with `EventStoreContractExpectation` and cross-adapter invariants, delete 6 `*_events.py` files, and slim 12 adapter suites (-4k to -6k LOC).
- `ch04:t03`: Merge the 1 channel-backend wiring test into existing `test_channels.py`, split the 63 queue-backend tests into `test_queue_backends_{sql,resp,shm_memory}.py`, update `.github/workflows/ci-full.yml`, split `unit/testing/test_client.py`, and extract `_asgi_extension_contract.py` for FastAPI and Litestar suites.
- `ch04:t04`: Split `oracle/test_driver.py` into `test_driver_{core,leases_and_pool,sessionless_and_context}.py`, split `db/driver/test_cloud_auth.py` and `db/dbapi/test_dbapi.py`, and unify SQLAlchemy dialect compilation matrices and GCP doubles.
- `ch04:t05`: Absorb all 34 verified tiny 1–3 test unit files (`5,648 LOC`) under `src/py/tests/unit/` into their concrete owning domain modules without losing collected tests.
- `ch04:t06`: Configure `vitest.config.ts`, `@vitest/coverage-v8`, `test:coverage`, and `biome.json` `!**/coverage` in `src/ts/vertebra-client/` enforcing `>= 85%` lines and `>= 80%` branches.
- `ch04:t07`: Close verified low-coverage branch blind spots across `build/` (`spa.py`, `packaging/standalone.py`, `_orchestrator.py`, `codegen/watch.py`) and `sqlspec` (`postgres/events.py`, `oracle/events.py`, `litestar.py`, `bigquery/core.py`).
- `ch04:t08`: Close verified low-coverage branch blind spots across `agent/mcp/proxy.py`, `framework/queues/backends/{core,memory,resp,sql,sqlite,duckdb}.py`, `db/adapters/postgres/arrow.py`, `extensions/broker/transport.py`, and Rust `src/rs/vertebra-core/src/shm/unix.rs` `/tmp/vtb-*` `ShmRegion` fallback.
- `ch04:t09`: Add `hypothesis` to `pyproject.toml::[dependency-groups].test-core` + `uv.lock`, add `hypothesis` and inline Rust `proptest` equivalence tests (reusing existing `vertebra-core` `[dev-dependencies]`), and add deterministic offline `tools/benchmarks/sqlspec_micro.py`.
- `ch04:t10`: Enable Python `branch = true` + `parallel = true` + ratcheted `fail_under` in `pyproject.toml::[tool.coverage.*]`, add `check_coverage_thresholds.py`, add `make rs-coverage`/`make ts-coverage`, and enforce gates in `.github/workflows/ci.yml` (waiting on `ch03:t06`).
- `ch04:t11`: Update all 6 documentation targets (`polyglot-test-matrix.md`, `workflow.md`, `agentic-review.md`, `distributed-queues-and-email.md`, `live-state.md`, `AGENTS.md`) in present tense after `ch03:t06` and `ch04:t10`, and validate via `flow okf validate --strict --json`.

## Root Spec Issues

- **`Makefile` cross-chapter touch points**: `ch02:t07` unifies `%-test` targets using directory/glob patterns for `sqlspec/adapters` and `unit/framework/test_queue_*.py` + `test_channels.py` rather than hardcoding deleted filenames; `ch03:t06` updates `Makefile::WORKSPACE_EXCLUDES` and `Makefile::rs-test`; `ch04:t10` depends on `ch03:t06` and updates `coverage`, `clean`, `rs-coverage`, and `ts-coverage`.
- **Cross-chapter dependency on `ch03:t06`**: Both `ch04:t10` and `ch04:t11` declare explicit dependency `"ch03:t06"`, guaranteeing `Makefile` coverage and OKF/docs updates serialize cleanly after `ch03` lands. Rust `proptest` tests (`ch04:t09`) and `/tmp/vtb-*` SHM fallback unit tests (`ch04:t08`) live inside inline `#[cfg(test)]` unit modules under `src/rs/vertebra-core/src/`, preserving the 17-binary cap.

## Open Questions

- **Rust crate-level `rs-coverage` baseline threshold (`ch04:t10`)**: Measure initial per-crate LCOV percentages from `cargo llvm-cov --workspace` during `ch04:t10` execution and ratchet `--min-crate-line` in `Makefile`/`ci.yml` to the verified baseline minus a small margin so CI enforces no regression immediately.
