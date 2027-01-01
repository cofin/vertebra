# Planner Notes: `ch12-snowflake-driver-and-wheel`

## Files Written

- `spec.md`
- `tasks/t01-snowflake-crate-auth-and-rest-api.md`
- `tasks/t02-snowflake-arrow-streaming-and-pyo3.md`
- `tasks/t03-snowflake-python-adapter-and-extensions.md`
- `tasks/t04-snowflake-wheel-packaging-and-docs.md`
- `planner-notes.md`

## Task Summaries

- `ch12:t01`: Scaffold `crates/vertebra-snowflake` modeled on `crates/vertebra-databricks` (`default = ["pyo3"]`, `--no-default-features` pure-Rust build with `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX` `build.rs` guards, runtime thread name `vtb-snowflake` <= 15 bytes, `DIALECT_TAG_SNOWFLAKE: u16 = 17` in `crates/vertebra-core/src/broker/mod.rs`) with key-pair JWT (`jsonwebtoken` + `aws-lc-rs` + `pkcs8` `encryption`/`pem`/`pkcs5`), OAuth2 / external-token / workload-identity bearer tokens, password/MFA session login, SQL REST API v2 async submit/poll/cancel, and session context (`warehouse`, `role`, `database`, `schema`).
- `ch12:t02`: Implement origin-isolated `PresignedDownloader`, bounded-concurrency gzip/zstd Arrow IPC chunk decompression into `vertebra_db::ArrowStreamSource` (`ch02`) and `ShmArrowStreamWriter` (`VTBARROW`), PyO3 `SyncSnowflakeClient`/`AsyncSnowflakeClient`/`SyncSnowflakeCursor`/`AsyncSnowflakeCursor` (`gil_used = false`), and mock HTTP/Arrow Rust integration tests.
- `ch12:t03`: Implement `python/vertebra/db/adapters/snowflake/`, register `snowflake://` in `DatabaseRegistry` and `SNOWFLAKE_DIALECT_TAG = 17` in `db/driver/_common.py`, add DB-API 2.0, `snowflake.vertebra` / `snowflake.vertebra_async` SQLAlchemy + Alembic dialects, SQLSpec adapter, and unit tests (including `test_dialects.py` `len(ALL_DIALECT_SCHEMES) == 26` and `test_adapter_contract.py`).
- `ch12:t04`: Wire companion-wheel packaging (serialized via `depends_on: ["ch07:t04", "ch12:t03"]`) across `pyproject.toml`, `crates/vertebra-http/pyproject.toml`, all 14 sibling `crates/vertebra-<db>/pyproject.toml` excludes, `Makefile`, `verify_wheels.py`, `.github/workflows/release.yaml` (`wire-platform` `p2`, `expected_count` `15->16` / `19->20`), `crates/vertebra-core/src/runtime.rs`, `areas.toml`, `AGENTS.md`, `.agents/skills/review-pyo3-bridge/SKILL.md`, wheel/entry-point/GIL tests, and OKF docs (`database-drivers-and-dialers.md`, `tech-stack.md`, `packaging-and-pgo.md`).

## Root Spec Issues

- None.

## Open Questions

- None.
