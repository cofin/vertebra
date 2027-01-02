---
type: Task
id: "ch01:t01"
chapter_id: ch01-optional-pyo3-and-upgrades
title: "Upgrade workspace Python, Rust, and TypeScript packages and drivers"
description: "Run uv, cargo, and bun upgrades plus compatible driver crate bumps, fix any API drift, and record upgraded versions and oracledb/google-cloud-bigquery capabilities for ch09 and ch10."
status: stable
state: completed
priority: P0
verification_strategy: static_validation
worksheet_format: compact
depends_on: []
read_set:
  - Cargo.toml
  - pyproject.toml
  - js/vertebra-client/package.json
  - Makefile
  - crates/vertebra-oracle/Cargo.toml
  - crates/vertebra-duckdb/Cargo.toml
  - crates/vertebra-storage/Cargo.toml
  - crates/vertebra-mssql/Cargo.toml
  - crates/vertebra-bigquery/Cargo.toml
  - crates/vertebra-spanner/Cargo.toml
  - crates/vertebra-mysql/Cargo.toml
  - crates/vertebra-mongodb/Cargo.toml
  - crates/vertebra-sqlite/Cargo.toml
  - crates/vertebra-db2/Cargo.toml
  - crates/vertebra-postgres/Cargo.toml
files:
  - Cargo.toml
  - Cargo.lock
  - pyproject.toml
  - uv.lock
  - js/vertebra-client/package.json
  - js/vertebra-client/bun.lock
  - crates/vertebra-oracle/Cargo.toml
  - crates/vertebra-duckdb/Cargo.toml
  - crates/vertebra-storage/Cargo.toml
  - crates/vertebra-mysql/Cargo.toml
  - crates/vertebra-mongodb/Cargo.toml
  - crates/vertebra-sqlite/Cargo.toml
  - crates/vertebra-db2/Cargo.toml
  - crates/vertebra-postgres/Cargo.toml
tests: []
estimated_loc: 150
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "4157e3309"
last_verified_at: "2027-01-02T00:20:00Z"
last_verified_commit: "4157e3309"
verification_evidence: "uv.lock bumped attrs 26.2.0, fastapi 0.170.9, pycparser 3.13 (already-current pins verified: datafusion 56.0.0, pyarrow 26.0.1, sqlspec 0.78.0, msgspec 0.23.0), Cargo.lock bumped 28 crates (already-current pins verified: oracledb 26.0.0-beta.7, google-cloud-bigquery 0.21.0, google-cloud-gax 1.16.0, arrow 60.3.0), bun.lock bumped vue 3.5.49 (590 Vitest passed); cargo check --workspace exit 0; oracledb and google-cloud-bigquery capabilities probed in planner-notes.md"
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Workspace Rust dependency pins"
  - id: root-pyproject
    resource: repo:pyproject.toml
    title: "Python dependency groups and version constraints"
  - id: ts-pkg
    resource: repo:js/vertebra-client/package.json
    title: "TypeScript SDK dependency constraints"
  - id: makefile
    resource: repo:Makefile
    title: "Canonical upgrade recipe for uv, cargo, and bun"
  - id: oracle-cargo
    resource: repo:crates/vertebra-oracle/Cargo.toml
    title: "Pinned oracledb crate declaration"
  - id: storage-cargo
    resource: repo:crates/vertebra-storage/Cargo.toml
    title: "Pinned object_store crate declaration"
tags:
  - dependency-upgrades
  - rust
  - python
  - typescript
  - drivers
---

# `ch01:t01` — Upgrade Workspace Python, Rust, and TypeScript Dependencies

## Objective & Scope Boundary

Upgrade Python, Rust, and TypeScript dependencies and database/storage drivers to latest compatible versions so every downstream chapter in `vdp-stacked-prs` builds on current upstream capabilities.

- **In scope**: Running `uv lock --upgrade`, `cargo update`, and `bun update`; checking and bumping compatible versions for pinned Rust crates (`arrow-array`, `arrow-buffer`, `arrow-data`, `arrow-ipc`, `arrow-schema`, `oracledb`, `google-cloud-bigquery`, `google-cloud-spanner`, `google-cloud-gax`, `duckdb`, `tiberius`, `object_store`, `mysql_async`, `mongodb`, `bson`, `rusqlite`, `justybase-db2`, `postgres-protocol`) and Python packages (`datafusion`, `pyarrow`, `sqlspec`, `advanced-alchemy`, `msgspec`); adapting any breaking upstream signatures cleanly; recording exact upgraded versions and capability probe results for `oracledb` and `google-cloud-bigquery`.
- **Out of scope**: Extracting `vertebra_core::runtime` (`ch01:t02`), gating `pyo3` (`ch01:t03`), or implementing new `ch09`/`ch10` driver features.

## Bounded Read Manifest

- `Cargo.toml`[^root-cargo], `pyproject.toml`[^root-pyproject], `js/vertebra-client/package.json`[^ts-pkg], `Makefile`[^makefile] (`upgrade` target).
- Member `Cargo.toml` files holding exact driver pins: `crates/vertebra-oracle/Cargo.toml`[^oracle-cargo], `crates/vertebra-duckdb/Cargo.toml`, `crates/vertebra-storage/Cargo.toml`[^storage-cargo], `crates/vertebra-mssql/Cargo.toml`, `crates/vertebra-bigquery/Cargo.toml`, `crates/vertebra-spanner/Cargo.toml`, `crates/vertebra-mysql/Cargo.toml`, `crates/vertebra-mongodb/Cargo.toml`, `crates/vertebra-sqlite/Cargo.toml`, `crates/vertebra-db2/Cargo.toml`, `crates/vertebra-postgres/Cargo.toml`.

## Contracts & Edge Cases

- **Arrow Crate Version Lockstep**: Keep `arrow-array`, `arrow-buffer`, `arrow-data`, `arrow-ipc`, and `arrow-schema` pinned to the exact same version in `Cargo.toml` so `duckdb`, `oracledb`, and downstream `arrow-flight`/`parquet` share one Arrow ABI.
- **Python Constraints**: Keep `vertebra-core` runtime dependencies limited to `msgspec`; preserve the `pyarrow!=27.0.0` exclusion unless verified safe on CI targets; verify `datafusion` resolves to `>=55.0.0` for `ch16`.
- **Upstream Capability Probe (`ch09` & `ch10`)**: Inspect the resolved crate APIs after upgrading and log results in task notes and `planner-notes.md`:
  - `oracledb`: check for `Connection::set_ecid` / wire ECID support (`#719`), in-memory wallet PEM/PKCS12 loading without temp files (`#732`), and custom `rustls::ClientConfig` hook (`tls_profile="strict"`).
  - `google-cloud-bigquery` / `google-cloud-gax`: check for custom `rustls::ClientConfig` support on gRPC `ClientBuilder` (`#721`) and `TableModifiers.snapshot_time` / Storage Read `offset` resume types.
- **Clean Adaptation**: If a crate upgrade changes a minor signature or deprecation lint (under workspace `-D warnings`), adapt call sites minimally without altering public Vertebra behavior.

## Test Matrix

| Check | Coverage | Pass Condition |
| --- | --- | --- |
| Rust workspace check | Upgraded `Cargo.toml` + `Cargo.lock` across all workspace crates | `cargo check --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server` exits 0 |
| TypeScript build & unit tests | Upgraded `js/vertebra-client/package.json` + `bun.lock` | `bun run build && bun run typecheck && bun run test` exits 0 |
| Python lock & import smoke | Upgraded `uv.lock` (`datafusion`, `pyarrow`, `sqlspec`, `msgspec`) | `uv run --no-sync python -c "import datafusion, pyarrow, sqlspec, msgspec"` exits 0 |

## Verification

```bash
cargo check --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server && (cd js/vertebra-client && bun run build && bun run typecheck && bun run test) && uv run --no-sync python -c "import datafusion, pyarrow, sqlspec, msgspec; print(datafusion.__version__, pyarrow.__version__, sqlspec.__version__, msgspec.__version__)"
```

## Acceptance Criteria

- `Cargo.lock`, `uv.lock`, and `js/vertebra-client/bun.lock` are upgraded to latest compatible releases and all Arrow crates share one exact version pin.
- All workspace Rust crates, TypeScript bundles/tests, and Python imports compile and pass cleanly with zero new compiler or Clippy warnings.
- Upgraded driver versions and concrete `oracledb` / `google-cloud-bigquery` capability findings are recorded for `ch01:t04`, `ch09`, and `ch10`.

[^root-cargo]: `Cargo.toml` — Workspace Rust dependency pins.
[^root-pyproject]: `pyproject.toml` — Python dependency groups and version constraints.
[^ts-pkg]: `js/vertebra-client/package.json` — TypeScript SDK dependency constraints.
[^makefile]: `Makefile` — Canonical upgrade recipe for `uv`, `cargo`, and `bun`.
[^oracle-cargo]: `crates/vertebra-oracle/Cargo.toml` — Pinned `oracledb` crate declaration.
[^storage-cargo]: `crates/vertebra-storage/Cargo.toml` — Pinned `object_store` crate declaration.
