# Planner Notes — `ch07-wire-pgwire-and-delta-sharing`

## Files Written

- `chapters/ch07-wire-pgwire-and-delta-sharing/spec.md`
- `chapters/ch07-wire-pgwire-and-delta-sharing/tasks/t01-lift-pg-codecs-and-arrow-encoders.md`
- `chapters/ch07-wire-pgwire-and-delta-sharing/tasks/t02-scaffold-vertebra-wire-and-pgwire.md`
- `chapters/ch07-wire-pgwire-and-delta-sharing/tasks/t03-delta-sharing-rest-server.md`
- `chapters/ch07-wire-pgwire-and-delta-sharing/tasks/t04-wire-python-bindings-packaging-and-docs.md`
- `chapters/ch07-wire-pgwire-and-delta-sharing/planner-notes.md`

## Task Summaries

- `ch07:t01` — Lift pure-Rust PostgreSQL numeric, temporal, OID, target-kind enums, epoch constants, decoupled `CodecContext`, `TypeCatalog` core, and `BoundBatchEncoder` (binary `COPY` untouched) into `crates/vertebra-db/src/postgres/`, re-export in `vertebra-postgres` with zero behavior change, and add a zero-allocation `Format::Text` encoder, unified mixed-format `PgDataRowEncoder`, and bounded `VARCHAR(N)` typmod mapper.
- `ch07:t02` — Scaffold `crates/vertebra-wire` (`default = ["pyo3", "pgwire"]`, unconditional `vertebra-db` with `features = ["runtime"]` only, `build.rs` gated on `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX`) with `vertebra-http` (`default-features = false, features = ["tls"]`) and implement `vertebra_wire::pgwire` (v3 startup/SSL/Cancel demux, non-panicking `SCRAM-SHA-256`/cleartext/trust auth, simple + extended query portal/cursor streaming over `ArrowStreamSource` via `PgDataRowEncoder`, `CancelRequest` routing, and pluggable `CatalogProvider`/`QueryExecutor`).
- `ch07:t03` — Add Cargo-feature-gated `vertebra_wire::delta_sharing` implementing all 8 Delta Sharing REST endpoints, streaming NDJSON `/query` with predicate/limit/version/timestamp hints, `ShareTableProvider`, fail-closed `JwksVerifier` (`Ok(None) => Err(Unauthenticated)`)/Bearer/`.share` auth, and `vertebra-storage` S3/GCS/Azure Shared Key/Azure UDK/OCI Static & Dynamic PAR/HMAC presigning with mock HTTP tests.
- `ch07:t04` — Expose `vertebra.extensions.wire._native` (`gil_used = false`), create core-owned `python/vertebra/extensions/wire/`, wire all companion-wheel manifests (`wire-platform` release matrix, `Makefile` `vertebra-wire/delta-sharing`, `crates/vertebra-core/src/runtime.rs`, `test_optional_driver_wheels.py`, `test_freethreaded_gil.py`, `AGENTS.md`, `review-pyo3-bridge`), and publish `.agents/bundles/knowledge/domains/extensions/wire-protocols.md` plus `docs/usage/wire-protocols.md`.

## Root Spec Issues

None.

## Open Questions

None.
