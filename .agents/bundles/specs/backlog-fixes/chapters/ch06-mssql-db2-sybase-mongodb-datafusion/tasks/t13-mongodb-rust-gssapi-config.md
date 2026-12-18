---
type: Task
id: "ch06:t13"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "MongoDB Rust gssapi-auth Cargo feature and credential config (#482)"
description: "Add optional gssapi-auth Cargo feature, GSSAPI_AUTH_COMPILED flag, and GSSAPI mechanism properties (service_name, service_realm, canonicalize_host_name) to MongoClientConfig."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-mongodb/Cargo.toml:14-35"
  - "src/rs/vertebra-mongodb/src/lib.rs:20-90"
  - "src/rs/vertebra-mongodb/src/config.rs:177-205"
  - "src/rs/vertebra-mongodb/src/config.rs:280-375"
  - "src/rs/vertebra-mongodb/src/config.rs:458-498"
files:
  - src/rs/vertebra-mongodb/Cargo.toml
  - src/rs/vertebra-mongodb/src/lib.rs
  - src/rs/vertebra-mongodb/src/config.rs
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_bson.py
estimated_loc: 160
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: mongo-config-rs
    resource: "repo:src/rs/vertebra-mongodb/src/config.rs::MongoClientConfig"
    title: "MongoDB Rust config and authentication mechanism parser"
tags:
  - mongodb
  - gssapi
  - kerberos
  - rust
---

# Task ch06:t13 — MongoDB Rust gssapi-auth Cargo feature and credential config (#482)

## Objective & Scope Boundary

Enable optional Kerberos `GSSAPI` authentication in `vertebra-mongodb` following the `aws-auth` pattern: add `gssapi-auth = ["mongodb/gssapi-auth"]` in `Cargo.toml`, expose `GSSAPI_AUTH_COMPILED` in `lib.rs`, and wire `gssapi_service_name`, `gssapi_service_realm`, and `gssapi_canonicalize_host_name` into `MongoClientConfig` credential construction[^mongo-config-rs]. Covers the Rust core portion of GitHub issue `#482`.

## Bounded Read Manifest

- `src/rs/vertebra-mongodb/Cargo.toml:14-35` (`[features]`, `mongodb` dependency)
- `src/rs/vertebra-mongodb/src/lib.rs:20-90` (`AWS_AUTH_COMPILED` module constant and `#[cfg(test)]`)
- `src/rs/vertebra-mongodb/src/config.rs:177-205`, `280-375`, `458-498` (`parse_auth_mechanism`, `build_client_options`, unit tests)

## Contracts & Edge Cases

- In `src/rs/vertebra-mongodb/Cargo.toml`: add `gssapi-auth = ["mongodb/gssapi-auth"]` under `[features]`.
- In `src/rs/vertebra-mongodb/src/lib.rs`: define and export `pub const GSSAPI_AUTH_COMPILED: bool = cfg!(feature = "gssapi-auth");` on `_mongodb`.
- In `src/rs/vertebra-mongodb/src/config.rs`:
  - Add `pub gssapi_service_name: Option<String>`, `pub gssapi_service_realm: Option<String>`, and `pub gssapi_canonicalize_host_name: Option<String>` on `MongoClientConfig` (defaulting to `None`).
  - Validate `gssapi_service_name` / `gssapi_service_realm` contain no NUL bytes or empty strings when set, and validate `gssapi_canonicalize_host_name` against `none`, `forward`, `forwardAndReverse`, `true`, `false` (case-insensitive), rejecting GSSAPI-only options when `auth_mechanism` is explicitly non-GSSAPI.
  - Update `parse_auth_mechanism("GSSAPI")`: under `#[cfg(feature = "gssapi-auth")]`, return `Ok(AuthMechanism::Gssapi)`; under `#[cfg(not(feature = "gssapi-auth"))]`, return `Err(MongoError::not_supported("GSSAPI authentication requires building vertebra-mongodb with the `gssapi-auth` Cargo feature"))`.
  - In `build_client_options`, populate `cred.mechanism_properties` (`SERVICE_NAME`, `SERVICE_REALM`, `CANONICALIZE_HOST_NAME`) when any GSSAPI option is set (defaulting `auth_source` to `"$external"` if unset when `GSSAPI` is active).

## Test Matrix

- Update `src/rs/vertebra-mongodb/src/config.rs` `#[cfg(test)]` suite (`test_auth_mechanism_routing_and_rejections` + GSSAPI property validation and credential builder tests covering both `#[cfg(feature = "gssapi-auth")]` and `#[cfg(not(feature = "gssapi-auth"))]`).
- Extend `src/py/tests/unit/db/adapters/mongodb/test_bson.py` to assert `isinstance(_mongodb.GSSAPI_AUTH_COMPILED, bool)`.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-mongodb --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb && make dev-ext EXT=mongodb && uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_bson.py -q --tb=short
```

## Acceptance Criteria

- `vertebra-mongodb` exposes `gssapi-auth` and `GSSAPI_AUTH_COMPILED` cleanly without breaking default builds.
- `MongoClientConfig` validates and maps `GSSAPI` service-name, realm, and hostname canonicalization properties into `Credential`.
- Rust and `test_bson.py` suites pass cleanly.
