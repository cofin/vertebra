---
type: Task
id: "ch02-mongodb:t16"
chapter_id: ch02-mongodb
title: "Convert shared PyO3 client constructor arguments into MongoClientConfig"
description: "Create src/rs/vertebra-mongodb/src/py_client_args.rs converting constructor keywords, mappings, and pipelines into owned Rust values shared by both clients."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t15"
read_set:
  - "src/rs/vertebra-redis/src/py_client.rs:36-86"
files:
  - src/rs/vertebra-mongodb/src/py_client_args.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/py_client_args.rs
estimated_loc: 180
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: redis-py-client
    resource: src/rs/vertebra-redis/src/py_client.rs
    title: "Shared build_engine_from_args helper"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-23 constructor options"
tags:
  - rust
  - mongodb
  - pyo3
---

# t16 — Convert shared PyO3 client constructor arguments into `MongoClientConfig`

## Objective & Scope Boundary

Create `src/rs/vertebra-mongodb/src/py_client_args.rs` and add `pub mod py_client_args;` to `lib.rs`. Both clients (`t17`, `t18`) call it so constructor handling lives in one place [^redis-py-client].

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/py_client.rs:36-86` — `build_engine_from_args` shared by sync and async clients.

## Contracts & Edge Cases

Shared constructor keywords (Python view) [^root-spec]:

```text
uri: str
database: str | None = None
app_name: str | None = "vertebra-mongodb"
username: str | None = None
password: str | None = None
auth_source: str | None = None
auth_mechanism: str | None = None
oidc_callback: Callable[[dict[str, Any]], Any] | None = None
server_selection_timeout_ms: int = 5000
connect_timeout_ms: int | None = 10000
socket_timeout_ms: int | None = None
max_pool_size: int | None = None
min_pool_size: int | None = None
max_idle_time_ms: int | None = None
retry_writes: bool | None = None
retry_reads: bool | None = None
direct_connection: bool | None = None
load_balanced: bool | None = None
tls: bool | None = None
tls_profile: str = "compatible"
tls_ca_file: str | None = None
tls_ca_pem: str | None = None
tls_cert_key_file: str | None = None
tls_allow_invalid_certificates: bool = False
tls_allow_invalid_hostnames: bool = False
use_aws_rds_ca: bool = False
preserve_int_types: bool = False
preserve_binary: bool = False
uuid_representation: str = "standard"
```

- `pub(crate) struct ClientArgs` holds the keywords above; `pub(crate) fn build_engine(py: Python<'_>, args: ClientArgs) -> PyResult<Arc<MongoEngine>>`.
- A non-callable `oidc_callback` raises `ImproperConfigurationError`.
- With `use_aws_rds_ca=True` and no CA set, `build_engine` fills `tls_ca_pem` from `resolve_bundled_aws_rds_ca_pem(py)` and sets `tls = Some(true)`.
- `uuid_representation` goes through `parse_uuid_representation` (`t07`).
- `pub(crate) fn filter_or_empty(obj: Option<&Bound<'_, PyAny>>) -> PyResult<bson::Document>` returns an empty document for `None`.
- `pub(crate) fn optional_document(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Option<bson::Document>>` and `pub(crate) fn pipeline(obj: &Bound<'_, PyAny>) -> PyResult<Vec<bson::Document>>` wrap `t06` helpers.
- All conversion happens while attached, before `py.detach` or task spawning.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Valid build | `mongodb://u:p@127.0.0.1:1/app` | Engine built, `redacted_uri()` hides `p` |
| Bad URI | `http://localhost` | `ImproperConfigurationError` |
| Non-callable OIDC | `oidc_callback=123` | `ImproperConfigurationError` |
| Bad UUID mode | `uuid_representation="java"` | `ImproperConfigurationError` |
| RDS CA | `use_aws_rds_ca=True`, `vertebra._vertebra` importable | `tls_ca_pem` set, `tls == Some(true)`; early `return` when not importable |
| Filter helper | `None` and `{"a": 1}` | Empty document and `{a: 1}` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib py_client_args:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] One builder serves both clients and validates every keyword.
- [ ] Python arguments become owned BSON values before the GIL is released.
- [ ] `py_client_args::` tests and `cargo clippy` pass.

[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Shared engine builder pattern.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-23 constructor options.
