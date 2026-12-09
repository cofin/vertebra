---
type: Task
id: "ch01-naming-sweep:t01"
chapter_id: ch01-naming-sweep
title: "Rename Rust vertebra-core, vertebra-py, _vertebra.pyi, and top-level Python importers"
description: "Rename SHM cache/queue, telemetry SpanRing, vector StaticEmbedderCore, HTTP ProviderHTTPError/AwsSigV4, AWS dialers, and _Rust* helpers in core crates, _vertebra.pyi, and four top-level Python importers."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/broker/cache.rs:65-110"
  - "src/rs/vertebra-core/src/broker/mod.rs:15-25"
  - "src/rs/vertebra-core/src/realtime.rs:1-30"
  - "src/rs/vertebra-core/src/vector.rs:1478-1590"
  - "src/rs/vertebra-core/src/py_async.rs:78-245"
  - "src/rs/vertebra-py/src/broker.rs:1420-1545"
  - "src/rs/vertebra-py/src/queue_ring.rs:515-540"
  - "src/rs/vertebra-py/src/telemetry.rs:545-565"
  - "src/rs/vertebra-py/src/vector.rs:970-1000"
  - "src/rs/vertebra-py/src/errors.rs:370-495"
  - "src/rs/vertebra-py/src/http_client.rs:568-612"
  - "src/rs/vertebra-py/src/db/dialers.rs:160-280"
  - "src/rs/vertebra-py/src/lib.rs:110-135"
  - "src/py/vertebra/_vertebra.pyi:32-112"
  - "src/py/vertebra/_vertebra.pyi:740-760"
  - "src/py/vertebra/_vertebra.pyi:1280-1375"
  - "src/py/vertebra/_vertebra.pyi:1460-1525"
  - "src/py/vertebra/_vertebra.pyi:1775-1805"
  - "src/py/vertebra/_vertebra.pyi:2242-2265"
  - "src/py/vertebra/_vertebra.pyi:2300-2445"
  - "src/py/vertebra/telemetry/otel.py:15-25"
  - "src/py/vertebra/telemetry/otel.py:130-145"
  - "src/py/vertebra/utils/http_client.py:12-56"
  - "src/py/vertebra/cache/_sync.py:1-20"
  - "src/py/vertebra/cache/_sync.py:115-150"
  - "src/py/vertebra/db/dialer/aws.py:1-60"
  - "src/py/vertebra/db/dialer/aws.py:80-135"
  - "src/py/vertebra/db/dialer/aws.py:180-190"
  - "src/py/vertebra/db/dialer/aws.py:300-415"
  - "src/py/vertebra/db/dialer/aws.py:468-490"
files:
  - src/rs/vertebra-core/src/broker/cache.rs
  - src/rs/vertebra-core/src/broker/mod.rs
  - src/rs/vertebra-core/src/realtime.rs
  - src/rs/vertebra-core/src/vector.rs
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-py/src/queue_ring.rs
  - src/rs/vertebra-py/src/telemetry.rs
  - src/rs/vertebra-py/src/vector.rs
  - src/rs/vertebra-py/src/errors.rs
  - src/rs/vertebra-py/src/http_client.rs
  - src/rs/vertebra-py/src/db/dialers.rs
  - src/rs/vertebra-py/src/db/mod.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/telemetry/otel.py
  - src/py/vertebra/utils/http_client.py
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/db/dialer/aws.py
tests: []
estimated_loc: 184
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-pyi
    resource: src/py/vertebra/_vertebra.pyi
    title: "Core extension stub definitions"
  - id: src-dialers
    resource: src/rs/vertebra-py/src/db/dialers.rs
    title: "PyO3 cloud dialer wrappers"
tags:
  - naming
  - rust
  - pyo3
  - core
---

# Task t01 — Rename Rust vertebra-core, vertebra-py, _vertebra.pyi, and top-level Python importers

## Objective & Scope Boundary

Rename all registered `vertebra-core` and `vertebra-py` symbols and their matching declarations in `src/py/vertebra/_vertebra.pyi` [^src-pyi] with zero aliases. Atomically update the four unguarded top-level Python importers (`telemetry/otel.py`, `utils/http_client.py`, `cache/_sync.py`, and `db/dialer/aws.py`) so downstream `pytest` runs import cleanly after installing `EXT=core`. Leave remaining Python callers in `embeddings/`, `agent/providers/`, `cache/_backends.py`, `framework/queues/`, and Python `SyncAws*`/`AsyncAws*` wrapper classes for `t07`, `t08`, and `t11`. Do not rename idiomatic Rust structs inside `src/rs/vertebra-db/src/dialer.rs`.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/cache.rs:65-110` — `ShmCache` and `ShmCacheStats` struct definitions.
- `src/rs/vertebra-core/src/broker/mod.rs:15-25` — broker module re-exports.
- `src/rs/vertebra-core/src/realtime.rs:1-30` — `ShmCache` import and grant-table usage.
- `src/rs/vertebra-core/src/vector.rs:1478-1590` — `StaticEmbedderCore` struct and error strings.
- `src/rs/vertebra-core/src/py_async.rs:78-245` — `_RustTaskCanceller`, `_RustCustomTaskCanceller`, and `_RustCompletionDrainer` pyclass names.
- `src/rs/vertebra-py/src/broker.rs:1420-1545` — PyO3 `ShmCache` and `ShmCacheStats` wrappers.
- `src/rs/vertebra-py/src/queue_ring.rs:515-540` — PyO3 `ShmQueueRing` wrapper and error strings.
- `src/rs/vertebra-py/src/telemetry.rs:545-565` — PyO3 `SpanRing` wrapper.
- `src/rs/vertebra-py/src/vector.rs:970-1000` — PyO3 `StaticEmbedderCore` wrapper.
- `src/rs/vertebra-py/src/errors.rs:370-495` — embedded Python `ProviderHTTPError` exception definition and module export.
- `src/rs/vertebra-py/src/http_client.rs:568-612` — `AwsSigV4` pyclass name and `__repr__`.
- `src/rs/vertebra-py/src/db/dialers.rs:160-280` — `AwsRdsDialer` and `AwsAuroraDsqlDialer` pyclass attributes [^src-dialers].
- `src/rs/vertebra-py/src/lib.rs:110-135` — class registration in `_vertebra`.
- `src/py/vertebra/_vertebra.pyi:32-112`, `740-760`, `1280-1375`, `1460-1525`, `1775-1805`, `2242-2265`, and `2300-2445` — `__all__` and all renamed stub declarations.
- `src/py/vertebra/telemetry/otel.py:15-25` and `130-145` — unguarded `SpanRing` import and instantiation.
- `src/py/vertebra/utils/http_client.py:12-56` — unguarded `AwsSigV4` and `ProviderHTTPError` re-exports.
- `src/py/vertebra/cache/_sync.py:1-20` and `115-150` — unguarded `ShmCache` import and handle initialization.
- `src/py/vertebra/db/dialer/aws.py:1-60`, `80-135`, `180-190`, `300-415`, and `468-490` — unguarded `AwsRdsDialer` and `AwsAuroraDsqlDialer` imports and wrappers.

## Contracts & Edge Cases

- Rename Rust structs and Python exports:
  - `ShmCache` -> `SharedCache` and `ShmCacheStats` -> `SharedCacheStats` across `vertebra-core` (`cache.rs`, `mod.rs`, `realtime.rs`), `vertebra-py` (`broker.rs`, `lib.rs`), and `_vertebra.pyi`. Update `"ShmCache requires POSIX shared memory"` to `"SharedCache requires POSIX shared memory"`.
  - `ShmQueueRing` -> `SharedQueue` in `vertebra-py/src/queue_ring.rs`, `lib.rs`, and `_vertebra.pyi`. Update error strings referencing `ShmQueueRing` to `SharedQueue`.
  - `SpanRing` -> `SpanBuffer` in `vertebra-py/src/telemetry.rs`, `lib.rs`, and `_vertebra.pyi`.
  - `StaticEmbedderCore` -> `StaticTextEmbedder` across `vertebra-core/src/vector.rs`, `vertebra-py/src/vector.rs`, and `_vertebra.pyi`. Update error messages in `vertebra-core/src/vector.rs`.
  - `ProviderHTTPError` -> `ProviderHttpError` in `vertebra-py/src/errors.rs` (inline Python class, lookup key, and module `m.add`) and `_vertebra.pyi`.
- Set `pyclass` exported Python names without triggering Clippy uppercase-acronym warnings:
  - In `vertebra-py/src/http_client.rs`, change `name = "AwsSigV4"` to `name = "AWSSigV4"` and update `__repr__` to `"AWSSigV4(...)"`.
  - In `vertebra-py/src/db/dialers.rs`, change `name = "AwsRdsDialer"` to `name = "AWSRDSDialer"` and `name = "AwsAuroraDsqlDialer"` to `name = "AWSAuroraDSQLDialer"`, keeping the Rust wrapper structs `AwsRdsDialer` and `AwsAuroraDsqlDialer` clean for Clippy.
  - In `vertebra-core/src/py_async.rs`, change `pyclass` `name` values to `"_TaskCanceller"`, `"_CustomTaskCanceller"`, and `"_CompletionDrainer"`.
- Atomically update the four unguarded top-level Python importers of `_vertebra`:
  - `src/py/vertebra/telemetry/otel.py`: replace `SpanRing` -> `SpanBuffer` at lines `19` and `136`.
  - `src/py/vertebra/utils/http_client.py`: replace `AwsSigV4` -> `AWSSigV4` and `ProviderHTTPError` -> `ProviderHttpError` in imports and sorted `__all__` (lines `15`, `26`, `37`, `48`).
  - `src/py/vertebra/cache/_sync.py`: replace `ShmCache` -> `SharedCache` at lines `9`, `118`, and `144` (leave `_SyncShmBackend` for `t08`).
  - `src/py/vertebra/db/dialer/aws.py`: replace `AwsRdsDialer` -> `AWSRDSDialer` and `AwsAuroraDsqlDialer` -> `AWSAuroraDSQLDialer` across lines `10`, `45`, `51`, `82`, `92`, `126`, `184-185`, `303`, `308`, `338`, `343`, `357`, `409-410`, `471`, and `482-483` (including `"wrapped AWSAuroraDSQLDialer"`). Leave Python `SyncAws*`/`AsyncAws*`/`_BaseAws*` wrapper classes for `t11`.
- Keep `_vertebra.pyi` and `utils/http_client.py` `__all__` tuples sorted per Ruff `RUF022` and free of old symbol names or aliases.

## Test Matrix

- Rust unit tests inside `vertebra-core` (`broker/cache.rs`, `realtime.rs`, `vector.rs`) and `vertebra-py` (`queue_ring.rs`, `telemetry.rs`, `errors.rs`).
- `mypy.stubtest vertebra._vertebra` verifying exact runtime-to-stub parity after rebuilding `EXT=core`.
- `cargo clippy -p vertebra-core -p vertebra-py --all-targets -- -D warnings` verifying zero Clippy regressions.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-py -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-py --all-targets -- -D warnings
make dev-ext EXT=core
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/vertebra/telemetry/otel.py src/py/vertebra/utils/http_client.py src/py/vertebra/cache/_sync.py src/py/vertebra/db/dialer/aws.py
```

## Acceptance Criteria

- Zero occurrences of `ShmCache`, `ShmCacheStats`, `ShmQueueRing`, `SpanRing`, `StaticEmbedderCore`, `ProviderHTTPError`, `AwsSigV4`, `_RustTaskCanceller`, `_RustCustomTaskCanceller`, or `_RustCompletionDrainer` remain in `vertebra-core`, `vertebra-py`, `_vertebra.pyi`, or the four updated Python importer modules.
- `vertebra.telemetry.otel`, `vertebra.utils.http_client`, `vertebra.cache._sync`, and `vertebra.db.dialer.aws` import cleanly after installing `EXT=core`.
- `vertebra._vertebra` exports `SharedCache`, `SharedCacheStats`, `SharedQueue`, `SpanBuffer`, `StaticTextEmbedder`, `ProviderHttpError`, `AWSRDSDialer`, `AWSAuroraDSQLDialer`, and `AWSSigV4` matching `_vertebra.pyi` under `stubtest`.
- All verification commands exit `0`.

[^src-pyi]: `src/py/vertebra/_vertebra.pyi` — Core extension stub definitions.
[^src-dialers]: `src/rs/vertebra-py/src/db/dialers.rs` — PyO3 cloud dialer wrappers.
