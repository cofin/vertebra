---
type: Decision
title: 'ADR-010: Direct DB-to-HTTP Data Plane'
description: Encode database results in the requested wire format and transfer the resulting buffer to HTTP.
status: stable
tags:
- decisions
- adr
- sqlspec
- data-plane
- pyo3
generated:
  by: flow/0.40.0
  at: '2026-12-13T15:48:03Z'
verified:
- by: agent:flow-executor
  at: "2026-12-13T16:48:28Z"
  commit: d64def3b
- by: agent:flow-docs
  at: '2026-12-13T15:48:03Z'
  commit: 57b99760
sources:
- id: wire-prepare
  resource: repo:src/py/vertebra/extensions/sqlspec/_driver/base.py::_WireProjection
  title: Per-execution native projection
- id: observed-write
  resource: repo:src/py/tests/unit/extensions/sqlspec/test_driver.py::test_observed_wire_reports_write_count
  title: One observer event per projected write
- id: wire-count
  resource: repo:src/rs/vertebra-db/src/py_async.rs::WireResult
  title: Encoded response and native count
- id: projection-tests
  resource: repo:src/py/tests/unit/extensions/sqlspec/test_driver.py::test_native_projections
  title: Native JSON scalar and status semantics
- id: response-status
  resource: repo:src/py/vertebra/server/responses/coercion.py::_direct_submit_status
  title: Status selection on native routes
- id: db-wire
  resource: repo:src/rs/vertebra-db/src/wire_encode.rs::RowWireEncoder
  title: Native row projection
- id: capsule-wire
  resource: repo:src/rs/vertebra-db/src/py_async.rs::RawBytesCapsule
  title: Buffer ownership transfer between extensions
- id: raw-response
  resource: repo:src/rs/vertebra-py/src/response.rs::RawJsonResponse
  title: Immutable JSON and MessagePack response buffers
- id: raw-types
  resource: repo:src/py/vertebra/server/responses/media.py::_DIRECT_SUBMIT_TYPES
  title: Directly submitted response classes
- id: driver-wire
  resource: repo:src/py/vertebra/extensions/sqlspec/_driver/base.py::BaseSyncDriver
  title: Sync and async SQLSpec projections
- id: arrow-wire
  resource: repo:src/rs/vertebra-py/src/db/arrow_wire.rs
  title: Arrow record batch encoding
- id: arrow-cursor
  resource: repo:src/rs/vertebra-py/src/db/cursor.rs
  title: Arrow cursor projection methods
---

# ADR-010: Direct DB-to-HTTP Data Plane

<!-- truth: start -->
- SQLSpec `execute(..., return_format="json_bytes")` and `return_format="msgpack_bytes"` return `RawJsonResponse` and `RawMsgPackResponse` respectively for sync and async drivers [^driver-wire].
- PostgreSQL, SQLite, DuckDB and Arrow share `RowWireEncoder`. Native encoding runs with Python detached [^db-wire][^arrow-wire].
- A `RawBytesCapsule` transfers owned bytes between wheels. The receiving response exports a read-only PEP 3118 buffer [^capsule-wire][^raw-response].
<!-- truth: end -->

## Context

A handler returning a query result as JSON or MessagePack otherwise allocates Python rows, then serializes those rows back to bytes. Drivers live in optional wheels and must return response types recognized by the core runtime.

## Decision

Project native rows directly into a byte vector when the statement and driver support the requested format. SQLSpec retains the normal execution path for results requiring its processing. `ArrowCursor.to_json_buffer()` and `to_msgpack_buffer()` encode record batches. `to_structs()` hydrates a typed result instead [^driver-wire][^arrow-cursor].

The core response owns immutable `bytes::Bytes`, offers `to_fastpath_tuple()` for adapters and belongs to `_DIRECT_SUBMIT_TYPES`. Native dispatch can reuse the encoded body. Crossing a shared-memory boundary still requires writing the frame [^raw-response][^raw-types].

## Alternatives Rejected

Encoding Python rows with `msgspec.json.encode` would keep per-row allocations. Defining response classes in every driver would duplicate buffer lifetime checks and complicate type recognition.

## Consequences

SQLite, DuckDB and PostgreSQL pass the row count separately from the encoded buffer. `WireResult` supplies it to `_from_bytes_capsule` so observers can count selected rows or affected writes without decoding the response. An insert that writes two rows can produce `[]` and still report two affected rows [^wire-count][^observed-write].

`_WireProjection.prepare` copies the effective configuration after statement preparation. This keeps the caller’s SQL object reusable and the execution inside SQLSpec’s transaction. Exercise both parsing modes. With parsing disabled the native encoder may see a write even when there are no result columns [^wire-prepare].

MessagePack integers must fit the inclusive range `-2**63` through `2**64 - 1`. Out-of-range integers in nested JSON raise `ValueError` to preserve precision [^db-wire].

The [optional wheel boundary](adr-004-optional-driver-wheels-and-shm-ownership.md) stays intact. Use `json_decode_mode="raw"` for individual JSON fields as `msgspec.Raw`. Use `select_raw_json_value()` for a single JSON value. SQL `NULL` returns a JSON `null` body. An empty result raises SQLSpec’s `NotFoundError`. A row collection projected with `return_format="json_bytes"` produces `[]` for an empty result [^driver-wire][^projection-tests].

On a wire projection, `response_status` sets the HTTP status. Without a wire format, `execute` leaves `response_status` available as an ordinary SQL bind parameter. When a native handler returns either raw response type with status 200, dispatch uses the route’s default status. Other response statuses take precedence [^driver-wire][^response-status].

[^projection-tests]: `src/py/tests/unit/extensions/sqlspec/test_driver.py::test_native_projections` — Scalar JSON, missing rows and response status.
[^response-status]: `src/py/vertebra/server/responses/coercion.py::_direct_submit_status` — Effective status of native handler results.
[^db-wire]: `src/rs/vertebra-db/src/wire_encode.rs::RowWireEncoder` — Native row projection.
[^capsule-wire]: `src/rs/vertebra-db/src/py_async.rs::RawBytesCapsule` — Buffer ownership transfer between extensions.
[^raw-response]: `src/rs/vertebra-py/src/response.rs::RawJsonResponse` — Immutable JSON and MessagePack response buffers.
[^raw-types]: `src/py/vertebra/server/responses/media.py::_DIRECT_SUBMIT_TYPES` — Directly submitted response classes.
[^driver-wire]: `src/py/vertebra/extensions/sqlspec/_driver/base.py::BaseSyncDriver` — Sync and async SQLSpec projections.
[^arrow-wire]: `src/rs/vertebra-py/src/db/arrow_wire.rs` — Arrow record batch encoding.
[^arrow-cursor]: `src/rs/vertebra-py/src/db/cursor.rs` — Arrow cursor projection methods.
[^wire-count]: `src/rs/vertebra-db/src/py_async.rs::WireResult` — Encoded response and native count.
[^observed-write]: `src/py/tests/unit/extensions/sqlspec/test_driver.py::test_observed_wire_reports_write_count` — One observer event per projected write.
[^wire-prepare]: `src/py/vertebra/extensions/sqlspec/_driver/base.py::_WireProjection` — Per-execution native projection.
