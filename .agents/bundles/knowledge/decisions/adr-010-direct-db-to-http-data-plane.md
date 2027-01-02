---
type: Decision
title: 'ADR-010: Direct DB-to-HTTP Data Plane'
description: Encode database results in the requested wire format, share Arrow cursors zero-copy, and stream large payloads across VRE2.
status: stable
tags:
- decisions
- adr
- sqlspec
- data-plane
- pyo3
- arrow
- vre2
generated:
  by: flow/0.40.0
  at: '2027-01-02T03:45:00Z'
verified:
- by: agent:flow-executor
  at: '2027-01-02T03:45:00Z'
  commit: 2e1798b29
sources:
- id: wire-prepare
  resource: repo:python/vertebra/extensions/sqlspec/driver/base.py::_WireProjection
  title: Per-execution native projection
- id: observed-write
  resource: repo:tests/unit/extensions/sqlspec/test_driver.py::test_observed_wire_reports_write_count
  title: One observer event per projected write
- id: wire-count
  resource: repo:crates/vertebra-db/src/py_async.rs::WireResult
  title: Encoded response and native count
- id: projection-tests
  resource: repo:tests/unit/extensions/sqlspec/test_driver.py::test_native_projections
  title: Native JSON scalar and status semantics
- id: response-status
  resource: repo:python/vertebra/server/responses/coercion.py::direct_submit_status
  title: Status selection on native routes
- id: db-wire
  resource: repo:crates/vertebra-db/src/wire_encode.rs::RowWireEncoder
  title: Native row projection
- id: db-arrow-wire
  resource: repo:crates/vertebra-db/src/arrow_wire.rs::ArrowWireTranscoder
  title: Pure-Rust streaming Arrow wire transcoder
- id: capsule-wire
  resource: repo:crates/vertebra-db/src/py_async.rs::RawBytesCapsule
  title: Buffer ownership transfer between extensions
- id: raw-response
  resource: repo:crates/vertebra-py/src/response.rs::RawJsonResponse
  title: Immutable JSON and MessagePack response buffers
- id: response-share
  resource: repo:crates/vertebra-py/src/response.rs::snapshot_or_share
  title: Zero-copy ArrowCursor response buffer sharing
- id: raw-types
  resource: repo:python/vertebra/server/responses/media.py::DIRECT_SUBMIT_TYPES
  title: Directly submitted response classes
- id: driver-wire
  resource: repo:python/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver
  title: Sync and async SQLSpec projections
- id: arrow-wire
  resource: repo:crates/vertebra-py/src/db/arrow_wire.rs
  title: Arrow wire delegation shim
- id: arrow-cursor
  resource: repo:crates/vertebra-py/src/db/cursor.rs::ArrowCursor
  title: Arrow cursor projection and zero-copy buffer sharing
- id: core-ipc-vasr
  resource: repo:crates/vertebra-core/src/ipc.rs::ArrowShmRefFrame
  title: VRE2 FLAG_ARROW_SHM_REF and VASR descriptor codec
- id: py-submit
  resource: repo:crates/vertebra-py/src/transport/submit.rs::ResponseSubmitter
  title: Worker VRE2 SHM handoff and progressive streaming fallback
- id: http-shm-reader
  resource: repo:crates/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry
  title: Ingress VASR reader and zero-copy chunk streaming
---

# ADR-010: Direct DB-to-HTTP Data Plane

<!-- truth: start -->
- SQLSpec `execute(..., return_format="json_bytes")` and `return_format="msgpack_bytes"` return `RawJsonResponse` and `RawMsgPackResponse` respectively for sync and async drivers [^driver-wire].
- Pure-Rust `vertebra_db::arrow_wire::ArrowWireTranscoder` streams Arrow `RecordBatch`, `RecordBatchReader`, and `ArrowStreamSource` inputs into JSON array, NDJSON, enveloped JSON, MessagePack, and Arrow IPC stream chunks over bounded scratch buffers with zero `pyo3` dependency; `crates/vertebra-py/src/db/arrow_wire.rs` delegates to it [^db-arrow-wire][^arrow-wire].
- `crates/vertebra-py/src/response.rs::snapshot_or_share` shares `ArrowCursor` (`Region`, `Capsule`, and `Bytes` backings, direct or via `memoryview` slice) zero-copy via `Bytes::from_owner` past the 16-byte `VTBARROW` prefix while carrying optional `ArrowShmHandoff` metadata on `Response`, `PreparedRawBody`, and `ShmBatchBytes` [^response-share][^arrow-cursor].
- `VRE2` supports zero-copy named SHM handoff via `FLAG_ARROW_SHM_REF` (`1 << 8`) and the 26-byte `VASR` descriptor in `vertebra_core::ipc`, streaming `<= 256 KiB` `Bytes::from_owner` chunks directly from mapped SHM on ingress; payloads exceeding the 64 MiB one-shot `VROV` cap or encountering `/dev/shm` permission errors automatically fall back to credit-controlled progressive `FLAG_STREAMING` frames without deadlocking `SHM_RESPONSE_LOCK` [^core-ipc-vasr][^py-submit][^http-shm-reader].
- A `RawBytesCapsule` transfers owned bytes between wheels. The receiving response exports a read-only PEP 3118 buffer [^capsule-wire][^raw-response].
<!-- truth: end -->

## Context

A handler returning a query result as JSON, MessagePack, or Arrow IPC otherwise allocates Python rows, copies shared-memory buffers into heap allocations, or fails across `Topology::Shm` when responses exceed the 64 MiB one-shot `VROV` overflow ceiling or hit `/dev/shm` permission restrictions. Drivers live in optional wheels and must return response types recognized by the core runtime without pulling `pyo3` into pure-Rust database crates or coupling `vertebra-http` to `vertebra-db`.

## Decision

Project native rows directly into wire bytes when the statement and driver support the requested format. SQLSpec retains the normal execution path for results requiring its processing. `vertebra_db::arrow_wire::ArrowWireTranscoder` runs in pure Rust (`--no-default-features --features arrow-ffi`) with `write_head`, `write_batch`, and `write_tail` over bounded chunk buffers across `JsonArray`, `NdJson`, `EnvelopedJson`, `MsgPackArray`, `MsgPackStream`, and `ArrowIpcStream`, consuming `RecordBatchReader` and `ArrowStreamSource` directly. `ArrowCursor.to_json_buffer()` and `to_msgpack_buffer()` delegate to `vertebra_db::arrow_wire::encode_reader_to_wire`, while `to_structs()` hydrates typed results [^driver-wire][^db-arrow-wire][^arrow-wire][^arrow-cursor].

`RawJsonResponse`, `RawMsgPackResponse`, and `Response` own immutable `bytes::Bytes`, offer `to_fastpath_tuple()` for adapters, and belong to `DIRECT_SUBMIT_TYPES`. `response.rs::snapshot_or_share` recognizes `ArrowCursor` (direct or via C-contiguous read-only `memoryview`) and shares `ArrowBacking::{Region, Capsule, Bytes}` zero-copy via `Bytes::from_owner`, slicing past the 16-byte `VTBARROW` header for SHM backings and preserving optional `ArrowShmHandoff` metadata for named segments [^raw-response][^response-share][^raw-types].

Across `Topology::Shm`, `VRE2` adds `FLAG_ARROW_SHM_REF` (`1 << 8`) carrying an encoded `ArrowShmRefFrame` (`VASR`) descriptor in `vertebra_core::ipc`. Workers publish named `VTBARROW` segments zero-copy via `Transport::send_arrow_shm_ref` using a linearizable one-shot handoff (`try_claim_handoff` disarms worker-side unlink via `ShmRegion::disarm_unlink(&self)` before send, committing on `Ok(())` or re-arming on `Err(_)`). Ingress `shm_reader.rs` validates checked offset/length bounds before opening and `VTBARROW` framing before unlinking owned segments immediately on Unix (or on drop after unmapping on Windows), and streams `<= 256 KiB` zero-copy `Bytes::from_owner` slices via `FrameReceiver` with exact `size_hint()` and bounded `into_inner` pumping [^core-ipc-vasr][^py-submit][^http-shm-reader].

Responses exceeding the 64 MiB `MAX_OVERFLOW_RESPONSE_SIZE` one-shot `VROV` cap, anonymous `ArrowCursor` backings, or overflow allocations failing with `TransportError::ShmPermissionDenied` (`EPERM`/`EACCES`/`EROFS`/`ENOSYS`) automatically route to credit-controlled progressive `FLAG_STREAMING` frames. Worker submission pre-routes `> MAX_OVERFLOW_RESPONSE_SIZE` payloads before acquiring `SHM_RESPONSE_LOCK` and flushes and drops `SHM_RESPONSE_LOCK` before entering progressive fallback so multi-chunk streaming never self-deadlocks [^py-submit].

## Alternatives Rejected

Encoding Python rows with `msgspec.json.encode` keeps per-row allocations. Materializing all Arrow `RecordBatch`es inside `vertebra-py` breaks bounded-memory streaming and blocks pure-Rust HTTP transcoding. Defining response classes in every driver duplicates buffer lifetime checks and complicates type recognition. Adding `vertebra-db` as a dependency of `vertebra-http` violates crate layering; placing the `VASR` codec in `vertebra-core` keeps ingress independent of database crates.

## Consequences

SQLite, DuckDB and PostgreSQL pass the row count separately from the encoded buffer. `WireResult` supplies it to `_from_bytes_capsule` so observers can count selected rows or affected writes without decoding the response. An insert that writes two rows can produce `[]` and still report two affected rows [^wire-count][^observed-write].

`_WireProjection.prepare` copies the effective configuration after statement preparation. This keeps the caller’s SQL object reusable and the execution inside SQLSpec’s transaction. Exercise both parsing modes. With parsing disabled the native encoder may see a write even when there are no result columns [^wire-prepare].

MessagePack integers must fit the inclusive range `-2**63` through `2**64 - 1`. Out-of-range integers in nested JSON raise `ValueError` to preserve precision [^db-wire].

The [optional wheel boundary](adr-004-optional-driver-wheels-and-shm-ownership.md) stays intact. `ShmCapsule` carries named status and a `disarm_unlink_fn` C-ABI callback so cross-wheel `ArrowCursor` capsules participate in zero-copy `FLAG_ARROW_SHM_REF` handoff. `OwnedArrowBytes` and `OwnedShmChunk` declare their mapping handles before release/unlink guards so Windows unmaps views before deleting backing files.

Use `json_decode_mode="raw"` for individual JSON fields as `msgspec.Raw`. Use `select_raw_json_value()` for a single JSON value. SQL `NULL` returns a JSON `null` body. An empty result raises SQLSpec’s `NotFoundError`. A row collection projected with `return_format="json_bytes"` produces `[]` for an empty result [^driver-wire][^projection-tests].

On a wire projection, `response_status` sets the HTTP status. Without a wire format, `execute` leaves `response_status` available as an ordinary SQL bind parameter. When a native handler returns either raw response type with status 200, dispatch uses the route’s default status. Other response statuses take precedence [^driver-wire][^response-status].

[^projection-tests]: `tests/unit/extensions/sqlspec/test_driver.py::test_native_projections` — Scalar JSON, missing rows and response status.
[^response-status]: `python/vertebra/server/responses/coercion.py::direct_submit_status` — Effective status of native handler results.
[^db-wire]: `crates/vertebra-db/src/wire_encode.rs::RowWireEncoder` — Native row projection.
[^db-arrow-wire]: `crates/vertebra-db/src/arrow_wire.rs::ArrowWireTranscoder` — Pure-Rust streaming Arrow wire transcoder.
[^capsule-wire]: `crates/vertebra-db/src/py_async.rs::RawBytesCapsule` — Buffer ownership transfer between extensions.
[^raw-response]: `crates/vertebra-py/src/response.rs::RawJsonResponse` — Immutable JSON and MessagePack response buffers.
[^response-share]: `crates/vertebra-py/src/response.rs::snapshot_or_share` — Zero-copy `ArrowCursor` response buffer sharing.
[^raw-types]: `python/vertebra/server/responses/media.py::DIRECT_SUBMIT_TYPES` — Directly submitted response classes.
[^driver-wire]: `python/vertebra/extensions/sqlspec/driver/base.py::BaseSyncDriver` — Sync and async SQLSpec projections.
[^arrow-wire]: `crates/vertebra-py/src/db/arrow_wire.rs` — Arrow wire delegation shim.
[^arrow-cursor]: `crates/vertebra-py/src/db/cursor.rs::ArrowCursor` — Arrow cursor projection and zero-copy buffer sharing.
[^core-ipc-vasr]: `crates/vertebra-core/src/ipc.rs::ArrowShmRefFrame` — `VRE2` `FLAG_ARROW_SHM_REF` and `VASR` descriptor codec.
[^py-submit]: `crates/vertebra-py/src/transport/submit.rs::ResponseSubmitter` — Worker `VRE2` SHM handoff and progressive streaming fallback.
[^http-shm-reader]: `crates/vertebra-http/src/dispatcher/shm_reader.rs::ResponseReaderRegistry` — Ingress `VASR` reader and zero-copy chunk streaming.
[^wire-count]: `crates/vertebra-db/src/py_async.rs::WireResult` — Encoded response and native count.
[^observed-write]: `tests/unit/extensions/sqlspec/test_driver.py::test_observed_wire_reports_write_count` — One observer event per projected write.
[^wire-prepare]: `python/vertebra/extensions/sqlspec/driver/base.py::_WireProjection` — Per-execution native projection.
