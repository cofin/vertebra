# Planner Notes — `ch03-streaming-arrow-wire-vre2`

## Files Written

- `chapters/ch03-streaming-arrow-wire-vre2/spec.md`
- `chapters/ch03-streaming-arrow-wire-vre2/tasks/t01-lift-streaming-arrow-wire-transcoder.md`
- `chapters/ch03-streaming-arrow-wire-vre2/tasks/t02-zero-copy-arrow-cursor-response-sharing.md`
- `chapters/ch03-streaming-arrow-wire-vre2/tasks/t03-vre2-arrow-shm-ref-and-streaming-fallback.md`
- `chapters/ch03-streaming-arrow-wire-vre2/planner-notes.md`

## Task Summaries

- `ch03:t01` — Lift `crates/vertebra-py/src/db/arrow_wire.rs` into pure-Rust `crates/vertebra-db/src/arrow_wire.rs` (directly under `feature = "arrow-ffi"`, depending on `ch02:t02`) as streaming `ArrowWireTranscoder` (`write_head`, `write_batch`, `write_tail`, and `transcode_stream`) for JSON array, NDJSON, enveloped JSON, MessagePack, and Arrow IPC stream formats with bounded chunk buffers, delegating from `vertebra-py`.
- `ch03:t02` — Update `crates/vertebra-core/src/shm/{unix,windows}.rs` (`ShmRegion::disarm_unlink(&self)` interior mutability via `AtomicBool`), `crates/vertebra-core/src/shm.rs` (`ShmCapsule` named status + `disarm_unlink_fn`), `crates/vertebra-py/src/db/cursor.rs` (`CapsuleBacking`, `ArrowCursorReleaseGuard`, `OwnedArrowBytes`), and `crates/vertebra-py/src/response.rs` (`snapshot_or_share` + optional `ArrowShmHandoff` on `Response`) for zero-copy sharing past the 16-byte `VTBARROW` header.
- `ch03:t03` — Generalize `VRE2` with `FLAG_ARROW_SHM_REF` (`VASR` descriptor in `vertebra_core::ipc`), carry `ArrowShmHandoff` through `PreparedRawBody`/`ShmBatchBytes`, pre-route `> 64 MiB` and drop `SHM_RESPONSE_LOCK` before `EPERM`/`ResponseTooLarge` fallback, add bounded streaming pump + `is_end_stream`/`size_hint` on `ShmChunkSource`, validate `payload_offset.checked_add(payload_len)` and `payload_len == 0` before `open_named`, add worker-side `RingPair` tests in `submit.rs` plus >100 MiB `Topology::Shm` tests, and sync `ADR-010`.

## Root Spec Issues

- **`vertebra-http` crate boundary (`ch03:t03`)**: `crates/vertebra-http/Cargo.toml` depends on `vertebra-core` and not `vertebra-db`, so the `FLAG_ARROW_SHM_REF` (`VASR`) descriptor codec lives in `crates/vertebra-core/src/ipc.rs` rather than `vertebra-db`.

## Open Questions

None.
