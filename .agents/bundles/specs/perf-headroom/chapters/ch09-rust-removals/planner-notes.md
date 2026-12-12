# ch09-rust-removals Planner Notes

## Files Written

- `spec.md`
- `tasks/t01-compressed-batch-coverage.md`
- `tasks/t02-bridge-tests-inprocess.md`
- `tasks/t03-bridge-slab-writer.md`
- `tasks/t04-bridge-init-signature.md`
- `tasks/t05-transport-pool-and-arena.md`
- `tasks/t06-transport-data-slab.md`
- `tasks/t07-core-uncalled-methods.md`
- `tasks/t08-http-compression-twin.md`
- `tasks/t09-http-zero-caller-items.md`
- `tasks/t10-http-router-twins.md`
- `tasks/t11-http-correlation-twins.md`
- `tasks/t12-http-reader-twins.md`
- `tasks/t13-http-buffered-twin.md`
- `tasks/t14-build-manifest-cleanup.md`
- `tasks/t15-py-stream-file-chunks.md`
- `tasks/t16-py-uuid-wrappers.md`
- `tasks/t17-py-db-codec-wrappers.md`
- `tasks/t18-py-submit-results.md`
- `tasks/t19-knowledge-ipc-and-ffi.md`
- `tasks/t20-knowledge-http.md`

## Task Summaries

| Task | Summary | Depends on | Lines |
| --- | --- | --- | --- |
| t01 | Add a compressed-batch snapshot test, then remove the bridge codec passthrough. | none | 225 |
| t02 | Port bridge tests to `submit_inprocess_batch`; delete writer-only tests. | t01 | 245 |
| t03 | Remove the slab writer and its fields; measure startup memory. | t02 | 175 |
| t04 | `init(max_workers)` at every call site; `init_transport` sizing keywords test. | t03 | 75 |
| t05 | Remove `BufferPool`, the pooled backing, `TransportArena`, `ArenaFull`. | t03 | 245 |
| t06 | Remove `DataSlab` and `SlabFull`. | t05 | 155 |
| t07 | Remove four uncalled core methods and the SPSC snapshot backing. | t04, t06 | 90 |
| t08 | One compression implementation in `vertebra-http`. | none | 90 |
| t09 | Remove zero-caller `vertebra-http` items, the anchor line, and `benches/support/mod.rs`. | none | 205 |
| t10 | Port router tests to `resolve_method`; remove `lookup`, `lookup_method`, `RouterError`. | t09 | 140 |
| t11 | Port correlation tests to the take methods; remove three wrappers. | t04 | 110 |
| t12 | Port eight reader callers to `ResponseReaderRegistry`; remove four wrappers. | t04, t10, t11 | 100 |
| t13 | Port `handle_buffered` callers; remove it. | t07 | 120 |
| t14 | Remove `tokio-test` and `[profile.ci]`. | none | 30 |
| t15 | Remove `stream_file_chunks` and `FileRangeError`. | none | 75 |
| t16 | Remove three UUID string wrappers and two core functions. | t15 | 60 |
| t17 | Remove two database codec wrappers. | t16 | 40 |
| t18 | Remove `submit_results` and `submit_batch_raw_inner`. | t04, t17 | 80 |
| t19 | Rewrite IPC, FFI, hot-path, domain index, product, and RT-11 text. | t01, t03–t07, t15, t18 | 45 |
| t20 | Rewrite HTTP knowledge text. | t08–t13 | 35 |

Lead checks that changed the plan:

- `synthetic_webtransport_pair` is registered as `_synthetic_webtransport_pair` and read by `test_webtransport.py` through `vars(_native)`. It stays.
- `try_recv_responses` drains the fallback channel in kept integration tests. It stays.
- The core `compression` feature also gates decoding of flagged shared-memory batches and the `codec` bench, so it stays (R9.2).
- `ShmSlotHolder` has no `Drop`; its `MpmcSlotView` and `SlotView` members release their slots.
- `BatchBufferPool`, named in RT-11, does not exist in the code.
- The review's `knowledge/architecture/http/server-and-dispatch.md` and `knowledge/architecture/ipc/transport-and-rings.md` paths are `knowledge/domains/http/...` and `knowledge/domains/ipc/...`.

## Root Spec Issues

- Root section 3 lacks two files this chapter edits in t19: `knowledge/domains/index.md` and `.agents/skills/review-core/references/checklist.md` (RT-11; the root row lists ch11 only, for PERF-09).
- Removing `SseEvent::encode_into` touches `sse.rs` while root Non-Goals exclude SSE internals; the item has no caller.

## Open Questions

None.
