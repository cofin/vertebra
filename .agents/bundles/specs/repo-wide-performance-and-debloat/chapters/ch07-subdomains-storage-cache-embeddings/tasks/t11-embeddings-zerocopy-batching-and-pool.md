---
type: Task
id: "ch07:t11"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Optimize embeddings zero-copy cache hits, 3.14t micro-batching, FastEmbedder lock, and pooled RemoteEmbedder"
description: "Avoid boxed float .to_list() round-trips on VectorView cache hits in Embedder.embed_many, enable 3.14t subprocess micro-batching with readline timeout, add FastEmbedder load lock, pool RemoteEmbedder HTTP via AsyncHttpClient, switch _google.py pending queue to deque, and trim -270 LOC."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch02:t07"
read_set:
  - src/py/vertebra/embeddings/_base.py
  - src/py/vertebra/embeddings/_local.py
  - src/py/vertebra/embeddings/_broker.py
  - src/py/vertebra/embeddings/_remote.py
  - src/py/vertebra/embeddings/_google.py
files:
  - src/py/vertebra/embeddings/_base.py
  - src/py/vertebra/embeddings/_local.py
  - src/py/vertebra/embeddings/_broker.py
  - src/py/vertebra/embeddings/_remote.py
  - src/py/vertebra/embeddings/_google.py
tests:
  - src/py/tests/unit/embeddings/test_vector_views.py
  - src/py/tests/unit/embeddings/test_embedding_broker.py
  - src/py/tests/unit/embeddings/test_google_embedders.py
  - src/py/tests/unit/embeddings/test_gcp_http_transport.py
estimated_loc: -270
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: emb-base
    resource: repo:src/py/vertebra/embeddings/_base.py::Embedder
    title: "Per-element .to_list() float boxing on VectorView cache hits in embed_many"
  - id: emb-local
    resource: repo:src/py/vertebra/embeddings/_local.py::FastEmbedder
    title: "Unlocked lazy TextEmbedding model load in FastEmbedder.build_backend"
  - id: emb-broker
    resource: repo:src/py/vertebra/embeddings/_broker.py::EmbeddingBroker
    title: "3.14t subprocess quarantine bypassing micro-batcher and untimed readline"
  - id: emb-remote
    resource: repo:src/py/vertebra/embeddings/_remote.py::RemoteEmbedder
    title: "Unpooled urllib.request.urlopen per RemoteEmbedder RPC"
  - id: emb-google
    resource: repo:src/py/vertebra/embeddings/_google.py::_LoopMicroBatchQueue
    title: "O(N^2) list.pop(idx) chunk popping in Google embedder micro-batcher"
tags:
  - embeddings
  - vectors
  - concurrency
  - http-client
  - performance
---

# ch07:t11 — Optimize embeddings zero-copy cache hits, 3.14t micro-batching, FastEmbedder lock, and pooled RemoteEmbedder

## Objective & Scope Boundary

Eliminate Python float-boxing on `VectorCache` hits, enable coalesced micro-batching and RPC timeouts on free-threaded `3.14t`/`3.15t` subprocess quarantine, protect `FastEmbedder` lazy model loading, pool `RemoteEmbedder` HTTP connections, fix O(N²) pending list pops in `_google.py`, and trim `-270` LOC across `embeddings/`.

- **Zero-copy `VectorView` cache-hit assembly (`_base.py`)**[^emb-base]:
  - Replace `[cached_hits[idx].to_list() for ...]` and `VectorBatchView.from_f32_rows(...)` in `Embedder.embed_many()` (both all-hit and partial-hit paths) with raw float32 buffer assembly: pre-allocate one contiguous `bytearray(count * dims * 4)`, copy each `VectorView` directly via `memoryview(vec).cast("B")` slice assignment (zero Python `float` object boxing), and construct the `VectorBatchView` directly via `VectorBatchView.from_flat_f32(memoryview(buf).cast("f"), ..., normalize=False)` (consuming the PEP 3118 `PyBuffer<f32>` fast path / `from_f32_bytes` exposed by `ch02:t07`).
- **3.14t subprocess micro-batching & timeout (`_broker.py`)**[^emb-broker]:
  - Route `submit_single()` through the normal per-loop coalescing `state.pending` queue even when `self.should_quarantine_subprocess()` is `True`, dispatching the coalesced token-budgeted batch inside `_drain_pending_once()` via `await self.submit_batch_in_subprocess(...)` instead of sending 1-text subprocess RPCs per query.
  - Add a configurable `subprocess_timeout_s: float = 60.0` field on `EmbeddingBrokerConfig` (with backward-compatible default) and wrap `proc.stdout.readline()` in `asyncio.wait_for(..., timeout=self._config.subprocess_timeout_s)` so a wedged sidecar is killed/reset and fails callers with `TimeoutError`/`RuntimeError` instead of hanging forever.
- **`FastEmbedder` thread-safe lazy model load (`_local.py`)**[^emb-local]:
  - Guard lazy `fe_mod.TextEmbedding(**call_kwargs)` initialization in `FastEmbedder.build_backend()` with a `threading.Lock` and double-checked load so concurrent threads never load duplicate ONNX models.
- **Pooled `RemoteEmbedder` HTTP transport (`_remote.py`)**[^emb-remote]:
  - Replace unpooled `urllib.request` in `RemoteEmbedder._default_http_transport` with a lazily created instance-level pooled `AsyncHttpClient` (`vertebra._vertebra`), honoring loopback no-proxy semantics (`trust_env=False` for loopback hosts) and providing `aclose()` / `close()` cleanup while keeping custom `transport=` injection unchanged.
- **`deque`-backed pending micro-batch chunks (`_google.py`)**[^emb-google]:
  - Replace `queue.pending: list[_PendingMicroBatchItem]` + `queue.pending.pop(idx)` in `_LoopMicroBatchQueue` / `_pop_pending_chunk()` with a `collections.deque` (or per-task `deque` buckets / single-pass partition) eliminating O(N²) list shifting under high concurrency.
- **Non-breaking cleanup (`~-270` LOC)**: Deduplicate repeated Google/Vertex/Gemini request/auth/batch helpers and common embedder validation code across the 5 files.

Out of scope: Rust `VectorCache`/`VectorBatchView` (`ch01`/`ch02`, with explicit `"ch02:t07"` dependency for `VectorBatchView::from_flat_f32` PEP 3118 `PyBuffer<f32>` / `from_f32_bytes`), `embeddings/_models.py`, and `embeddings/_pushdown.py`.

## Bounded Read Manifest

- `src/py/vertebra/embeddings/_base.py`
- `src/py/vertebra/embeddings/_local.py`
- `src/py/vertebra/embeddings/_broker.py`
- `src/py/vertebra/embeddings/_remote.py`
- `src/py/vertebra/embeddings/_google.py`

## Contracts & Edge Cases

- **Mixed cache-hit/miss dimension consistency**: All `VectorView` items assembled in `embed_many()` share `dims = first_vec.dimensions`; validate consistent `nbytes == dims * 4` and `dtype == "float32"` before raw byte copy, falling back safely if a custom test stub returns a non-float32 vector.
- **Subprocess quarantine micro-batch error propagation**: When a coalesced batch sent to `submit_batch_in_subprocess()` fails or times out, every `Future` in that batch receives the exception and the sidecar subprocess is reset and SHM segments unlinked cleanly.
- **`EmbeddingBrokerConfig` backward compatibility**: New `subprocess_timeout_s: float = 60.0` field has a default value so existing positional/keyword callers are unaffected; validate `subprocess_timeout_s > 0`.
- **Google embedder task ordering**: Switching `_LoopMicroBatchQueue.pending` to `deque` / per-task deques preserves FIFO order within each `task` type and respects `_max_batch_size` and token budgets.
- **`RemoteEmbedder` 401 refresh retry**: Pooled `AsyncHttpClient` preserves exact 401 ID-token invalidation and single retry behavior plus custom `transport=` override compatibility.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Zero-copy `embed_many` cache hits | All-hit and 50/50 hit-miss batch with `VectorCache`; assert `.to_list()` not called on cached `VectorView` | Returned `VectorBatchView` matches exact float32 values and dimensions without `.to_list()` boxing |
| 3.14t subprocess micro-batching | Force `should_quarantine_subprocess() -> True`, fire 8 concurrent `submit_single()` calls | Coalesced into 1–2 `submit_batch_in_subprocess()` calls instead of 8 single-item RPCs |
| Subprocess `readline()` timeout | Sidecar sleeps beyond `subprocess_timeout_s=0.1` | Raises timeout error, kills and resets sidecar, unlinks SHM segment, subsequent call succeeds |
| `FastEmbedder` concurrent lazy load | 8 threads invoke `build_backend(...)` callable simultaneously with mocked `TextEmbedding` | `TextEmbedding` constructor called exactly once |
| Pooled `RemoteEmbedder` & `_google.py` deque | Multiple `RemoteEmbedder` calls reuse `AsyncHttpClient`; 500 mixed-task items in `_google.py` | Connection reused across RPCs; O(N) chunk drain preserves per-task FIFO order |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/embeddings/_base.py src/py/vertebra/embeddings/_local.py src/py/vertebra/embeddings/_broker.py src/py/vertebra/embeddings/_remote.py src/py/vertebra/embeddings/_google.py
uv run --no-sync mypy src/py/vertebra/embeddings/_base.py src/py/vertebra/embeddings/_local.py src/py/vertebra/embeddings/_broker.py src/py/vertebra/embeddings/_remote.py src/py/vertebra/embeddings/_google.py
uv run --no-sync pytest src/py/tests/unit/embeddings/test_vector_views.py src/py/tests/unit/embeddings/test_embedding_broker.py src/py/tests/unit/embeddings/test_google_embedders.py src/py/tests/unit/embeddings/test_gcp_http_transport.py -q --tb=short
```

## Acceptance Criteria

- [ ] `Embedder.embed_many()` assembles `VectorCache` hits via `memoryview` byte buffers without calling `.to_list()` on cached `VectorView`s.
- [ ] `EmbeddingBroker` coalesces `submit_single()` into micro-batches under 3.14t subprocess quarantine and enforces `subprocess_timeout_s` on `readline()`.
- [ ] `FastEmbedder.build_backend()` serializes first-use model loading under `threading.Lock`.
- [ ] `RemoteEmbedder` pools HTTP via `AsyncHttpClient` and `_google.py` replaces O(N²) `list.pop(idx)` with `deque` chunking.
- [ ] Net LOC drops by ~`-270` lines and Ruff, Mypy, and all 4 embedding test suites pass.

[^emb-base]: `repo:src/py/vertebra/embeddings/_base.py::Embedder`
[^emb-local]: `repo:src/py/vertebra/embeddings/_local.py::FastEmbedder`
[^emb-broker]: `repo:src/py/vertebra/embeddings/_broker.py::EmbeddingBroker`
[^emb-remote]: `repo:src/py/vertebra/embeddings/_remote.py::RemoteEmbedder`
[^emb-google]: `repo:src/py/vertebra/embeddings/_google.py::_LoopMicroBatchQueue`
