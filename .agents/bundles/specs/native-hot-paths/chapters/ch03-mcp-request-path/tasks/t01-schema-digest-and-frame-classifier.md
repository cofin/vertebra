---
type: Task
id: native-hot-paths:ch03:t01
chapter_id: ch03-mcp-request-path
title: Maintain the combined digest on put and skip-parse frames
description: Keep the combined schema digest current in SchemaDigestCache.put, rewrite classify_jsonrpc_frame to skip unread values, and align the Python twin and docstrings.
status: draft
state: completed
priority: high
verification_strategy: tdd
worksheet_format: full
depends_on: []
read_set:
  - src/rs/vertebra-py/src/agent.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/agent/core/schema.py
  - src/py/vertebra/extensions/litestar/mcp/accelerator.py
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
files:
  - src/rs/vertebra-py/src/agent.rs
  - src/py/vertebra/agent/core/schema.py
  - src/py/vertebra/extensions/litestar/mcp/accelerator.py
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/rs/vertebra-py/src/agent.rs
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py
estimated_loc: 220
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 4 and correctness notes
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Sections 2.2 and 2.3
tags: [rust-boundary, mcp, etag, jsonrpc]
---
# t01 — Maintain the combined digest on put and skip-parse frames

## Objective & Scope Boundary

`SchemaDigestCache.combined_etag` returns a stored string instead of walking every entry. `classify_jsonrpc_frame` stops building a JSON value tree. The Python class in `agent/core/schema.py` returns the same digest as Rust. [^research]

Out of scope: where `MCPCore` calls `registry.etag()` (t09), and the dead `_native_classify_jsonrpc_frame` variable (t12).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/agent.rs` — whole file; reuse `fnv1a_64`, `FNV_OFFSET_BASIS`, `FNV_PRIME`, and the `FRAME_KIND_*` constants.
- `src/rs/vertebra-py/src/lib.rs` — registration of the `SchemaDigestCache` class and the `classify_jsonrpc_frame` function; no change expected.
- `src/py/vertebra/agent/core/schema.py` — `_PySchemaDigestCache`.
- `src/py/vertebra/_vertebra.pyi` — `classify_jsonrpc_frame` and `SchemaDigestCache` entries.
- `src/py/vertebra/extensions/litestar/mcp/accelerator.py` — docstrings.

## Symbol & Signature Contracts

Follow chapter spec sections 2.2 and 2.3 exactly. [^chapter-spec]

Rust, `src/rs/vertebra-py/src/agent.rs`:

```rust
struct DigestState {
    entries: BTreeMap<String, CachedSchemaEntry>,
    combined: u64,
    etag: String,
}

#[pyclass(name = "SchemaDigestCache", frozen, immutable_type)]
pub struct SchemaDigestCache { inner: RwLock<DigestState> }

fn contribution(key: &str, digest: u64) -> u64;
```

- `put(&self, key: &str, json_bytes: &[u8]) -> (u64, String)`: hash the bytes before taking the write lock. Under the lock, subtract the old contribution when the key exists, insert, add the new contribution with `wrapping_add`, and rebuild `etag`.
- `combined_etag(&self) -> String`: take the read lock and clone `etag`.
- `get_etag`, `get_bytes`, `compute_schema_digest`, and `new` keep their signatures.
- `classify_jsonrpc_frame(py, payload: &[u8]) -> PyResult<(u8, Option<String>, Option<String>)>`: deserialize into a private probe type with a hand-written `serde` visitor that implements `visit_map`. Read `method` as `Cow<str>`, read `id` through a visitor that accepts string, integer, float, and unit, and consume every other value with `IgnoredAny`. Track `result` and `error` as booleans set on key presence, including a `null` value.
- Add `const DETACH_MIN_BYTES: usize = 64 * 1024`. At or above it, run the parse inside `py.detach`; the borrowed `&[u8]` is immutable `bytes`.

Stub, `src/py/vertebra/_vertebra.pyi`: signatures do not change. Confirm with `make stubtest`. Edit the stub only if stubtest reports drift.

Python, `src/py/vertebra/agent/core/schema.py`: `_PySchemaDigestCache` stores `_combined: int` and `_etag: str`, updates both in `put` with the same formula masked to 64 bits, and returns `_etag` from `combined_etag`.

Python, `accelerator.py`: the class docstring reads "Classifies incoming JSON-RPC frames with the Rust runtime, reading only the envelope fields." The `classify` docstring drops the claim of no allocation.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Empty cache | `"W/0000000000000000"` |
| Same key put twice with equal bytes | Digest unchanged |
| Key replaced with new bytes | Old contribution removed, new one added |
| Entries added in any order | Same combined digest |
| Poisoned lock | Keep the current `unwrap` behavior |
| Frame rows | The table in chapter spec section 2.3 |
| 1 MiB `params` | Classified without allocating for `params`; parsed detached |

## Public-Seam Test Blueprint

Rust unit tests in a `#[cfg(test)] mod tests` block in `agent.rs`, for functions that need no interpreter:

- `contribution` is stable for a fixed key and digest.
- The combined value is equal for two insertion orders of three keys.
- Replacing a key yields the value of a fresh state holding only the final entries.

Python, `test_core_and_observability.py`, extending `test_rust_agent_ffi_classifier_schema_cache_and_async_logger`:

- Native and Python caches fed the same three entries return equal `combined_etag()`.
- Insertion order does not change the ETag; replacing an entry changes it; restoring the bytes restores it.
- Classifier rows from section 2.3, including `id: null`, a `null` result, a composite id, a duplicate `method`, trailing bytes, and a 100 KiB `params` string.

Python, `test_litestar_ecosystem_mcp.py`: `JSONRPCFrameAccelerator.is_call`, `is_notification`, and `is_batch` keep their results for valid frames.

## Verification

Run `make dev` after the Rust edit and before any Python test.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py agent::
make dev-ext EXT=core
make stubtest
make lint-rs
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py -q
```

## Acceptance Criteria

- `combined_etag()` time does not grow with entry count. Measure before and after with 2000 entries and record both numbers here:

```bash
uv run --no-sync python -c "import timeit; from vertebra._vertebra import SchemaDigestCache as C; c=C(); [c.put(f'tool:{i}', b'{}'*40) for i in range(2000)]; print(timeit.timeit(c.combined_etag, number=20000)/20000*1e6, 'us')"
```

- `classify_jsonrpc_frame` on a 20 KB `tools/call` frame is faster than before; record both numbers with the same `timeit` pattern.
- Native and Python digests match in the public test.
- `make stubtest` passes with no stub drift.
- No inline `#` comments in Python; Google-style docstrings; PEP 604 types.

## Notes & Discoveries

- The ETag text keeps its current shape, `"W/<hex>"` inside one pair of quotes. `MCPCore._match_etag` normalizes both forms.
- ETag values change once with this task. They are opaque validators.
- The classifier contract needs `serde::de::{Visitor, MapAccess, IgnoredAny}`. `src/rs/vertebra-py/Cargo.toml` depends on `serde_json` only, `serde_json` does not re-export `serde`, and neither `vertebra-core` nor `vertebra-db` re-exports it. The task needs `serde = { workspace = true }` in `src/rs/vertebra-py/Cargo.toml` (and the matching `Cargo.lock` line), which `files:` does not list.
- `src/rs/vertebra-py/Cargo.toml` carries `serde = { workspace = true }`; cargo added the matching `Cargo.lock` line.
- A `method` value that is not a string raises `ValueError`. A float `id` renders through `serde_json::Number::from_f64`, so `1.0` stays `"1.0"`.
- The Python tests reach the pure-Python cache as `schema_mod._PySchemaDigestCache`, because the public `SchemaDigestCache` name resolves to the native class when the extension is built.
- Done: Rust digest state and skip-parse classifier with six unit tests, Python twin, accelerator docstrings, Python tests. Verified: `cargo test -p vertebra-py agent::` 6 passed; `make dev-ext EXT=core` exit 0 at 21:57 CST 2026-11-28; `ruff check` and `ruff format --check` clean on the four Python files; the two pytest files 174 passed.

- Verified 2026-11-28 22:07–22:30 CST: `uv run --no-sync python -m mypy.stubtest vertebra._vertebra` reports no issues, so the stub is unchanged; `cargo clippy -p vertebra-py --all-targets` finishes with no warning; mypy and pyright clean on `schema.py` and `accelerator.py`; `cargo test -p vertebra-py agent::` 6 passed. The extension built at 21:57 already holds the change, so `make dev-ext EXT=core` was not run again.
- Release measurement (release `_vertebra`, macOS arm64 M1 Max, CPython 3.12.13, 2026-11-29, load average 1.9 to 2.5, no other work running; minimum of 15 repeats of 2,000 calls; before is the `dd43135e` worktree with its own release `_vertebra`, after the current tree, same 21.5 KiB `tools/call` frame for both): `combined_etag()` at 2,000 entries 23.69 µs before and 0.051 to 0.052 µs after; `classify_jsonrpc_frame` 74.99 µs before and 19.07 to 19.08 µs after (3.9 times faster).
- `test_core_and_observability.py` narrows the optional extension with `assert _vertebra is not None` in the native tests, and imports `ECAlgorithm` and `RSAAlgorithm` from `jwt.algorithms`, which clears the mypy and pyright errors in that file.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 4 and correctness notes.
[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2 and 2.3.
