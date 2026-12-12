---
type: Task
id: "perf-headroom:ch03:t01"
chapter_id: ch03-storage-local-fastpath
title: Pin local key containment behaviour
description: Add public-seam tests that pin how local stores treat parent segments, absolute keys, escaping and internal symlinks, symlink loops per Python version, a symlinked root, missing parents, and NUL bytes, all passing on today's code.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/storage/_store.py
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
files:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
tests:
  - src/py/tests/unit/storage/test_storage_core_and_ranges.py
estimated_loc: 150
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: store-base
    resource: repo:src/py/vertebra/storage/_store.py::_BaseObjectStore
    title: "_normalize_key, _resolve_local, and _key"
  - id: core-tests
    resource: repo:src/py/tests/unit/storage/test_storage_core_and_ranges.py
    title: "Storage core tests for local and memory stores"
tags: [storage, path-safety, tests]
---

# ch03:t01 — Pin Local Key Containment Behaviour

## Objective & Scope Boundary

Pin today's local-store key handling before ch03:t02 replaces `_resolve_local` (R3.2).[^store-base] Every test passes on the current code, unchanged. No source file changes.

## Bounded Read Manifest

- `src/py/vertebra/storage/_store.py` — `_BaseObjectStore._normalize_key`, `_BaseObjectStore._resolve_local`, `_BaseObjectStore._key`, and the local-root block of `_BaseObjectStore.__init__`.
- `src/py/tests/unit/storage/test_storage_core_and_ranges.py` — imports and the `asynchronous` parametrize pattern in `test_put_multipart_streams_parts`.[^core-tests]

## Contracts & Edge Cases

- Build stores with `SyncObjectStore(LocalConfig(root=...))`; for async cases use `.to_async()` on the sync store and `await` the call. No test here re-points a root link after open; ch03:t02 owns those tests, because their results change there.
- Compute expected paths from `os.path.realpath(root)`, because a temporary directory can sit under a symlink on some hosts.
- Assert exact text with `str(exc_info.value) == ...`, not a loose `match`, for every `ValueError` and `RuntimeError` this code raises.
- `..` never reaches `_resolve_local`: `_normalize_key` raises `ValueError("Invalid relative parent segment in storage key: <path>")` first.
- An absolute key loses its leading `/` in `_normalize_key` and lands under the root.
- The two symlink-loop tests use `@pytest.mark.skipif(sys.version_info >= (3, 13), ...)` and `@pytest.mark.skipif(sys.version_info < (3, 13), ...)`. Separate functions keep Mypy's unreachable check quiet under `python_version = "3.12"`.
- On 3.13+, only `get` is asserted for a loop. A `put` there replaces the loop link through the native staged rename, which is today's behaviour and outside this pin.

## Test Matrix

Add to `test_storage_core_and_ranges.py`, beside the other local-store tests:

| Test | Setup | Assertion | Python |
| --- | --- | --- | --- |
| `test_local_store_rejects_parent_segments_and_relocates_absolute_keys` | Empty root | `get("../outside.bin")` and `put("a/../../x.bin", b"x")` raise `ValueError` with the exact `Invalid relative parent segment in storage key: <key>` text; `put("/abs/key.bin", b"abs")` writes `<root>/abs/key.bin` and `get("abs/key.bin")` returns `b"abs"` | All |
| `test_local_store_rejects_symlinks_that_leave_the_root` | Parametrize `asynchronous` in `[False, True]`, `dangling` in `[False, True]`, `created_after_open` in `[False, True]`. `<root>/esc` links to `<tmp>/outside` or to the missing `<tmp>/outside/missing` | `get("esc/x.bin")` and `put("esc/new.bin", b"x")` raise `ValueError("Path traversal outside storage root rejected: <key>")`; nothing new exists under `<tmp>/outside` | All |
| `test_local_store_follows_symlinks_that_stay_inside_the_root` | `put("data.bin", b"inside")`, then relative link `<root>/alias.bin` to `data.bin` | `get("alias.bin") == b"inside"` | All |
| `test_local_store_symlink_loop_raises_resolve_error_on_python_312` | Links `<root>/la` to `<root>/lb` and back | For keys `la` and `la/x.bin`, `get` and `put` raise `RuntimeError` whose text equals `f"Symlink loop from {os.path.join(real_root, key)!r}"` | 3.12 only |
| `test_local_store_symlink_loop_reaches_native_read_on_python_313_plus` | Same links | `get("la")` raises `RuntimeError` whose text contains `symbolic links` and does not start with `Symlink loop from` | 3.13, 3.14, 3.15, 3.14t, 3.15t |
| `test_local_store_through_a_symlinked_root_reads_writes_and_rejects_escapes` | `<tmp>/real`, link `<tmp>/link` to it, store opened on `<tmp>/link`, then `<tmp>/real/esc` to `<tmp>/outside` | `put("a/b.bin", b"v")` writes `<tmp>/real/a/b.bin`; `get("a/b.bin") == b"v"`; `get("esc/x.bin")` raises the traversal `ValueError` | All |
| `test_local_store_put_creates_missing_parent_directories` | Empty root | `put("new/nested/dir/obj.bin", b"n")` succeeds and the file holds `b"n"` | All |
| `test_local_store_rejects_keys_with_nul_bytes` | Empty root | `get("bad\x00key")` raises `ValueError` whose text contains `embedded null character` | All |

The "All" column means 3.12, 3.13, 3.14, 3.15, 3.14t, and 3.15t. Local runs use ch01's 3.12 environment; the CI Python matrix runs the rest.

## Verification

Run from the worktree root, in ch01's release environment (chapter spec, Environment):

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/tests/unit/storage/test_storage_core_and_ranges.py
uv run --no-sync mypy src/py/tests/unit/storage/test_storage_core_and_ranges.py
uv run --no-sync pytest src/py/tests/unit/storage/test_storage_core_and_ranges.py -q --tb=short -k "local_store"
```

## Acceptance Criteria

- Every row passes on the unchanged `_store.py` under Python 3.12, and the 3.13+ loop test reports as skipped there.
- No source file outside the test module changes.

[^store-base]: repo:src/py/vertebra/storage/_store.py::_BaseObjectStore — `_normalize_key`, `_resolve_local`, and `_key`.
[^core-tests]: repo:src/py/tests/unit/storage/test_storage_core_and_ranges.py — local and memory store tests.
