---
type: Task
id: "ch02:t02"
chapter_id: ch02-xdist-isolation-and-runners
title: "Audit and uniquify POSIX SHM test segment names"
description: "Route hardcoded and ad-hoc real POSIX SHM allocations in unit tests through unique_shm_name tracked by xdist worker teardown."
status: stable
state: completed
priority: medium
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/tests/conftest.py
  - src/py/tests/unit/shm_test_support.py
  - src/py/tests/unit/test_conftest_shm_cleanup.py
  - src/py/tests/unit/embeddings/test_vector_views.py
  - src/py/tests/unit/embeddings/test_embedding_broker.py
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/db/test_registry.py
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
  - src/py/tests/unit/server/test_zero_copy_buffer.py
files:
  - src/py/tests/conftest.py
  - src/py/tests/unit/shm_test_support.py
  - src/py/tests/unit/embeddings/test_vector_views.py
  - src/py/tests/unit/embeddings/test_embedding_broker.py
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/db/test_registry.py
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
  - src/py/tests/unit/server/test_zero_copy_buffer.py
tests:
  - src/py/tests/unit/test_conftest_shm_cleanup.py
estimated_loc: 160
plan_revision: 3
plan_commit: f9db7db3
commit: dca7026f
last_verified_at: "2026-12-20T01:12:30Z"
last_verified_commit: dca7026f
verification_evidence: "ruff check/format, pytest -n 2 358 passed, static SHM AST audit clean across src/py/tests/"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: root-conftest
    resource: repo:src/py/tests/conftest.py
    title: "Root xdist _issued_shm_names teardown sweep"
  - id: shm-support
    resource: repo:src/py/tests/unit/shm_test_support.py
    title: "Shared unique_shm_name generator for tests"
  - id: vector-views
    resource: repo:src/py/tests/unit/embeddings/test_vector_views.py
    title: "Embeddings vector view tests with hardcoded SHM segment name"
  - id: db-arrow
    resource: repo:src/py/tests/unit/db/test_arrow.py
    title: "Arrow SHM cursor tests with ad-hoc segment names"
tags:
  - pytest
  - xdist
  - shm
  - isolation
---

# ch02:t02 — Audit and uniquify POSIX SHM test segment names

## Objective & Scope Boundary

Ensure every test allocating a real POSIX shared-memory segment under `pytest -n auto` obtains a unique name from `unique_shm_name()` registered in root `src/py/tests/conftest.py::_issued_shm_names` and swept by `_cleanup_shm` / `_post_test_patterns`[^root-conftest]. Eliminate hardcoded `"/vtb-test-vec-slab-t02"` (`src/py/tests/unit/embeddings/test_vector_views.py::test_shm_named_vector_batch_roundtrip`)[^vector-views] and ad-hoc raw `/vtb-*` allocations across `test_arrow.py`[^db-arrow], `test_registry.py`, `test_embedding_broker.py`, `test_shm_broker.py`, and `test_zero_copy_buffer.py`.

Out of scope: `src/py/tests/unit/test_freethreaded_gil.py` (already embeds PID + UUID; frozen for sibling PR rebase) and pure protocol/mock strings in `test_stream.py` / `test_arrow_streams.py` that never touch `/dev/shm`.

## Bounded Read Manifest

- `src/py/tests/conftest.py` — inspect `_post_test_patterns`, `_sweep_shm`, `_issued_shm_names`, and `_cleanup_shm`[^root-conftest].
- `src/py/tests/unit/shm_test_support.py` — inspect `unique_shm_name` format (`<= 31` bytes `PSHMNAMLEN`) and `unlink_shm` helper[^shm-support].
- `src/py/tests/unit/test_conftest_shm_cleanup.py` — extend the canonical conftest SHM cleanup suite (satisfying `TEST-02`).
- `src/py/tests/unit/embeddings/test_vector_views.py`, `test_embedding_broker.py`, `src/py/tests/unit/db/test_arrow.py`, `test_registry.py`, `src/py/tests/unit/extensions/broker/test_shm_broker.py`, `src/py/tests/unit/server/test_zero_copy_buffer.py` — locate all real SHM segment names[^vector-views][^db-arrow].

## Contracts & Edge Cases

- **Leading-slash normalization in `_post_test_patterns`**: Update `src/py/tests/conftest.py::_post_test_patterns` to strip leading `'/'` (`glob.escape(name.lstrip("/"))`) before building `f"{glob.escape(name.lstrip('/'))}*"` so Linux `Path("/dev/shm").glob(...)` never raises `NotImplementedError` for POSIX names starting with `/vtb-...`[^root-conftest].
- **`ContextVar` tracking bridge & non-`/dev/shm` cleanup**:
  - In `src/py/tests/unit/shm_test_support.py`[^shm-support], define `_SHM_NAME_SINK: ContextVar[list[str] | None] = ContextVar("_shm_name_sink", default=None)` with `bind_shm_name_sink(sink: list[str]) -> Token[list[str] | None]` and `reset_shm_name_sink(token: Token[list[str] | None]) -> None`. Inside `unique_shm_name(tag)`, append `name` to the active sink when `_SHM_NAME_SINK.get()` is not `None`.
  - In `src/py/tests/conftest.py::_cleanup_shm(_issued_shm_names)`[^root-conftest], bind `_issued_shm_names` via `bind_shm_name_sink(_issued_shm_names)` before `yield`, reset the token in `finally`, sweep `/dev/shm` via `_sweep_shm(_SHM_ROOT, _post_test_patterns(_issued_shm_names, is_worker=_is_xdist_worker()))`, and on non-`/dev/shm` platforms (when `not _SHM_ROOT.is_dir()`, e.g., macOS kernel SHM namespace) invoke `unlink_shm(name)` (suppressing `OSError`) for every name in `_issued_shm_names`.
- **macOS POSIX length bound**: Reconcile and preserve `unique_shm_name(tag)`'s `<= 31` byte cap (`len(name.encode()) <= 31`, matching macOS `PSHMNAMLEN` and `src/py/tests/unit/shm_test_support.py::unique_shm_name`).
- **Targeted conversions**:
  - `test_vector_views.py`: replace `"/vtb-test-vec-slab-t02"` in `test_shm_named_vector_batch_roundtrip` with `unique_shm_name("vec")`.
  - `test_arrow.py`: replace raw `f"/vtb-test-pep3118-..."`, `f"/vtb-test-wrap-..."`, `f"/vtb-cap-test-..."`, `f"/vtb-{os.getpid()}-..."`, and `"/vtb-strided"` with `unique_shm_name(...)`.
  - `test_registry.py`, `test_embedding_broker.py`, `test_shm_broker.py`, `test_zero_copy_buffer.py`: replace ad-hoc `f"/vtb-..."` allocation names with `unique_shm_name(...)` while preserving assertions on prefix behavior where production code generates the name (`src/py/tests/unit/db/test_registry.py::test_first_process_creates_a_named_segment_and_exports_its_name` checks production-generated names and stays intact).

## Test Matrix

Extend canonical `src/py/tests/unit/test_conftest_shm_cleanup.py` covering:

| Scenario | Input / Setup | Expected Outcome |
|---|---|---|
| Leading-slash sweep parity | `_sweep_shm(tmp_path, _post_test_patterns(["/vtb-vec-abcdef123456"], is_worker=True))` with `tmp_path / "vtb-vec-abcdef123456"` present | Removes the segment (`removed == 1`) without raising `NotImplementedError` |
| Length and uniqueness | 50 rapid calls to `unique_shm_name("shorttag")` plus over-length tag negative path | All distinct, start with `/vtb-`, byte length `<= 31`; tags exceeding 31 bytes raise `ValueError` |
| `ContextVar` sink & non-`/dev/shm` fallback | Bind `_issued_shm_names` via `bind_shm_name_sink`, call `unique_shm_name("vec")`, simulate missing `_SHM_ROOT` | Name recorded in `_issued_shm_names` and unlinked via `unlink_shm` fallback on teardown |
| Static AST audit | Scan `src/py/tests/` for real SHM creation calls (`create_named`, `open_or_create_named`, `write_ipc_to_shm`, `BrokerConfig(shm_name=...)`) | Zero hardcoded constant `"/vtb-..."` literals passed to real SHM creators |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/unit/shm_test_support.py src/py/tests/unit/test_conftest_shm_cleanup.py src/py/tests/unit/embeddings/test_vector_views.py src/py/tests/unit/db/test_arrow.py && uv run --no-sync pytest src/py/tests/unit/test_conftest_shm_cleanup.py src/py/tests/unit/embeddings/test_vector_views.py src/py/tests/unit/db/test_arrow.py src/py/tests/unit/db/test_registry.py src/py/tests/unit/extensions/broker/test_shm_broker.py src/py/tests/unit/server/test_zero_copy_buffer.py -n 2 -q --tb=short
```

## Acceptance Criteria

- [ ] `_post_test_patterns` strips leading `'/'` before `glob.escape` and `_sweep_shm(tmp_path, _post_test_patterns(['/vtb-vec-abcdef123456'], is_worker=True))` removes the segment without raising.
- [ ] `unique_shm_name()` enforces the `<= 31` byte cap and registers every issued name in `_issued_shm_names` via the `ContextVar` sink, with `unlink_shm` fallback when `/dev/shm` is unavailable.
- [ ] Hardcoded `"/vtb-test-vec-slab-t02"` and all ad-hoc real SHM allocation names in the 6 target unit files use `unique_shm_name(...)`.
- [ ] `test_conftest_shm_cleanup.py` and all touched unit test files pass under `-n 2` without leaking `/dev/shm` entries.

[^root-conftest]: `src/py/tests/conftest.py`
[^shm-support]: `src/py/tests/unit/shm_test_support.py`
[^vector-views]: `src/py/tests/unit/embeddings/test_vector_views.py`
[^db-arrow]: `src/py/tests/unit/db/test_arrow.py`
