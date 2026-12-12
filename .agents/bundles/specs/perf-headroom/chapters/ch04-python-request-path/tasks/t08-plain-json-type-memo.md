---
type: Task
id: "perf-headroom:ch04:t08"
chapter_id: ch04-python-request-path
title: Plain-JSON type memo on async and coerced submits
description: Add a capped, lock-guarded memo of types whose every instance the full special-return ladder sends as JSON, and use it in _await_async_item and _submit_coerced in place of the exact dict and list guard.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch04:t02", "perf-headroom:ch04:t06"]
read_set:
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/server/_fastpath_core.py
  - src/py/vertebra/framework/queues/background.py
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
files:
  - src/py/vertebra/server/_responses.py
tests:
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 250
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ladder
    resource: repo:src/py/vertebra/server/_responses.py::_dispatch_special_return
    title: "Full special-return ladder"
  - id: potential
    resource: repo:src/py/vertebra/server/_responses.py::_is_potential_special_return
    title: "Sync special-return predicate"
  - id: before-send
    resource: repo:src/py/vertebra/server/_responses.py::_runs_before_send
    title: "before_send applicability"
  - id: fastpath-core
    resource: repo:src/py/vertebra/server/_fastpath_core.py::serialize_fastpath_special_result
    title: "Struct to_fastpath_tuple serialization"
  - id: rust-classifier
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked
    title: "Rust NotSpecial classification"
  - id: struct-test
    resource: repo:src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py::test_drive_native_batch_struct_fastpath_and_direct_encoder
    title: "Existing Rust-path Struct test"
tags: [dispatch, json, msgspec, free-threading, performance]
---

# ch04:t08 — Plain-JSON Type Memo on Async and Coerced Submits

## Objective & Scope Boundary

A plain `msgspec.Struct` result on the async and coerced submit paths skips the special-return ladder after its type's first request (R4.4, R4.1).
This task adds the memo to `_responses.py` and uses it in `_await_async_item` and `_submit_coerced`. t09 adds it to the sync batch ladders in `_dispatch.py` and `worker.py`.

## Bounded Read Manifest

- `src/py/vertebra/server/_responses.py` — re-read `_dispatch_special_return` [^ladder], `_is_potential_special_return` [^potential], `_runs_before_send` [^before-send], `_is_background_response`, `_is_async_storage_response`, `_extract_streaming_response`, `_extract_unary_tuple_response`, and the guards t06 added.
- `src/py/vertebra/server/_fastpath_core.py::serialize_fastpath_special_result` [^fastpath-core].
- `src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked` — the Struct branch that returns `NotSpecial` [^rust-classifier].
- `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py::test_drive_native_batch_struct_fastpath_and_direct_encoder` [^struct-test].

## Symbol & Signature Contracts

Module-level state and helpers in `vertebra.server._responses`, as defined in the chapter spec:

```python
_JSON_TYPE_MEMO_CAP: Final = 256
_PLAIN_JSON_TYPES: Final[dict[type, None]] = {dict: None, list: None}
_JSON_TYPE_VERDICTS: Final[dict[type, bool]] = {dict: True, list: True}
_JSON_TYPE_MEMO_LOCK: Final = threading.Lock()

def _plain_json_type_verdict(tp: type) -> bool: ...
def _note_json_type(tp: type) -> None: ...
```

- `_plain_json_type_verdict(tp)` returns `True` for exact `dict` and `list`. For any other type it returns `True` only when all of these hold:
  - `issubclass(tp, msgspec.Struct)`;
  - `not issubclass(tp, _DIRECT_SUBMIT_TYPES)`;
  - `not issubclass(tp, AsyncIterable)`;
  - `getattr(tp, "to_fastpath_tuple", None) is None`;
  - the `BackgroundResponse` class from `sys.modules.get("vertebra.framework.queues.background")` is absent or not a base of `tp`.
- When the background module is not loaded, no `BackgroundResponse` subclass exists yet, so skipping that check is safe.
- The memo is full when `len(_JSON_TYPE_VERDICTS) >= _JSON_TYPE_MEMO_CAP`, with the starting `dict` and `list` entries counted, as the chapter spec defines it.
- `_note_json_type(tp)` runs as described in the chapter spec: unlocked early return for a known type or a full memo, verdict outside the lock, then a locked re-check and insert.
- `_await_async_item` replaces t06's `raw_type is dict or raw_type is list` with `type(raw) in _PLAIN_JSON_TYPES`. If t06 restored that guard, the memo check goes in the same place t06 specifies, with the same JSON branch.
- `_submit_coerced` makes the same replacement or addition.
- At the JSON tail of both functions, after the submit, `if isinstance(raw, msgspec.Struct): _note_json_type(type(raw))`.

## Edge Cases & Error Semantics

- Each verdict reads only the class. Every ladder branch a memo type could reach tests the class or an `isinstance` against a native type, so all instances of a memo type reach the JSON tail today.
- A Struct with a `status` or `status_code` field is still plain JSON: `_extract_streaming_response` excludes Structs from its attribute probe.
- A `dict` or `list` subclass is never admitted, so a `dict` subclass with `__aiter__` keeps streaming.
- A memo hit happens only after the `before_send` branch, which every memo type takes when a hook is set.
- The memo never evicts. When full, unseen types take the ladder each time and nothing is stored.
- Classes are assumed immutable after first use. Adding `to_fastpath_tuple` to an admitted class at runtime is unsupported.
- Free-threaded builds read the dicts without a lock. Inserts hold `_JSON_TYPE_MEMO_LOCK`, and nothing is removed, so a reader sees either no entry or a final one.
- An exception from the encoder after a memo hit reaches the same handler as today.

## Public-Seam Test Blueprint

In `test_hotpath_dispatch_and_freethreaded.py`, rebased on ch07:t03's state of the file. The annotation step drops `from __future__ import annotations` from it unless ch07 already did, quotes what Mypy then reports, and runs Mypy and the module before the new tests.

Every test that reads or fills the memo uses one fixture, `fresh_json_type_memo`, that builds `plain = {dict: None, list: None}` and `verdicts = {dict: True, list: True}` and sets them with `monkeypatch.setattr` on `vertebra.server._responses._PLAIN_JSON_TYPES` and `_JSON_TYPE_VERDICTS`. The memo is process-global, capped, and never evicts, so without the fixture a test's result would depend on which tests ran before it. The fixture covers every module that imports `_PLAIN_JSON_TYPES` by name: t09 adds `_dispatch` and `worker`, and t10 adds `_handler_spec`.

| Test | Assertion |
| --- | --- |
| Verdict matches the ladder on generated types | `random.Random(20261211)` builds 200 `msgspec.defstruct` types combining `to_fastpath_tuple`, `__aiter__`, `status`, `status_code`, `headers`, and `body` members, plus subclasses of `BackgroundResponse` and `StreamingStorageResponse`; for each instance whose verdict is `True`: `_is_potential_special_return` is `False`, `_runs_before_send` is `True`, and `_dispatch_special_return` returns `False` without calling submit |
| Verdict rejects the corpus | `False` for `BackgroundResponse`, its subclass, `StreamingStorageResponse`, the HTMX and Inertia response Structs, an `__aiter__` Struct, a `dict` subclass, `tuple`, `TopicSubscription`, `GrpcResponseStream`, an object with `status_code`, and a dataclass |
| Async Struct submit | With the fixture, through `dispatch_batch` with `submit=`, a plain Struct gives the same JSON bytes, status, and content type as before; after the first request the type is in `_PLAIN_JSON_TYPES` |
| `sync_to_thread` Struct submit | Same through `_submit_coerced` |
| Cap holds | With the fixture and `_JSON_TYPE_MEMO_CAP` patched to 4, six distinct plain Struct types are submitted in order: `len(_JSON_TYPE_VERDICTS) == 4` (`dict`, `list`, and the first two types), the last four types are absent from both dicts, and responses for all six stay correct |
| Concurrent admission | With the fixture and a cap of 32, eight threads behind a `threading.Barrier` call `_note_json_type` on 64 distinct Struct types: `len(_JSON_TYPE_VERDICTS) == 32` (`dict`, `list`, and 30 learned types), and each learned verdict equals `_plain_json_type_verdict` for its type |
| Rust path unchanged | `test_drive_native_batch_struct_fastpath_and_direct_encoder` passes unchanged |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/server/_responses.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync mypy src/py/vertebra/server/_responses.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_dispatch.py -q --tb=short
```

Benchmark: `dispatch_compiled_async_struct_batch` with the chapter's measurement protocol; the keep rule applies to it. `dispatch_compiled_async_batch` and `dispatch_compiled_thread_batch` run in the same interleaved protocol and must not be slower than their before medians by more than the spread.

## Acceptance Criteria

- The test module no longer carries `from __future__ import annotations`.
- Every row passes on a GIL build. The concurrent row also passes on 3.14t through the pull request's `full-ci` label.
- `dispatch_compiled_async_struct_batch` improves by more than the spread, or the memo is restored with the result recorded. The commit body records all three cases.

## Notes & Discoveries

- The Rust classifier and the sync predicate encode an `__aiter__` Struct as JSON, while the full ladder streams it. The verdict rejects such types, so the memo leaves that difference as it is.

[^ladder]: repo:src/py/vertebra/server/_responses.py::_dispatch_special_return
[^potential]: repo:src/py/vertebra/server/_responses.py::_is_potential_special_return
[^before-send]: repo:src/py/vertebra/server/_responses.py::_runs_before_send
[^fastpath-core]: repo:src/py/vertebra/server/_fastpath_core.py::serialize_fastpath_special_result
[^rust-classifier]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked
[^struct-test]: repo:src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py::test_drive_native_batch_struct_fastpath_and_direct_encoder
