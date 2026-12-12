---
type: Task
id: "perf-headroom:ch04:t07"
chapter_id: ch04-python-request-path
title: Default JSON encoding without intermediate frames
description: encode_json_bytes calls the default JSONSerializer's msgspec encoder directly when the default is exactly JSONSerializer with its original encode_bytes, and calls encode_bytes as today for a subclass instance, a replaced method, or after a reset of JSONSerializer._default.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t01"]
read_set:
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/tests/unit/utils/test_serializers.py
  - src/py/tests/unit/utils/test_utils_core.py
files:
  - src/py/vertebra/utils/serializers/_json.py
tests:
  - src/py/tests/unit/utils/test_serializers.py
estimated_loc: 110
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: encode
    resource: repo:src/py/vertebra/utils/serializers/_json.py::encode_json_bytes
    title: "Default JSON encoding entry point"
  - id: serializer
    resource: repo:src/py/vertebra/utils/serializers/_json.py::JSONSerializer
    title: "Default serializer singleton"
  - id: custom-encoder
    resource: repo:src/py/vertebra/utils/serializers/_json.py::_build_custom_encoder
    title: "Nested enc_hook built per call for unhashable type_encoders"
  - id: reset-test
    resource: repo:src/py/tests/unit/utils/test_utils_core.py::test_serializer_default_singleton_is_thread_safe
    title: "Existing test that resets the default"
  - id: finalize
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::prepare_native_flushed_response
    title: "Rust side already binds the encoder once"
tags: [json, serialization, performance]
---

# ch04:t07 — Default JSON Encoding Without Intermediate Frames

## Objective & Scope Boundary

Every Python-side JSON response encoded with the stock default serializer drops the `get_default_json_serializer`, `JSONSerializer.default`, and `encode_bytes` frames (R4.5) [^encode].
The direct call applies only when the active default is exactly a `JSONSerializer` and `JSONSerializer.encode_bytes` is the original function. A subclass instance set as the default, a replaced `encode_bytes`, and a reset of `JSONSerializer._default` [^reset-test] all reach `encode_bytes` as today.
The Rust response path already caches the encoder once and is out of scope [^finalize].

## Bounded Read Manifest

- `src/py/vertebra/utils/serializers/_json.py` — `JSONSerializer._default`, `JSONSerializer.default`, `JSONSerializer.encode_bytes`, `get_default_json_serializer`, `encode_json_bytes` [^serializer], and `_build_custom_encoder._enc_hook` [^custom-encoder].
- `src/py/tests/unit/utils/test_utils_core.py::test_serializer_default_singleton_is_thread_safe`.

## Contracts & Edge Cases

1. Annotation step, as the chapter spec defines it: drop `from __future__ import annotations` from `_json.py` and `test_serializers.py`. Quote the `ClassVar["JSONSerializer | None"]`, the `default()` return annotation, `TYPE_CHECKING`-only names (`Callable`, `Iterable`, `Mapping`), including in the module-level `_CUSTOM_ENCODERS` annotation, which is evaluated at import, and the annotations on `_build_custom_encoder._enc_hook`, which `encode_json_bytes_with_encoders` builds per call when `type_encoders` is unhashable. Then run Mypy on both files, the nested-annotation check with `CHECK_FILE=src/py/vertebra/utils/serializers/_json.py`, `pytest test_serializers.py`, and five runs of `serializers_msgpack_json` against its original-tree number before step 2. The nested-annotation check is the proof that `_enc_hook`'s annotations are quoted. `serializers_msgpack_json` never calls `_build_custom_encoder`, so its comparison guards only against a general regression from the edit.
2. After the class body, bind `_ENCODE_BYTES: Final = JSONSerializer.encode_bytes`.
3. `encode_json_bytes(data)`:

   ```python
   serializer = JSONSerializer._default
   if serializer is None:
       serializer = JSONSerializer.default()
   if type(serializer) is JSONSerializer and JSONSerializer.encode_bytes is _ENCODE_BYTES:
       return serializer._encoder.encode(data)
   return serializer.encode_bytes(data)
   ```

4. `get_default_json_serializer`, `JSONSerializer.default`, and `JSONSerializer.encode_bytes` keep their behaviour for other callers.
5. The output for any input equals `get_default_json_serializer().encode_bytes(data)`, including the exception type for unsupported values.
6. `encode_json_bytes` no longer looks up the module attribute `get_default_json_serializer`. Confirm with `rg -n "get_default_json_serializer" src/py/tests src/py/vertebra` that nothing patches that attribute to change what `encode_json_bytes` returns.

## Test Matrix

In `test_serializers.py`:

| Test | Assertion |
| --- | --- |
| Matches the serializer | For a `dict`, a `list`, a `msgspec.Struct`, and a `datetime`, output equals `JSONSerializer.default().encode_bytes(value)` |
| Follows a reset | With `monkeypatch.setattr(JSONSerializer, "_default", None)`, the call succeeds and `JSONSerializer._default` is a new `JSONSerializer` |
| Subclass instance as default | A subclass whose `encode_bytes` returns `b"sub"` set through `monkeypatch.setattr(JSONSerializer, "_default", Sub())`: `encode_json_bytes({})` returns `b"sub"` |
| Reset after a subclass default | Continuing that test, `monkeypatch.setattr(JSONSerializer, "_default", None)`: `encode_json_bytes({"a": 1})` returns `b'{"a":1}'` and the new default's type is `JSONSerializer` |
| Replaced method | `monkeypatch.setattr(JSONSerializer, "encode_bytes", lambda self, data: b"patched")`: `encode_json_bytes({})` returns `b"patched"` |
| Unsupported value | `encode_json_bytes(object())` raises the same exception type as `encode_bytes` |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/utils/serializers/_json.py src/py/tests/unit/utils/test_serializers.py
uv run --no-sync mypy src/py/vertebra/utils/serializers/_json.py src/py/tests/unit/utils/test_serializers.py
uv run --no-sync pytest src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/utils/test_utils_core.py -q --tb=short
```

Benchmark: cases `dispatch_compiled_batch` and `serializers_msgpack_json` with the chapter's measurement protocol. This is an `E` change, so the keep rule applies.

## Acceptance Criteria

- `_json.py` and `test_serializers.py` no longer carry `from __future__ import annotations`, and the nested-annotation check passes for `_json.py`.
- Every row passes.
- `dispatch_compiled_batch` improves by more than the spread, or the change is restored with the result recorded. The commit body records both cases.

[^encode]: repo:src/py/vertebra/utils/serializers/_json.py::encode_json_bytes
[^serializer]: repo:src/py/vertebra/utils/serializers/_json.py::JSONSerializer
[^custom-encoder]: repo:src/py/vertebra/utils/serializers/_json.py::_build_custom_encoder
[^reset-test]: repo:src/py/tests/unit/utils/test_utils_core.py::test_serializer_default_singleton_is_thread_safe
[^finalize]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::prepare_native_flushed_response
