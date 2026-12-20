---
type: Task
id: "ch04:t02"
chapter_id: ch04-python-core-server-pipeline
title: "Optimize Serializers, Share CoW Bounded Cache, and Re-Export Native Utils"
description: "Add a shared CopyOnWriteBoundedCache helper, bind the default msgspec JSON Encoder directly on thread-local storage, skip get_pydantic_serializer for dict/list/Struct, remove dead JSONSerializer._encoder, and directly re-export native text/humanize functions."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/utils/_weak_cache.py
  - src/py/vertebra/utils/serializers/_schema.py
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/serializers/_msgpack.py
  - src/py/vertebra/utils/serializers/_zero_copy.py
  - src/py/vertebra/utils/serializers/pydantic.py
  - src/py/vertebra/utils/text.py
  - src/py/vertebra/utils/humanize.py
  - src/py/vertebra/_vertebra.pyi
  - src/py/tests/unit/utils/test_serializers.py
  - src/py/tests/unit/utils/test_text_and_humanize.py
  - src/py/tests/unit/utils/test_weak_cache.py
files:
  - src/py/vertebra/utils/_weak_cache.py
  - src/py/vertebra/utils/serializers/_schema.py
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/serializers/_msgpack.py
  - src/py/vertebra/utils/serializers/_zero_copy.py
  - src/py/vertebra/utils/serializers/pydantic.py
  - src/py/vertebra/utils/text.py
  - src/py/vertebra/utils/humanize.py
tests:
  - src/py/tests/unit/utils/test_serializers.py
  - src/py/tests/unit/utils/test_text_and_humanize.py
  - src/py/tests/unit/utils/test_weak_cache.py
estimated_loc: 460
plan_revision: 3
plan_commit: f9db7db3
commit: c1b23b00
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:56:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: py-weak-cache
    resource: repo:src/py/vertebra/utils/_weak_cache.py::WeakIdentityCache
    title: "Shared cache primitives in utils/_weak_cache.py"
  - id: py-schema-ser
    resource: repo:src/py/vertebra/utils/serializers/_schema.py::get_thread_json_encoder
    title: "Thread-local encoder pool"
  - id: py-json-ser
    resource: repo:src/py/vertebra/utils/serializers/_json.py::JSONSerializer
    title: "JSONSerializer hot paths and unused _encoder slot"
  - id: py-pydantic-ser
    resource: repo:src/py/vertebra/utils/serializers/pydantic.py::get_pydantic_serializer
    title: "Pydantic serializer lookup and TypeAdapter cache"
  - id: py-text
    resource: repo:src/py/vertebra/utils/text.py
    title: "Thin Python wrappers over vertebra._vertebra text helpers"
  - id: py-humanize
    resource: repo:src/py/vertebra/utils/humanize.py
    title: "Thin Python wrappers over vertebra._vertebra humanize helpers"
tags:
  - serializers
  - json
  - caching
  - performance
  - debloat
  - python
---

# Optimize Serializers, CoW Cache, and Native Utils

## Objective & Scope Boundary

Accelerate default JSON encoding by binding the default `msgspec.json.Encoder` directly on `_THREAD_ENCODER_POOL` and skipping `get_pydantic_serializer` on `dict`, `list`, and `msgspec.Struct` values[^ch-spec][^py-schema-ser][^py-json-ser]. Extract one shared lock-free `CopyOnWriteBoundedCache[K, V]` helper in `utils/_weak_cache.py` for typed decoders, Pydantic adapters, and downstream return-type classification (`ch04:t06`), remove dead `JSONSerializer._encoder`, and directly re-export signature-identical `_native_*` functions in `utils/text.py` and `utils/humanize.py` (`~450–580` LOC saved)[^py-weak-cache][^py-pydantic-ser][^py-text][^py-humanize].

Scope is strictly limited to `utils/_weak_cache.py`, `utils/serializers/{_schema,_json,_msgpack,_zero_copy,pydantic}.py`, `utils/{text,humanize}.py`, and their three unit test files. Preserve `ch01`'s thread-local safety for `encode_json_bytes_with_encoders` on Python `3.14t`/`3.15t`.

## Bounded Read Manifest

- `src/py/vertebra/utils/_weak_cache.py` — Existing `WeakIdentityCache` module where `CopyOnWriteBoundedCache` is added.
- `src/py/vertebra/utils/serializers/_schema.py` — `_ThreadEncoderPool` and `get_thread_json_encoder`.
- `src/py/vertebra/utils/serializers/_json.py` — `JSONSerializer`, `_typed_decoders`, `encode_bytes`, `encode_into`, and `encode_json_bytes_with_encoders`.
- `src/py/vertebra/utils/serializers/_msgpack.py` — Typed msgpack decoder CoW cache pattern.
- `src/py/vertebra/utils/serializers/_zero_copy.py` — Zero-copy JSON/MsgPack encode paths calling `get_pydantic_serializer`.
- `src/py/vertebra/utils/serializers/pydantic.py` — `get_pydantic_serializer` and `_TYPE_ADAPTER_CACHE`.
- `src/py/vertebra/utils/text.py`, `src/py/vertebra/utils/humanize.py`, and `src/py/vertebra/_vertebra.pyi::snake_case` / `src/py/vertebra/_vertebra.pyi::humanize` — Native function exports and wrapper parity.
- `src/py/tests/unit/utils/{test_serializers,test_text_and_humanize,test_weak_cache}.py` — Existing unit suites.

## Contracts & Edge Cases

- **`CopyOnWriteBoundedCache[K, V]` (`utils/_weak_cache.py`)**:
  - Exposes `get(key: K) -> V | None`, `set(key: K, value: V) -> V`, `get_or_compute(key: K, factory: Callable[[], V]) -> V`, `clear() -> None`, and `__len__() -> int`[^py-weak-cache].
  - Reads lock-free from `self._entries` (`dict[K, V]`); mutations acquire `self._lock`, clone the dict, evict the oldest key when `len(updated) >= self._maxsize`, insert `key`, and atomically swap `self._entries = updated`.
  - On unhashable `key` (`TypeError`), `get` returns `None` and `get_or_compute` returns `factory()` without caching.
- **Direct thread-local default JSON encoder (`_schema.py`, `_json.py`)**:
  - Store `default_json_encoder: msgspec.json.Encoder | None` directly as an attribute on `_ThreadEncoderPool(threading.local)` so default `JSONSerializer.encode_bytes` and `encode_into` resolve the thread-local encoder with one attribute load instead of constructing a 4-tuple dict key per encode[^py-schema-ser].
  - Remove dead `JSONSerializer._encoder` slot and allocation in `JSONSerializer.__init__`[^py-json-ser].
  - Keep custom encoders in `encode_json_bytes_with_encoders` strictly thread-local (preserving `ch01`'s 3.14t fix); use `CopyOnWriteBoundedCache` only for immutable thread-safe `Decoder` (`_json.py`, `_msgpack.py`) and Pydantic `TypeAdapter` (`pydantic.py`) caches.
- **Fast-path Pydantic check bypass (`_json.py`, `_zero_copy.py`, `pydantic.py`)**:
  - Guard `get_pydantic_serializer(data)` in `encode_bytes`, `encode_into`, `_normalize_json_bytes_value`, and `_zero_copy.py` (and inside `get_pydantic_serializer` itself) by rejecting `type(data) in _NON_PYDANTIC_FAST_TYPES` (`dict`, `list`, `str`, `int`, `float`, `bool`, `bytes`, `tuple`, `NoneType`) and `isinstance(data, msgspec.Struct)` before attribute lookup[^py-json-ser][^py-pydantic-ser].
  - Preserve full support for Pydantic `BaseModel`, Pydantic `@dataclass`, and custom `__get_pydantic_core_schema__` types.
- **Direct native re-exports (`utils/text.py`, `utils/humanize.py`)**:
  - Directly re-export all 14 matching functions in `utils/text.py` from `vertebra._vertebra` (`snake_case`, `camelize`, `pascalize`, `kebabize`, `slugify`, `quote_identifier`, `quote_backtick_identifier`, `quote_bracket_identifier`, `quote_dialect_identifier`, `split_qualified_identifier`, `normalize_identifier`, `validate_identifier`, `truncate_utf8_bytes`, `truncate`)[^py-text].
  - Directly re-export signature-identical functions in `utils/humanize.py` (`humanize`, `titleize`, `pluralize`, `singularize`, `ordinalize`), retaining thin Python validation wrappers only for `humanize_bytes` (`max(0, round(...))`), `parse_bytes` (int pass-through + negative guard), `parse_duration` (numeric + `math.isfinite` guard), and numeric coercion wrappers where `_vertebra.pyi` expects strict `float` (`humanize_duration`, `humanize_number`, `humanize_rate`) unless stub types already accept `int | float`[^py-humanize].

## Test Matrix

- **`CopyOnWriteBoundedCache`**: Single-thread eviction at `maxsize`, unhashable key passthrough, and multi-threaded concurrent reads/writes under `ThreadPoolExecutor` verifying zero `RuntimeError` or lost entries.
- **JSON encoding fast path**: Verify `encode_json_bytes` on `dict`, `list`, and `msgspec.Struct` bypasses `get_pydantic_serializer` (via spy/counter), produces identical UTF-8 output, and still serializes Pydantic models and nested Pydantic fields via `_normalize_json_bytes_value`.
- **Dead `_encoder` removal & thread-local isolation**: Verify `JSONSerializer` no longer holds `_encoder`, two threads obtain distinct default thread-local `Encoder` instances, and `encode_json_bytes_with_encoders` stays thread-safe under concurrent calls.
- **Native `text`/`humanize` re-export parity**: Verify `utils.text.__all__` and `utils.humanize.__all__` exports are unchanged, direct re-exports match `vertebra._vertebra` symbols identically, and negative/NaN edge cases in `humanize_bytes`/`parse_bytes`/`parse_duration` keep exact `ValueError` behavior.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/_weak_cache.py src/py/vertebra/utils/serializers src/py/vertebra/utils/text.py src/py/vertebra/utils/humanize.py src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/utils/test_text_and_humanize.py src/py/tests/unit/utils/test_weak_cache.py
uv run --no-sync mypy src/py/vertebra/utils/_weak_cache.py src/py/vertebra/utils/serializers src/py/vertebra/utils/text.py src/py/vertebra/utils/humanize.py
uv run --no-sync pytest src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/utils/test_text_and_humanize.py src/py/tests/unit/utils/test_weak_cache.py -q --tb=short
```

## Acceptance Criteria

- [ ] `CopyOnWriteBoundedCache` is exported from `utils/_weak_cache.py` and adopted in `_json.py`, `_msgpack.py`, and `pydantic.py`.
- [ ] Default `msgspec.json.Encoder` is bound directly on `_THREAD_ENCODER_POOL`, `JSONSerializer._encoder` is removed, and `dict`/`list`/`msgspec.Struct` skip `get_pydantic_serializer`.
- [ ] All 14 `utils/text.py` exports and signature-identical `utils/humanize.py` exports bind directly to `vertebra._vertebra` callables with zero typing or behavior regressions.
- [ ] All targeted `ruff`, `mypy`, and `pytest` checks pass.

[^ch-spec]: `../spec.md`
[^py-weak-cache]: `src/py/vertebra/utils/_weak_cache.py::WeakIdentityCache`
[^py-schema-ser]: `src/py/vertebra/utils/serializers/_schema.py::get_thread_json_encoder`
[^py-json-ser]: `src/py/vertebra/utils/serializers/_json.py::JSONSerializer`
[^py-pydantic-ser]: `src/py/vertebra/utils/serializers/pydantic.py::get_pydantic_serializer`
[^py-text]: `src/py/vertebra/utils/text.py`
[^py-humanize]: `src/py/vertebra/utils/humanize.py`
