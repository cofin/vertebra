---
type: Task
id: "ch06-performance-optimizations:t03"
chapter_id: ch06-performance-optimizations
title: "Switch serializer typed-decoder caches to lock-free snapshots and cache custom JSON encoders"
description: "Eliminate per-hit lock contention in JSONSerializer and MsgPackSerializer typed decoders using copy-on-write snapshot dicts and cache custom msgspec.json.Encoder instances in encode_json_bytes_with_encoders."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/utils/serializers/_json.py:35-160"
  - "src/py/vertebra/utils/serializers/_msgpack.py:28-85"
  - "src/py/tests/unit/utils/test_serializers.py:1-140"
files:
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/serializers/_msgpack.py
tests:
  - src/py/tests/unit/utils/test_serializers.py
estimated_loc: 135
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-serializers-json
    resource: src/py/vertebra/utils/serializers/_json.py
    title: "JSONSerializer typed decoder cache and custom encoder helper"
  - id: src-serializers-msgpack
    resource: src/py/vertebra/utils/serializers/_msgpack.py
    title: "MsgPackSerializer typed decoder cache"
tags:
  - performance
  - serializers
  - free-threaded
  - python
completed_at: 2026-12-10T00:29:39Z
blocked_reason: null
---

# Task t03: Switch Serializer Typed-Decoder Caches to Lock-Free Snapshots and Cache Custom JSON Encoders

## Objective & Scope Boundary

Eliminate lock acquisition on typed-decoder cache hits in `JSONSerializer.decode` [^src-serializers-json] and `MsgPackSerializer.decode` [^src-serializers-msgpack] so free-threaded Python `3.14t` and `3.15t` workloads scale without mutex contention (`perf-08`, `REQ-17`). Cache custom `msgspec.json.Encoder` instances in `encode_json_bytes_with_encoders` instead of constructing a fresh `Encoder` and closure on every call. Do not change public function signatures or fallback normalization rules.

## Bounded Read Manifest

- `src/py/vertebra/utils/serializers/_json.py:35-160`: Inspect `JSONSerializer.__slots__`, `decode`, and `encode_json_bytes_with_encoders`.
- `src/py/vertebra/utils/serializers/_msgpack.py:28-85`: Inspect `MsgPackSerializer.__slots__` and `decode`.
- `src/py/tests/unit/utils/test_serializers.py:1-140`: Inspect typed decode, custom encoder, and serializer thread-safety tests.

## Symbol & Signature Contracts

Update `src/py/vertebra/utils/serializers/_json.py` [^src-serializers-json]:

- Add `_CUSTOM_ENCODER_LOCK: Final[threading.Lock] = threading.Lock()`, `_MAX_CUSTOM_ENCODERS: Final[int] = 256`, and module-level `_CUSTOM_ENCODERS: dict[tuple[tuple[Any, Callable[[Any], Any]], ...], Encoder] = {}` (replaced atomically via copy-on-write snapshot updates).
- In `JSONSerializer.__init__`:
  - Replace `self._typed_decoders: OrderedDict[Any, Decoder[Any]] = OrderedDict()` with `self._typed_decoders: dict[Any, Decoder[Any]] = {}` (never mutated in place after publication; readers read `self._typed_decoders.get(type)` completely lock-free).
- In `JSONSerializer.decode`:
  - Fast path before acquiring `self._decoder_lock`:
    - Try `decoder = self._typed_decoders.get(type)` inside `try ... except TypeError: return Decoder(type=type).decode(raw)`.
    - If `decoder is not None`: return `decoder.decode(raw)` with zero lock acquisitions.
  - Miss path under `with self._decoder_lock:`:
    - Re-check `current = self._typed_decoders` and `decoder = current.get(type)`.
    - If still `None`, build `decoder = Decoder(type=type)`, build a new dictionary copy `updated = dict(current)`, drop the oldest entry (`next(iter(updated))`) if `len(updated) >= _MAX_TYPED_DECODERS`, set `updated[type] = decoder`, and publish `self._typed_decoders = updated`.
  - Decode outside the lock via `return decoder.decode(raw)`.
- In `encode_json_bytes_with_encoders(data: Any, type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None) -> bytes`:
  - Return `encode_json_bytes(data)` immediately when `not type_encoders`.
  - Build hashable cache key `cache_key = tuple(type_encoders.items())` inside `try ... except TypeError:` (unhashable encoder callables fall back to building a one-off `Encoder`).
  - Read `_CUSTOM_ENCODERS.get(cache_key)` lock-free. On miss, acquire `_CUSTOM_ENCODER_LOCK`, re-check, and snapshot `frozen_map = dict(cache_key)` inside `_build_custom_encoder(frozen_map)` so caller dict mutations never corrupt cached encoders. Publish a new copy-on-write `_CUSTOM_ENCODERS` dict capped at `_MAX_CUSTOM_ENCODERS`, then call `encoder.encode(data)` outside the lock.

Update `src/py/vertebra/utils/serializers/_msgpack.py` [^src-serializers-msgpack]:

- Replace `OrderedDict` in `MsgPackSerializer` with the identical copy-on-write `dict[Any, Decoder[Any]]` snapshot pattern capped at `_MAX_TYPED_DECODERS`: lock-free `self._typed_decoders.get(type)` fast path on hits, lock-protected copy-and-publish on misses, and `TypeError` fallback for unhashable type annotations.

## Edge Cases & Error Semantics

- **Unhashable type annotations or encoder callables**: `dict.get(key)` raises `TypeError` for unhashable keys such as annotated dicts or custom callables. Both `decode` and `encode_json_bytes_with_encoders` catch `TypeError` and run with a fresh uncached `Decoder` or `Encoder`.
- **Caller mutates `type_encoders` dict after call**: Because `_build_custom_encoder` captures a private `dict(cache_key)` copy, mutating the caller's mapping after encoding produces a distinct `cache_key` on the next call and never mutates an already cached encoder.
- **Eviction bound**: Both typed-decoder caches stay bounded at `<= _MAX_TYPED_DECODERS` (`1024`) and `_CUSTOM_ENCODERS` stays bounded at `<= _MAX_CUSTOM_ENCODERS` (`256`) using Python dict insertion-order FIFO eviction (`del updated[next(iter(updated))]`).
- **Free-threaded safety**: Snapshot dicts are never mutated after assignment to `self._typed_decoders` or `_CUSTOM_ENCODERS`, so concurrent reads across threads without locks cannot trigger `RuntimeError` or data races on `3.14t`/`3.15t`.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/utils/test_serializers.py`:

- Verify typed JSON and MessagePack decoding returns identical instances on repeated hits, handles unhashable type targets cleanly, and enforces the `1024`-entry cap without unbounded growth.
- Verify `encode_json_bytes_with_encoders` reuses cached `Encoder` instances across repeated calls with equal `type_encoders`, handles subclass MRO fallback, isolates mutations to the caller's dict, and respects the `256`-entry cap.
- Add a multi-threaded barrier test exercising concurrent `decode_json`, `decode_msgpack`, and `encode_json_bytes_with_encoders` across 8 threads with mixed cache hits and misses.

## Verification

Run serializer unit tests, static checks, and microbenchmark:

```bash
uv run --no-sync pytest src/py/tests/unit/utils/test_serializers.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/serializers/_msgpack.py src/py/tests/unit/utils/test_serializers.py
uv run --no-sync mypy src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/serializers/_msgpack.py src/py/tests/unit/utils/test_serializers.py
uv run --no-sync pyright src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/serializers/_msgpack.py
uv run --no-sync python -c "from tools.benchmarks.micro import benchmark_serializers_msgpack_json; print(benchmark_serializers_msgpack_json(iterations=500))"
```

## Acceptance Criteria

- [ ] `JSONSerializer.decode` and `MsgPackSerializer.decode` perform zero lock acquisitions on typed-decoder cache hits.
- [ ] `encode_json_bytes_with_encoders` caches and reuses `msgspec.json.Encoder` instances without leaking caller mutations.
- [ ] Cache bounds (`1024` decoders, `256` custom encoders) and unhashable fallbacks are verified by tests.
- [ ] Multi-threaded barrier test passes cleanly with zero races.
- [ ] All targeted pytest, Ruff, Mypy, and Pyright checks pass.

## Notes & Discoveries

- Removing unused `OrderedDict` imports in `_json.py` and `_msgpack.py` keeps Ruff `F401` clean.

[^src-serializers-json]: `src/py/vertebra/utils/serializers/_json.py` — JSONSerializer typed decoder cache and custom encoder helper.
[^src-serializers-msgpack]: `src/py/vertebra/utils/serializers/_msgpack.py` — MsgPackSerializer typed decoder cache.
