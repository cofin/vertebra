---
type: Spec
parent_flow: clean-break-overhaul
chapter_id: ch02-serializers-bridge-caches
title: "msgspec 0.23+, Unified Serializers, L1/L2 Bridge, Vectorcall & GC Safety"
description: "Adopt msgspec>=0.23.0, unify thread-local serializer pools and zero-copy codecs, rebuild msgspec_bridge.rs with L1/L2/LRU caching and ColumnPermutationPlan vectorcall, and enforce gc=True safety and locked module caches across Vertebra."
status: stable
state: active
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: ch02:t27
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 4
plan_commit: ea74084
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-12T16:56:02Z"
tags:
  - serializers
  - msgspec
  - pyo3-bridge
  - vectorcall
  - gc-safety
  - free-threaded
sources:
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Project dependencies and doc group msgspec floor"
  - id: serializers-json
    resource: "repo:src/py/vertebra/utils/serializers/_json.py::JSONSerializer"
    title: "JSON serializer engine and typed decoder cache"
  - id: serializers-msgpack
    resource: "repo:src/py/vertebra/utils/serializers/_msgpack.py::MsgPackSerializer"
    title: "MessagePack serializer engine and typed decoder cache"
  - id: serializers-schema
    resource: "repo:src/py/vertebra/utils/serializers/_schema.py::normalize_fallback_value"
    title: "Shared serializer fallback normalization and schema components"
  - id: serializers-zero-copy
    resource: "repo:src/py/vertebra/utils/serializers/_zero_copy.py::TypeCodecRegistry"
    title: "Thread-local bytearray arena and TypeCodecRegistry"
  - id: serializers-numpy
    resource: "repo:src/py/vertebra/utils/serializers/_numpy.py::numpy_array_enc_hook"
    title: "NumPy array and scalar serialization hook"
  - id: type-guards
    resource: "repo:src/py/vertebra/utils/type_guards.py::is_msgspec_struct"
    title: "Runtime schema and struct type guards"
  - id: utils-schema
    resource: "repo:src/py/vertebra/utils/schema.py::to_schema"
    title: "Schema hydration and msgspec field plan cache"
  - id: utils-dispatch
    resource: "repo:src/py/vertebra/utils/dispatch.py::TypeDispatcher"
    title: "MRO-cached type dispatcher"
  - id: typing-structs
    resource: "repo:src/py/vertebra/_typing.py::BaseStruct"
    title: "Canonical BaseStruct, FrozenBaseStruct, and optional dependency cache"
  - id: msgspec-bridge
    resource: "repo:src/rs/vertebra-py/src/msgspec_bridge.rs::hydrate_rows_vectorcall"
    title: "C-API msgspec, pydantic-core, gRPC, and vectorcall hydration bridge"
  - id: py-request
    resource: "repo:src/rs/vertebra-py/src/request.rs::Request"
    title: "PyO3 Request zero-copy decode methods"
  - id: py-wsgi-input
    resource: "repo:src/rs/vertebra-py/src/wsgi/input.rs::WsgiInput"
    title: "PyO3 WsgiInput zero-copy decode methods"
  - id: py-stubs
    resource: "repo:src/py/vertebra/_vertebra.pyi"
    title: "Native _vertebra extension type stubs"
  - id: agent-jsonrpc
    resource: "repo:src/py/vertebra/agent/core/jsonrpc.py::JSONRPCRouter"
    title: "JSON-RPC 2.0 router and envelope parser"
  - id: queue-identity
    resource: "repo:src/py/vertebra/framework/queues/_identity.py::arguments_identity"
    title: "Queue argument uniqueness identity helper"
  - id: cache-keys
    resource: "repo:src/py/vertebra/cache/_keys.py::_encode_envelope"
    title: "Object-storage cache envelope framing"
  - id: broker-dbrpc
    resource: "repo:src/py/vertebra/extensions/broker/dbrpc.py::encode_dbrpc_request"
    title: "Binary DBRPC request and response framing"
  - id: wasm-host
    resource: "repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost"
    title: "WASM JSON and MessagePack host dispatch"
  - id: fastapi-fastpath
    resource: "repo:src/py/vertebra/extensions/fastapi/fastpath.py::CompiledRoute"
    title: "FastAPI compiled route descriptor and body decoder"
  - id: alchemy-cache
    resource: "repo:src/py/vertebra/extensions/alchemy/cache.py::msgspec_model_serializer"
    title: "Advanced Alchemy model serializer and cache region"
  - id: framework-openapi
    resource: "repo:src/py/vertebra/framework/openapi.py::OpenAPISpecBuilder"
    title: "OpenAPI 3.1 specification builder"
  - id: sqlspec-driver-base
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/base.py::BaseSyncDriver"
    title: "SQLSpec base driver row hydration"
  - id: django-orm
    resource: "repo:src/py/vertebra/extensions/django/orm.py::rows_to_structs"
    title: "Django ORM and row-to-Struct projection bridge"
---

# Chapter 02: `msgspec>=0.23.0`, Unified Serializers, L1/L2 Bridge, Vectorcall & GC Safety

<!-- truth: start -->
- Closes seven open issues (`#339`, `#340`, `#341`, `#342`, `#343`, `#344`, `#345`) across Python serializers, Rust `msgspec_bridge.rs`, driver/ORM hydration, framework/agent callers, and cyclic-GC safety.
- Raises the `msgspec` floor to `>=0.23.0` in `pyproject.toml`, adopts `msgspec.inspect.is_struct` / `is_struct_type`, `Encoder(decimal_format=..., uuid_format=...)`, `TypeForm` annotations, cached NumPy type handles, `TypedDict` conversion via `msgspec.convert`, and deferred `msgspec.Raw` parsing in `agent/core/jsonrpc.py`[^pyproject][^type-guards][^serializers-numpy][^agent-jsonrpc].
- Unifies JSON and MessagePack thread-local encoder pools keyed by `(enc_hook, decimal_format, uuid_format, order)` and adds O(1) writable `bytearray` export probes before `encode_into`[^serializers-json][^serializers-msgpack][^serializers-zero-copy]. Accepts zero-copy `Buffer | str` in `JSONSerializer.decode`, adds `encode_lines`/`decode_lines`, cuts envelope buffer copies in `cache/_keys.py`, `extensions/broker/dbrpc.py`, and `wasm/__init__.py`, and normalizes dataclass queue keys[^cache-keys][^broker-dbrpc][^wasm-host][^queue-identity].
- Eliminates all 11 `decode_json(encode_json_bytes(...))` roundtrips with centralized `to_json_builtins`, switches queue and A2A callers to single-pass typed `decode_json`, caches compiled body decoders on FastAPI `CompiledRoute`, replaces Alchemy MessagePack marker dicts with `msgspec.msgpack.Ext`, and batches OpenAPI `schema_components` resolution[^fastapi-fastpath][^alchemy-cache][^framework-openapi].
- Rebuilds `src/rs/vertebra-py/src/msgspec_bridge.rs` with a lock-free 128-entry thread-local L1 cache, 16-shard `RwLock` L2 weakref cache, 256-entry bounded LRU for un-weakrefable `GenericAlias`/`UnionType`/`Annotated`, unified `TypeDispatchEntry`, frozen `CachedCallableBox`, `PyErr_ExceptionMatches(PyExc_KeyError)`, `kw_len > 32` mapping hydration, free-threaded `PyList` critical sections, `ColumnPermutationPlan` positional vectorcall, zero-copy `decode_pydantic_from_buffer`, and `Request.decode_with` / `WsgiInput.decode_with`[^msgspec-bridge][^py-request][^py-wsgi-input][^py-stubs].
- Removes per-row tuple rebuilds in `sqlspec/_driver/base.py` and `django/orm.py`, flips `BaseStruct` and `FrozenBaseStruct` to `gc=True`, locks and caps shared module caches (`TypeCodecRegistry._cache`, `_MSGSPEC_FIELD_CACHE`, `_dependency_cache`, `TypeDispatcher._cache`, `_ADAPTER_INIT_PARAMS_CACHE`, `_DIRECT_SCHEMA_EDITOR_CLASSES`, `_VITE_BRIDGES`), and audits every explicit `gc=False` struct across `src/py/vertebra/`[^sqlspec-driver-base][^django-orm][^typing-structs][^utils-schema][^utils-dispatch].
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter executes first in Step 1 (`depends_on_chapters: []`) of [`clean-break-overhaul`](../../spec.md), ahead of `ch01-wire-routing-discovery` (Step 2, which depends on `ch02`) and `ch03-sqlspec-data-plane` (Step 3). It resolves seven intertwined serialization, FFI caching, row-hydration, and free-threaded memory-safety issues (`#339` through `#345`) before `ch01` builds Wire Protocol v2 and routing and `ch03` builds direct DB-to-HTTP wire codecs on top of `msgspec>=0.23.0` and `msgspec_bridge.rs`.

Direct inspection of the codebase and live `msgspec 0.23.0` / `pydantic_core 2.50.5` runtimes established six concrete findings that shape every contract below:

1. **Stale thread-local hooks and repeated encode retries (`#339`, `#345`)**: `_get_thread_json_encoder` and `_get_thread_msgpack_encoder` in [`_zero_copy.py`](../../../../../../src/py/vertebra/utils/serializers/_zero_copy.py)[^serializers-zero-copy] cache only the first `enc_hook` passed on a thread and silently ignore subsequent hooks. Arena encoding catches `BufferError` only after `encode_into` runs, doubling work on view collisions, while [`_numpy.py`](../../../../../../src/py/vertebra/utils/serializers/_numpy.py)[^serializers-numpy] calls `import_optional("numpy")` on every fallback call and [`_identity.py`](../../../../../../src/py/vertebra/framework/queues/_identity.py)[^queue-identity] skips `@dataclass` traversal in `_validate_finite_floats`, letting `float("nan")` inside a dataclass collide silently with `None`.
2. **Avoidable copies, roundtrips, and multi-pass decodes (`#342`, `#343`)**: [`JSONSerializer.decode`](../../../../../../src/py/vertebra/utils/serializers/_json.py)[^serializers-json] encodes `str` to UTF-8 `bytes` and restricts typing to `str | bytes` instead of zero-copy `Buffer | str`. Cache, DBRPC, and WASM envelopes allocate concatenated buffers instead of `encode_msgpack_into` / arena buffers[^cache-keys][^broker-dbrpc][^wasm-host]. Eleven sites across 9 files run `decode_json(encode_json_bytes(...))` instead of `msgspec.to_builtins`, eleven queue/A2A sites run `msgspec.convert(decode_json(...))`, [`alchemy/cache.py`](../../../../../../src/py/vertebra/extensions/alchemy/cache.py)[^alchemy-cache] wraps `UUID`/`datetime`/`Decimal` in marker dicts on MessagePack instead of `msgspec.msgpack.Ext`, and [`openapi.py`](../../../../../../src/py/vertebra/framework/openapi.py)[^framework-openapi] invokes `schema_components((target,))` once per schema instead of batching.
3. **Global lock contention and safety bugs in `msgspec_bridge.rs` (`#340`)**: [`msgspec_bridge.rs`](../../../../../../src/rs/vertebra-py/src/msgspec_bridge.rs)[^msgspec-bridge] stores four separate global `RwLock<HashMap<...>>` caches and drops `GenericAlias`/`UnionType`/`Annotated` targets on every call because they cannot be weak-referenced. It also probes `hasattr("__pydantic_validator__")` and `getattr("FromString")` on every gRPC `Struct` decode, clears arbitrary exceptions instead of matching `PyExc_KeyError`, mishandles mappings with `kw_len > 32`, and reads `PyList` items without critical sections under free-threaded Python `3.14t`/`3.15t`.
4. **Keyword vectorcall overhead, Pydantic copies, and Python row tuple rebuilds (`#341`)**: `hydrate_rows_vectorcall` passes keyword names on every row even when query columns match `Struct.__struct_fields__` or a fixed permutation. `decode_pydantic_from_buffer` ignores `buffer_owner_ptr` and always copies into `PyBytes`, `WsgiInput.decode_pydantic_json` advances `pos = len` before calling `decode_pydantic_from_buffer` (which would expose a 0-byte view through `WsgiInput::__getbuffer__`), and `pydantic_core 2.50.5` raises `ValidationError` (a `ValueError`, not `TypeError`) on `memoryview`, breaking the gRPC Pydantic fallback. `BaseSyncDriver._hydrate_rows_schema` and `src/py/vertebra/extensions/django/orm.py::rows_to_structs` rebuild per-row tuples in Python before calling Rust[^sqlspec-driver-base][^django-orm].
5. **`msgspec 0.23.0` exact runtime behavior (`#345`)**: Live verification confirmed `msgspec.inspect.is_struct` returns `True` only for instances and `is_struct_type` only for classes; `Encoder.encode_lines` appends a trailing `\n` while existing `encode_jsonl` omits the trailing `\n`; `Decoder.decode_lines` skips blank lines; `msgspec.convert(..., type=TypedDict)` natively supports non-dict `Mapping` instances (`MappingProxyType`, custom `Mapping`) in `0.23.0`, whereas non-mapping `Struct`/dataclass/ORM objects still require attribute/builtin extraction before `TypedDict` validation.
6. **Cyclic-GC leaks and unlocked module caches (`#344`)**: [`BaseStruct` and `FrozenBaseStruct`](../../../../../../src/py/vertebra/_typing.py)[^typing-structs] disable cyclic GC by default (`gc=False`). A module-qualified AST fixed-point audit of all 558 explicit `gc=False` class definitions, 36 subclasses inheriting `gc=False`, and 3 `msgspec.defstruct(..., gc=False)` calls in `src/py/vertebra/` identified 345 strictly acyclic explicit `gc=False` primitive/flat-tuple structs to keep `gc=False`. The remaining 213 explicit `gc=False` class headers (including `gc=False` base classes `_Wire`, `TypeNode`, `BaseDatabaseConfig`, `CompiledRouteBase`, and `_LocalAccountStateBase` whose subclasses carry cyclic containers or generic fields, covering all 19 inherited-only cyclic subclasses) hold `dict`, `list`, `Any`, `Callable`, `Mapping`, `Sequence`, `object`, `type[...]`, generic `T`, or mutable/cyclic objects and must run with `gc=True`. Seven shared module caches (`TypeCodecRegistry._cache`, `_MSGSPEC_FIELD_CACHE`, `_dependency_cache`, `TypeDispatcher._cache`, `_ADAPTER_INIT_PARAMS_CACHE`, `_DIRECT_SCHEMA_EDITOR_CLASSES`, `_VITE_BRIDGES`) lack locking or size caps under free-threaded execution.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements Register

| ID | Issue | Requirement |
| --- | --- | --- |
| C2-01 | `#345` | Bump `msgspec>=0.23.0` in `[project].dependencies` and `[dependency-groups].doc` of `pyproject.toml`; adopt `msgspec.inspect.is_struct` / `is_struct_type` in `utils/type_guards.py` and across direct `Struct` checks; cache `(np.ndarray, np.generic)` handles under a lock in `utils/serializers/_numpy.py`; expose `decimal_format` and `uuid_format` on JSON/MsgPack encoders; adopt `"TypeForm[T]"` (under `if TYPE_CHECKING: from typing_extensions import TypeForm`) on typed decode and schema helpers; upgrade `TypedDict` hydration in `utils/schema.py` via `msgspec.convert`; adopt `msgspec.Raw` in `agent/core/jsonrpc.py` to defer `params` decoding and avoid `result` re-encoding. |
| C2-02 | `#339` | Unify thread-local JSON and MessagePack encoder pools keyed by `(format, enc_hook, decimal_format, uuid_format, order)` across `_schema.py`, `_json.py`, `_msgpack.py`, and `_zero_copy.py`; add O(1) writable `bytearray` export probes (`pop()` / `append(0); pop()`) before `encode_into` in `_zero_copy.py`; recursively validate and normalize dataclass, attrs, and Pydantic values inside `src/py/vertebra/framework/queues/_identity.py::arguments_identity`. |
| C2-03 | `#342` | Accept zero-copy `Buffer \| str` in `JSONSerializer.decode` and `decode_json` without UTF-8 re-encoding or `bytes(...)` copies; add `encode_lines`/`decode_lines` on `JSONSerializer` plus top-level `encode_json_lines`/`decode_json_lines` (preserving `encode_jsonl` non-trailing-newline contract and wiring `decode_json_lines` fast-path into `testing/fixtures.py`); cut envelope copies in `cache/_keys.py`, `extensions/broker/dbrpc.py`, and `wasm/__init__.py`. |
| C2-04 | `#343` | Add centralized `to_json_builtins` (`msgspec.to_builtins(..., str_keys=True, enc_hook=_normalize_supported_value)`) and replace all 11 `decode_json(encode_json_bytes(...))` roundtrips across 9 agent/CLI files; switch all `msgspec.convert(decode_json(...))` queue and A2A sites to single-pass typed `decode_json`; cache compiled `body_decoder` on FastAPI `CompiledRoute`; replace Alchemy MessagePack dict markers with `msgspec.msgpack.Ext` via `decode_msgpack(..., ext_hook=...)`; batch OpenAPI `schema_components` resolution in `framework/openapi.py`. |
| C2-05 | `#340` | Rebuild `src/rs/vertebra-py/src/msgspec_bridge.rs` with a lock-free 128-entry thread-local direct-mapped L1 weakref cache, 16-shard `RwLock` L2 weakref cache, and 256-entry bounded LRU cache for un-weakrefable `GenericAlias`/`UnionType`/`Annotated` targets; unify type metadata into `TypeDispatchEntry` (`DispatchKind::{Msgspec, Pydantic, Protobuf, Generic}` + `PyOnceLock` fields) eliminating gRPC `AttributeError` probes; freeze `CachedCallableBox`; check `PyErr_ExceptionMatches(PyExc_KeyError)` before fallback; add heap path for `kw_len > 32` mapping hydration; guard `PyList` reads with `pyo3::sync::critical_section::with_critical_section`. |
| C2-06 | `#341` | Add `Request.decode_with(decoder)` and `WsgiInput.decode_with(decoder)` plus `_vertebra.pyi` stubs; implement `ColumnPermutationPlan::{Identity, Permuted, Keywords}` positional `PyObject_Vectorcall` Struct hydration in `msgspec_bridge.rs`; cache `__pydantic_validator__` inside `TypeDispatchEntry`; pass `PyBytes`/`PyByteArray` `buffer_owner_ptr` zero-copy in `decode_pydantic_from_buffer` with cached `pydantic_accepts_memoryview` fallback (flipping on `PyTypeError` or when a `PyValueError` `PyBytes` retry succeeds) and safe `ptr::null_mut()` handoff from `WsgiInput::decode_pydantic_json`; remove per-row tuple rebuilds in `extensions/sqlspec/_driver/base.py` and `extensions/django/orm.py`. |
| C2-07 | `#344` | Flip `BaseStruct` and `FrozenBaseStruct` (and camelized subclasses) in `src/py/vertebra/_typing.py` to `gc=True`; cap `TypeCodecRegistry._cache` at 1024 entries with immutable snapshot swap under `_lock`; lock shared module caches (`_dependency_cache` + `__getattr__`, `TypeDispatcher._cache`, `_MSGSPEC_FIELD_CACHE`, `_ADAPTER_INIT_PARAMS_CACHE`, `_DIRECT_SCHEMA_EDITOR_CLASSES`, `_VITE_BRIDGES`); audit all 558 explicit `gc=False` class definitions, 36 subclasses inheriting `gc=False`, and 3 `defstruct(..., gc=False)` sites across `src/py/vertebra/`, removing `gc=False` on all 213 cyclic-capable class headers while keeping `gc=False` on 345 verified acyclic primitive/flat-tuple structs and enforcing the invariant with a module-qualified allowlist AST regression check. |

### Concrete Contracts

1. **Unified Thread-Local Encoder Pool (`_schema.py`, `_json.py`, `_msgpack.py`, `_zero_copy.py`)**:
   - `_ThreadEncoderPool(threading.local)` in [`_schema.py`](../../../../../../src/py/vertebra/utils/serializers/_schema.py)[^serializers-schema] maintains two bounded per-thread dicts (`json_encoders`, `msgpack_encoders`, cap `64` entries per thread via FIFO eviction on overflow) keyed by `(enc_hook, decimal_format, uuid_format, order)` for JSON and `(enc_hook, decimal_format, uuid_format)` for MessagePack. Unhashable `enc_hook` or callable `decimal_format` falls back to constructing a one-shot `Encoder` without raising `TypeError`.
   - `JSONSerializer.__init__(self, *, decimal_format: DecimalFormat = "string", uuid_format: Literal["canonical", "hex"] = "canonical")` keeps a dedicated eager `_encoder` instance separate from `_ThreadEncoderPool` (so process-wide `src/rs/vertebra-py/src/asgi/finalize.rs:363` never shares a thread-local encoder across worker threads), drops dead `_sorted_encoder`, and fetches calling-thread encoders from `_ThreadEncoderPool` in `encode_bytes`, `encode_sorted`, `encode_into`, and `encode_lines`. `MsgPackSerializer.__init__(self, *, decimal_format: DecimalFormat = "string", uuid_format: Literal["canonical", "hex", "bytes"] = "canonical")` drops dead `_encoder` and fetches calling-thread encoders from `_ThreadEncoderPool`. Process-wide `JSONSerializer.default()` retains default `decimal_format="string"`, `uuid_format="canonical"`.
   - In process-global `TypeCodecRegistry._cache` ([`_zero_copy.py`](../../../../../../src/py/vertebra/utils/serializers/_zero_copy.py)[^serializers-zero-copy]), `TypeCodecPlan.json_encoder` and `TypeCodecPlan.msgpack_encoder` invoke `get_thread_json_encoder(...).encode(value)` and `get_thread_msgpack_encoder(...).encode(value)` on the calling thread per call rather than capturing a thread-local `Encoder`'s bound `.encode` method into a shared `TypeCodecPlan`.
   - `_acquire_writable_arena_buf(attr_name: Literal["json_buf", "msgpack_buf", "grpc_buf"], offset: int) -> bytearray` in [`_zero_copy.py`](../../../../../../src/py/vertebra/utils/serializers/_zero_copy.py)[^serializers-zero-copy] performs an O(1) export probe BEFORE `encode_into`: if `len(buf) > offset`, call `buf.pop()`; else call `buf.append(0)` then `buf.pop()`. If `BufferError` is raised (a live `memoryview` still pins `buf`), allocate a fresh `bytearray(max(4096, offset))` (zero-filled for `offset > 0`), bind it to `_ARENA`, and return it. `encode_json_into_arena` and `encode_msgpack_into_arena` accept `enc_hook: Callable[[Any], Any] | None = None` defaulting to `_normalize_supported_value` and `_normalize_msgpack_enc_value` respectively.
2. **Zero-Copy `Buffer | str`, `encode_lines`/`decode_lines`, `to_json_builtins`, `TypeForm` & `ext_hook`**:
   - `JSONSerializer.decode(self, data: Buffer | str, *, decode_bytes: bool = True, type: Any = Any)` passes `str` and PEP 3118 `Buffer` inputs directly to `msgspec.json.Decoder.decode` without `.encode("utf-8")` or `bytes(...)` copies. When `decode_bytes is False` and `isinstance(data, bytes)`, returns `data` unchanged.
   - `JSONSerializer.encode_lines(self, items: Iterable[Any]) -> bytes` delegates to `self._get_encoder().encode_lines(items)` (standard NDJSON with trailing `\n` for non-empty iterables, `b""` for empty). `JSONSerializer.encode_jsonl(self, items: Iterable[Any], *, as_bytes: bool = False) -> str | bytes` delegates to `self.encode_lines(items).removesuffix(b"\n")` (preserving exact existing `encode_jsonl` semantics). `JSONSerializer.decode_lines(self, data: Buffer | str, *, type: Any = Any) -> list[Any]` delegates to cached `Decoder(type=type).decode_lines(data)`. Top-level `encode_json_lines`, `decode_json_lines`, and `to_json_builtins` are exported from `vertebra.utils.serializers`.
   - `MsgPackSerializer.decode(self, raw: Buffer, *, type: Any = Any, ext_hook: Callable[[int, memoryview], Any] | None = None)` caches decoders by `(type, ext_hook)` (with `ext_hook=None` preserving fast direct lookup by `type` on the default path) so [`alchemy/cache.py`](../../../../../../src/py/vertebra/extensions/alchemy/cache.py)[^alchemy-cache] decodes `Ext` codes `1=UUID` (16-byte `UUID.bytes`), `2=datetime` (ASCII ISO-8601), `3=date` (ASCII ISO-8601), `4=time` (ASCII ISO-8601), and `5=Decimal` (ASCII `str(val)`) in C without dict markers.
   - `ch02:t03`, `ch02:t04`, and `ch02:t05` import `TypeForm` strictly inside `if TYPE_CHECKING: from typing_extensions import TypeForm` and quote `"TypeForm[T]"` in annotations. This narrow `TYPE_CHECKING`-only PEP 747 exception mirrors existing `TYPE_CHECKING`-only `typing_extensions` imports in `src/py/vertebra/framework/auth/accounts.py:45` and `src/py/vertebra/framework/security/_principal.py:22` (zero runtime dependency on `typing_extensions`), and `ch08` records the exception in the coding-standards guidelines (`PY-03`).
3. **Rust `msgspec_bridge.rs` Cache Hierarchy, `TypeDispatchEntry`, `ColumnPermutationPlan` & `decode_with`**:
   - `CachedCallableBox` becomes `#[pyclass(frozen, name = "_CachedCallableBox", module = "vertebra._vertebra", weakref)]` holding `entry: TypeDispatchEntry` whose fields use `PyOnceLock<...>` and `AtomicBool` (`pydantic_accepts_memoryview`) with `__traverse__` visiting every initialized `Py<PyAny>` field.
   - Lookup order for a target type `T`:
     1) **L1 (lock-free thread-local)**: 128-entry direct-mapped `RefCell<[Option<L1Entry>; 128]>` indexed by Fibonacci hash of `T.as_ptr() as usize`. Verifies `target_ref.upgrade().as_ptr() == T.as_ptr()` and `box_ref.upgrade()`, returning `Bound<CachedCallableBox>` with zero locks and zero atomics.
     2) **L2 (16-shard `RwLock`)**: `[RwLock<HashMap<usize, WeakCacheEntry>>; 16]` sharded by `((ptr >> 4) ^ (ptr >> 12)) & 15`. Clones weakrefs out under the read guard and upgrades outside the lock; on hit, populates L1 and returns immediately.
     3) **Un-weakrefable LRU query (256-entry bounded) BEFORE miss allocation**: On L2 miss, computes `T.hash().ok()` and queries `UNWEAKREFABLE_LRU` (`Mutex<VecDeque<(isize, Py<PyAny>, Py<CachedCallableBox>)>>`, capacity 256) BEFORE classifying `T`, allocating `CachedCallableBox`/`PyCFunction`, or calling `PyWeakrefReference::new_with`/`setattr`. Clones matching-hash `(key, box)` candidates out under the mutex guard, releases the guard, runs `PyObject_RichCompareBool(cand_key, T, Py_EQ)` outside the lock (preventing re-entrant `__eq__` deadlocks), promotes any match by pointer comparison under the lock, and returns without rebuilding `TypeDispatchEntry`.
     4) **Cold miss populate**: Builds `TypeDispatchEntry` once (`Protobuf` / `Pydantic` / `Msgspec` / `Generic` + `is_msgspec_struct` + `kw_only` + `struct_fields`), attaches `CachedCallableBox` to `T._vertebra_type_dispatch_box` with a shard-targeted weakref cleanup callback, inserts into L2 (moving any replaced `WeakCacheEntry` out of the `RwLockWriteGuard` before drop), and populates L1. When `PyWeakrefReference::new_with` or `setattr` fails (`GenericAlias`, `UnionType`, `Annotated`, built-ins) and `T` is hashable, inserts into `UNWEAKREFABLE_LRU` and moves any evicted entry out of the `MutexGuard` before drop (preventing `__del__`/weakref callback deadlocks). Unhashable targets bypass caching cleanly.
   - `ColumnPermutationPlan` computed once per `hydrate_rows_vectorcall` / `hydrate_one_vectorcall`:
     - Applies when `entry.is_msgspec_struct && !entry.kw_only` and `columns` has `n > 0` unique names all present in `struct_fields[..n]` (forming a contiguous prefix `0..n` of `struct_fields`).
     - `Identity(n)` invokes `PyObject_Vectorcall(schema_type, args, n | PY_VECTORCALL_ARGUMENTS_OFFSET, NULL)` directly.
     - `Permuted(Vec<usize>)` reorders element pointers into `buf[dst + 1] = row[perm[dst]]` and invokes `PyObject_Vectorcall` positionally with `kwnames = NULL`.
     - Any `kw_only` struct, non-`Struct` class, non-contiguous column subset (skipping a middle optional field), duplicate column, or unknown column selects `Keywords`, preserving exact `msgspec` error semantics.
   - `Request.decode_with(decoder)` and `WsgiInput.decode_with(decoder)` invoke `PyObject_Vectorcall(decoder.as_ptr(), [mv], 1 | PY_VECTORCALL_ARGUMENTS_OFFSET, NULL)` over a read-only PEP 3118 `memoryview` without any cache lookup or `PyBytes` copy.
4. **GC Safety & Locked Module Caches (`#344`)**:
   - `BaseStruct`, `CamelizedBaseStruct`, `FrozenBaseStruct`, and `FrozenCamelizedStruct` omit `gc=False` so `cfg.gc is True` by default.
   - Explicit and inherited `gc=False` stays ONLY on non-generic frozen structs whose fields are strictly acyclic primitives, `Enum`/`Literal`, flat immutable `tuple`/`frozenset` of acyclic types, `CredentialRestrictions` (whose `__post_init__` freezes `tenant_roles` into `FrozenDict[str, frozenset[str]]`, a read-only `dict` subclass in `src/py/vertebra/utils/validation.py:20`), or other verified strictly acyclic structs. All cyclic-capable structs (`dict`, `list`, `set`, `Any`, `object`, `Callable`, `Mapping`, `Sequence`, `Protocol`, `Exception`, `type[...]`, arbitrary mutable classes, generic `T`, mutable structs, bases of cyclic structs, and dynamic `defstruct` schemas) run with `gc=True`.

### Alternatives Considered

#### Crossroad 1: Serializer Encoder Pool Ownership (`#339`, `#342`, `#345`)

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Unified `_ThreadEncoderPool` in `utils/serializers/_schema.py` keyed by `(enc_hook, decimal_format, uuid_format, order)` consumed by `_json.py`, `_msgpack.py`, and `_zero_copy.py`** (`repo:src/py/vertebra/utils/serializers/_schema.py::normalize_fallback_value`, `repo:src/py/vertebra/utils/serializers/_zero_copy.py::encode_json_into_arena`) | High: one thread-local pool fixes the stale `enc_hook` bug, eliminates per-plan `Encoder` allocations, and works lock-free under Python `3.14t`/`3.15t`. | High: pool mechanics stay inside `utils/serializers/`; callers keep the same `encode_json*` / `encode_msgpack*` / `*_into_arena` entry points. | 1 (shared pool module imported by `_json.py`, `_msgpack.py`, `_zero_copy.py`) | **Selected** |
| **B. Keep process-global `Encoder` instances in `_json.py` / `_msgpack.py` and fix only `_zero_copy.py`'s `_ARENA`** (`repo:src/py/vertebra/utils/serializers/_json.py::JSONSerializer`, `repo:src/py/vertebra/utils/serializers/_zero_copy.py::_ThreadLocalArena`) | Low: leaves two unrelated encoder caching mechanisms and duplicates `decimal_format`/`uuid_format` handling across modules. | Medium: requires parallel pool maintenance in `_json.py`, `_msgpack.py`, and `_zero_copy.py`. | 3 (process-global JSON, process-global MsgPack, thread-local arena) | Rejected: duplicates encoder cache keys and misses free-threaded encoder isolation |
| **C. Move Python `Encoder`/`Decoder` pooling into Rust `msgspec_bridge.rs`** (`repo:src/rs/vertebra-py/src/msgspec_bridge.rs::decode_msgspec_from_buffer`) | Medium: centralizes in Rust but forces an FFI boundary crossing on every pure-Python `encode_json_bytes` call and breaks `--only-group doc` builds without native extensions. | Low: couples pure-Python `utils/serializers` to compiled `vertebra._vertebra`. | 2 (Rust pool plus pure-Python fallback for doc builds) | Rejected: adds FFI overhead to pure-Python calls and breaks doc-only imports |

#### Crossroad 2: Rust `msgspec_bridge.rs` Cache & Dispatch Shape (`#340`, `#341`)

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Unified `TypeDispatchEntry` inside frozen `CachedCallableBox` with 128-entry thread-local L1 + 16-shard `RwLock` L2 + 256-entry un-weakrefable LRU + `ColumnPermutationPlan`** (`repo:src/rs/vertebra-py/src/msgspec_bridge.rs::hydrate_rows_vectorcall`, `repo:src/rs/vertebra-py/src/request.rs::Request`) | High: collapses four `RwLock` maps into one lookup, removes gRPC `AttributeError` probes, caches `GenericAlias`/`UnionType`/`Annotated`, and accelerates row hydration via positional vectorcall. | High: all caching and permutation logic stays encapsulated inside `msgspec_bridge.rs`; `request.rs` and `wsgi/input.rs` add one thin `decode_with` method. | 1 (single unified `TypeDispatchEntry` cache across JSON, MsgPack, Pydantic, Protobuf, and vectorcall) | **Selected** |
| **B. Keep four separate sharded `RwLock` maps and add a fifth map for `ColumnPermutationPlan` and gRPC kinds** (`repo:src/rs/vertebra-py/src/msgspec_bridge.rs::decode_grpc_payload_slice`) | Low: multiplies weakref callbacks, class attributes, and lookup probes per type. | Low: adding any new codec attribute requires another static map, cleanup closure, and `__dict__` attribute. | 5+ (one map and cleanup closure per capability) | Rejected: higher memory overhead and repeated lookups on gRPC and row hydration |
| **C. Move type dispatch and permutation planning to Python `TypeCodecRegistry` and pass raw function pointers to Rust** (`repo:src/py/vertebra/utils/serializers/_zero_copy.py::TypeCodecRegistry`) | Low: forces Python attribute/dict lookups before every `Request.decode_msgspec` / `hydrate_rows_vectorcall` call. | Medium: splits ownership of type classification across Python and Rust. | 2 (Python planner plus Rust executor) | Rejected: loses C-API direct dispatch speed on hot request/row paths |

#### Crossroad 3: Struct GC Safety Policy (`#344`)

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Flip `BaseStruct`/`FrozenBaseStruct` to `gc=True` and remove explicit `gc=False` from every cyclic-capable struct while preserving `gc=False` on verified acyclic primitive/flat-tuple structs plus an AST guard test** (`repo:src/py/vertebra/_typing.py::BaseStruct`, `repo:src/py/vertebra/db/driver/capabilities.py::NotificationEvent`) | High: eliminates reference-cycle leaks on all user and container-holding structs while keeping GC-free allocation speed on 345 verified acyclic hot structs. | High: mechanical one-line removals grouped by subsystem plus automated AST regression enforcement. | 1 (single AST safety rule) | **Selected** |
| **B. Remove `gc=False` globally from all 558 structs across the repository** (`repo:src/py/vertebra/_typing.py::BaseStruct`) | Medium: simplest mechanically but adds GC header and tracking overhead to 345 hot primitive/frame structs (`SseFrame`, `TraceContext`, `ResourcePermission`) and breaks `test_principal.py` acyclic invariants. | High: single mechanical sweep. | 0 | Rejected: regresses hot-path allocation speed on verified acyclic structs |
| **C. Keep `BaseStruct`/`FrozenBaseStruct` at `gc=False` and patch only reported leak sites** (`repo:src/py/vertebra/_typing.py::BaseStruct`) | Low: any future user subclass of `BaseStruct` holding a `dict`, `list`, or back-reference leaks silently. | Low: recurring whack-a-mole bug fixes. | 0 | Rejected: violates `#344` safe-by-default requirement |

### Non-Goals

- **No changes to Wire Protocol v2, `Router`, or response-framing refactors**: Those belong to `ch01-wire-routing-discovery` (only one-line `gc=False` removals on `ResponseContentType` in `src/py/vertebra/server/_responses.py` and `_RouteEntry`/`_CatchAllEdge` in `src/py/vertebra/server/_route_matcher.py` land in `ch02:t21` so `ch02:t26`'s AST GC check passes before `ch01` begins).
- **No direct DB-to-HTTP `RawJsonResponse`/`RawMsgPackResponse` or `RowWireEncoder`**: Those belong to `ch03-sqlspec-data-plane`, which depends on this chapter.
- **No removal of `from __future__ import annotations`**: Repo-wide future-annotation removal lands once in `ch08-annotations-docs-verification`; new annotations added here quote `TYPE_CHECKING`-only names (`"TypeForm[T]"`) so they stay forward-compatible with `ch08`.
- **No direct `msgspec.json.*` or `msgspec.msgpack.*` calls outside `src/py/vertebra/utils/serializers/`**: All JSON, MessagePack, `Ext`, `schema_components`, and `to_builtins` entry points remain centralized in `vertebra.utils.serializers`.

### Failure Modes

- **Sequential handoff and shared-file ownership with `ch01-wire-routing-discovery` and `ch03-sqlspec-data-plane`**: `ch02` runs first in Step 1 (`depends_on_chapters: []`), `ch01` runs second in Step 2 depending on `ch02`, and `ch03` runs in Step 3 depending on both `ch01` and `ch02`. Explicit file handoffs from `ch02` to `ch01` cover eleven shared files: `src/rs/vertebra-py/src/request.rs` (`ch02:t10` adds `decode_with`; `ch01:t08` updates `TransportNode`), `src/py/vertebra/_vertebra.pyi` (`ch02:t10` adds `decode_with` stubs; `ch01:t19` updates submit/router stubs), `src/py/vertebra/utils/serializers/__init__.py` (`ch02:t04` exports unified JSON/lines/builtins helpers; `ch01:t05` adds `encode_msgpack_bytes_with_encoders`), `src/py/vertebra/utils/serializers/_msgpack.py` (`ch02:t05` wires unified thread-local pool and `ext_hook`; `ch01:t05` adds `encode_msgpack_bytes_with_encoders`), `src/py/vertebra/framework/_app.py` (`ch02:t22` removes `gc=False` on `_RouteLayers`; `ch01:t16` updates app/discovery wiring), `src/py/vertebra/server/_dispatch.py` (`ch02:t21` removes `gc=False` on `BatchDispatchPlan` and adopts `is_struct`; `ch01:t17` updates dispatch), `src/py/vertebra/server/_handler_spec.py` (`ch02:t21` removes `gc=False` on `HandlerSpec`, `_ResolvedHandlerContext`, `_CompiledHandlerPlan`; `ch01:t17` updates handler compilation), `src/py/tests/unit/server/test_zero_copy_buffer.py` (`ch02:t10` adds bridge/buffer tests; `ch01:t13`/`ch01:t19` update submit tests), `src/py/vertebra/server/_responses.py` (`ch02:t21` removes `gc=False` on `ResponseContentType`; `ch01:t05`/`ch01:t15` own response framing), `src/py/vertebra/server/_route_matcher.py` (`ch02:t21` removes `gc=False` on `_RouteEntry`/`_CatchAllEdge` so `ch02:t26`'s AST check passes cleanly before `ch01:t18` deletes the module), and `src/py/vertebra/testing/_client.py` (`ch02:t26` removes `gc=False` on `_CapturedDirectResult`; `ch01:t14` updates `TestClient` routing). For `ch03`, `ch02:t15` owns the single-pass typed `decode_json` upgrade of `src/py/vertebra/framework/queues/_sql.py:70-80` so `ch03` does not duplicate that edit.
- **Extension `.so` write race during parallel pytest execution**: Running `make dev-ext EXT=core` (`ch02:t10`) concurrently with Python pytest tasks overwrites `_vertebra*.so` in the shared `.venv`. Mitigated by isolating `ch02:t10` into a dedicated serialized Step 4 (depending on all Step 2 and Step 3 leaf tasks `ch02:t03`, `ch02:t05`, `ch02:t06`, `ch02:t09`, `ch02:t14`–`ch02:t25`, with Step 5 tasks `ch02:t07`, `ch02:t11`, `ch02:t12`, `ch02:t13` depending on `ch02:t10`).
- **Lock re-entrancy deadlocks on `UNWEAKREFABLE_LRU`**: Calling arbitrary Python `__eq__` (`PyObject_RichCompareBool`) or dropping evicted `Py<PyAny>`/`Py<CachedCallableBox>` (`__del__`/weakref callbacks) while holding `UNWEAKREFABLE_LRU`'s `MutexGuard` risks self-deadlock or AB-BA deadlock under GIL and `3.14t`/`3.15t`. Mitigated by querying `UNWEAKREFABLE_LRU` before miss classification/allocation, cloning matching-hash candidates out under the lock, running `PyObject_RichCompareBool` outside the lock, and moving replaced/evicted entries out of `MutexGuard` and `RwLockWriteGuard` before drop.
- **`pydantic_core` rejecting `memoryview` with `ValidationError` instead of `TypeError`**: Verified on `pydantic_core 2.50.5`. Mitigated by passing `PyBytes`/`PyByteArray` `buffer_owner_ptr` directly when available, passing `ptr::null_mut()` from `WsgiInput::decode_pydantic_json` (avoiding post-EOF 0-byte `WsgiInput::__getbuffer__`), caching `pydantic_accepts_memoryview: AtomicBool` inside `TypeDispatchEntry` (flipping to `false` on `PyTypeError` or only when a `PyValueError` `PyBytes` retry succeeds so malformed JSON never disables zero-copy on buffer-capable validators), and checking `isinstance(buf, bytes | bytearray | str)` in `src/py/vertebra/utils/serializers/_zero_copy.py::_pyd_json_dec`.
- **Positional `ColumnPermutationPlan` misaligning skipped middle defaults**: Passing `(c, a)` positionally to `Struct(a, b=0, c=0)` would assign `c` to `b`. Mitigated by activating `Identity`/`Permuted` only when `is_msgspec_struct && !kw_only` and the unique column names cover a contiguous prefix `0..n` of `__struct_fields__`, falling back to `Keywords` otherwise.
- **`msgspec.json.Encoder.encode_lines` trailing newline mismatch**: `Encoder.encode_lines` emits a trailing `\n` while existing `encode_jsonl` tests assert no trailing `\n`. Mitigated by exposing standard `encode_lines`/`encode_json_lines` directly and implementing `encode_jsonl` via `encode_lines(items).removesuffix(b"\n")`.
- **Free-threaded `PyList` mutation during `PyObject_Vectorcall`**: Holding raw `PyList_GET_ITEM` pointers across Python calls under `Py_GIL_DISABLED` risks UAF if another thread mutates the list. Mitigated by snapshotting `Py_NewRef` element pointers inside `pyo3::sync::critical_section::with_critical_section` before invoking Python callables, then `Py_DECREF`ing them afterwards.
- **Over-broad `gc=False` removal breaking acyclic security struct tests**: `test_principal.py` asserts `gc.is_tracked(...) is False` on `ResourcePermission`, `AuthenticationEvidence`, `CredentialRestrictions`, and `AssuranceRequirement`. Mitigated by keeping `gc=False` on verified acyclic structs (including `CredentialRestrictions`, whose `__post_init__` freezes `tenant_roles` into `FrozenDict[str, frozenset[str]]` from `src/py/vertebra/utils/validation.py:20`) while updating `test_serializers.py` (`BaseStruct`/`FrozenBaseStruct`) and `test_capabilities.py` (`NotificationEvent`).

## 3. Documentation & OKF Knowledge Plan

OKF knowledge chapters (`product/product-guidelines.md`, `product/tech-stack.md`, `knowledge/patterns/python/serialization-and-utils.md`, `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`, `knowledge/patterns/rust/ffi-and-gil-discipline.md`, including the `TYPE_CHECKING`-only PEP 747 `TypeForm` exception in `PY-03`) and `docs/changelog/index.md` are curated centrally in `ch08-annotations-docs-verification` once all eight chapters land. During `ch02`, keep inline docstrings, `_vertebra.pyi` type stubs, and `pyproject.toml` accurate to the shipped interfaces.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issues | Tasks | Verification Strategy | Canonical Test Targets |
| --- | --- | --- | --- | --- |
| C2-01 (`msgspec>=0.23.0`, `is_struct`, `decimal_format`, `TypedDict`, `Raw`, `TypeForm`, NumPy cache) | `#345` | `ch02:t01`, `ch02:t03`, `ch02:t04`, `ch02:t06`, `ch02:t14`, `ch02:t20`, `ch02:t21`, `ch02:t22`, `ch02:t24`, `ch02:t26` | `behavior_tdd` | `src/py/tests/unit/utils/test_utils_core.py`, `src/py/tests/unit/utils/test_dispatch_schema_converters.py`, `src/py/tests/unit/agent/core/test_jsonrpc.py` |
| C2-02 (Unified thread-local encoder pool, O(1) buffer export probes, dataclass queue keys) | `#339` | `ch02:t04`, `ch02:t05`, `ch02:t06` | `behavior_tdd` | `src/py/tests/unit/utils/test_serializers.py`, `src/py/tests/unit/framework/test_queue_task_api_and_di.py` |
| C2-03 (Zero-copy `Buffer \| str`, `encode_lines`/`decode_lines`, envelope copy cuts) | `#342` | `ch02:t04`, `ch02:t05`, `ch02:t07`, `ch02:t19` | `behavior_tdd` | `src/py/tests/unit/utils/test_serializers.py`, `src/py/tests/unit/cache/test_cache.py`, `src/py/tests/unit/extensions/broker/test_transport.py`, `src/py/tests/unit/wasm/test_wasm.py`, `src/py/tests/unit/testing/test_fixtures.py` |
| C2-04 (`to_json_builtins`, single-pass typed `decode_json`, FastAPI `CompiledRoute` Decoder, Alchemy `Ext`, batched OpenAPI `schema_components`) | `#343` | `ch02:t04`, `ch02:t12`, `ch02:t13`, `ch02:t14`, `ch02:t15`, `ch02:t16`, `ch02:t17`, `ch02:t18`, `ch02:t19` | `behavior_tdd` | `src/py/tests/unit/extensions/fastapi/test_plugin.py`, `src/py/tests/unit/extensions/alchemy/test_cache.py`, `src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py`, `src/py/tests/unit/framework/test_queue_backends_and_channels.py`, `src/py/tests/unit/agent/` |
| C2-05 (`msgspec_bridge.rs` L1/L2/LRU, `TypeDispatchEntry`, frozen `CachedCallableBox`, `KeyError` check, `kw_len > 32`, `PyList` critical sections) | `#340` | `ch02:t08`, `ch02:t10` | `regression_tdd` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py msgspec_bridge`, `src/py/tests/unit/server/test_zero_copy_buffer.py` |
| C2-06 (`request.decode_with`, `ColumnPermutationPlan`, cached `__pydantic_validator__`, zero-copy `decode_pydantic_from_buffer`, driver/ORM tuple rebuild removal) | `#341` | `ch02:t09`, `ch02:t10`, `ch02:t11`, `ch02:t12` | `behavior_tdd` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py`, `src/py/tests/unit/server/test_zero_copy_buffer.py`, `src/py/tests/unit/extensions/sqlspec/test_driver.py`, `src/py/tests/unit/extensions/django/test_orm.py` |
| C2-07 (`BaseStruct`/`FrozenBaseStruct` `gc=True`, explicit `gc=False` repo audit, bounded `TypeCodecRegistry._cache`, locked shared module caches) | `#344` | `ch02:t02`, `ch02:t03`, `ch02:t05`, `ch02:t06`, `ch02:t07`, `ch02:t12`, `ch02:t16`, `ch02:t18`, `ch02:t20`, `ch02:t21`, `ch02:t22`, `ch02:t23`, `ch02:t24`, `ch02:t25`, `ch02:t26` | `regression_tdd` | `src/py/tests/unit/test_typing.py`, `src/py/tests/unit/utils/test_serializers.py`, `src/py/tests/unit/db/driver/test_capabilities.py`, `src/py/tests/unit/framework/security/test_principal.py` |

## 5. Implementation Plan

Core feature and bridge tasks (`t01`–`t20`) each own `1` to `3` production files and separate test files so independent workers execute in parallel without write conflicts. Mechanical one-line `, gc=False` removals across the remaining 129 audited files are grouped into six subpackage tasks (`t21`–`t26`, each `70`–`115` LOC) followed by a module-qualified allowlist AST guard test in `t26`.

### Task Checklist

- [x] [8a0d530] ch02:t01 — Bump `msgspec>=0.23.0`, adopt `is_struct`/`is_struct_type` in `type_guards.py` & cache NumPy handles (tasks/t01-msgspec-floor-guards-numpy.md)
- [x] [8a0d530] ch02:t02 — Flip `BaseStruct`/`FrozenBaseStruct` to `gc=True` & lock `_typing.py` and `TypeDispatcher` caches (tasks/t02-typing-gc-default-and-core-locks.md)
- [x] [8a0d530] ch02:t03 — Adopt `TypeForm`, `TypedDict` `msgspec.convert`, and lock `_MSGSPEC_FIELD_CACHE` in `utils/schema.py` (tasks/t03-schema-typeddict-typeform-and-lock.md)
- [x] [8a0d530] ch02:t04 — Unify thread-local encoder pool & upgrade `_json.py` (`decimal_format`, `Buffer | str`, `encode_lines`/`decode_lines`, `to_json_builtins`) (tasks/t04-thread-local-encoder-pool-and-json-codecs.md)
- [x] [8a0d530] ch02:t05 — Wire `_msgpack.py` (`ext_hook`, unified pool) & `_zero_copy.py` (O(1) export probe, bounded `TypeCodecRegistry._cache`, `memoryview` Pydantic fix) (tasks/t05-msgpack-pool-ext-and-zero-copy-arena.md)
- [x] [8a0d530] ch02:t06 — Adopt `msgspec.Raw` in `agent/core/jsonrpc.py` & normalize dataclass queue keys in `queues/_identity.py` (tasks/t06-jsonrpc-raw-and-queue-dataclass-keys.md)
- [x] [8a0d530] ch02:t07 — Eliminate envelope buffer copies in `cache/_keys.py`, `extensions/broker/dbrpc.py`, and `wasm/__init__.py` (tasks/t07-envelope-buffer-copy-reduction.md)
- [x] [8a0d530] ch02:t08 — Rebuild `msgspec_bridge.rs` with L1/L2/LRU caches, `TypeDispatchEntry`, frozen `CachedCallableBox`, `KeyError` check, `kw_len > 32` & `PyList` critical sections (tasks/t08-msgspec-bridge-l1-l2-lru-and-safety.md)
- [x] [8a0d530] ch02:t09 — Add `ColumnPermutationPlan` positional vectorcall, cached `__pydantic_validator__`, zero-copy `decode_pydantic_from_buffer` & `decode_with` helpers in `msgspec_bridge.rs` (tasks/t09-msgspec-bridge-permutation-pydantic-decode-with.md)
- [x] [8a0d530] ch02:t10 — Expose `Request.decode_with` & `WsgiInput.decode_with` and update `_vertebra.pyi` stubs (tasks/t10-request-wsgi-decode-with-and-stubs.md)
- [x] [8a0d530] ch02:t11 — Remove per-row tuple rebuilds in `sqlspec/_driver/base.py` and `django/orm.py` (tasks/t11-sqlspec-django-no-tuple-rebuilds.md)
- [x] [8a0d530] ch02:t12 — Cache compiled `body_decoder` on FastAPI `CompiledRoute` via `request.decode_with` (tasks/t12-fastapi-compiled-route-decoder.md)
- [x] [8a0d530] ch02:t13 — Adopt `msgspec.msgpack.Ext` in `extensions/alchemy/cache.py` (tasks/t13-alchemy-cache-msgpack-ext.md)
- [x] [8a0d530] ch02:t14 — Batch OpenAPI `schema_components` resolution in `framework/openapi.py` (tasks/t14-openapi-batch-schema-components.md)
- [x] [8a0d530] ch02:t15 — Switch queue backends (`_sql.py`, `_resp.py`, `service.py`) to single-pass typed `decode_json` (tasks/t15-queues-single-pass-typed-decode.md)
- [x] [8a0d530] ch02:t16 — Replace A2A encode-decode roundtrips with `to_json_builtins` and typed `decode_json` (tasks/t16-a2a-to-builtins-and-typed-decode.md)
- [x] [8a0d530] ch02:t17 — Replace ACP client, service, and proxy encode-decode roundtrips with `to_json_builtins` (tasks/t17-acp-to-builtins.md)
- [x] [8a0d530] ch02:t18 — Replace confirmation, workflow, and Gemini Live encode-decode roundtrips with `to_json_builtins` (tasks/t18-agent-workflow-confirmation-gemini-to-builtins.md)
- [x] [8a0d530] ch02:t19 — Replace CLI ACP roundtrip with `to_json_builtins` & adopt `decode_json_lines` in `testing/fixtures.py` (tasks/t19-cli-acp-to-builtins-and-fixture-decode-lines.md)
- [x] [8a0d530] ch02:t20 — Lock remaining shared module caches (`sqlspec/_driver/config.py`, `django/db/backends/__init__.py`, `framework/vite.py`) (tasks/t20-lock-remaining-module-caches.md)
- [x] [8a0d530] ch02:t21 — Audit explicit `gc=False` structs & `is_struct` checks across `vertebra.server` (tasks/t21-gc-audit-server.md)
- [x] [8a0d530] ch02:t22 — Audit explicit `gc=False` structs & `is_struct` checks across `vertebra.framework` (tasks/t22-gc-audit-framework.md)
- [x] [8a0d530] ch02:t23 — Audit explicit `gc=False` structs & `is_struct` checks across `vertebra.db` (tasks/t23-gc-audit-db.md)
- [x] [8a0d530] ch02:t24 — Audit explicit `gc=False` structs & `is_struct` checks across `vertebra.extensions` (tasks/t24-gc-audit-extensions.md)
- [x] [8a0d530] ch02:t25 — Audit explicit `gc=False` structs & `is_struct` checks across `vertebra.agent` (tasks/t25-gc-audit-agent.md)
- [x] [8a0d530] ch02:t26 — Audit explicit `gc=False` structs across `build`/`cli`/`storage`/`telemetry`/`testing` & add repo-wide AST GC regression test (tasks/t26-gc-audit-build-cli-storage-telemetry-and-guard.md)
- [ ] `ch02:t27` — Resolve MCP tool dependency bindings from the hints the Tool resolved at construction (`tasks/t27-mcp-tool-bindings-from-resolved-hints.md`)
- [ ] `ch02:t28` — Assert the A2A bridge request by its JSON wire shape (`tasks/t28-a2a-bridge-test-asserts-wire-shape.md`)

### Execution Order

1. **Step 1 (Parallel)**: `ch02:t01`, `ch02:t02`, `ch02:t08`.
2. **Step 2 (Parallel)**: `ch02:t03`, `ch02:t04`, `ch02:t09`, `ch02:t20`, `ch02:t21`, `ch02:t22`, `ch02:t23`, `ch02:t24`, `ch02:t25`.
3. **Step 3 (Parallel)**: `ch02:t05`, `ch02:t06`, `ch02:t14`, `ch02:t15`, `ch02:t16`, `ch02:t17`, `ch02:t18`, `ch02:t19`.
4. **Step 4 (Serialized Extension Rebuild)**: `ch02:t10` (runs `make dev-ext EXT=core` and `uv run --no-sync python -m mypy.stubtest vertebra._vertebra` alone with zero concurrent Python pytest workers).
5. **Step 5 (Parallel)**: `ch02:t07`, `ch02:t11`, `ch02:t12`, `ch02:t13`.
6. **Step 6 (Final Check)**: `ch02:t26` (adds repo-wide module-qualified allowlist AST GC invariant check after all other chapter tasks finish).

### Chapter Verification Commands

Rebuild `vertebra._vertebra` after Rust edits (`t08`–`t10`) before running Python tests and stub checks:

```bash
make dev-ext EXT=core
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py -q
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/utils/serializers src/py/vertebra/_typing.py src/py/vertebra/utils/type_guards.py src/py/vertebra/utils/schema.py src/py/vertebra/utils/dispatch.py
uv run --no-sync mypy src/py/vertebra/utils/serializers src/py/vertebra/_typing.py src/py/vertebra/utils/type_guards.py src/py/vertebra/utils/schema.py src/py/vertebra/utils/dispatch.py
uv run --no-sync pytest src/py/tests/unit/test_typing.py src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/utils/test_utils_core.py src/py/tests/unit/utils/test_dispatch_schema_converters.py src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/agent/core/test_jsonrpc.py src/py/tests/unit/extensions/alchemy/test_cache.py src/py/tests/unit/extensions/fastapi/test_plugin.py src/py/tests/unit/extensions/django/test_orm.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/db/driver/test_capabilities.py src/py/tests/unit/framework/security/test_principal.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter State**: `active` (`status: stable`, `plan_revision: 4`, `plan_commit: ea74084`). `ch02:t01`–`ch02:t26` are on HEAD in commit `8a0d5302`.
- **Open Tasks**: `ch02:t27` passes the `Tool` signature and resolved hints into dependency binding inspection so `test_closure_local_di_type_dependency_stripped_from_schema_and_resolved` passes at any stack depth; `ch02:t28` makes `test_remote_a2a_bridge_sends_v03_slash_method` assert the JSON wire shape. The two tasks edit separate files and run together.
- **Run Order**: `ch02:t27` and `ch02:t28`, then `ch01:t20`–`ch01:t25`.
