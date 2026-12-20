---
type: Pattern
title: Serialization & Python Utility Conventions
description: "How `vertebra.utils` centralizes JSON and MessagePack encoding and decoding, Rust-accelerated text/humanize/UUID primitives, type dispatch, schema hydration, async/sync bridging, free-threaded worker pools, optional imports, and config lookup."
status: stable
tags:
- patterns
- python
- serialization
- concurrency
- text
- humanize
generated:
  by: flow/0.26.0
  at: '2026-11-04T04:33:00Z'
verified:
- by: agent:flow-docs
  at: '2026-12-13T15:48:03Z'
  commit: 30416beb
- by: agent:codex
  at: '2026-11-29T02:53:38.051053+00:00'
  commit: 4a66a64f
- by: agent:flow-executor
  at: '2026-11-17T08:02:00Z'
  commit: 5a833832
- by: agent:flow-learn
  at: '2026-11-08T18:26:31.591504Z'
  commit: 067fa901
sources:
- id: codec-pool
  resource: repo:src/py/vertebra/utils/serializers/_schema.py::get_thread_json_encoder
  title: Thread-local encoder pools
- id: gc-bases
  resource: repo:src/py/vertebra/_typing.py::BaseStruct
  title: Struct bases and garbage collection
- id: codec-arena
  resource: repo:src/py/vertebra/utils/serializers/_zero_copy.py::_acquire_writable_arena_buf
  title: Safe scratch-buffer reuse
- id: json-codec
  resource: repo:src/py/vertebra/utils/serializers/_json.py
  title: JSON encoding and typed decoding
- id: src-vertebra-core-src-text-rs
  resource: repo:src/rs/vertebra-core/src/text.rs
  title: Rust implementation module (src/rs/vertebra-core/src/text.rs)
- id: src-vertebra-core-src-id-rs
  resource: repo:src/rs/vertebra-core/src/id.rs
  title: Rust implementation module (src/rs/vertebra-core/src/id.rs)
- id: src-vertebra-py-src-text-rs
  resource: repo:src/rs/vertebra-py/src/text.rs
  title: Rust implementation module (src/rs/vertebra-py/src/text.rs)
- id: src-utils-init-py
  resource: repo:src/py/vertebra/utils/__init__.py
  title: Python implementation module (src/py/vertebra/utils/__init__.py)
- id: src-utils-text-py
  resource: repo:src/py/vertebra/utils/text.py
  title: Python implementation module (src/py/vertebra/utils/text.py)
- id: src-utils-humanize-py
  resource: repo:src/py/vertebra/utils/humanize.py
  title: Python implementation module (src/py/vertebra/utils/humanize.py)
- id: src-utils-uuids-py
  resource: repo:src/py/vertebra/utils/uuids.py
  title: Python implementation module (src/py/vertebra/utils/uuids.py)
- id: src-utils-dispatch-py
  resource: repo:src/py/vertebra/utils/dispatch.py
  title: Python implementation module (src/py/vertebra/utils/dispatch.py)
- id: src-utils-schema-py
  resource: repo:src/py/vertebra/utils/schema.py
  title: Python implementation module (src/py/vertebra/utils/schema.py)
- id: src-utils-type-converters-py
  resource: repo:src/py/vertebra/utils/type_converters.py
  title: Python implementation module (src/py/vertebra/utils/type_converters.py)
- id: src-utils-type-guards-py
  resource: repo:src/py/vertebra/utils/type_guards.py
  title: Python implementation module (src/py/vertebra/utils/type_guards.py)
- id: src-utils-config-tools-py
  resource: repo:src/py/vertebra/utils/config_tools.py
  title: Python implementation module (src/py/vertebra/utils/config_tools.py)
- id: src-utils-module-loader-py
  resource: repo:src/py/vertebra/utils/module_loader.py
  title: Python implementation module (src/py/vertebra/utils/module_loader.py)
- id: src-utils-correlation-py
  resource: repo:src/py/vertebra/utils/correlation.py
  title: Python implementation module (src/py/vertebra/utils/correlation.py)
- id: src-utils-serializers-init-py
  resource: repo:src/py/vertebra/utils/serializers/__init__.py
  title: Python implementation module (src/py/vertebra/utils/serializers/__init__.py)
- id: src-utils-serializers-json-py
  resource: repo:src/py/vertebra/utils/serializers/_json.py
  title: Python implementation module (src/py/vertebra/utils/serializers/_json.py)
- id: src-utils-serializers-msgpack-py
  resource: repo:src/py/vertebra/utils/serializers/_msgpack.py
  title: Python implementation module (src/py/vertebra/utils/serializers/_msgpack.py)
- id: src-utils-serializers-schema-py
  resource: repo:src/py/vertebra/utils/serializers/_schema.py
  title: Python implementation module (src/py/vertebra/utils/serializers/_schema.py)
- id: src-utils-serializers-numpy-py
  resource: repo:src/py/vertebra/utils/serializers/_numpy.py
  title: Python implementation module (src/py/vertebra/utils/serializers/_numpy.py)
- id: src-utils-serializers-zero-copy-py
  resource: repo:src/py/vertebra/utils/serializers/_zero_copy.py
  title: Python implementation module (src/py/vertebra/utils/serializers/_zero_copy.py)
- id: src-utils-serializers-pydantic-py
  resource: repo:src/py/vertebra/utils/serializers/pydantic.py
  title: Unified Pydantic v2 inspection and bounded TypeAdapter cache (src/py/vertebra/utils/serializers/pydantic.py)
- id: src-utils-concurrency-py
  resource: repo:src/py/vertebra/utils/concurrency/__init__.py
  title: Python implementation package (src/py/vertebra/utils/concurrency)
- id: src-utils-concurrency-portal-py
  resource: repo:src/py/vertebra/utils/concurrency/_portal.py
  title: Python implementation module (src/py/vertebra/utils/concurrency/_portal.py)
- id: src-tests-unit-utils-test-concurrency-py
  resource: repo:src/py/tests/unit/utils/test_concurrency.py
  title: Python implementation module (src/py/tests/unit/utils/test_concurrency.py)
- id: src-storage-codec-ownership
  resource: repo:src/py/vertebra/storage/arrow.py::_CodecBridge
  title: Storage codec scheduling and cancellation ownership
---

# Serialization & Python Utility Conventions

<!-- truth: start -->
- No module under `src/py/vertebra` outside `utils/serializers/` calls `msgspec.json.encode`, `msgspec.json.decode`, `msgspec.msgpack.encode`, `msgspec.msgpack.decode`, `json.dumps`, `json.loads`, or `orjson`.
- With `msgspec>=0.23.0`, JSON and MessagePack bind thread-local `Encoder` instances directly (keyed by `(enc_hook, decimal_format, uuid_format)`), and `encode_json_bytes` fast-paths `dict`, `list`, and `msgspec.Struct` inputs directly past Pydantic attribute probes. Typed decoder tables publish copy-on-write snapshots [^codec-pool][^json-codec].
- `vertebra.utils.{text,humanize,uuids}` re-export mandatory compiled Rust functions directly from `vertebra._vertebra` (`vertebra-core::{text,id}`) and stdlib `uuid` without wrapper overhead, pure-Python `_py_*` fallback tables, or `_load_uuid_utils` test hooks, and `import_optional` fast-paths `sys.modules.get(module_name)` hits before probing `module_available`.
- `BaseStruct` and `FrozenBaseStruct` inherit `gc=True`. Set `gc=False` only after checking that all fields hold primitives or acyclic values. A frozen struct can still contain a mutable container that points back to it [^gc-bases].
- `async_` dispatches to `SyncPool.default()` only when `sys._is_gil_enabled()` returns `False`, and `SyncPool`, `CapacityLimiter`, and `PortalManager` rebuild their executor, semaphores, or provider when `os.getpid()` changes.
- `vertebra.utils.config_tools` reads `[tool.vertebra]` (falling back to `[tool.vtb]`) and `vertebra.telemetry.LoggingConfig` reads `[tool.vertebra.logging]`.
- A constant-time resize probe detects outstanding buffer exports. If a consumer still holds a view, the next encode uses fresh storage. `TypeCodecRegistry._cache` holds at most 1,024 plans, and `kind="attrs"` plans reuse `_default_zero_copy_{json,msgpack}_enc_hook` without a separate encoder-pool entry [^codec-arena][^src-utils-serializers-zero-copy-py].
- `normalize_fallback_value` and `to_json_builtins` convert `Decimal` to `str` and serialize Pydantic v2 objects exclusively via `__pydantic_serializer__` (or `model_dump(mode="json")`) with zero `.dict()` v1 fallbacks; unordered JSON-bytes hooks (`_normalize_json_bytes_value`, `_default_zero_copy_json_enc_hook`) and top-level fast paths emit `msgspec.Raw(ser.to_json(val))`, whereas `to_json_builtins`, `encode_json_sorted`, non-default format encoders, and MessagePack remain `Raw`-free [^json-codec][^src-utils-serializers-pydantic-py].
- `utils/serializers/pydantic.py` owns the 1,024-entry copy-on-write `TypeAdapter` cache (`get_pydantic_type_adapter`, `get_pydantic_list_adapter`); `utils/schema.py::to_schema` caches compiled `(single, batch)` hydrators per `(schema_type, normalize_nested)` and `can_vectorcall_hydrate_schema` rejects Pydantic models, `@pydantic.dataclasses.dataclass`, `TypedDict`, non-`type` annotations, and nested schemas [^src-utils-serializers-pydantic-py][^src-utils-schema-py].
- Use PEP 585 collections, PEP 604 unions and PEP 695 generics. For PEP 747 decoder targets, import `TypeForm` from `typing_extensions` under `TYPE_CHECKING` and quote `"TypeForm[T]"`. The import adds no runtime dependency [^json-codec].
<!-- truth: end -->

[`vertebra.utils`](../../../../../src/py/vertebra/utils/__init__.py)[^src-utils-init-py] is a namespace package (its `__init__.py` holds only a docstring) with no re-exports. Import from submodules. Module layout and lazy-import rules are covered in [module-and-class-layout](module-and-class-layout.md).

## 1. JSON & MessagePack Go Through `vertebra.utils.serializers`

`vertebra.utils.serializers` exposes JSON and MessagePack helpers backed by `JSONSerializer.default()` and `MsgPackSerializer.default()` [^src-utils-serializers-init-py].

| Function | Behavior |
|---|---|
| `encode_json(data, *, as_bytes=False)` | Returns `str` (or `bytes` with `as_bytes=True`), typed with overloads. |
| `encode_json_bytes(data)` | Returns UTF-8 `bytes` via direct thread-local `Encoder` binding, bypassing Pydantic attribute checks for `dict`, `list`, and `msgspec.Struct` inputs. Use it on hot paths and before writing to sockets, queues, or stores. |
| `encode_json_into(data, buffer, offset=0)` | `msgspec` `Encoder.encode_into` into a caller-owned `bytearray` with zero stdlib fallback. |
| `decode_json(data, *, decode_bytes=True, type=Any)` | Passes `Buffer \| str` directly to msgspec. With `decode_bytes=False` it returns a `bytes` input unchanged. |
| `format_json(value, *, indent=2)` | Pretty-prints with `msgspec.json.format`. |
| `encode_msgpack_bytes`, `encode_msgpack_into`, `decode_msgpack` | MessagePack codecs support extension payloads via `msgspec.msgpack.Ext`. |

`encode_json_lines` and `decode_json_lines` expose the encoder and decoder methods `encode_lines` and `decode_lines`. `to_json_builtins` produces JSON-compatible trees with `Decimal` values formatted as `str`, and `encode_json_sorted` (`order="sorted"`) and non-default format `JSONSerializer` instances route through `_normalize_supported_value` so `msgspec.Raw` never bypasses sorting or formatting [^json-codec]. Unordered JSON-bytes encoders (`encode_json_bytes`, `encode_json_into`, `JSONSerializer._encoder` with default `decimal_format="string", uuid_format="canonical"`) use `_normalize_json_bytes_value` and top-level `__pydantic_serializer__` fast paths (plus top-level `@pydantic.dataclasses.dataclass` interception in `encode_sorted` and `to_json_builtins`) to emit `msgspec.Raw(ser.to_json(val))` for Pydantic v2 models, Pydantic dataclasses, and `__get_pydantic_core_schema__` types [^json-codec][^src-utils-serializers-pydantic-py].

[`pydantic.py`](../../../../../src/py/vertebra/utils/serializers/pydantic.py)[^src-utils-serializers-pydantic-py] provides the unified 1,024-entry copy-on-write `_TYPE_ADAPTER_CACHE` (`get_pydantic_type_adapter`, `get_pydantic_list_adapter`, `get_pydantic_serializer`, `get_pydantic_validator`, `has_pydantic_core_schema`, `is_pydantic_schema_type`). [`_zero_copy.py`](../../../../../src/py/vertebra/utils/serializers/_zero_copy.py)[^src-utils-serializers-zero-copy-py] provides `TypeCodecRegistry` (`TypeCodecPlan` classification across `msgspec`, `pydantic` including compound and `__get_pydantic_core_schema__` targets, `dataclass`, `attrs`, `protobuf`, `raw_buffer`, and `generic`), folds `__attrs_attrs__` extraction into `_default_zero_copy_json_enc_hook` (`msgspec.Raw` for JSON) and `_default_zero_copy_msgpack_enc_hook` (`ser.to_python(..., mode="json")`, never `msgspec.Raw`, for MessagePack), exposes thread-local `bytearray` scratch-arena encoders (`encode_json_into_arena`, `encode_msgpack_into_arena`) and zero-copy gRPC LPM helpers (`encode_grpc_frame_bytes`, `encode_grpc_frame_into`, `decode_grpc_frame`, `decode_grpc_frames`), and forwards `hydrate_rows_vectorcall`, `hydrate_one_vectorcall`, and `TypeCodecPlan.orm_to_struct(..., no_lazy_load=False)` (`orm_to_struct_vectorcall`) to `vertebra._vertebra` when compiled while falling back cleanly during documentation builds (`--only-group doc`).

## 2. Base Structs, Schema Dumping & Cached Hydration (`_schema.py`, `schema.py`, `typing.py`)

[`vertebra.typing`](../../../../../src/py/vertebra/typing.py) and [`vertebra.utils.serializers`](../../../../../src/py/vertebra/utils/serializers/__init__.py) export four canonical `msgspec.Struct` base classes, each providing `.to_dict()`:
- `BaseStruct(Struct, gc=True, omit_defaults=True, repr_omit_defaults=True)` and `CamelizedBaseStruct(BaseStruct, rename="camel")` for mutable state objects.
- `FrozenBaseStruct(Struct, frozen=True, gc=True, omit_defaults=True, repr_omit_defaults=True)` and `FrozenCamelizedStruct(FrozenBaseStruct, rename="camel", frozen=True)` for immutable wire models and configs.

`normalize_fallback_value` and `_dump_msgspec_fields(value)` in [`_schema.py`](../../../../../src/py/vertebra/utils/serializers/_schema.py)[^src-utils-serializers-schema-py] convert `Decimal` to `str`, serialize Pydantic v2 instances strictly via `__pydantic_serializer__.to_python(value, mode="json")` (or `model_dump(mode="json")` on `BaseModel` subclasses without `__pydantic_serializer__`, with zero `.dict()` v1 fallbacks), and resolve `uuid.UUID` / `uuid_utils.UUID` through `resolve_uuid_utils_type()` and `is_uuid_instance(value)` for both `_json.py` and `_msgpack.py`. In [`schema.py`](../../../../../src/py/vertebra/utils/schema.py)[^src-utils-schema-py], `to_schema` caches compiled `(single, batch)` hydrators per `(schema_type, normalize_nested)` in a 1,024-entry copy-on-write `_HYDRATOR_CACHE` (routing batch Pydantic sequences through cached `get_pydantic_list_adapter`), while `can_vectorcall_hydrate_schema` caches eligibility for flat safe `msgspec.Struct`, `@dataclass`, `@attrs.define`, and plain classes while returning `False` for Pydantic models, `@pydantic.dataclasses.dataclass`, `__get_pydantic_core_schema__`, `TypedDict`, non-`type` annotations, and nested or renamed schemas. CDC change-feed envelope decoding and shared-feed local fan-out rules are documented in [Query Pipeline, CDC & Multi-Tenancy](../../domains/data/query-pipeline-cdc-and-tenancy.md).

## 3. Native AsyncIO & Sync Bridging (`utils/concurrency/`)

| Symbol | Behavior |
|---|---|
| `async_(fn, *, limiter=None)` / `run_sync(fn, *args, limiter=None, abandon_on_cancel=True)` | Runs a blocking callable off the event loop. On free-threaded builds (`sys._is_gil_enabled() is False`) it runs on `SyncPool.default()`; otherwise it uses `asyncio.to_thread`. An optional `CapacityLimiter` bounds concurrency. |
| `run_(async_fn)` / `run_async(coro)` / `create_runner()` | Blocking bridge and runner helpers backed by `create_event_loop()` with automatic detection (`winloop`, `uvloop`, `zuvloop`, `rloop`, custom registered backends, `VERTEBRA_LOOP=module:factory`, or `asyncio`). Inside a running loop, `run_()` uses the global portal. |
| `SyncPool` | Lazily created `ThreadPoolExecutor` (`max_workers` default `2 × cpu_count`, thread prefix `vertebra-ft-sync`). `submit` / `submit_async` copy `contextvars`. The executor is rebuilt after `fork` (PID check). `SyncPool.default()` is a double-checked singleton. |
| `CapacityLimiter` | One `asyncio.Semaphore` per event loop (`WeakKeyDictionary`), reset after fork. Assigning `total_tokens` drops existing semaphores. |
| `CancelScope`, `shield_cleanup`, `TaskGroup`, `fail_after`, `move_on_after`, `create_memory_channel` | Native `asyncio` structured concurrency, cancellation shielding, timeout, and in-memory channel primitives. |
| `SyncLoopShardedResource[T]` / `AsyncLoopShardedResource[T]` | One resource per event loop from `factory` (`get()`) or async `factory` (`await get()`). |
| [`PortalProvider` / `Portal`](../../../../../src/py/vertebra/utils/concurrency/_portal.py)[^src-utils-concurrency-portal-py] | A background thread running its own event loop created via `create_event_loop()`. `PortalProvider.default()` returns the process-global `Portal`, restarting after fork or if the thread stops, and shutting down at exit. |

Storage codecs and `vertebra.extensions.sqlalchemy.dialects` also use `SyncPool`. Tests for the concurrency package are in [`test_concurrency.py`](../../../../../src/py/tests/unit/utils/test_concurrency.py)[^src-tests-unit-utils-test-concurrency-py].

### Storage codec callbacks

Use `SyncPool.submit` and retain its future when cleanup depends on actual worker exit. `_CodecBridge` submits one codec initialization, batch, or close operation at a time, while synchronous file callbacks use `run_coroutine_threadsafe` for native I/O on the caller loop. This keeps remote I/O off synchronous stores and prevents a background producer from decoding ahead of consumer demand.[^src-storage-codec-ownership]

Cancellation marks the bridge stopped, cancels pending cross-thread I/O, and waits for both the worker and actual loop-side tasks before closing the reader, writer, or producer. Shielded waits continue through further cancellation. Reason: cancelling a cross-thread future can finish that future before its coroutine unwinds; releasing the codec or generator sooner races with the still-running operation. Preserve the original cancellation after ownership is released.[^src-storage-codec-ownership]

## 4. Rust-Accelerated Text, Humanize, UUIDs & Runtime Utilities (`vertebra.utils`)

- [`text.py`](../../../../../src/py/vertebra/utils/text.py)[^src-utils-text-py] & [`vertebra-core/src/text.rs`](../../../../../src/rs/vertebra-core/src/text.rs)[^src-vertebra-core-src-text-rs]: Single-pass, zero-regex Rust state machines exposed directly on mandatory `vertebra._vertebra` (with zero pure-Python `_py_*` fallback tables or `_LATIN_FOLD_MAP` duplicates) for `snake_case`, `camelize`, `pascalize`, `kebabize`, `slugify`, `quote_identifier`, `quote_backtick_identifier`, `quote_bracket_identifier`, `quote_dialect_identifier`, `split_qualified_identifier`, `normalize_identifier`, `validate_identifier`, $O(1)$ `truncate_utf8_bytes` (`floor_char_boundary`), and `truncate`.
- [`humanize.py`](../../../../../src/py/vertebra/utils/humanize.py)[^src-utils-humanize-py] & [`vertebra-core/src/text.rs`](../../../../../src/rs/vertebra-core/src/text.rs): Rust-backed human-friendly formatting, English noun inflection, and unit parsing bound directly to `vertebra._vertebra` (`humanize`, `titleize`, `pluralize`, `singularize`, `ordinalize`, `humanize_bytes`, `parse_bytes`, `humanize_duration`, `parse_duration`, `humanize_number`, `humanize_rate`).
- [`uuids.py`](../../../../../src/py/vertebra/utils/uuids.py)[^src-utils-uuids-py] & [`vertebra-core/src/id.rs`](../../../../../src/rs/vertebra-core/src/id.rs)[^src-vertebra-core-src-id-rs]: `uuid3`, `uuid4`, `uuid5`, `uuid6`, `uuid7`, `nanoid`, `uuid_from_string`, `uuid_from_bytes`, and `uuid_from_int`. `uuid4()`, `uuid7()` (lock-free `AtomicU64` monotonic millisecond + 12-bit sequence counter), and `nanoid()` bind directly to `_vertebra.{uuid4_u128,uuid7_u128,nanoid_generate}` while `uuid3`, `uuid5`, and `uuid6` delegate to stdlib `uuid` without `_UuidBackend` or `_load_uuid_utils` test hooks.
- [`dispatch.py`](../../../../../src/py/vertebra/utils/dispatch.py)[^src-utils-dispatch-py], [`schema.py`](../../../../../src/py/vertebra/utils/schema.py)[^src-utils-schema-py], [`type_converters.py`](../../../../../src/py/vertebra/utils/type_converters.py)[^src-utils-type-converters-py], and [`type_guards.py`](../../../../../src/py/vertebra/utils/type_guards.py)[^src-utils-type-guards-py]: $O(1)$ MRO-cached `TypeDispatcher[T]`, `transform_dict_keys`, `to_schema`, `to_value_type`, `build_decimal_converter`, `build_nested_decimal_normalizer`, `build_uuid_coercions`, `time_iso_convert`, and runtime type guards (`is_readable`, `is_async_readable`, `is_typed_dict`, `is_attrs_schema`, `is_schema`, `is_schema_or_dict`, `is_schema_or_dict_sequence`, `get_msgspec_rename_config`, `extract_dataclass_fields`, `extract_dataclass_items`, `supports_close`).
- [`module_loader.py`](../../../../../src/py/vertebra/utils/module_loader.py)[^src-utils-module-loader-py] & [`config_tools.py`](../../../../../src/py/vertebra/utils/config_tools.py)[^src-utils-config-tools-py]: `import_app`, `import_string`, `import_optional` (fast-pathing `sys.modules.get(module_name)` hits and honoring `sys.modules[name] is None` before cached `module_available` probes), `import_optional_attr`, `module_to_os_path`, `ensure_module`, `ensure_{pyarrow,numpy,pandas}`, `lazy_exports`, `SingletonMeta`, `get_env`, `get_env_with_aliases`, `is_env_set`, `find_pyproject_toml`, `read_pyproject_section` (reading `[tool.vertebra]` with `[tool.vtb]` fallback), `get_config_val`, `get_config_val_with_aliases`, and `parse_odbc_connection_string`.
- [`correlation.py`](../../../../../src/py/vertebra/utils/correlation.py)[^src-utils-correlation-py]: `CorrelationContext` (`context()`, `extract_from_headers()`, `to_headers()`, `get_correlation_adapter()`).

Provenance sources: [^src-vertebra-py-src-text-rs], [^src-utils-serializers-numpy-py], [^src-utils-concurrency-py].

## API wire field names

Code generation reads the serialized field name from each msgspec descriptor. TypeScript, Zod and Valibot keep aliases such as WebAuthn `clientDataJSON`. Nested validator declarations initialize before the parent declarations that reference them. `test_codegen_zod.py` checks emitted aliases and ordering.

[^src-vertebra-core-src-text-rs]: `src/rs/vertebra-core/src/text.rs` — Rust implementation module (src/rs/vertebra-core/src/text.rs).
[^src-vertebra-core-src-id-rs]: `src/rs/vertebra-core/src/id.rs` — Rust implementation module (src/rs/vertebra-core/src/id.rs).
[^src-vertebra-py-src-text-rs]: `src/rs/vertebra-py/src/text.rs` — Rust implementation module (src/rs/vertebra-py/src/text.rs).
[^src-utils-init-py]: `src/py/vertebra/utils/__init__.py` — Python implementation module (src/py/vertebra/utils/__init__.py).
[^src-utils-text-py]: `src/py/vertebra/utils/text.py` — Python implementation module (src/py/vertebra/utils/text.py).
[^src-utils-humanize-py]: `src/py/vertebra/utils/humanize.py` — Python implementation module (src/py/vertebra/utils/humanize.py).
[^src-utils-uuids-py]: `src/py/vertebra/utils/uuids.py` — Python implementation module (src/py/vertebra/utils/uuids.py).
[^src-utils-dispatch-py]: `src/py/vertebra/utils/dispatch.py` — Python implementation module (src/py/vertebra/utils/dispatch.py).
[^src-utils-schema-py]: `src/py/vertebra/utils/schema.py` — Python implementation module (src/py/vertebra/utils/schema.py).
[^src-utils-type-converters-py]: `src/py/vertebra/utils/type_converters.py` — Python implementation module (src/py/vertebra/utils/type_converters.py).
[^src-utils-type-guards-py]: `src/py/vertebra/utils/type_guards.py` — Python implementation module (src/py/vertebra/utils/type_guards.py).
[^src-utils-config-tools-py]: `src/py/vertebra/utils/config_tools.py` — Python implementation module (src/py/vertebra/utils/config_tools.py).
[^src-utils-module-loader-py]: `src/py/vertebra/utils/module_loader.py` — Python implementation module (src/py/vertebra/utils/module_loader.py).
[^src-utils-correlation-py]: `src/py/vertebra/utils/correlation.py` — Python implementation module (src/py/vertebra/utils/correlation.py).
[^src-utils-serializers-init-py]: `src/py/vertebra/utils/serializers/__init__.py` — Python implementation module (src/py/vertebra/utils/serializers/__init__.py).
[^src-utils-serializers-json-py]: `src/py/vertebra/utils/serializers/_json.py` — Python implementation module (src/py/vertebra/utils/serializers/_json.py).
[^src-utils-serializers-msgpack-py]: `src/py/vertebra/utils/serializers/_msgpack.py` — Python implementation module (src/py/vertebra/utils/serializers/_msgpack.py).
[^src-utils-serializers-schema-py]: `src/py/vertebra/utils/serializers/_schema.py` — Python implementation module (src/py/vertebra/utils/serializers/_schema.py).
[^src-utils-serializers-numpy-py]: `src/py/vertebra/utils/serializers/_numpy.py` — Python implementation module (src/py/vertebra/utils/serializers/_numpy.py).
[^src-utils-serializers-zero-copy-py]: `src/py/vertebra/utils/serializers/_zero_copy.py` — Python implementation module (src/py/vertebra/utils/serializers/_zero_copy.py).
[^src-utils-serializers-pydantic-py]: `src/py/vertebra/utils/serializers/pydantic.py` — Unified Pydantic v2 inspection and bounded TypeAdapter cache (src/py/vertebra/utils/serializers/pydantic.py).
[^src-utils-concurrency-py]: `src/py/vertebra/utils/concurrency/__init__.py` — Python implementation package (src/py/vertebra/utils/concurrency).
[^src-utils-concurrency-portal-py]: `src/py/vertebra/utils/concurrency/_portal.py` — Python implementation module (src/py/vertebra/utils/concurrency/_portal.py).
[^src-tests-unit-utils-test-concurrency-py]: `src/py/tests/unit/utils/test_concurrency.py` — Python implementation module (src/py/tests/unit/utils/test_concurrency.py).

[^src-storage-codec-ownership]: `src/py/vertebra/storage/arrow.py::_CodecBridge` — Storage codec scheduling and cancellation ownership.
[^codec-pool]: `src/py/vertebra/utils/serializers/_schema.py::get_thread_json_encoder` — Thread-local encoder pools.
[^gc-bases]: `src/py/vertebra/_typing.py::BaseStruct` — Struct bases and garbage collection.
[^codec-arena]: `src/py/vertebra/utils/serializers/_zero_copy.py::_acquire_writable_arena_buf` — Safe scratch-buffer reuse.
[^json-codec]: `src/py/vertebra/utils/serializers/_json.py` — JSON encoding and typed decoding.
