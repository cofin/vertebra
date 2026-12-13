# Planner Notes: ch02-serializers-bridge-caches

## Live Runtime Verification Findings

1. **`msgspec 0.23.0` (installed in `.venv`)**:
   - `msgspec.inspect.is_struct(obj)` returns `True` only for `Struct` instances and `False` for `Struct` classes; `msgspec.inspect.is_struct_type(tp)` returns `True` only for `Struct` classes and `False` for instances. `type_guards.is_msgspec_struct` currently accepts both classes and instances, so it delegates to `is_struct(obj) or is_struct_type(obj)` while `is_msgspec_struct_type` delegates directly to `is_struct_type(obj)`.
   - `msgspec.json.Encoder(decimal_format=..., uuid_format=..., order=...)` and `msgspec.msgpack.Encoder(decimal_format=..., uuid_format=..., order=...)` natively format `Decimal` before `enc_hook` runs. Default `decimal_format="string"` matches existing `test_serializers.py` assertions (`decoded["decimal"] == "10.0"`), while `decimal_format="number"` and callable formatters are exposed through the unified pool key `(enc_hook, decimal_format, uuid_format, order)`.
   - `msgspec.json.Encoder.encode_lines` emits a trailing `\n` (`b'{"a":1}\n{"a":2}\n'`), whereas existing `encode_jsonl` tests assert no trailing `\n`. `encode_lines` / `encode_json_lines` expose standard trailing-newline NDJSON directly and `encode_jsonl` calls `encode_lines(items).removesuffix(b"\n")`. `Decoder.decode_lines` ignores blank and whitespace-only lines cleanly.
   - `msgspec.convert(mapping, type=TD, strict=False)` in `0.23.0` accepts non-dict `Mapping` implementations (`MappingProxyType`, custom `Mapping`), while non-mapping `Struct`/`dataclass`/ORM objects still raise `ValidationError: Expected object` even with `from_attributes=True`. `utils/schema.py` routes `Mapping` directly to `msgspec.convert` and converts `Struct`/`dataclass`/attribute objects to field dicts before `msgspec.convert(..., type=schema_type, strict=False)`.
   - `mypy 2.4.1` and `pyright 1.1.414` both support `typing_extensions.TypeForm`; importing `TypeForm` inside `if TYPE_CHECKING:` and quoting `"TypeForm[T]"` avoids any runtime dependency on `typing_extensions`, matches existing `TYPE_CHECKING`-only `typing_extensions` imports in `src/py/vertebra/framework/auth/accounts.py:45` and `src/py/vertebra/framework/security/_principal.py:22`, and remains valid after `ch08` removes `from __future__ import annotations`.

2. **Writable `bytearray` O(1) Export Probe (`#339`)**:
   - Live CPython 3.12 testing proved `buf.clear()` fails to raise `BufferError` on an empty exported `bytearray()` and releases backing capacity (`sys.getsizeof` drops from 4153 to 57). Calling `buf.pop()` (when `len(buf) > offset`) or `buf.append(0); buf.pop()` (when `len(buf) <= offset`) detects `ob_exports > 0` in O(1) for both empty and non-empty buffers without losing capacity.

3. **`pydantic_core 2.50.5` Buffer Behavior & `WsgiInput` Cursor (`#341`)**:
   - `SchemaValidator.validate_json` accepts `str`, `bytes`, or `bytearray`, and rejects `memoryview` with `pydantic_core.ValidationError` (a `ValueError` subclass, not `TypeError`). Both `src/rs/vertebra-py/src/msgspec_bridge.rs::decode_grpc_payload_slice` and `src/py/vertebra/utils/serializers/_zero_copy.py::_pyd_json_dec` previously caught only `TypeError`. `decode_pydantic_from_buffer` passes `PyBytes`/`PyByteArray` `buffer_owner_ptr` directly zero-copy and caches `pydantic_accepts_memoryview: AtomicBool` on `TypeDispatchEntry`, flipping it to `false` on `PyTypeError` or only when a `PyValueError` `PyBytes` retry succeeds so malformed JSON on call #1 never disables zero-copy for buffer-capable validators.
   - `src/rs/vertebra-py/src/wsgi/input.rs:14-20` defines `WsgiInputSource` (`Snapshot { batch, index }` and `Owned(Bytes)`) and `WsgiInput::decode_pydantic_json` advances `borrow.pos = len` before calling `decode_pydantic_from_buffer`. Passing `ptr::null_mut()` from `WsgiInput::decode_pydantic_json` avoids reading a post-EOF 0-byte view from `WsgiInput::__getbuffer__` and constructs `PyMemoryView_FromMemory(rem)` directly over the live unread bytes pinned by `source_clone`.

4. **`msgspec.msgpack.Ext` in `alchemy/cache.py` (`#343`)**:
   - Because `msgspec.msgpack.Encoder` natively converts `UUID`, `datetime`, `date`, `time`, and `Decimal` before invoking `enc_hook`, `alchemy/cache.py` emits `msgspec.msgpack.Ext(code, payload)` directly in `_encode_msgpack_column_value` for `format="msgpack"` and decodes in a single C pass via `decode_msgpack(data, ext_hook=...)`, preserving centralized serializer compliance and JSON marker fallback for `format="json"`.

5. **PyO3 0.30.1 Safety (`#340`)**:
   - `Py<T>::drop` checks `thread_is_attached()` and falls back to `state::register_decref`, so thread-local L1 weakref entries drop safely on worker thread exit.
   - `pyo3::sync::critical_section::with_critical_section` locks per-object `PyList` mutexes under `Py_GIL_DISABLED` (no-op on GIL builds). Snapshotting `Py_NewRef` element pointers inside `with_critical_section` before `PyObject_Vectorcall` prevents concurrent list resizing UAFs if the critical section suspends during Python callbacks.

6. **Module-Qualified Fixed-Point `gc=False` Audit (`#344`) & Sizing Rationale**:
   - Module-qualified AST fixed-point analysis of `src/py/vertebra/` found 558 explicit `gc=False` class definitions, 36 subclasses inheriting `gc=False`, and 3 `msgspec.defstruct(..., gc=False)` calls. Of the explicit definitions, 345 are strictly acyclic primitive/flat-tuple structs kept `gc=False`. The remaining 213 explicit class headers (including `gc=False` bases `_Wire`, `TypeNode`, `BaseDatabaseConfig`, `CompiledRouteBase`, and `_LocalAccountStateBase` covering all 19 inherited-only cyclic subclasses and generic `LocalAccountState`) hold cyclic-capable types (`dict`, `list`, `Any`, `Callable`, `Mapping`, `Sequence`, `Protocol`, `object`, `type[...]`, arbitrary mutable classes, generic `T`, or transitive cyclic structs).
   - All 20 feature/bridge tasks (`t01`–`t20`) own `1`–`3` production files. Mechanical one-line `, gc=False` removals across the remaining 129 audited files are grouped by subpackage into six tasks (`t21`–`t26`, `70`–`115` LOC each) rather than trivial 3-LOC tasks, closed by a module-qualified allowlist AST guard test in `t26`.
   - `src/py/vertebra/framework/security/_principal.py::CredentialRestrictions` stays `gc=False` because `__post_init__` freezes `tenant_roles` into `FrozenDict[str, frozenset[str]]` (a read-only `dict` subclass in `src/py/vertebra/utils/validation.py:20`) and `test_principal.py` verifies `gc.is_tracked(restrictions) is False`.
   - `src/py/vertebra/db/driver/capabilities.py::NotificationEvent` has `metadata: dict[str, Any]` and must move to `gc=True` with `test_capabilities.py` updated.

7. **Sequential Chapter Ordering & Shared-File Handoff with `ch01` and `ch03`**:
   - `ch02` executes first in Step 1 (`depends_on_chapters: []`), `ch01` executes second in Step 2 depending on `ch02`, and `ch03` executes in Step 3 depending on both. Eleven files are edited by `ch02` and then handed off to `ch01`: `src/rs/vertebra-py/src/request.rs`, `src/py/vertebra/_vertebra.pyi`, `src/py/vertebra/utils/serializers/__init__.py`, `src/py/vertebra/utils/serializers/_msgpack.py`, `src/py/vertebra/framework/_app.py`, `src/py/vertebra/server/_dispatch.py`, `src/py/vertebra/server/_handler_spec.py`, `src/py/vertebra/server/_responses.py`, `src/py/vertebra/server/_route_matcher.py`, `src/py/vertebra/testing/_client.py`, and `src/py/tests/unit/server/test_zero_copy_buffer.py`. Auditing `server/_responses.py` (`ResponseContentType`) and `server/_route_matcher.py` (`_RouteEntry`, `_CatchAllEdge`) directly in `ch02:t21` (and confirming `server/_asgi/_ws_bridge.py` has zero `gc=False` structs) guarantees `ch02:t26`'s AST GC guard passes with zero path exclusions before `ch01` begins. `ch02:t15` owns the single-pass typed `decode_json` upgrade of `src/py/vertebra/framework/queues/_sql.py:70-80`.

8. **Plan Revision 2 Rationale (Review Findings R-01 through R-09)**:
   - **R-01 (`ch02:t08`)**: Moved `UNWEAKREFABLE_LRU` lookup before miss classification and allocation. Cloned matching-hash candidates out under `MutexGuard` before calling `PyObject_RichCompareBool`, and moved replaced or evicted `Py<...>` entries out of `MutexGuard` and `RwLockWriteGuard` before drop.
   - **R-02 (`ch02:t09`, `ch02:t10`)**: Switched `WsgiInput::decode_pydantic_json` to pass `ptr::null_mut()` (matching live `WsgiInputSource` and avoiding post-EOF 0-byte `WsgiInput::__getbuffer__`), and narrowed `pydantic_accepts_memoryview` flipping to `PyTypeError` or successful `PyValueError` `PyBytes` retries.
   - **R-03 & R-09 (`ch02:t04`, `ch02:t05`, `ch02:t14`)**: Kept `JSONSerializer._encoder` as a dedicated eager `Encoder` separate from `_ThreadEncoderPool` (for `finalize.rs:363`) and dropped dead `JSONSerializer._sorted_encoder` and `MsgPackSerializer._encoder`. Switched `TypeCodecPlan` encoders to resolve calling-thread pooled encoders per call, renamed `OpenAPISpecBuilder.prewarm_schemas` to `_prewarm_schemas`, recorded the `TYPE_CHECKING`-only PEP 747 `TypeForm` exception, and corrected the roundtrip count from 10 to 11.
   - **R-04 & R-08 (`ch02:t21`–`ch02:t26`)**: Completed a full module-qualified AST fixed-point audit covering inherited `gc=False` bases (`_Wire`, `TypeNode`, `BaseDatabaseConfig`, `CompiledRouteBase`, `_LocalAccountStateBase`), `TYPE_CHECKING` and runtime generic `LocalAccountState`, transitive cyclic structs (`OffloadPlan`, `TelemetryConfig`, `MCPContinuationRecord`, `ApexOfflineSyncResult`, `VertebraConfig`, `LitestarA2AMount`, `LocalAuthConfig`, `RealtimeSession`/`RealtimeTicket`/`RoomSocket`, `IssuedWebSocketConnectToken`/`WebSocketHandshakeResult`, `QueryParameter`..`BodyKwarg`, `RedisConfig`/`SybaseConfig`/`ValkeyConfig`, `APIKeyConfig`, `OAuthProvider`, `Dependency`, `ValueGraphDivergence`, `ServerSideSessionConfig`, `_Entry`, `ListenRegistration`, `_CapturedDirectResult`, `ResponseContentType`, `_RouteEntry`, `_CatchAllEdge`), upgraded `ch02:t26`'s guard to a strict transitive allowlist, and corrected `CredentialRestrictions` docs to `FrozenDict`.
   - **R-05 (`ch02:t11`)**: Guarded `django/orm.py` direct `PyObject_VectorcallDict` dispatch with exact key-subset checks (`r.keys() <= field_set`) instead of length equality, and ordered `is_typed_dict(schema_type)` before `isinstance(first, schema_type)` and `plan.hydrate_rows` in `sqlspec/_driver/base.py`.
   - **R-06 (`ch02:t05`, `ch02:t07`)**: Added default `enc_hook: Callable[[Any], Any] | None = None` to `encode_json_into_arena`/`encode_msgpack_into_arena`, wrapped WASM decode inside `try ... finally: mv.release()` with view-alias detachment, widened `ch02:t07`'s `wasm/__init__.py` `read_set` to lines `42-125` to cover `WASMModuleConfig`, and cleaned `t07` prose.
   - **R-07 (`ch02/spec.md`, `ch02:t07`, `ch02:t10`, `ch02:t13`, `ch02:t26`)**: Fixed `ch02:t10`'s stubtest command to `uv run --no-sync python -m mypy.stubtest vertebra._vertebra`. Added all Step 2 Python tasks (`ch02:t03`, `ch02:t20`–`ch02:t25`) alongside Step 3 tasks in `ch02:t10`'s `depends_on` to enforce the Step 4 `make dev-ext EXT=core` barrier. Added `ch02:t11` and `ch02:t13` to `ch02:t26`'s `depends_on` so Step 6 waits for every prior task in the chapter, and aligned the eleven-file `ch02 -> ch01` handoff inventory with `ch01`'s live task manifests.

## Files Written

- [`spec.md`](spec.md)
- [`planner-notes.md`](planner-notes.md)
- `tasks/t01`–`tasks/t28` task worksheets (listed under Task Summaries)

## Task Summaries

- [`t01-msgspec-floor-guards-numpy`](tasks/t01-msgspec-floor-guards-numpy.md): Bump msgspec>=0.23.0, adopt is_struct/is_struct_type & cache NumPy handles
- [`t02-typing-gc-default-and-core-locks`](tasks/t02-typing-gc-default-and-core-locks.md): Flip BaseStruct/FrozenBaseStruct to gc=True & lock _typing.py and TypeDispatcher caches
- [`t03-schema-typeddict-typeform-and-lock`](tasks/t03-schema-typeddict-typeform-and-lock.md): Adopt TypeForm, TypedDict msgspec.convert & lock _MSGSPEC_FIELD_CACHE in utils/schema.py
- [`t04-thread-local-encoder-pool-and-json-codecs`](tasks/t04-thread-local-encoder-pool-and-json-codecs.md): Unify thread-local encoder pool & upgrade JSONSerializer codecs
- [`t05-msgpack-pool-ext-and-zero-copy-arena`](tasks/t05-msgpack-pool-ext-and-zero-copy-arena.md): Wire MsgPackSerializer ext_hook/pool & _zero_copy.py O(1) probes and bounded registry
- [`t06-jsonrpc-raw-and-queue-dataclass-keys`](tasks/t06-jsonrpc-raw-and-queue-dataclass-keys.md): Adopt msgspec.Raw in agent/core/jsonrpc.py & normalize dataclass queue keys
- [`t07-envelope-buffer-copy-reduction`](tasks/t07-envelope-buffer-copy-reduction.md): Cut envelope buffer copies in cache/_keys.py, broker/dbrpc.py & wasm/__init__.py
- [`t08-msgspec-bridge-l1-l2-lru-and-safety`](tasks/t08-msgspec-bridge-l1-l2-lru-and-safety.md): Rebuild msgspec_bridge.rs L1/L2/LRU cache, TypeDispatchEntry & free-threaded safety
- [`t09-msgspec-bridge-permutation-pydantic-decode-with`](tasks/t09-msgspec-bridge-permutation-pydantic-decode-with.md): Add ColumnPermutationPlan, zero-copy Pydantic decode & decode_with helpers in msgspec_bridge.rs
- [`t10-request-wsgi-decode-with-and-stubs`](tasks/t10-request-wsgi-decode-with-and-stubs.md): Expose Request.decode_with & WsgiInput.decode_with and update _vertebra.pyi stubs
- [`t11-sqlspec-django-no-tuple-rebuilds`](tasks/t11-sqlspec-django-no-tuple-rebuilds.md): Remove per-row tuple rebuilds in sqlspec/_driver/base.py and django/orm.py
- [`t12-fastapi-compiled-route-decoder`](tasks/t12-fastapi-compiled-route-decoder.md): Cache compiled body_decoder on FastAPI CompiledRoute via request.decode_with
- [`t13-alchemy-cache-msgpack-ext`](tasks/t13-alchemy-cache-msgpack-ext.md): Adopt msgspec.msgpack.Ext in extensions/alchemy/cache.py
- [`t14-openapi-batch-schema-components`](tasks/t14-openapi-batch-schema-components.md): Batch OpenAPI schema_components resolution in framework/openapi.py
- [`t15-queues-single-pass-typed-decode`](tasks/t15-queues-single-pass-typed-decode.md): Switch queue backends to single-pass typed decode_json
- [`t16-a2a-to-builtins-and-typed-decode`](tasks/t16-a2a-to-builtins-and-typed-decode.md): Replace A2A encode-decode roundtrips with to_json_builtins & typed decode_json
- [`t17-acp-to-builtins`](tasks/t17-acp-to-builtins.md): Replace ACP client, service, and proxy encode-decode roundtrips with to_json_builtins
- [`t18-agent-workflow-confirmation-gemini-to-builtins`](tasks/t18-agent-workflow-confirmation-gemini-to-builtins.md): Replace confirmation, workflow, and Gemini Live roundtrips with to_json_builtins
- [`t19-cli-acp-to-builtins-and-fixture-decode-lines`](tasks/t19-cli-acp-to-builtins-and-fixture-decode-lines.md): Replace CLI ACP roundtrip with to_json_builtins & use decode_json_lines in fixtures
- [`t20-lock-remaining-module-caches`](tasks/t20-lock-remaining-module-caches.md): Lock remaining shared module caches & adopt is_struct in sqlspec config
- [`t21-gc-audit-server`](tasks/t21-gc-audit-server.md): Audit explicit gc=False structs & is_struct checks across vertebra.server
- [`t22-gc-audit-framework`](tasks/t22-gc-audit-framework.md): Audit explicit gc=False structs & is_struct checks across vertebra.framework
- [`t23-gc-audit-db`](tasks/t23-gc-audit-db.md): Audit explicit gc=False structs & is_struct checks across vertebra.db
- [`t24-gc-audit-extensions`](tasks/t24-gc-audit-extensions.md): Audit explicit gc=False structs & is_struct checks across vertebra.extensions
- [`t25-gc-audit-agent`](tasks/t25-gc-audit-agent.md): Audit explicit gc=False structs & is_struct checks across vertebra.agent
- [`t26-gc-audit-build-cli-storage-telemetry-and-guard`](tasks/t26-gc-audit-build-cli-storage-telemetry-and-guard.md): Audit remaining build/cli/storage/telemetry/testing gc=False structs & add AST GC guard
- [`t27-mcp-tool-bindings-from-resolved-hints`](tasks/t27-mcp-tool-bindings-from-resolved-hints.md): Resolve MCP tool dependency bindings from the hints the Tool resolved at construction
- [`t28-a2a-bridge-test-asserts-wire-shape`](tasks/t28-a2a-bridge-test-asserts-wire-shape.md): Assert the A2A bridge request by its JSON wire shape

## Root Spec Issues

- The eleven-file `ch02 -> ch01` handoff and the Step 1–3 chapter order in finding 7 bind the root spec's chapter sequencing; `ch01` task manifests list the same files.

## Open Questions

None.
