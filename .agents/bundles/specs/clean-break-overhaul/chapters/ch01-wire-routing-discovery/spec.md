---
type: Spec
kind: Spec
parent_prd: null
parent_flow: clean-break-overhaul
chapter_id: ch01-wire-routing-discovery
title: "Chapter 01: Wire Protocol v2, Native Routing, Discovery & Ingress Wiring"
description: "Ship Wire Protocol v2, expose Rust matchit Router via PyO3 deleting server/_route_matcher.py, add Litestar path normalization, parameterized mounts, flattened mounted routes, unified SHA-256 discovery, native drive_native_batch raw headers, MsgPack type_encoders via ch02's unified serializer pool, media_type 500 errors, TLS XFCC/DER and WebSocket mount ingress wiring, and ASGI WS bridge fixes."
status: stable
state: active
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch02-serializers-bridge-caches
replan_trigger: null
current_task: ch01:t20
plan_revision: 4
plan_commit: ea74084
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-12T17:12:00Z"
tags:
  - wire-protocol
  - routing
  - discovery
  - ingress
  - pyo3
  - websocket
  - tls
sources:
  - id: ring-pair
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::ResponseFrameView
    title: "SHM response framing and ring pair"
  - id: transport-node
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::TransportNode
    title: "Request descriptor and slab transport layout"
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
    title: "In-process BatchBridge and SHM discovery channel codec"
  - id: core-router
    resource: repo:src/rs/vertebra-core/src/router.rs::normalize_typed_path
    title: "Core router module"
  - id: http-routing
    resource: repo:src/rs/vertebra-core/src/router.rs::Router
    title: "Native matchit HTTP router and RouteTable"
  - id: http-discovery
    resource: repo:src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache
    title: "Rust discovery cache and SHM update channel"
  - id: http-tls
    resource: repo:src/rs/vertebra-http/src/tls.rs::extract_client_identity_from_der
    title: "TLS client identity DER and XFCC parsers"
  - id: http-ws-mount
    resource: repo:src/rs/vertebra-http/src/ws_mount.rs::WsConfig
    title: "WebSocket upgrade configuration"
  - id: http-config
    resource: repo:src/rs/vertebra-http/src/config.rs::ServerConfig
    title: "HTTP server configuration and offload payload parsing"
  - id: http-server
    resource: repo:src/rs/vertebra-http/src/server.rs::ServerState
    title: "HTTP server state, TLS accept loop, and WS mount fields"
  - id: http-response
    resource: repo:src/rs/vertebra-http/src/response.rs::dispatch_request
    title: "HTTP request dispatch and WebSocket upgrade handling"
  - id: http-main
    resource: repo:src/rs/vertebra-http/src/main.rs::build_route_table_from_app
    title: "Python app route table and discovery collection"
  - id: py-transport
    resource: repo:src/rs/vertebra-py/src/transport.rs::submit_batch_raw
    title: "PyO3 transport initialization and response submission"
  - id: py-asgi-batch
    resource: repo:src/rs/vertebra-py/src/asgi/batch.rs::drive_native_batch
    title: "Native async batch driver in PyO3"
  - id: py-asgi-finalize
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked
    title: "Native response finalizer and direct-submit dispatch"
  - id: py-asgi-scope
    resource: repo:src/rs/vertebra-py/src/asgi/scope.rs::AsgiScope
    title: "Lazy ASGI scope view over request batches"
  - id: py-discovery
    resource: repo:src/rs/vertebra-py/src/discovery.rs::discovery_publish
    title: "PyO3 discovery publish and withdraw bindings"
  - id: framework-app
    resource: repo:src/py/vertebra/framework/_app.py::Vertebra
    title: "Core Vertebra application, mount registration, and discovery"
  - id: py-route-matcher
    resource: repo:src/py/vertebra/server/_route_matcher.py::RouteMatcher
    title: "Python route matcher slated for deletion"
  - id: py-handler-spec
    resource: repo:src/py/vertebra/server/_handler_spec.py::compile_handler_table
    title: "Route handler spec compilation and media-type handling"
  - id: py-responses
    resource: repo:src/py/vertebra/server/_responses.py::_encode_msgpack_body
    title: "Response serialization, error labeling, and direct-submit types"
  - id: serializers-msgpack
    resource: repo:src/py/vertebra/utils/serializers/_msgpack.py::MsgPackSerializer
    title: "Unified thread-local MessagePack serializer"
  - id: py-ws-bridge
    resource: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
    title: "ASGI WebSocket bridge session registry and forwarding"
  - id: py-stubs
    resource: repo:src/py/vertebra/_vertebra.pyi
    title: "Native _vertebra extension type stubs"
---

# Chapter 01: Wire Protocol v2, Native Routing, Discovery & Ingress Wiring

<!-- truth: start -->
- Chapter 01 executes after `ch02-serializers-bridge-caches` and delivers root requirements `R-01`, `R-02`, and `R-03`, closing nine open issues: `#346`, `#347`, `#348`, `#349`, `#350`, `#351`, `#354`, `#356`, and `#359`.
- Wire Protocol v2 replaces the dual `VRES` (20B) and `VRSF` (22B) SHM headers with one 24-byte `VRE2` (`0x56_52_45_32`) layout that preserves `flags: u16` on every response size including overflow (`#359`)[^ring-pair].
- `TransportNode` expands from 56 bytes to 64 bytes (`#[repr(C)]`, align 8) with `custom_method_len: u8` (`METHOD_TAG_CUSTOM = 255`) while preserving tags `7 => TRACE` and `8 => CONNECT` so arbitrary HTTP methods round-trip across SHM and embedded transports (`#346`)[^transport-node].
- Five PyO3 submission entry points collapse into two (`submit_batch_raw` for unary batches including `Response` instances, and `submit_stream_frame` for streams and trailers). `BatchBridge` errors propagate without silent drops, and unused `init_transport` sizing parameters and `VERTEBRA_SLOT_SIZE`/`VERTEBRA_SLOTS`/`VERTEBRA_BATCH_SIZE` env vars are removed[^py-transport].
- Rust `matchit` routing moves to `vertebra-core::router` (re-exported by `vertebra-http::routing`), preserving `ZPAGES_HANDLER_ID`, `REALTIME_HANDLER_ID`, `WEBSOCKET_HANDLER_ID`, `RouteResolution`, `catch_all_depth <= mount.depth`, and `trailing_slash_forms`, exposes `Router` through `vertebra._vertebra`, and deletes `src/py/vertebra/server/_route_matcher.py`[^core-router][^http-routing][^py-route-matcher].
- Path handling follows Litestar normalization (`//` collapse and trailing `/` folding while preserving verbatim `raw_path`, `#356`). Parameterized mount prefixes populate `scope["path_params"]` via `[name_len: u8][name][value_len: u16 LE][value]` (`#349`), and eagerly mounted `Vertebra` routes flatten with full ancestor chains and built-in middleware directly into the ingress `RouteTable`[^http-routing][^http-main][^framework-app].
- Discovery routing unifies on SHA-256 ETags, `DISCOVERY_HANDLER_ID` (`0xFFFE_0000_0000_0004`) worker fallback (counted in `may_serve`), and SHM publish/withdraw frames (`#347`, `#348`), deleting `_INSTANCES`, `_BUILDING_MOUNT_TARGET`, `activate_unbound_discovery`, and `_worker_discovery_paths` from `_app.py` and `worker.py`[^http-discovery][^core-bridge][^framework-app].
- `drive_native_batch` accepts `ResponseContentType.raw_header` and optional `ResponseContentType` directly in Rust (both `_dispatch.py` and `src/py/vertebra/server/worker.py::_process_native_batch`), deleting the `_with_route_content_type` async wrapper (`#354`). `_encode_msgpack_body` delegates to `ch02`'s unified thread-local pool in `utils/serializers/_msgpack.py` (`#350`), `ch01:t05` verifies `ResponseContentType` keeps `gc=True` (landed by `ch02:t21`), unrenderable 500 errors carry route `media_type` (`#351`), and `TopicSubscription` plus `GrpcResponseStream` join `_DIRECT_SUBMIT_TYPES`[^py-asgi-batch][^py-responses][^serializers-msgpack].
- Dormant TLS client-identity DER/XFCC parsers (`vertebra-http/src/tls.rs`) and `ServerState.ws_mounts: Vec<WsMount>` config (`server.rs`, `ws_mount.rs`, `config.rs`) wire into live ingress, and `server/_asgi/_ws_bridge.py` adds `_SESSION_OWNERS_LOCK` across all `_SESSION_OWNERS` accesses plus `_forward` cancellation handling[^http-tls][^http-server][^py-ws-bridge].
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter implements the wire-protocol, routing, discovery, response-dispatch, and ingress-wiring layer of `clean-break-overhaul` (`parent_flow: clean-break-overhaul`, `plan_commit: ac9f8e6`, `depends_on_chapters: [ch02-serializers-bridge-caches]`). Running after `ch02` lets Chapter 01 route MessagePack `type_encoders` directly through `ch02`'s unified thread-local encoder pool in `src/py/vertebra/utils/serializers/_msgpack.py` with zero redundant caches or file conflicts. Subsequent chapters (`ch03` through `ch08`) build on these wire contracts and native routing surfaces.

Inspection of the live workspace after PR stack `#338` confirmed five concrete problems addressed in this chapter:

1. **SHM framing split, missing custom HTTP methods, and redundant PyO3 submit functions (`#346`, `#359`)**: `vertebra-core/src/transport/ring_pair.rs` uses 20-byte `VRES` for unary frames (omitting `flags`) and 22-byte `VRSF` for streaming frames, causing small flagged frames to lose flag bits (`#359`)[^ring-pair]. `TransportNode` (56 bytes) maps HTTP methods only through a fixed tag table (`0..=8`, with `7 => TRACE`, `8 => CONNECT`), turning custom methods such as `PROPFIND` or `PURGE` into `"UNKNOWN"` (`#346`)[^transport-node]. `vertebra-py/src/transport.rs` exports five redundant submission functions (`submit_results`, `submit_response`, `submit_response_raw`, `submit_batch_raw`, `submit_raw_response`), silently returns `Ok(())` without submitting to `BatchBridge` when `submit_raw_response` receives a small non-streaming payload in embedded mode, swallows `TransportError::Disconnected` on embedded stream fallback, and accepts dead `init_transport` sizing parameters (`slot_size`, `slots`, `batch_size`)[^py-transport].
2. **Duplicated Python routing, path normalization drift, and unflattened mounts (`#349`, `#356`)**: `vertebra-http/src/routing.rs` wraps `matchit::Router`, while `vertebra-py` cannot import `vertebra-http` because `vertebra-http` depends on `vertebra-py` (under the `python` feature). As a result, `src/py/vertebra/server/_route_matcher.py` reimplements routing in Python, diverging from Rust on repeated slashes (`//`), trailing slashes, and parameterized mount prefixes (`routing.rs` rejects `{` in mounts)[^http-routing][^py-route-matcher]. Mounted `Vertebra` apps also bounce through Python `MountedAppRunner` instead of matching directly in the ingress radix tree[^http-main].
3. **Fragmented discovery routing and global app tracking (`#347`, `#348`)**: `vertebra-http/src/discovery.rs` computes FNV-1a ETags instead of SHA-256, SHM discovery frames encode only withdraw notices, and `src/py/vertebra/framework/_app.py` tracks live apps with module-global `_INSTANCES` (`WeakSet`), `_BUILDING_MOUNT_TARGET` (`ContextVar`), `activate_unbound_discovery()`, and `_worker_discovery_paths`[^http-discovery][^framework-app].
4. **Native dispatch gaps and serialization edge cases (`#350`, `#351`, `#354`)**: `_handler_spec.py` wraps async handlers carrying custom media types in a Python coroutine (`_with_route_content_type`) instead of passing `ResponseContentType.raw_header` and `ResponseContentType` into Rust `drive_native_batch` (`#354`)[^py-handler-spec][^py-asgi-batch]. `_encode_msgpack_body` ignores route `type_encoders` (`#350`), unrenderable return values on non-JSON routes label their `500` error response as `application/json` instead of the route `media_type` (`#351`), and `TopicSubscription` plus `GrpcResponseStream` are missing from `_DIRECT_SUBMIT_TYPES` (`ResponseContentType` `gc=True` is already landed by `ch02:t21` and verified by regression test in `ch01:t05`)[^py-responses][^py-asgi-finalize].
5. **Dormant ingress security/WS hooks and ASGI WS bridge races**: `vertebra-http/src/tls.rs` implements `TlsAcceptor::peer_identity` (`extract_client_identity_from_der`) and `normalize_trusted_proxy_headers` (XFCC), while `config.rs` hardcodes `MtlsConfig::default()` and `server.rs` initializes `ws_config`, `ws_allowed_origins`, `ws_supported_subprotocols`, and `ws_mounts` empty[^http-tls][^http-config][^http-server]. Meanwhile `server/_asgi/_ws_bridge.py` accesses `_SESSION_OWNERS` without a lock, pops `_SESSION_OWNERS` without verifying ownership, and lacks `CancelledError`/`RuntimeError` guards around `await asyncio.wrap_future(future)` in `_forward`[^py-ws-bridge].

## 2. Requirements, Concrete Contracts & Architecture

### Functional Requirements & Concrete Contracts

#### C-01. Unified 24-Byte `VRE2` SHM Response Frame (`#359`)

Replace `RESPONSE_MAGIC` (`"VRES"`, 20B) and `RESPONSE_STREAM_MAGIC` (`"VRSF"`, 22B) in `src/rs/vertebra-core/src/transport/ring_pair.rs` with one fixed 24-byte header (`RESPONSE_FRAME_MAGIC: u32 = 0x56_52_45_32`, `"VRE2"`, `pub const RESPONSE_HEADER_SIZE: usize = 24`)[^ring-pair]:

| Byte Offset | Size | Field | Encoding / Notes |
| --- | --- | --- | --- |
| `0..4` | 4 | `magic` | `0x56_52_45_32` (`"VRE2"`, little-endian) |
| `4..12` | 8 | `correlation_id` | `u64` LE |
| `12..14` | 2 | `status` | `u16` LE |
| `14..16` | 2 | `flags` | `u16` LE (`FLAG_FINAL`, `FLAG_STREAMING`, `FLAG_HEADERS_SENT`, `FLAG_TRAILERS`, `FLAG_ERROR`) |
| `16..20` | 4 | `headers_len` | `u32` LE |
| `20..24` | 4 | `body_len` | `u32` LE |
| `24..24+headers_len` | `headers_len` | `headers_raw` | Compact header wire format (`[name_len: u8][name][value_len: u16 LE][value]`) |
| `24+headers_len..end` | `body_len` | `body` | Raw response payload bytes |

- `ResponseData` adds `pub flags: u16`.
- `ResponseData::parse_frame` and `ResponseData::parse_slice` parse `VRE2`; `VROV` (`RESPONSE_OVERFLOW_MAGIC`) envelopes point to a named SHM region containing a complete 24-byte `VRE2` frame so overflow preserves `flags` verbatim.
- `send_response` writes `flags = crate::ipc::FLAG_FINAL`; `send_response_with_flags` and `send_stream_frame` write caller-supplied `flags` through the same 24-byte `write_response_frame` helper.
- `max_stream_frame_payload()` and `src/rs/vertebra-py/src/transport.rs::STREAM_FRAME_WIRE_OVERHEAD` subtract `RESPONSE_HEADER_SIZE` (`24`) instead of `22`.

#### C-02. 64-Byte `TransportNode` Custom HTTP Method Bytes (`#346`)

Expand `TransportNode` (`#[repr(C)]`, align 8) in `src/rs/vertebra-core/src/transport/mod.rs` from 56 bytes to 64 bytes (enforced by `const _: () = assert!(std::mem::size_of::<TransportNode>() == 64);`)[^transport-node]:

- Append `pub custom_method_len: u8` at offset 56 and `pub _reserved: [u8; 7]` at offsets 57..64.
- Add `pub const METHOD_TAG_CUSTOM: u8 = 255;` and `pub const MAX_CUSTOM_METHOD_LEN: usize = 64;`.
- Method tag helper `method_tag_from_str(method: &str) -> u8` preserves the live wire mapping `0..=8` for `GET`, `POST`, `PUT`, `DELETE`, `PATCH`, `HEAD`, `OPTIONS`, `TRACE`, `CONNECT` (case-insensitive, with `7 => "TRACE"` and `8 => "CONNECT"`), and returns `METHOD_TAG_CUSTOM` (`255`) for any other HTTP token.
- Layout in the request data slab appends custom method bytes directly after `peer_addr`: `TransportNode::custom_method_offset(&self) -> u32` returns `self.peer_addr_offset().wrapping_add(u32::from(self.peer_addr_len))`.
- `BatchSnapshot::method(&self, index: usize) -> &str` returns the static table string for `0..=8` or the UTF-8 custom method byte span from `InProcess`, `Slab`, or `ShmSlot` backing when `method_tag == METHOD_TAG_CUSTOM` (falling back to `"UNKNOWN"` only when `custom_method_len == 0` or invalid UTF-8). `BatchSnapshot::method_cow(&self, index: usize) -> Cow<'static, str>` returns `Cow::Borrowed` for standard tags `0..=8` and `Cow::Owned` for custom methods so `src/rs/vertebra-py/src/asgi/batch.rs:588` eliminates all `method_name()` calls in `vertebra-py` with zero heap allocation on standard HTTP verbs.
- Add `TransportError::InvalidRequest(&'static str)` and update `BatchSnapshot::validate_nodes` to check `usize::from(node.custom_method_len) <= MAX_CUSTOM_METHOD_LEN` and `peer_addr_end + custom_method_len <= slab_len`.
- `InProcessRequest` gains `pub custom_method: Bytes` and `with_custom_method(Bytes)` / `try_with_custom_method(Bytes)`; `BatchSnapshot::serialized_size` and `serialize_into` include `custom_method`; `src/rs/vertebra-http/src/batcher.rs::PendingRequest` gains `pub custom_method: Bytes`; `src/rs/vertebra-http/src/asgi_ws.rs:383` replaces hardcoded `56` with `std::mem::size_of::<TransportNode>()`; all 17 `method_name()` sites across `vertebra-py` (`request.rs`, `rsgi/http.rs`, `rsgi/scope.rs`, `wsgi/environ.rs`, `wsgi/runner.rs`, `asgi/scope.rs`, `asgi/batch.rs`, `asgi/protocol.rs`) read `batch.method(index)` or `batch.method_cow(index)`, widening `error_context()` and `ProtocolFinalizer::Native::error_meta` from `&'static str` to `&str` / `Cow<'static, str>`.

#### C-03. PyO3 Submit Collapse (5 -> 2), `BatchBridge` Error Propagation & `init_transport` Cleanup

- `vertebra._vertebra` exports exactly two response submission functions[^py-transport]:
  1. `submit_batch_raw(items: Sequence[Response | tuple[int, int, Buffer] | tuple[int, int, Buffer, Buffer | None]]) -> None`: accepts both `Response` instances (cloning Rust `Bytes` without copying on `BatchBridge`, compact-encoding `headers`) and 3/4-tuples. Writable buffers (`bytearray`, writable `memoryview`) copy before releasing the GIL.
  2. `submit_stream_frame(request_id: int, status: int, flags: int, headers: Sequence[tuple[bytes | str, bytes | str]] | None, body: Buffer) -> None`: handles streaming, chunked, and trailer frames (`FLAG_STREAMING | FLAG_TRAILERS | FLAG_FINAL`).
- Remove `submit_results`, `submit_response`, `submit_response_raw`, and `submit_raw_response` from `src/rs/vertebra-py/src/transport.rs`, `src/rs/vertebra-py/src/lib.rs`, and `src/py/vertebra/_vertebra.pyi` in `ch01:t19` after Python callers migrate (without modifying throwaway `submit_raw_response` in `ch01:t13`)[^py-stubs].
- Guarantee zero silent drops in `submit_batch_raw` and `submit_stream_frame`: neither may return `Ok(())` without delivering to `SHM_TRANSPORT` or `BatchBridge`, and `TransportError::Disconnected` or uninitialized transport must surface as `PyRuntimeError` (`StreamDelivery::Closed` surfaces as `PyConnectionResetError`).
- Provide one-line Python delegates `submit_response(response)` and `submit_response_raw(request_id, status, body, headers_raw=None)` inside `src/py/vertebra/server/_responses.py` forwarding to `submit_batch_raw` so internal callers (`worker.py`, `_dispatch.py`, `_mounts.py`, `_mount_pipeline.py`, `_asgi/_runner.py`) and existing monkeypatch test seams stay concise while `vertebra._vertebra` exposes only the 2 native functions. Update `src/py/vertebra/server/_asgi/_runner.py::_emit_trailers` to call `submit_stream_frame`.
- Simplify `init_transport(mode: str = "inprocess") -> None` by removing unused `slot_size`, `slots`, and `batch_size` parameters (using internal constants `DEFAULT_INPROCESS_SLAB_CAPACITY = 4096 * 64` and `DEFAULT_INPROCESS_ARENA_CAPACITY = 64`), and remove `VERTEBRA_SLOT_SIZE`, `VERTEBRA_SLOTS`, and `VERTEBRA_BATCH_SIZE` env reads from `src/py/vertebra/server/worker.py`.

#### C-04. Shared Rust `matchit` Router in `vertebra-core`, PyO3 Export, Litestar Normalization (`#356`), Parameterized Mounts (`#349`) & Flattened Routes

- Add `matchit` and `fnv` dependencies to `src/rs/vertebra-core/Cargo.toml` and move `Router`, `RouteTable`, `RouteMatch`, `RouteResolution::{Matched, NotFound, MethodNotAllowed}`, `RouterError`, `MatchedParams`, `HandlerId`, `MOUNT_HANDLER_BASE`, `ZPAGES_HANDLER_ID`, `REALTIME_HANDLER_ID`, `WEBSOCKET_HANDLER_ID`, `DISCOVERY_HANDLER_ID = 0xFFFE_0000_0000_0004`, `STANDARD_METHODS`, `standard_method_tag`, `handler_id`, `mount_handler_id`, `trailing_slash_forms`, `collapse_repeated_slashes`, and `normalize_request_path` into `src/rs/vertebra-core/src/router.rs` (renaming the path-parameter syntax error enum from `RouterError` to `PathSyntaxError` to eliminate the name collision). `src/rs/vertebra-http/src/routing.rs` re-exports these symbols via `pub use vertebra_core::router::*;`[^core-router][^http-routing].
- Preserve `Router::resolve_method(&self, method: &http::Method, path: &str) -> RouteResolution<'_>` (using `vertebra-core`'s existing `http` dependency), expose `Router::resolve_str(&self, method: &str, path: &str) -> RouteResolution<'_>`, preserve `catch_all_depth <= mount.depth` precedence and `trailing_slash_forms`, and do NOT add automatic `HEAD`-to-`GET` fallback (preserving `HEAD /admin` mount routing in `src/rs/vertebra-http/tests/it/router.rs:229-230`).
- **Litestar Path Normalization (`#356`)**:
  - `collapse_repeated_slashes(path: &str) -> Cow<'_, str>` collapses consecutive slashes (`//`, `///` -> `/`) while preserving a trailing `/` when present.
  - `normalize_request_path(path: &str) -> Cow<'_, str>` collapses repeated slashes and strips a trailing `/` when `len > 1`, keeping `"/"` for root (matching `litestar.utils.path.normalize_path`).
  - `Request.path` and `AsgiScope["path"]` expose the normalized path (`"/users/42"` for `"/users//42/"`), while `Request.raw_path` and `AsgiScope["raw_path"]` keep raw wire bytes untouched (`b"/users//42/"`). `AsgiScope` normalizes `full_path` before `strip_root_path` and runs `percent_decode_utf8` on the stripped path so `//api//items/` strips `root_path="/api"` cleanly without corrupting `%2F`.
- **Parameterized Mount Prefixes (`#349`)**:
  - `Router::add_mount` and `RouteTable::insert_mount_prefix_indexed` accept both static prefixes (`/api`) and parameterized prefixes (`/tenants/{tenant_id:int}`).
  - `MatchedParams<'a>` uses an enum (`Empty`, `Matchit(matchit::Params<'a, 'a>)`, `BorrowedPairs(Vec<(&'a str, &'a str)>)`, `OwnedPairs(Vec<(String, String)>)`) so owned collapsed paths compile cleanly without borrow-checker errors and parameterized mounts capture prefix parameters plus `matched_prefix_len`.
  - `MatchedParams::encode_compact_into` and `RouteMatch::encoded_params` write canonical `[name_len: u8][name][value_len: u16 LE][value]` pairs via `push_compact_pair` / `encode_path_params`.
  - Ingress `response.rs` passes `m.encoded_params()` into `PendingRequest.path_params` for both routes and mounts. `AsgiScope::new_with_shared_root` clears bit 16 of `deleted_known` when `!batch.path_params_raw(index).is_empty()` and decodes entry 16 (`"path_params"`) via `crate::headers::path_params_dict` (`iter_raw_headers`).
- **PyO3 `Router` & Deletion of `_route_matcher.py`**:
  - Expose `Router`, `RouteMatchResult`, and `normalize_request_path` in `src/rs/vertebra-py/src/router.rs` registered in `vertebra._vertebra` (`add_route`, `add_mount`, `resolve`, `allowed_methods`, `route_count`, `mount_count`).
  - Migrate `src/py/vertebra/testing/{_client.py, _mounts.py, _websocket.py}` and `src/py/vertebra/server/_vertebra_mount.py` (replacing `_child_for` with `PyRouter::add_mount`) onto PyO3 `Router`, then delete `src/py/vertebra/server/_route_matcher.py`[^py-route-matcher].
- **Flattening Mounted `Vertebra` Routes**:
  - Add `MountAncestor(msgspec.Struct, frozen=True)` and `FlattenedMountRoute(msgspec.Struct, frozen=True)` (default `gc=True`) plus `Vertebra.ingress_route_table()` in `src/py/vertebra/framework/_app.py` returning `(routes, mounts, flattened_handlers)`:
    - Recursively flattens eagerly mounted `Vertebra` child routes into `(method, joined_path, flat_handler_id)`. Tracks `used_ids = {hid for _, _, hid in routes}` and allocates sequential registration-order IDs from `1` while skipping `used_ids` (strictly below `0xFFFE_0000_0000_0000`, preventing collisions with 64-bit FNV-1a hashes or `u64` overflow). Records the outer-to-inner `ancestors: tuple[MountAncestor, ...]` chain on `FlattenedMountRoute`.
    - Retains a fallback `(prefix, mount_idx)` mount entry for non-`Vertebra` mounts, lazy string mounts, or any mounted `Vertebra` app (or descendant) having custom `404` handlers, `_static_mounts`, `discovery_documents`, non-`Vertebra` / lazy nested mounts, or WebSocket routes.
  - `src/rs/vertebra-http/src/main.rs::build_route_table_from_app` consumes `app.ingress_route_table()`[^http-main].
  - Add `strip_mount_prefix` and `compile_flattened_mount_spec` in `src/py/vertebra/server/_dispatch.py`. Execute `leaf_spec` through `_compile_worker_middleware_pipeline((), {entry.handler_id: leaf_spec}, leaf_ctx, executor)`, compile every ancestor's built-in (`build_builtin_middlewares(..., rust_offload_active=False)`) plus user middleware and exception context, and clear `_WORKER_MW_BG_TASKS`/`_WORKER_MW_SPECIAL` on ancestor exception fallback. Install and unwrap local `special_slot`/`bg_tasks` contextvars when the root app has no `app_middleware_pipeline`. Strip and rebind `Request` by segment count (passing `path_params=request.path_params or None` and recording concrete `root_path` in `child.state["root_path"]`) whenever any ancestor has middleware, built-ins, or custom exception handlers/hooks, or when the leaf inspects `Request`/`app`/`State`.

#### C-05. Unified Discovery Routing, SHA-256 ETag & Hook Removal (`#347`, `#348`)

- `vertebra-http/src/discovery.rs` computes ETags with `vertebra_core::util::sha256_hex` (`"\"<64-char-sha256>\""`), matching `DiscoveryDocument.__post_init__` in Python (`#347`)[^http-discovery].
- `WellKnownDiscoveryCache::resolve_outcome` returns `DiscoveryOutcome::{Served(DiscoveryResponse), FallbackToWorker, Miss}`. `apply_event` withdraws a cached document when `etag.is_empty() || doc.etag == etag` (so a stale withdraw carrying an older ETag never evicts a newer publish), inserts withdrawn paths into `withdrawn_paths`, and counts `entries ∪ withdrawn_paths` in `well_known_paths` / `other_paths` so `may_serve` stays true for withdrawn paths. `src/rs/vertebra-http/src/response.rs::dispatch_request_inner` routes `FallbackToWorker` to the worker with `handler_id = DISCOVERY_HANDLER_ID` (`0xFFFE_0000_0000_0004`).
- `vertebra-core/src/bridge.rs` introduces `DiscoveryEvent::{Publish(DiscoveryUpdate), Withdraw { path: String, etag: String }}`, `BatchBridge::withdraw_discovery`, and opcode-framed SHM discovery channel codecs (`SHM_DISCOVERY_OP_WITHDRAW = 0x01`, `SHM_DISCOVERY_OP_PUBLISH = 0x02`, `SHM_DISCOVERY_OP_PUBLISH_OVERFLOW = 0x03` using named SHM overflow region `"ds"`)[^core-bridge]. All temporary transition shims (`set_discovery_sink`, `DiscoverySink`, `encode_shm_discovery_frame`, `decode_shm_discovery_frame`, and `WellKnownDiscoveryCache::serve`) are removed in `ch01:t09` once all callers migrate.
- `vertebra-py/src/discovery.rs` encodes full publish updates over SHM (inline or `"ds"` overflow) and exports `discovery_withdraw(path: str, etag: str = "") -> bool`[^py-discovery].
- `src/py/vertebra/framework/_app.py` adds `withdraw_discovery_document(path: str) -> bool` and removes `_INSTANCES`, `_BUILDING_MOUNT_TARGET`, `building_mount_target()`, `mark_mount_target()`, `activate_unbound_discovery()`, `_mount_target`, and `_worker_discovery_paths` atomically with `worker.py` and `_mounts.py` in `ch01:t16` (`#348`)[^framework-app]. `worker.py` adds `DISCOVERY_HANDLER_ID` to `_RESERVED_HANDLER_IDS` and `_handle_reserved_request`, guards the `single_root_*` fast path against batches containing reserved handler IDs, and `_dispatch.py` dispatches `DISCOVERY_HANDLER_ID` requests directly from `discovery_documents`.

#### C-06. Native `drive_native_batch` `raw_header` (`#354`), MsgPack `type_encoders` (`#350`), Error `media_type` (`#351`) & `_DIRECT_SUBMIT_TYPES`

- `src/rs/vertebra-py/src/asgi/batch.rs::drive_native_batch` extends each item tuple to `(request_id, coro[, status_code[, request[, raw_header[, content_type]]]])`, storing `raw_header` and `content_type` on `ProtocolFinalizer::Native` for yielded coroutines as well[^py-asgi-batch].
- `src/rs/vertebra-py/src/asgi/finalize.rs::prepare_native_flushed_response` applies `raw_header` directly in Rust for `str`, `bytes`, `bytearray`, or `memoryview` without calling back into Python; for all other non-`Response` objects (including `None` and falsy values), when `content_type` (`ResponseContentType`) is provided, it reads `ct.getattr(intern!(py, "encode"))`: taking the JSON fast path when `None`, otherwise calling `encode(raw, None)` and submitting with `ct.getattr(intern!(py, "encoded_header"))`[^py-asgi-finalize].
- Replace `_with_route_content_type` in `src/py/vertebra/server/_handler_spec.py` with sync-only `ResponseContentType` metadata attachment (deleting the async wrapper closure, `#354`), remove `if not base_is_async:` at `src/py/vertebra/server/_handler_spec.py:1260`, and update BOTH `src/py/vertebra/server/_dispatch.py::dispatch_batch` and `src/py/vertebra/server/worker.py::_process_native_batch` to pass `spec.content_type.raw_header` and `spec.content_type` into `drive_native_batch` (preserving `not effective_ctx.type_encoders`) and `content_type=spec.content_type` into `_await_async_item`[^py-handler-spec].
- Add `encode_msgpack_bytes_with_encoders(data, type_encoders=None)` in `src/py/vertebra/utils/serializers/_msgpack.py` (re-exported in `utils/serializers/__init__.py`) backed by `ch02`'s lock-free thread-local pool `get_thread_msgpack_encoder` (`#350`), wire `src/py/vertebra/server/_responses.py::_encode_msgpack_body` to call it (zero separate locked cache in `_responses.py`), and verify `ResponseContentType` in `src/py/vertebra/server/_responses.py:90` retains `gc=True` (already flipped by `ch02:t21`)[^py-responses][^serializers-msgpack].
- Introduce `_UnrenderableMediaTypeError(ImproperConfigurationError)` carrying `response_content_type: str` in `src/py/vertebra/framework/_exceptions.py`, raised by `src/py/vertebra/server/_responses.py::_reject_body` / `_encode_text_body` and honored by `create_exception_response` so `500` JSON error payloads carry the route's resolved `media_type` header (`#351`).
- Register `TopicSubscription` and `GrpcResponseStream` (already imported from `vertebra._vertebra` at `_responses.py:24,27`) in `_DIRECT_SUBMIT_TYPES`, and check `crate::sse::TopicSubscription` explicitly in `src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked`.

#### C-07. Dormant TLS XFCC/DER & WebSocket Mount Ingress Wiring + ASGI WS Bridge Fixes

- **TLS XFCC/DER Ingress Wiring (`vertebra-http`)**:
  - `config.rs`: parse `VERTEBRA_TLS_CLIENT_AUTH` (`none` | `optional` | `required`), `VERTEBRA_TLS_CLIENT_CA`, and `OffloadPlanPayload.mtls` into `TlsConfig.mtls` (replacing hardcoded `MtlsConfig::default()`)[^http-config].
  - `tls.rs`: add `x-vertebra-mtls-sha256` to `PROXY_IDENTITY_HEADERS`, derive serde on `ClientAuthMode`/`MtlsConfig`, and expose `inject_verified_client_identity_headers` (reading live `ClientIdentity::{subject_cn, subject_alt_names, sha256_fingerprint}` and filtering URI SANs explicitly) plus `inject_xfcc_identity_headers` (writing parsed `ProxyAuthMetadata` XFCC fields into `HeaderMap`)[^http-tls].
  - `server.rs` & `response.rs`: capture `Option<Arc<ClientIdentity>>` once per accepted TLS connection via `TlsAcceptor::peer_identity` in `serve_tls`, pass `Option<&ClientIdentity>` into `dispatch_request`, run `normalize_trusted_proxy_headers(&mut parts.headers, raw_tcp_peer, identity_trusted)` BEFORE `proxy_headers.apply` overwrites `peer_addr`, inject parsed XFCC fields when `identity_trusted.is_trusted(raw_tcp_peer)`, and inject verified DER `peer_identity` headers last so direct mTLS always overrides proxy headers[^http-server][^http-response].
- **WebSocket Mount Ingress Wiring (`vertebra-http`)**:
  - `config.rs` & `ws_mount.rs`: add `WsMountConfig` (matching live `server::WsMount`: `path_prefix`, `topic`, `allowed_origins`, `supported_subprotocols`, `max_frame_size`, `max_message_size`, `ping_interval_secs`, `idle_timeout_secs`, `enable_permessage_deflate`, `fast_connect`, with no unenforced `max_connections`) and `ws_config: crate::ws_mount::WsConfig`, `ws_allowed_origins`, `ws_supported_subprotocols`, `ws_mounts: Vec<WsMountConfig>` to `ServerConfig` and `OffloadPlanPayload`, plus `VERTEBRA_WS_ALLOWED_ORIGINS` and `VERTEBRA_WS_SUPPORTED_SUBPROTOCOLS` env vars[^http-ws-mount][^http-config].
  - `server.rs` & `response.rs`: preserve `ServerState.ws_mounts: Vec<WsMount>` (and `ServerState::with_ws_mount`), populate `ServerState::{ws_config, ws_allowed_origins, ws_supported_subprotocols, ws_mounts}` from `ServerConfig` in `ServerState::new` (sorted longest `path_prefix` first), and keep existing `match_ws_mount` / `is_blocked_ws_mount_path` / `handle_ws_upgrade` PubSubBroker upgrade handling intact (noting worker `websocket.accept` lives in `asgi_ws.rs`, not `handle_ws_upgrade`)[^http-server][^http-response].
- **ASGI WebSocket Bridge (`server/_asgi/_ws_bridge.py`)**:
  - Introduce `_SESSION_OWNERS_LOCK = threading.Lock()` guarding all `_SESSION_OWNERS` reads, writes, and pops (`_handle_open:324`, `handle:188`, and `_release_session_owner`).
  - Store `loop: asyncio.AbstractEventLoop` in `_ActiveSession.__slots__`. In both `close_all` and `_drop_session`, release `_SESSION_OWNERS[conn_id]` via `_release_session_owner(conn_id, self, session.loop)` only when the entry matches `(self, session.loop)`.
  - In `_forward(self, owner, req)`, wrap `await asyncio.wrap_future(future)` to catch `asyncio.CancelledError` and `RuntimeError`: re-raise `CancelledError` only when `asyncio.current_task().cancelling() > 0`; otherwise call `self._submit_raw(req.request_id, 410, b"")` and return cleanly[^py-ws-bridge].

### Alternatives Considered

| Interface Shape | Module Depth | Locality of Change | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| **A. Shared `vertebra-core::router` (`matchit`) + unified 24B `VRE2` + 64B `TransportNode` + 2 PyO3 submit fns + flattened `RouteTable` + `DiscoveryEvent` SHM codec + `ch02` unified MsgPack pool** (`repo:src/rs/vertebra-core/src/router.rs::normalize_typed_path`, `repo:src/rs/vertebra-core/src/transport/ring_pair.rs::ResponseFrameView`, `repo:src/rs/vertebra-py/src/transport.rs::submit_batch_raw`, `repo:src/py/vertebra/utils/serializers/_msgpack.py::MsgPackSerializer`) | High: one routing tree, one normalization rule, one response frame format, one MsgPack thread-local encoder pool, and two PyO3 submission entry points across ingress, worker, and `TestClient` | High: wire framing lives only in `vertebra-core`, routing lives in `vertebra-core::router` re-exported by `vertebra-http` and `vertebra-py`, MsgPack encoding stays inside `utils/serializers/_msgpack.py`, and `server/_route_matcher.py` is deleted | 1 (thin PyO3 `Router` + `submit_batch_raw`/`submit_stream_frame`) | **Selected** |
| **B. Keep `matchit` inside `vertebra-http` only, patch Python `_route_matcher.py` for `#349`/`#356`, and add a third SHM response magic (`VRS2`) for small flagged frames** (`repo:src/py/vertebra/server/_route_matcher.py::RouteMatcher`, `repo:src/rs/vertebra-core/src/transport/ring_pair.rs::ResponseFrameView`) | Low: preserves duplicated Python and Rust route matchers and adds a third wire header parser branch | Low: every route, trailing-slash, or mount-prefix change requires synchronized Rust and Python edits | 3 (Python matcher, Rust matcher, 3 SHM frame parsers + 5 PyO3 submit functions) | Rejected: fails `#359` simplification and guarantees ongoing routing drift |
| **C. Wrap mounted `Vertebra` apps behind a second-hop Rust control-plane router with per-mount discovery caches** (`repo:src/rs/vertebra-core/src/router.rs::RouteTable`, `repo:src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache`) | Medium: avoids joining mount prefixes into `RouteTable` but splits radix routing and discovery state per mount | Low: touches `ServerState`, `RingPair`, `MountedAppRunner`, and worker bootstrap to track nested mount trees | 4 (root router, mount relay, per-mount discovery tables, control channel) | Rejected: adds lookup overhead and memory per mounted app |

### Non-Goals

- Do not alter `src/py/vertebra/utils/serializers/_json.py`, `src/rs/vertebra-py/src/msgspec_bridge.rs`, or `src/py/vertebra/_typing.py` (completed in `ch02-serializers-bridge-caches`; `ch01:t05` adds only `encode_msgpack_bytes_with_encoders` in `_msgpack.py` / `__init__.py` consuming `ch02`'s `get_thread_msgpack_encoder`).
- Do not add `RawJsonResponse` or `RawMsgPackResponse` (owned by `ch03-sqlspec-data-plane`).
- Do not drop `TIER_BIT_SMALL`, remove `Request.cached_headers`, or replace `dispatch_batch(submit=...)` with `TestResponseSink` (owned by `ch04-runtime-drivers-ingress-perf`).
- Do not delete unused `BatchWriter` slabs or split monoliths into packages (owned by `ch05-dead-code-and-dedup` and `ch06-monolith-rewrites`).
- Do not remove `from __future__ import annotations` repo-wide (owned by `ch08-annotations-docs-verification`).

### Failure Modes

- **Workspace compilation break when `TransportNode` expands from 56B to 64B**: Modifying `TransportNode` in `ch01:t01` breaks `vertebra-http` until `ch01:t07` lands and breaks `vertebra-py` until `ch01:t08` lands; because `vertebra-http` enables `default = ["python", "mimalloc"]` (which links `vertebra-py`), compiling `vertebra-http` with default features before `ch01:t08` finishes or while `ch01:t10`/`ch01:t11` edit `vertebra-py` would fail. Mitigation: Step 1 runs `ch01:t02` and `ch01:t04` BEFORE `ch01:t01` (Step 2, `vertebra-core` checks only); Step 3 (`ch01:t07`) and Step 4 (`ch01:t06`) verify `vertebra-http` with `--no-default-features --features tls,http3,compression,mimalloc` so `vertebra-py` is not pulled in while `ch01:t08`, `ch01:t10`, and `ch01:t11` edit `vertebra-py`; Step 5 (`ch01:t09`, depending on `t06`, `t10`, and `t11`) restores full default-feature `vertebra-http` verification once all `vertebra-py` tasks finish.
- **Intermediate PyO3 and `vertebra-server` binary mismatch**: Editing `vertebra-py` or `vertebra-http/src/main.rs` and running Python tests before rebuilding causes stale-extension or stale-server failures (`make dev-ext EXT=core` rebuilds only `_vertebra`, not `vertebra-server`). Mitigation: `t08`, `t10`, and `t11` validate Rust compilation via `cargo check`/`cargo clippy`, `t13` runs `make dev-ext EXT=core` before Python FFI/unit tests, `t16` removes any stale `release/vertebra-server` and builds `vertebra-server` via `cargo build -p vertebra-http --bin vertebra-server --features tls,http3,compression` before `t17`/`t18` live server integration tests run, and `t19` rebuilds both `_vertebra` and `vertebra-server` after deleting legacy PyO3 exports.
- **Intermediate PyO3 symbol removal break**: Deleting `submit_results`, `submit_response`, `submit_response_raw`, `submit_raw_response`, or `init_transport` sizing args before Python callers migrate would break imports mid-chapter. Mitigation: `t13` extends `submit_batch_raw` first, `t15`–`t18` migrate all Python callers and tests, and `t19` deletes the legacy Rust exports and updates `_vertebra.pyi` last.
- **Ancestor middleware, built-ins, or exception policy loss on flattened routes**: Flattening nested apps like `/sub/deep/ping` or `/zip/big` drops compression, CORS, AllowedHosts, or ancestor exception handlers if only the leaf app is compiled. Mitigation: `FlattenedMountRoute` stores the full `ancestors: tuple[MountAncestor, ...]` chain, `compile_flattened_mount_spec` compiles every ancestor's built-in (`build_builtin_middlewares(..., rust_offload_active=False)`) plus user middleware and exception context, and fallback mounts remain for custom 404, `_static_mounts`, `discovery_documents`, non-`Vertebra`/lazy mounts, and WebSockets.
- **Untrusted client forging mTLS headers or XFCC parsed after peer rewrite**: Clients sending raw `x-vertebra-mtls-subject` or `x-vertebra-mtls-sha256` headers over plain HTTP or untrusted proxies could spoof identity, and checking XFCC after `proxy_headers.apply` rewrites `peer_addr` checks the wrong peer. Mitigation: `t04` adds `x-vertebra-mtls-sha256` to `PROXY_IDENTITY_HEADERS`, and `t09` evaluates `normalize_trusted_proxy_headers` against `raw_tcp_peer` and `identity_trusted` before `peer_addr` is overwritten, injecting verified TLS peer identity headers last.

## 3. Documentation & OKF Knowledge Plan

Chapter 01 changes core wire, routing, discovery, and FFI contracts documented in three OKF v0.3 knowledge chapters (curated during closeout in `ch08`, tracked here for provenance):

- `.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md`: document 24-byte `VRE2` response framing, 64-byte `TransportNode` custom method slab offsets, and SHM discovery publish/withdraw opcode framing.
- `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md`: document `vertebra-core::router`, Litestar path normalization, parameterized mounts, flattened `Vertebra` routes, SHA-256 discovery ETags + `DISCOVERY_HANDLER_ID`, wired TLS XFCC/DER peer identity, and `WsMountConfig` ingress wiring.
- `.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`: document the 2-function submit surface (`submit_batch_raw`, `submit_stream_frame`), `init_transport(mode)`, PyO3 `Router`, `drive_native_batch` `raw_header` + `ResponseContentType`, and `_DIRECT_SUBMIT_TYPES`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement / Issue | Deliverable Summary | Implementing Tasks |
| --- | --- | --- |
| `R-01` / `#359` | Unified 24-byte `VRE2` SHM response frame keeping `flags` on small and overflow responses | `ch01:t01`, `ch01:t13` |
| `R-01` / `#346` | 64-byte `TransportNode` carrying custom HTTP method bytes end-to-end across core, HTTP, and PyO3 (`7 => TRACE`, `8 => CONNECT`) | `ch01:t01`, `ch01:t07`, `ch01:t08`, `ch01:t09`, `ch01:t10`, `ch01:t13` |
| `R-01` | Guarantee zero `BatchBridge` silent drops in `submit_batch_raw`/`submit_stream_frame`, collapse 5 PyO3 submit fns into 2, drop dead `init_transport` sizing params and env vars | `ch01:t13`, `ch01:t15`, `ch01:t16`, `ch01:t17`, `ch01:t19` |
| `R-02` | Move `matchit` `Router` to `vertebra-core::router`, expose via PyO3, delete `server/_route_matcher.py` | `ch01:t02`, `ch01:t11`, `ch01:t14`, `ch01:t17`, `ch01:t18`, `ch01:t19` |
| `R-02` / `#356` | Litestar path normalization (`//` and trailing `/`, untouched `raw_path`) across Rust and Python | `ch01:t02`, `ch01:t08`, `ch01:t10`, `ch01:t14`, `ch01:t18` |
| `R-02` / `#349` | Parameterized mount prefixes (`/tenants/{id:int}`) populated into `scope["path_params"]` via `[name_len: u8][name][value_len: u16 LE][value]` | `ch01:t02`, `ch01:t09`, `ch01:t10`, `ch01:t14`, `ch01:t15`, `ch01:t16` |
| `R-02` | Flatten mounted `Vertebra` routes with full ancestor chains, built-in middleware, and fallback mount retention into ingress `RouteTable` | `ch01:t16`, `ch01:t17` |
| `R-02` / `#347`, `#348` | Unified discovery routing, SHA-256 ETag, `DISCOVERY_HANDLER_ID` fallback (`may_serve` + `_RESERVED_HANDLER_IDS`), SHM publish/withdraw updates, remove `_app.py` `WeakSet`/`ContextVar` hooks and transition shims | `ch01:t01`, `ch01:t02`, `ch01:t06`, `ch01:t09`, `ch01:t11`, `ch01:t16`, `ch01:t17` |
| `R-02` | Wire dormant TLS client-identity DER/XFCC parsers (`tls.rs`) and `ServerState.ws_mounts: Vec<WsMount>` config (`server.rs`, `ws_mount.rs`, `config.rs`) into ingress | `ch01:t04`, `ch01:t09` |
| `R-03` / `#354` | Pass `ResponseContentType.raw_header` and optional `ResponseContentType` into Rust `drive_native_batch` from both `_dispatch.py` and `src/py/vertebra/server/worker.py::_process_native_batch`; delete `_with_route_content_type` async wrapper | `ch01:t05`, `ch01:t10`, `ch01:t17`, `ch01:t19` |
| `R-03` / `#350` | Wire `type_encoders` into `_encode_msgpack_body` via `ch02`'s unified thread-local pool in `utils/serializers/_msgpack.py` and verify `ResponseContentType` `gc=True` (landed by `ch02:t21`) | `ch01:t05` |
| `R-03` / `#351` | Label unrenderable 500 errors with route `media_type` | `ch01:t05` |
| `R-03` | Register `TopicSubscription` and `GrpcResponseStream` in `_DIRECT_SUBMIT_TYPES` and Rust finalize dispatch | `ch01:t05`, `ch01:t10` |
| `R-03` | Fix `_asgi/_ws_bridge.py` `_SESSION_OWNERS_LOCK`, owner-checked pop, and `CancelledError`/`RuntimeError` in `_forward` | `ch01:t03` |
| `R-03` | Compile explicit guard parameters and reflect their dependencies in OpenAPI | `ch01:t26` |

## 5. Implementation Plan

Every concurrent step contains tasks with separate `files:` and `tests:` sets, and every step leaves all verified crates compilable. `ch01:t12` was merged into `ch01:t08` (180 combined LOC covering all `vertebra-py` `TransportNode` literals plus Request/WSGI/RSGI `batch.method()` readers) and marked `deferred` to eliminate an unnecessary worker hop.

### Execution Steps

- **Step 1 (4 parallel)**: `ch01:t02`, `ch01:t03`, `ch01:t04`, `ch01:t05`
- **Step 2 (1 task, `vertebra-core` checks only)**: `ch01:t01`
- **Step 3 (2 parallel, `t07` verifies `vertebra-http` with `--no-default-features` while `t08` restores `vertebra-py`)**: `ch01:t07`, `ch01:t08`
- **Step 4 (3 parallel, `t06` verifies `vertebra-http` with `--no-default-features`)**: `ch01:t06`, `ch01:t10`, `ch01:t11`
- **Step 5 (1 task, verifies default `python` feature + removes transition discovery shims)**: `ch01:t09`
- **Step 6 (1 task, rebuilds `_vertebra`)**: `ch01:t13`
- **Step 7 (2 parallel)**: `ch01:t14`, `ch01:t15`
- **Step 8 (1 task, rebuilds `vertebra-server` binary)**: `ch01:t16`
- **Step 9 (1 task)**: `ch01:t17`
- **Step 10 (1 task)**: `ch01:t18`
- **Step 11 (1 task, final `_vertebra` + `vertebra-server` rebuild + stubtest)**: `ch01:t19`
- **Step 12 (5 parallel, separate files)**: `ch01:t20`, `ch01:t21`, `ch01:t22`, `ch01:t23`, `ch01:t25`
- **Step 13 (1 task, after `ch01:t23`)**: `ch01:t24`

- **Step 14**: `ch01:t26` follows `ch01:t22` in the OpenAPI module.

### Task Checklist

- [x] [ea60b4a] `ch01:t02` — Move `matchit` Router to `vertebra-core`, Litestar normalization, parameterized mounts, and `DISCOVERY_HANDLER_ID` (`tasks/t02-core-matchit-router-normalization-mounts.md`)
- [x] [ea60b4a] `ch01:t03` — Fix ASGI WebSocket bridge `_SESSION_OWNERS_LOCK`, owner-checked pop, and `_forward` cancellation handling (`tasks/t03-ws-bridge-owner-pop-and-forward.md`)
- [x] [ea60b4a] `ch01:t04` — Prepare TLS XFCC/DER identity helpers and WebSocket mount config parsing in `vertebra-http` (`tasks/t04-ingress-tls-xfcc-and-ws-config.md`)
- [x] [ea60b4a] `ch01:t05` — Wire MsgPack `type_encoders` via `ch02`'s serializer pool, verify `ResponseContentType` `gc=True` (landed by `ch02:t21`), label unrenderable `media_type` 500 errors, and update `_DIRECT_SUBMIT_TYPES` (`tasks/t05-msgpack-encoders-error-media-type-direct-types.md`)
- [x] [ea60b4a] `ch01:t01` — Wire Protocol v2 core frames (`VRE2` 24B, `TransportNode` 64B with `7 => TRACE` / `8 => CONNECT`, SHM discovery codec) (`tasks/t01-wire-v2-core-frames-and-node.md`)
- [x] [ea60b4a] `ch01:t07` — Wire 64B `TransportNode` (including `src/rs/vertebra-http/src/asgi_ws.rs:383`) and `PendingRequest.custom_method` across `vertebra-http` dispatchers (`tasks/t07-http-dispatchers-wire-v2-custom-methods.md`)
- [x] [ea60b4a] `ch01:t08` — Update `vertebra-py` Request, synthetic builders, WSGI, and RSGI readers for 64B `TransportNode`, `BatchSnapshot::method()`, and Litestar path normalization (`tasks/t08-pyo3-request-custom-methods-and-path-norm.md`)
- [x] [ea60b4a] `ch01:t06` — Upgrade `WellKnownDiscoveryCache` to SHA-256 ETags, `DiscoveryOutcome::FallbackToWorker` (`may_serve` + exact-ETag withdraw), and SHM publish/withdraw updates (`tasks/t06-discovery-sha256-etag-and-shm-updates.md`)
- [x] [ea60b4a] `ch01:t10` — Wire `AsgiScope` normalization and mount `path_params` (bit 16), `drive_native_batch` `raw_header`/`ResponseContentType`, `asgi/batch.rs` custom methods, and `TopicSubscription` finalize check (`tasks/t10-pyo3-asgi-scope-and-drive-native-raw-header.md`)
- [x] [ea60b4a] `ch01:t11` — Expose PyO3 `Router` and SHM discovery publish/withdraw bindings in `vertebra-py` (`tasks/t11-pyo3-router-and-discovery-bindings.md`)
- [-] `ch01:t12` — Merged into `ch01:t08` (`tasks/t12-pyo3-wsgi-rsgi-custom-methods.md`)
- [x] [ea60b4a] `ch01:t09` — Wire TLS peer identity, XFCC proxy headers (before peer rewrite), `WsMount` config, and `DISCOVERY_HANDLER_ID` into `server.rs` and `response.rs`, removing transition discovery shims (`tasks/t09-ingress-tls-ws-and-discovery-wiring.md`)
- [x] [ea60b4a] `ch01:t13` — Extend `submit_batch_raw` for `Response`, enforce `BatchBridge` error propagation, align `VRE2` 24B overhead, update `asgi/protocol.rs`, and rebuild `_vertebra` (`tasks/t13-pyo3-transport-batch-raw-and-bridge-fix.md`)
- [x] [ea60b4a] `ch01:t14` — Migrate `TestClient` routing, mounts, and WebSockets onto PyO3 `Router` with parameterized mounts and Litestar normalization (`tasks/t14-test-client-pyo3-router-and-param-mounts.md`)
- [x] [ea60b4a] `ch01:t15` — Add Python submit delegates in `_responses.py` and migrate `_mount_pipeline.py` and `_asgi/_runner.py` trailers and mount `path_params` (`tasks/t15-python-submit-migration-and-asgi-trailers.md`)
- [x] [ea60b4a] `ch01:t16` — Flatten mounted `Vertebra` routes with full ancestor chains in `_app.py` and `main.rs`, add `withdraw_discovery_document`, delete `WeakSet`/`ContextVar`/`activate_unbound_discovery` hooks across `_app.py`, `_mounts.py`, and `worker.py`, and add `DISCOVERY_HANDLER_ID` to `_RESERVED_HANDLER_IDS` (`tasks/t16-flatten-mounted-routes-and-remove-app-hooks.md`)
- [x] [ea60b4a] `ch01:t17` — Replace `_with_route_content_type` async wrapper, compile flattened mount specs (with built-in + user ancestor middlewares), wire `raw_header`/`ResponseContentType` in both `_dispatch.py` and `src/py/vertebra/server/worker.py::_process_native_batch`, and drop dead sizing env vars (`tasks/t17-worker-dispatch-raw-header-discovery-flattened.md`)
- [x] [ea60b4a] `ch01:t18` — Migrate `MountedAppRunner` (replacing `_child_for` with `PyRouter::add_mount`), delete `server/_route_matcher.py`, and update trailing-slash tests (`tasks/t18-delete-python-route-matcher.md`)
- [x] [ea60b4a] `ch01:t19` — Remove legacy PyO3 submit functions and `init_transport` sizing params, update `_vertebra.pyi` and all Rust/Python tests, rebuild `_vertebra`, and pass stubtest (`tasks/t19-remove-legacy-pyo3-submits-and-update-stubs.md`)
- [ ] `ch01:t20` — Remove the last references to the deleted Python route matcher from tests and server knowledge (`tasks/t20-remove-stale-route-matcher-references.md`)
- [ ] `ch01:t21` — Flatten a mounted `Vertebra` app only when no parent route or sibling mount reaches its prefix (`tasks/t21-flatten-only-isolated-mounts.md`)
- [ ] `ch01:t22` — Resolve PEP 695 return-type aliases without failing on names that exist only for type checkers (`tasks/t22-unwrap-unresolved-type-aliases.md`)
- [ ] `ch01:t23` — Hand ASGI apps the request path as sent (`tasks/t23-asgi-scope-path-as-sent.md`)
- [ ] `ch01:t24` — Rebuild mounted-app requests from the path as sent (`tasks/t24-mounted-apps-receive-path-as-sent.md`)
- [ ] `ch01:t25` — Route Django and WSGI fastpaths on the path as sent (`tasks/t25-extension-fastpaths-route-on-path-as-sent.md`)
- [ ] `ch01:t26` — Compile guard parameters and dependency declarations (`tasks/t26-guard-parameters-and-dependencies.md`)

### Chapter Verification Commands

Run these quiet checks after `ch01:t19` completes:

```bash
make dev-ext EXT=core
rm -f src/rs/target/release/vertebra-server
cargo build --manifest-path src/rs/Cargo.toml -p vertebra-http --bin vertebra-server --features tls,http3,compression
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http --features tls,http3,compression -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-py --all-targets --features tls,http3,compression -- -D warnings
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/utils/serializers/_msgpack.py src/py/vertebra/utils/serializers/__init__.py src/py/vertebra/framework/_app.py src/py/vertebra/framework/_exceptions.py src/py/vertebra/server/ src/py/vertebra/testing/ src/py/vertebra/_vertebra.pyi
uv run --no-sync mypy src/py/vertebra/utils/serializers/_msgpack.py src/py/vertebra/framework/_app.py src/py/vertebra/framework/_exceptions.py src/py/vertebra/server/ src/py/vertebra/testing/
uv run --no-sync pytest src/py/tests/unit/ffi/ src/py/tests/unit/server/ src/py/tests/unit/testing/ src/py/tests/unit/framework/test_response_content_type.py src/py/tests/integration/server/test_server_trailing_slash.py src/py/tests/integration/server/test_server_nested_vertebra.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter State**: `active` (`status: stable`, `plan_revision: 4`, `plan_commit: ea74084`). `ch01:t01`–`ch01:t19` are on HEAD in commit `ea60b4a6`; `ch01:t12` is deferred into `ch01:t08`.
- **Measured on `ea74084`**: `ruff`, `mypy`, `pyright`, `mypy.stubtest vertebra._vertebra`, `cargo fmt`, `cargo clippy`, and `cargo test` for `vertebra-core`, `vertebra-http`, and `vertebra-py` pass. The Python unit suite has one collection error and 36 failures, and `test_mount_and_parent_routes_share_a_prefix` fails at server startup.
- **Open Tasks**: `ch01:t20` (stale route matcher references: the collection error and two review setup tests), `ch01:t21` (mount flattening only for isolated prefixes: the startup `Conflict`), `ch01:t22` (unresolvable PEP 695 aliases: 24 `NameError` failures), `ch01:t23` (ASGI `scope["path"]` as sent), `ch01:t24` (mounted-app requests rebuilt from the path as sent), and `ch01:t25` (Django and WSGI fastpaths route on the path as sent: seven Django failures and one A2A route expectation). Two more failures belong to `ch02:t27` and `ch02:t28`.
- **Path Contract**: `Request.path` is normalized for native handlers; `Request.raw_path` is the bytes as sent; ASGI `scope["path"]`, WSGI `PATH_INFO`, and framework URL matching use the path as sent.
- **Run Order**: `ch01:t20`, `ch01:t21`, `ch01:t22`, `ch01:t23`, and `ch01:t25` edit separate files and run together; `ch01:t24` follows `ch01:t23`. The chapter verification commands above then run in full, plus `uv run --no-sync pytest src/py/tests/unit -q`.
