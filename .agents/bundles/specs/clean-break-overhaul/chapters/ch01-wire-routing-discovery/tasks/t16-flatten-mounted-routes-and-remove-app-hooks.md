---
type: Task
id: "ch01:t16"
chapter_id: ch01-wire-routing-discovery
title: "Flatten mounted Vertebra routes with ancestor chains in _app.py and main.rs, add withdraw_discovery_document, delete WeakSet/ContextVar hooks, and add DISCOVERY_HANDLER_ID to worker _RESERVED_HANDLER_IDS"
description: "Add MountAncestor and FlattenedMountRoute (msgspec.Struct) plus Vertebra.ingress_route_table() flattening eagerly mounted Vertebra routes into ingress RouteTable in main.rs, allow parameterized mount prefixes (#349), add withdraw_discovery_document, atomically delete WeakSet/ContextVar/activate_unbound_discovery/_worker_discovery_paths across _app.py, _mounts.py, and worker.py, and route DISCOVERY_HANDLER_ID via worker _RESERVED_HANDLER_IDS (#347, #348)."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch01:t15"
read_set:
  - "src/py/vertebra/framework/_app.py:85-185"
  - "src/py/vertebra/framework/_app.py:290-315"
  - "src/py/vertebra/framework/_app.py:595-645"
  - "src/py/vertebra/framework/_app.py:1295-1335"
  - "src/py/vertebra/framework/_app.py:1635-1700"
  - "src/py/vertebra/framework/_app.py:1915-1960"
  - "src/py/vertebra/server/_mounts.py:1-145"
  - "src/py/vertebra/server/_mounts.py:520-580"
  - "src/py/vertebra/server/worker.py:35-70"
  - "src/py/vertebra/server/worker.py:135-175"
  - "src/py/vertebra/server/worker.py:210-225"
  - "src/py/vertebra/server/worker.py:458-485"
  - "src/py/vertebra/server/worker.py:1048-1105"
  - "src/py/vertebra/server/worker.py:1290-1305"
  - "src/rs/vertebra-http/src/main.rs:219-310"
  - "src/py/tests/unit/server/test_discovery_documents.py:1-45"
  - "src/py/tests/unit/server/test_discovery_documents.py:52-71"
  - "src/py/tests/unit/server/test_discovery_documents.py:310-489"
files:
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/server/_mounts.py
  - src/py/vertebra/server/worker.py
  - src/rs/vertebra-http/src/main.rs
tests:
  - src/py/tests/unit/server/test_discovery_documents.py
  - src/py/tests/unit/framework/test_app.py
estimated_loc: 265
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: framework-app
    resource: "repo:src/py/vertebra/framework/_app.py::Vertebra"
    title: "Core Vertebra application, mount registration, and discovery"
  - id: http-main
    resource: "repo:src/rs/vertebra-http/src/main.rs::build_route_table_from_app"
    title: "Ingress RouteTable construction from Python app"
  - id: py-discovery
    resource: "repo:src/rs/vertebra-py/src/discovery.rs::discovery_publish"
    title: "PyO3 discovery withdraw binding"
  - id: worker-reserved
    resource: "repo:src/py/vertebra/server/worker.py::Worker"
    title: "Worker reserved handler IDs and single-root mount fast path"
tags:
  - mounts
  - routing
  - discovery
  - framework
  - rust
  - python
completed_at: 2026-12-12T23:02:05Z
blocked_reason: null
---

# Task ch01:t16 — Flatten mounted Vertebra routes with ancestor chains in _app.py and main.rs, add withdraw_discovery_document, delete WeakSet/ContextVar hooks, and add DISCOVERY_HANDLER_ID to worker _RESERVED_HANDLER_IDS

## Objective & Scope Boundary

Implement mounted `Vertebra` route flattening with full ancestor chains, parameterized mount registration, and atomic global discovery hook removal across `src/py/vertebra/framework/_app.py`, `src/py/vertebra/server/_mounts.py`, `src/py/vertebra/server/worker.py`, and `src/rs/vertebra-http/src/main.rs`:

1. **Flatten Mounted `Vertebra` Routes with Full Ancestor Chains**: Add `MountAncestor`, `FlattenedMountRoute` (`msgspec.Struct`, `frozen=True`, default `gc=True` per PY-04), and `Vertebra.ingress_route_table()` in `_app.py`. Consume `ingress_route_table()` in `src/rs/vertebra-http/src/main.rs::build_route_table_from_app` so eagerly mounted `Vertebra` child routes (including multi-level mounts like `/sub/deep`) register directly in the ingress `matchit` `RouteTable` while preserving fallback mounts whenever any mounted app or descendant needs them[^framework-app][^http-main].
2. **Parameterized Mount Prefixes (`#349`)**: Permit parameterized prefixes such as `"/tenants/{tenant_id:int}"` in `Vertebra.mount(...)`, normalizing repeated/trailing slashes while keeping parameter expressions intact.
3. **Atomic Discovery Hook Removal & `DISCOVERY_HANDLER_ID` Reservation (`#347`, `#348`)**:
   - Delete `_INSTANCES` (`WeakSet`), `_BUILDING_MOUNT_TARGET` (`ContextVar`), `building_mount_target()`, `mark_mount_target()`, `activate_unbound_discovery()`, `_mount_target`, and `_worker_discovery_paths` atomically across `_app.py`, `_mounts.py`, and `worker.py` (so `worker.py` never suffers an `ImportError` during `t16` verification)[^worker-reserved].
   - Add `Vertebra.withdraw_discovery_document(path: str, *, keep_worker_fallback: bool = True) -> bool` calling `vertebra._vertebra.discovery_withdraw`[^py-discovery].
   - In `worker.py`, add `_DISCOVERY_HANDLER_ID = DISCOVERY_HANDLER_ID` to `_RESERVED_HANDLER_IDS`, handle it in `_handle_reserved_request` via `_handle_discovery_request`, guard the single-root fast path (`src/py/vertebra/server/worker.py:1055-1083`) against batches containing any `_RESERVED_HANDLER_IDS` request, and peel off reserved requests before `partition_batch` in multi-request mixed batches.
   - Migrate `_mounts.py` to import `submit_response` from `vertebra.server._responses` instead of `vertebra._vertebra`.

Write zero inline `#` comments in Python; use PEP 585/604 types and Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/_app.py:85-185`, `290-315` — `__all__`, `_INSTANCES`, `_BUILDING_MOUNT_TARGET`, `__slots__`, `__init__` (`_mount_target`, `_worker_discovery_paths`).
- `src/py/vertebra/framework/_app.py:595-645` — `publish_discovery_document`.
- `src/py/vertebra/framework/_app.py:1295-1335` — `mount()`, prefix normalization, and mount list storage.
- `src/py/vertebra/framework/_app.py:1635-1700` — `_activate_discovery`, `_track_root_document`, `_send_discovery_document`, `_is_shadowed`.
- `src/py/vertebra/framework/_app.py:1915-1960` — `building_mount_target`, `mark_mount_target`, `activate_unbound_discovery`.
- `src/py/vertebra/server/_mounts.py:1-145` and `520-580` — `submit_response` import, `building_mount_target` / `mark_mount_target` calls in `resolve_mount_target`.
- `src/py/vertebra/server/worker.py:35-70`, `135-175`, `210-225`, `458-485`, `1048-1105`, `1290-1305` — `activate_unbound_discovery`, `requests_discovery_document`, `_worker_discovery_paths`, `_RESERVED_HANDLER_IDS`, single-root fast path, and `_handle_reserved_request`.
- `src/rs/vertebra-http/src/main.rs:219-310` — `build_route_table_from_app` and `collect_discovery_documents`.
- `src/py/tests/unit/server/test_discovery_documents.py:1-45`, `52-71`, and `310-489` — `test_discovery_publish_rejects_invalid_path` (`etag-overflows-frame` at line 64), `activate_unbound_discovery`, and `requests_discovery_document` single-root tests.

## Symbol & Signature Contracts

### `src/py/vertebra/framework/_app.py`

- Delete from module body and `__all__`:
  - `_INSTANCES` (`weakref.WeakSet`)
  - `_BUILDING_MOUNT_TARGET` (`contextvars.ContextVar`)
  - `building_mount_target()`
  - `mark_mount_target()`
  - `activate_unbound_discovery()`
  - `self._mount_target`, `self._worker_discovery_paths`, and `_track_root_document`.
- Add `MountAncestor` and `FlattenedMountRoute` as `msgspec.Struct` (default `gc=True` because they reference `Vertebra` apps and handler objects; never `@dataclass`):
  - `class MountAncestor(msgspec.Struct, frozen=True):`
    - `app: Vertebra`
    - `relative_prefix: str` (normalized prefix relative to the immediate parent, e.g. `"/sub"` or `"/deep"` or `"/tenants/{tenant_id:int}"`)
  - `class FlattenedMountRoute(msgspec.Struct, frozen=True):`
    - `handler_id: int`
    - `method: str`
    - `full_path: str`
    - `ancestors: tuple[MountAncestor, ...]` (outermost mounted child first, ending with the leaf `Vertebra` app owning `child_handler`; e.g. `(MountAncestor(sub, "/sub"), MountAncestor(deep, "/deep"))`)
    - `child_handler_id: int` (handler ID inside `ancestors[-1].app._handlers`)
    - `child_handler: HandlerInfo`
    - `child_callable: Callable[..., Any]` (bound handler callable from `ancestors[-1].app._handlers[child_handler_id]`)
  - Export `MountAncestor` and `FlattenedMountRoute` in `__all__`.
- Add `Vertebra.ingress_route_table(self) -> tuple[list[tuple[str, str, int]], list[tuple[str, int]], dict[int, FlattenedMountRoute]]`:
  - Collects root routes `(info.method, info.path, handler_id)` from `self._handler_index`.
  - Builds `used_ids: set[int] = {hid for _, _, hid in routes}` and initializes `next_id = 1` (never `max(hid) + 1`, because `make_handler_id` assigns full 64-bit FNV-1a hashes across `0..=0xFFFF_FFFF_FFFF_FFFF`, so `max + 1` can collide with `_RESERVED_HANDLER_IDS` / `_MOUNT_HANDLER_MASK` or overflow `u64` in `src/rs/vertebra-http/src/main.rs:244`).
  - Walks `self._mounts` in registration order `(mount_idx, (prefix, target, _protocol))`:
    - If `isinstance(target, Vertebra)`:
      - Recursively traverses `target` and any nested eager `Vertebra` mounts with `ancestors = (*parent_ancestors, MountAncestor(target, rel_prefix))` and `joined_prefix = join_prefix(parent_joined, rel_prefix)`, tracking `seen_app_ids: set[int]` to raise `ValueError("cyclic Vertebra mount detected")` on cycles.
      - For every route `(child_hid, info)` in `target._handler_index.items()`, joins `joined_prefix` + `info.path` (collapsing `//` and keeping `"/"` for root), advances `while next_id in used_ids: next_id += 1`, verifies `next_id < 0xFFFE_0000_0000_0000`, assigns `flat_id = next_id`, records `used_ids.add(flat_id)` and `next_id += 1`, appends `(info.method, full_path, flat_id)` to `routes`, and stores `flattened[flat_id] = FlattenedMountRoute(handler_id=flat_id, method=info.method, full_path=full_path, ancestors=ancestors, child_handler_id=child_hid, child_handler=info, child_callable=target._handlers[child_hid])`.
      - Appends `(prefix, mount_idx)` to fallback `mounts` whenever `target` OR ANY descendant `Vertebra` app needs fallback routing for unmatched paths under `prefix`:
        1. Registers a custom `404` or `NotFoundException` exception handler (`404 in app._exception_handlers or NotFoundException in app._exception_handlers`).
        2. Registers static file mounts (`bool(app._static_mounts)`).
        3. Holds discovery documents (`bool(app._discovery_documents)`).
        4. Contains any non-`Vertebra` nested mount or lazy string nested mount.
        5. Registers WebSocket routes (`bool(app._websocket_routes)`).
    - Else (non-`Vertebra` ASGI/WSGI/RSGI target or lazy string mount): appends `(prefix, mount_idx)` to `mounts`.
  - Returns `(routes, mounts, flattened)`.
- Update `Vertebra.mount(self, prefix: str, sub_app: Any, *, protocol: str = "auto", lazy: bool = True)`:
  - Accept parameterized segments `{name}` and `{name:type}` in `prefix` (reject empty segment names `{}` or unmatched braces with `ValueError`).
  - Keep existing prefix normalization and mount list registration without touching any global `WeakSet` or `ContextVar`.
- Add `Vertebra.withdraw_discovery_document(self, path: str, *, keep_worker_fallback: bool = True) -> bool`:
  - Normalizes `path` via `normalize_request_path`.
  - If `not keep_worker_fallback`, removes `normalized_path` from `self._discovery_documents` under `self._discovery_lock` and bumps `self._discovery_revision`; if `keep_worker_fallback`, keeps the document in `self._discovery_documents` so `DISCOVERY_HANDLER_ID` worker fallback serves it dynamically while ingress cache withdraws it.
  - Calls `discovery_withdraw(normalized_path, "")` and returns whether the document existed or withdrawal was published.
- Update `Vertebra.publish_discovery_document`: stores normalized path in `self._discovery_documents` and publishes via `discovery_publish(...)` for active `_mount_paths` without `_track_root_document` or `_mount_target`.

### `src/py/vertebra/server/_mounts.py`

- Replace `from vertebra._vertebra import submit_response` with `from vertebra.server._responses import submit_response`.
- Remove imports and calls to `building_mount_target` and `mark_mount_target` inside `resolve_mount_target` and `_collect_mount_tree`.

### `src/py/vertebra/server/worker.py`

- Remove `activate_unbound_discovery` import from `vertebra.framework._app` (line 45) and call inside `_start_runtime_mounts` (line 478).
- Remove `requests_discovery_document` import from `vertebra.server._dispatch` (line 62) and `self._worker_discovery_paths` attribute (`__slots__` line 169 and `__init__` lines 218-220).
- Import `DISCOVERY_HANDLER_ID` and `normalize_request_path` from `vertebra._vertebra`, and import `_discovery_response` from `vertebra.server._dispatch` plus `find_document` from `vertebra.server._discovery`.
- Add `_DISCOVERY_HANDLER_ID: int = DISCOVERY_HANDLER_ID` to `_RESERVED_HANDLER_IDS`:
  - `_RESERVED_HANDLER_IDS = frozenset({_ZPAGES_HANDLER_ID, _REALTIME_HANDLER_ID, _WEBSOCKET_HANDLER_ID, _DISCOVERY_HANDLER_ID})`
- Update `_handle_reserved_request` (`src/py/vertebra/server/worker.py:1293-1302`) to dispatch `handler_id == _DISCOVERY_HANDLER_ID` to a new `_handle_discovery_request(self, req: _NativeRequest, loop_pool: EventLoopPool) -> None`:
  - Normalizes `req.path` via `normalize_request_path`, checks `req.method in {"GET", "HEAD", "OPTIONS"}` and `document = find_document(self._discovery_documents, norm_path)`, rejecting `OPTIONS` when `not document.preflight_headers`.
  - When found: computes `response = _discovery_response(document, req)` and submits via `submit_response(response)` (or `_submit_with_before_send` when `self._exception_context.before_send` is configured).
  - When not found: submits `NotFoundException()` via `_submit_exception` when `self._has_custom_not_found`, else `submit_response(Response(404, b"not found", None, req.request_id))`.
- Update `_process_batch` (`src/py/vertebra/server/worker.py:1051-1088`):
  - Keep the fast single-request check `if batch_len == 1 and batch[0].handler_id in _RESERVED_HANDLER_IDS:`.
  - Guard the single-root fast path (`src/py/vertebra/server/worker.py:1055-1083`) with `and not any(req.handler_id in _RESERVED_HANDLER_IDS for req in batch)` so multi-request batches containing a `DISCOVERY_HANDLER_ID` (or other reserved) request are never swallowed by `single_root_asgi` / `single_root_rsgi` / `single_root_wsgi`.
  - Before calling `partition_batch(batch, ...)`: if `batch_len > 1` and any request in `batch` has `req.handler_id in _RESERVED_HANDLER_IDS`, peel off reserved requests to `self._handle_reserved_request(req, loop_pool)`, build `remaining = [req for req in batch if req.handler_id not in _RESERVED_HANDLER_IDS]`, return early if `not remaining`, and pass `remaining` into `partition_batch`.

### `src/rs/vertebra-http/src/main.rs`

- In `build_route_table_from_app`:
  - If `app_obj.hasattr("ingress_route_table")?`: call `app_obj.call_method0("ingress_route_table")?`, unpack `(routes, mounts, _flattened)`:
    - For each `(method, path, handler_id)` in `routes`, call `table.insert_with_id(&method, &path, handler_id)`.
    - For each `(prefix, mount_idx)` in `mounts`, call `table.insert_mount_prefix_indexed(&prefix, mount_idx)`.
  - Fall back to existing `handler_index` + `mounts` extraction only for non-`Vertebra` objects lacking `ingress_route_table`.

## Edge Cases & Error Semantics

- Both supervisor (`src/rs/vertebra-http/src/main.rs::build_route_table_from_app`) and worker (`worker.py` in `ch01:t17`) call `app.ingress_route_table()` on the same `Vertebra` app, guaranteeing identical sequential `flat_id` assignments across forked SHM workers and embedded threads. Even when a root route has an FNV-1a hash `>= 0xFFFE_0000_0000_0000` (including `0xFFFF_FFFF_FFFF_FFFF`), allocating from `1` while skipping `used_ids` guarantees every `flat_id` stays strictly in `1..0xFFFE_0000_0000_0000` with zero reserved-ID collisions or `u64` overflow.
- Cyclic `Vertebra` mounts (`a.mount("/b", b); b.mount("/a", a)`) raise `ValueError("cyclic Vertebra mount detected")` via `seen_app_ids`.
- Multi-level nested mounts (`root.mount("/sub", sub); sub.mount("/deep", deep)`) store `ancestors = (MountAncestor(sub, "/sub"), MountAncestor(deep, "/deep"))` and full path `"/sub/deep/ping"`.
- Mounted apps with `StaticFilesPlugin` (`_static_mounts`), `discovery_documents`, or custom `404` handlers retain their fallback mount prefix in `mounts` so unmatched static assets, discovery documents, and custom 404 routes still reach `MountedAppRunner`.
- `app.mount("/tenants/{tenant_id:int}", child)` with `@child.get("/orders/{order_id:int}")` flattens to `"/tenants/{tenant_id:int}/orders/{order_id:int}"`, allowing ingress `matchit` to extract both params in one lookup.
- Unmatched braces in `app.mount("/tenants/{id", child)` raise `ValueError`.
- Multi-request batches mixing `DISCOVERY_HANDLER_ID` and `_MOUNT_HANDLER_MASK` on a single-root-mounted app answer the discovery request from `self._discovery_documents` and dispatch the mount request to the mount runner without swallowing either request.

## Public-Seam Test Blueprint

- Update `src/py/tests/unit/server/test_discovery_documents.py`:
  - Update `test_discovery_publish_rejects_invalid_path` (lines 58–69): keep the three invalid-path cases (`relative-path`, `empty-path`, `path-over-180-bytes`) on `discovery_publish`, move the `etag-overflows-frame` (`"/" + "p" * 179`, `"e" * 76`) rejection assertion to `discovery_withdraw`, and assert `discovery_publish("/" + "p" * 179, b"{}", "application/json", "e" * 76)` succeeds without raising `ValueError` (now supported via SHM overflow / embedded `DiscoveryUpdate`).
  - Remove `activate_unbound_discovery` import and test (lines 21, 315-357). Rewrite lines 416-489 to test `DISCOVERY_HANDLER_ID` routing via `Worker` (covering single-request batches, multi-request mixed batches alongside `_MOUNT_HANDLER_MASK` on a single-root WSGI mount, `GET`/`HEAD`/`OPTIONS` preflight, trailing-slash normalization, and `404` after `withdraw_discovery_document(..., keep_worker_fallback=False)`). Assert `_MOUNT_HANDLER_MASK`-only batches hit the single-root fast path with zero per-request walk.
  - Add unit tests for `withdraw_discovery_document`, `FlattenedMountRoute` / `MountAncestor` (`msgspec.Struct`), high-hash root IDs (`>= 0xFFFE_0000_0000_0000`, including `0xFFFF_FFFF_FFFF_FFFF`) confirming flattened IDs start at `1` and skip `used_ids` below `0xFFFE_0000_0000_0000`, cyclic mount rejection, parameterized mount prefix validation, and fallback mount retention for custom 404, `_static_mounts`, and `discovery_documents`.
- Run `src/py/tests/unit/framework/test_app.py`.

## Verification

```bash
rm -f src/rs/target/release/vertebra-server
cargo build --manifest-path src/rs/Cargo.toml -p vertebra-http --bin vertebra-server --features tls,http3,compression
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
uv run --no-sync ruff check src/py/vertebra/framework/_app.py src/py/vertebra/server/_mounts.py src/py/vertebra/server/worker.py src/py/tests/unit/server/test_discovery_documents.py
uv run --no-sync mypy src/py/vertebra/framework/_app.py src/py/vertebra/server/_mounts.py src/py/vertebra/server/worker.py
uv run --no-sync pytest src/py/tests/unit/server/test_discovery_documents.py src/py/tests/unit/framework/test_app.py -q --tb=short
```

## Acceptance Criteria

- `_INSTANCES`, `_BUILDING_MOUNT_TARGET`, `building_mount_target`, `mark_mount_target`, `activate_unbound_discovery`, `_mount_target`, and `_worker_discovery_paths` are removed from `_app.py`, `_mounts.py`, and `worker.py`.
- `MountAncestor` and `FlattenedMountRoute` are `msgspec.Struct` (`frozen=True`, default `gc=True`), and `Vertebra.ingress_route_table()` records full ancestor chains and preserves fallback mounts for custom 404, `_static_mounts`, `discovery_documents`, non-`Vertebra`/lazy mounts, and WebSockets.
- `worker.py` handles `DISCOVERY_HANDLER_ID` via `_RESERVED_HANDLER_IDS` and protects single-root batches from swallowing reserved requests.
- `Vertebra.withdraw_discovery_document` calls `discovery_withdraw`, and parameterized mount prefixes pass `Vertebra.mount(...)` validation.
- All targeted Rust and Python checks pass.

## Notes & Discoveries

- `ch01:t17` immediately wires `src/py/vertebra/server/worker.py::_setup_runtime` to compile the `flattened` dict returned by `app.ingress_route_table()` (including every ancestor's built-in and user middleware) and finishes cleaning up `requests_discovery_document` in `_dispatch.py`.
