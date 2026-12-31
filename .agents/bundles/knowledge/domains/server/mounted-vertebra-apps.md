---
type: Guide
title: "Mounted Vertebra Apps in the Worker"
description: "How the worker resolves the mount tree, serves mounted Vertebra apps through MountedAppRunner and the native PyO3 Router, wraps protocol mounts in root middleware, activates discovery documents per joined prefix, picks WebSocket targets, and applies launch-time mount overrides."
status: stable
tags:
  - domains
  - server
  - worker
  - mounts
  - discovery
  - websocket
generated:
  by: flow/0.40.0
  at: "2026-12-12T01:56:52Z"
verified:
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-learn
    at: "2026-12-11T22:31:05Z"
    commit: e3b2529c
sources:
  - id: worker-tree
    resource: repo:python/vertebra/server/mounts/runners.py::build_mount_runners
    title: Worker mount tree and lifespans
  - id: flat-routing
    resource: repo:python/vertebra/framework/app/routing.py::build_ingress_route_table
    title: Flattened routes and fallback mounts
  - id: publish-documents
    resource: repo:python/vertebra/framework/app/discovery.py::publish_discovery_document
    title: Per-app discovery ownership
  - id: cache-discovery
    resource: repo:crates/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache
    title: Ingress discovery cache
  - id: asgi-mount
    resource: repo:crates/vertebra-py/src/asgi/channel.rs::AsgiStreamChannel
    title: Bounded ASGI stream handoff
  - id: rsgi-mount
    resource: repo:crates/vertebra-py/src/rsgi/mount.rs::RsgiMountProtocol
    title: RSGI mount response adapter
  - id: wsgi-mount
    resource: repo:crates/vertebra-py/src/wsgi/runner/mount.rs::WsgiMountCapture
    title: WSGI capture and iterator cleanup
  - id: worker
    resource: repo:python/vertebra/server/worker/runner.py
    title: "Mount tree walk, parent-first lifespans, mount runner builds, and WebSocket registry (python/vertebra/server/worker/runner.py)"
  - id: vertebra-mount
    resource: repo:python/vertebra/server/mounts/runners.py::MountedAppRunner
    title: "Runner serving a mounted Vertebra app and its protocol children"
  - id: matcher
    resource: repo:crates/vertebra-py/src/router.rs::PyRouter
    title: "PyO3 Router over vertebra-core's matchit router, shared by the worker and the test client"
  - id: dispatch
    resource: repo:python/vertebra/server/dispatch/batch.py::partition_batch
    title: "Batch partitioning with root discovery documents ahead of mounts"
  - id: pipeline
    resource: repo:python/vertebra/server/mounts/middleware.py::wrap_mount_runners
    title: "Root Python middleware wrapper for ASGI, RSGI, and WSGI mounts"
  - id: mounts
    resource: repo:python/vertebra/server/mounts/spec.py
    title: "Mount target resolution and launch-time mount overrides (python/vertebra/server/mounts/spec.py)"
  - id: app
    resource: repo:python/vertebra/framework/app/core.py::Vertebra
    title: "App-local discovery documents and active mount paths"
  - id: ws-bridge
    resource: repo:python/vertebra/server/protocols/asgi/ws_bridge.py::AsgiWebSocketRegistry
    title: "WebSocket target resolution, session ownership, and close frames"
  - id: asgi-ws
    resource: repo:crates/vertebra-http/src/asgi_ws.rs
    title: "Ingress WebSocket bridge pinning each connection to its home worker"
---

# Mounted Vertebra Apps in the Worker

<!-- truth: start -->
- `_collect_mount_tree` resolves each app's mounts once per worker, the first place the app appears, and records `Vertebra` targets under the `"vertebra"` protocol. Lazy `module:attr` targets resolve inside `building_mount_target()` and are marked with `mark_mount_target` [^worker] [^mounts].
- The root lifespan starts first. `enter_mount_lifespans` enters child lifespans after their parent. Cleanup unwinds in reverse order [^worker-tree].
- `build_mount_runners` prepares a `MountedAppRunner` for each joined Vertebra prefix. The child resolves its middleware with Rust offload disabled [^worker-tree].
- `MountedAppRunner.run` runs the parent's Python middleware around mounted dispatch (`handle` / child stream dispatch). When stripping matched segments and rebuilding the child `Request`, it copies parent `request.state` when `inherit_state=True` (default) while updating `root_path` for the child mount level [^vertebra-mount].
- The mounted app runs its own middleware, handlers, exception context, and `before_send` hooks, and then runs parent and root `before_send` hooks once in child-to-root order when `inherit_before_send=True` (default) [^vertebra-mount].
- `vertebra._vertebra.Router` wraps the `vertebra-core` matchit router that the ingress, the runner, and the test client share. The runner builds it once from `app.handler_index` and the child mounts. Exact methods take precedence over `ANY`. A `RouteMatchResult` identifies `found`, `method_not_allowed`, or `not_found` and carries `handler_id`, `is_mount`, `mount_index`, `matched_prefix_len`, `params`, and `allowed_methods`. `_dispatch_endpoint` tries the matched handler, a discovery document for `GET`, `HEAD`, and `OPTIONS`, a child mount, `405` with sorted `allow`, and `404`. Discovery documents are read from `app._discovery_documents` on each request, so documents published after startup need no rebuild [^matcher] [^vertebra-mount].
- Inside a mounted app, a route beats a child mount unless it is a catch-all whose fixed part has no more segments than the child's relative prefix; a discovery match always beats a child. `Router::settle` in `vertebra-core` holds this rule, so the ingress, the runner, and the test client apply it the same way. `"vertebra"` children dispatch via `handle` / `run`, and ASGI, RSGI, and WSGI children stream progressively through `drive_asgi_mount`, `drive_rsgi_mount`, and `drive_wsgi_mount` (passing `request.state` via `scope["state"]` / `environ["vertebra.state"]`) [^vertebra-mount][^pipeline].
- `partition_batch` identifies mount requests by the reserved handler tag. For isolated eager mounts, `build_ingress_route_table` can flatten child routes, preserving `inherit_state` / `inherit_before_send` metadata while retaining root `before_send` hooks on flat leaf handlers [^dispatch][^flat-routing].
- `wrap_mount_runners` leaves top-level ASGI, RSGI, and WSGI runners unwrapped only when the root has neither Python middleware nor applicable `before_send` hooks; otherwise it wraps them in `MiddlewareMountRunner` so middleware and `before_send` execute around streamed or unary responses. `"vertebra"` runners handle parent middleware and `before_send` directly [^pipeline].
- Root and parent `websocket_middleware` wrappers (`Vertebra(..., websocket_middleware=...)` and `mount(..., websocket_middleware=..., inherit_websocket_middleware=True)`) wrap both mounted native WebSocket handlers (`WebSocketRouteApp`) and mounted ASGI/RSGI WebSocket targets via `wrap_websocket_app` [^worker][^ws-bridge].
- `server/mounts/middleware.py` coordinates Python middleware, stream handoff and cleanup. `AsgiStreamChannel` bounds outstanding ASGI data. `WsgiMountCapture` collects WSGI output and `RsgiMountProtocol` handles RSGI response calls [^asgi-mount][^wsgi-mount][^rsgi-mount].
<!-- truth: end -->

## Discovery Documents

`framework/app/discovery.py` records each joined mount path on the app and republishes its documents when activated. Ancestor documents take precedence at the same full path. The ingress uses a quoted SHA-256 ETag unless the publisher supplies one [^publish-documents][^cache-discovery].

Withdrawing a document keeps worker fallback by default. For the visibility window after a shared-memory update, see [Server Runtime Limitations](server-runtime-limitations.md).

## WebSocket Targets

- **Order**: `_build_asgi_websocket_registry` matches native routes first, including routes on lazily mounted apps. It then tries ASGI and RSGI mounts at any depth by longest joined prefix, then the root target [^worker] [^ws-bridge].
- **Blocked prefixes**: Each WSGI prefix and each non-empty `Vertebra` prefix is blocked, so an upgrade there that no native route or longer ASGI or RSGI prefix claims gets `404` [^worker] [^ws-bridge].
- **Root targets**: The root target is the mount at joined prefix `""`. With two top-level root targets, the last one serves, as for HTTP. A root target from inside a mounted `Vertebra` app beside another root target raises `WorkerStartupError("/", "websocket")`, naming both apps [^worker].
- **Event loop**: Native WebSocket routes count toward `needs_event_loop`, so a root with only sync handlers still starts the worker loop. Bridge sessions run on the primary loop [^worker].
- `protocols/asgi/ws_bridge.py` forwards cross-thread frames to the owning loop. Cleanup pops the session owner only if the registry and event loop still match. Cancellation cannot release another worker’s ownership [^ws-bridge].
- **Close frames**: An ASGI `websocket.close`, a handshake security rejection, and the end of an app that returns without closing submit their last frame with `FLAG_STREAMING | FLAG_FINAL` [^ws-bridge].

## Launch-Time Mount Overrides

`build_mounted_app_from_env` reads `VERTEBRA_MOUNTS` from `--mount` and `[tool.vertebra.mounts]`. On a `Vertebra` base app, `_apply_mount_overrides` replaces the first own mount at a spec's prefix in place, drops later mounts at that prefix, and appends specs for new prefixes. `merge_mount_specs` lets a `--mount` flag replace a `pyproject.toml` entry at the same prefix [^mounts].

Mount lifecycle, worker dispatch, and protocol adapters are covered in [Python Server, Worker Loop & Protocol Adapters Domain](worker-and-protocols.md) and [ASGI, RSGI & WSGI Runners](../../architecture/worker/asgi-and-wsgi-runners.md).

[^worker]: `python/vertebra/server/worker/runner.py` — Mount tree walk, parent-first lifespans, mount runner builds, and WebSocket registry.
[^vertebra-mount]: `python/vertebra/server/mounts/runners.py::MountedAppRunner` — Runner serving a mounted `Vertebra` app and its protocol children.
[^matcher]: `crates/vertebra-py/src/router.rs::PyRouter` — PyO3 Router over `vertebra-core`'s matchit router, shared by the ingress, the worker, and the test client.
[^dispatch]: `python/vertebra/server/dispatch/batch.py::partition_batch` — Batch partitioning with root discovery documents ahead of mounts.
[^pipeline]: `python/vertebra/server/mounts/middleware.py::wrap_mount_runners` — Root Python middleware wrapper for ASGI, RSGI, and WSGI mounts.
[^mounts]: `python/vertebra/server/mounts/spec.py` — Mount target resolution and launch-time mount overrides.
[^app]: `python/vertebra/framework/app/core.py::Vertebra` — App-local discovery documents and active mount paths.
[^ws-bridge]: `python/vertebra/server/protocols/asgi/ws_bridge.py::AsgiWebSocketRegistry` — WebSocket target resolution, session ownership, and close frames.
[^asgi-ws]: `crates/vertebra-http/src/asgi_ws.rs` — Ingress WebSocket bridge pinning each connection to its home worker.
[^worker-tree]: `python/vertebra/server/mounts/runners.py::build_mount_runners` — Worker mount tree and lifespans.
[^flat-routing]: `python/vertebra/framework/app/routing.py::build_ingress_route_table` — Flattened routes and fallback mounts.
[^publish-documents]: `python/vertebra/framework/app/discovery.py::publish_discovery_document` — Per-app discovery ownership.
[^cache-discovery]: `crates/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache` — Ingress discovery cache.
[^asgi-mount]: `crates/vertebra-py/src/asgi/channel.rs::AsgiStreamChannel` — Bounded ASGI stream handoff.
[^rsgi-mount]: `crates/vertebra-py/src/rsgi/mount.rs::RsgiMountProtocol` — RSGI mount response adapter.
[^wsgi-mount]: `crates/vertebra-py/src/wsgi/runner/mount.rs::WsgiMountCapture` — WSGI capture and iterator cleanup.
