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
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-learn
    at: "2026-12-11T22:31:05Z"
    commit: e3b2529c
sources:
  - id: worker
    resource: repo:src/py/vertebra/server/worker/runner.py
    title: "Mount tree walk, parent-first lifespans, mount runner builds, and WebSocket registry (src/py/vertebra/server/worker/runner.py)"
  - id: vertebra-mount
    resource: repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner
    title: "Runner serving a mounted Vertebra app and its protocol children"
  - id: matcher
    resource: repo:src/rs/vertebra-py/src/router.rs::PyRouter
    title: "PyO3 Router over vertebra-core's matchit router, shared by the worker and the test client"
  - id: dispatch
    resource: repo:src/py/vertebra/server/_dispatch.py::partition_batch
    title: "Batch partitioning with root discovery documents ahead of mounts"
  - id: pipeline
    resource: repo:src/py/vertebra/server/_mount_pipeline.py::wrap_mount_runners
    title: "Root Python middleware wrapper for ASGI, RSGI, and WSGI mounts"
  - id: mounts
    resource: repo:src/py/vertebra/server/_mounts.py
    title: "Mount target resolution and launch-time mount overrides (src/py/vertebra/server/_mounts.py)"
  - id: app
    resource: repo:src/py/vertebra/framework/app/core.py::Vertebra
    title: "Discovery activation, root document tracking, and mount target marking"
  - id: ws-bridge
    resource: repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry
    title: "WebSocket target resolution, session ownership, and close frames"
  - id: asgi-ws
    resource: repo:src/rs/vertebra-http/src/asgi_ws.rs
    title: "Ingress WebSocket bridge pinning each connection to its home worker"
---

# Mounted Vertebra Apps in the Worker

<!-- truth: start -->
- `_collect_mount_tree` resolves each app's mounts once per worker, the first place the app appears, and records `Vertebra` targets under the `"vertebra"` protocol. Lazy `module:attr` targets resolve inside `building_mount_target()` and are marked with `mark_mount_target` [^worker] [^mounts].
- `_start_runtime_mounts` starts the root lifespan first; `_enter_mount_lifespans` then enters each `Vertebra` and ASGI child after its parent, and the lifespan exit stack stops them in reverse. A failure raises `WorkerStartupError(joined_prefix, "lifespan")` [^worker].
- `_build_mount_runners` builds one `MountedAppRunner` per `Vertebra` mount and joined prefix. A mounted app resolves its middleware with `rust_offload_active=False` and runs every built-in fallback in Python; the root resolves with the process offload flag and drops built-ins Rust serves plus middleware whose class sets `rust_offloaded = True` [^worker].
- `MountedAppRunner.run` runs the parent's Python middleware around `handle`, which strips the matched segments from the original path, resolves the remainder with `Router.resolve(method, path)`, and rebuilds the request with `Request.from_parts(..., http_version=request.http_version)`. The rebuilt request keeps body, request ID, header items, TLS flag, and client, and starts with a fresh `request.state` [^vertebra-mount].
- The mounted app then runs its own middleware, handlers, exception context, and `before_send` hooks; the root's `before_send` hooks do not run on its responses [^vertebra-mount].
- `vertebra._vertebra.Router` wraps the `vertebra-core` matchit router that the ingress, the runner, and the test client share. The runner builds it once from `app.handler_index` and the child mounts. Exact methods take precedence over `ANY`. A `RouteMatchResult` identifies `found`, `method_not_allowed`, or `not_found` and carries `handler_id`, `is_mount`, `mount_index`, `matched_prefix_len`, `params`, and `allowed_methods`. `_dispatch_endpoint` tries the matched handler, a discovery document for `GET`, `HEAD`, and `OPTIONS`, a child mount, `405` with sorted `allow`, and `404`. Discovery documents are read from `app._discovery_documents` on each request, so documents published after startup need no rebuild [^matcher] [^vertebra-mount].
- Inside a mounted app, a route beats a child mount unless it is a catch-all whose fixed part has no more segments than the child's relative prefix; a discovery match always beats a child. `Router::settle` in `vertebra-core` holds this rule, so the ingress, the runner, and the test client apply it the same way. `"vertebra"` children are called through `handle`; ASGI, RSGI, and WSGI children get the request rebuilt at the joined path and answer buffered [^vertebra-mount].
- `partition_batch` answers a root discovery document before any mount, then routes mount requests by `MOUNT_HANDLER_BASE | mount_idx`. `dispatch_batch` schedules each `"vertebra"` request as a `runner.run(request, submit)` coroutine [^dispatch].
- `wrap_mount_runners` returns the list unchanged when the root has no Python middleware, so protocol mounts keep their native batch drivers. Otherwise it wraps each ASGI, RSGI, and WSGI runner in `MiddlewareMountRunner`. `"vertebra"` runners already run root middleware [^pipeline].
- The worker builds the WebSocket registry before it wraps runners, so root middleware never wraps WebSocket upgrades [^worker].
- Per-request overhead by path: a mounted `Vertebra` app runs root Python middleware, prefix stripping, a native `Router` lookup, and a request rebuild; a wrapped ASGI, RSGI, or WSGI mount runs root Python middleware once; an unwrapped one adds only the ingress prefix lookup and `partition_batch` mount routing. A request that matches a root handler leaves `partition_batch` before the mount check [^vertebra-mount] [^pipeline] [^dispatch].
<!-- truth: end -->

## Discovery Documents

- **Activation per joined prefix**: `Vertebra._activate_discovery(mount_path, ancestors=..., preloaded=...)` records each joined prefix once and sends every stored document to the ingress at `mount_path + document.path`. `_is_shadowed` skips a path where an enclosing app already holds a document, so the root keeps precedence over nested documents [^app].
- **Order**: The worker activates the root at `""` before its lifespan, each `Vertebra` child at its joined prefix before the child's lifespan, and then calls `activate_unbound_discovery()`. That pass activates at `""` every live app with no mount path that is not a mount target, so mount-built apps never publish at their bare paths [^worker] [^app].
- **Runtime publishes**: `publish_discovery_document` bumps `_discovery_revision` and sends the document to every activated path that no ancestor shadows. `MountedAppRunner` reads `_discovery_documents` per request and the test client recompiles when the revision changes, so documents published after startup are served [^app] [^vertebra-mount].
- **Root tracking**: `_track_root_document` keeps `_worker_discovery_paths`, the root paths the ingress does not hold. In the shared-memory topology the root activates with `preloaded=True`, because the ingress reads the root's documents at startup. A later publish there returns `False` and adds its path [^app] [^worker].
- **Fast-path check**: A worker serving one app mounted at `/` calls `requests_discovery_document` only when `_worker_discovery_paths` is non-empty, and only for those paths. Every other batch keeps the direct `single_root_*` driver [^worker] [^dispatch].
- **Shared-memory traps**: [Server Runtime Limitations](server-runtime-limitations.md) lists when a root document returns `404` or is not served.

## WebSocket Targets

- **Order**: `_build_asgi_websocket_registry` matches native routes first, including routes on lazily mounted apps. It then tries ASGI and RSGI mounts at any depth by longest joined prefix, then the root target [^worker] [^ws-bridge].
- **Blocked prefixes**: Each WSGI prefix and each non-empty `Vertebra` prefix is blocked, so an upgrade there that no native route or longer ASGI or RSGI prefix claims gets `404` [^worker] [^ws-bridge].
- **Root targets**: The root target is the mount at joined prefix `""`. With two top-level root targets, the last one serves, as for HTTP. A root target from inside a mounted `Vertebra` app beside another root target raises `WorkerStartupError("/", "websocket")`, naming both apps [^worker].
- **Event loop**: Native WebSocket routes count toward `needs_event_loop`, so a root with only sync handlers still starts the worker loop. Bridge sessions run on the primary loop [^worker].
- **Session ownership**: A free-threaded embedded server runs one `AsgiWebSocketRegistry` per Python worker thread, and every thread polls the same bridge queue. `OP_OPEN` records the registry and event loop in the process-wide `_SESSION_OWNERS` map; a frame or close that another thread polls is forwarded there with `asyncio.run_coroutine_threadsafe`, and a stopped owner loop answers `410`. The shared-memory topology sends every operation of a connection to its home worker process [^ws-bridge] [^asgi-ws].
- **Close frames**: An ASGI `websocket.close`, a handshake security rejection, and the end of an app that returns without closing submit their last frame with `FLAG_STREAMING | FLAG_FINAL` [^ws-bridge].

## Launch-Time Mount Overrides

`build_mounted_app_from_env` reads `VERTEBRA_MOUNTS` from `--mount` and `[tool.vertebra.mounts]`. On a `Vertebra` base app, `_apply_mount_overrides` replaces the first own mount at a spec's prefix in place, drops later mounts at that prefix, and appends specs for new prefixes. `merge_mount_specs` lets a `--mount` flag replace a `pyproject.toml` entry at the same prefix [^mounts].

Mount lifecycle, worker dispatch, and protocol adapters are covered in [Python Server, Worker Loop & Protocol Adapters Domain](worker-and-protocols.md) and [ASGI, RSGI & WSGI Runners](../../architecture/worker/asgi-and-wsgi-runners.md).

[^worker]: `src/py/vertebra/server/worker/runner.py` — Mount tree walk, parent-first lifespans, mount runner builds, and WebSocket registry.
[^vertebra-mount]: `src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner` — Runner serving a mounted `Vertebra` app and its protocol children.
[^matcher]: `src/rs/vertebra-py/src/router.rs::PyRouter` — PyO3 Router over `vertebra-core`'s matchit router, shared by the ingress, the worker, and the test client.
[^dispatch]: `src/py/vertebra/server/_dispatch.py::partition_batch` — Batch partitioning with root discovery documents ahead of mounts.
[^pipeline]: `src/py/vertebra/server/_mount_pipeline.py::wrap_mount_runners` — Root Python middleware wrapper for ASGI, RSGI, and WSGI mounts.
[^mounts]: `src/py/vertebra/server/_mounts.py` — Mount target resolution and launch-time mount overrides.
[^app]: `src/py/vertebra/framework/app/core.py::Vertebra` — Discovery activation, root document tracking, and mount target marking.
[^ws-bridge]: `src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry` — WebSocket target resolution, session ownership, and close frames.
[^asgi-ws]: `src/rs/vertebra-http/src/asgi_ws.rs` — Ingress WebSocket bridge pinning each connection to its home worker.
