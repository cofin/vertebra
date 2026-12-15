---
type: Decision
title: 'ADR-009: Flattened Native Routing & Unified Discovery'
description: Share route matching and discovery semantics across ingress, mounted applications and workers.
status: stable
tags:
- decisions
- adr
- routing
- discovery
- pyo3
generated:
  by: flow/0.40.0
  at: '2026-12-13T15:48:03Z'
verified:
- by: agent:flow-docs
  at: '2026-12-13T15:48:03Z'
  commit: 7db01c75
sources:
- id: router-core
  resource: repo:src/rs/vertebra-core/src/router.rs::Router
  title: Request path and mount matching
- id: router-ffi
  resource: repo:src/rs/vertebra-py/src/router.rs::PyRouter
  title: Python binding to the native router
- id: flat-routing
  resource: repo:src/py/vertebra/framework/app/routing.py::build_ingress_route_table
  title: Flattened routes and fallback mounts
- id: cache-discovery
  resource: repo:src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache
  title: Ingress discovery cache
- id: fallback-discovery
  resource: repo:src/rs/vertebra-http/src/response/mod.rs::DISCOVERY_HANDLER_ID
  title: Discovery fallback to workers
- id: publish-documents
  resource: repo:src/py/vertebra/framework/app/discovery.py::publish_discovery_document
  title: Per-app discovery ownership
- id: wire-events
  resource: repo:src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge
  title: Embedded sinks and SHM discovery events
- id: client-cert
  resource: repo:src/rs/vertebra-http/src/tls.rs
  title: Peer certificates and trusted forwarding
- id: ws-state
  resource: repo:src/rs/vertebra-http/src/server.rs::ServerState
  title: Native WebSocket mount table
- id: ws-owner
  resource: repo:src/py/vertebra/server/protocols/asgi/ws_bridge.py
  title: Ownership of ASGI WebSocket sessions
---

# ADR-009: Flattened Native Routing & Unified Discovery

<!-- truth: start -->
- HTTP ingress and `vertebra._vertebra.Router` use the same Rust `matchit` implementation. Lookup collapses repeated slashes and folds trailing slashes while preserving the original `raw_path` [^router-core][^router-ffi].
- Isolated eager Vertebra mounts contribute routes to the root table. Parameterized prefixes contribute captures to `scope["path_params"]` [^flat-routing][^router-core].
- `WellKnownDiscoveryCache` uses an explicit ETag or the quoted SHA-256 digest of the body. `DISCOVERY_HANDLER_ID` routes fallback requests to a worker [^cache-discovery][^fallback-discovery].
<!-- truth: end -->

## Context

A route reached through a mount must receive the same captures and identity as one registered on the parent. Discovery also needs a consistent answer when the ingress cannot serve the document itself.

## Decision

At startup, join each eligible child path to its prefix and assign a distinct handler ID. Keep the ancestor chain and the child handler with that entry. Retain fallback mounts for overlapping prefixes, foreign apps and child behavior such as custom 404 handlers, static files, WebSockets or discovery documents [^flat-routing].

Each application publishes documents under its active paths. An ancestor's document takes precedence at a shared path. Embedded updates use the bridge. SHM workers send publish and withdraw events on `__vtb_discovery__` [^publish-documents][^wire-events].

TLS obtains client identity from peer DER certificates or trusted forwarded certificate headers (XFCC). Ingress builds `ServerState.ws_mounts` from configured WebSocket mounts. The ASGI bridge checks the session owner before removing a session and cleans up cancelled work [^client-cert][^ws-state][^ws-owner].

## Alternatives Rejected

Maintaining a Python route matcher would require two implementations of precedence and normalization. A separate IPC router per mount would add a queue crossing and duplicate capture handling.

## Consequences

Workers and test clients can resolve routes with the same native router. Withdrawing a document can retain worker fallback or remove the app's copy by setting `keep_worker_fallback=False` [^router-ffi][^publish-documents].

[^router-core]: `src/rs/vertebra-core/src/router.rs::Router` — Request path and mount matching.
[^router-ffi]: `src/rs/vertebra-py/src/router.rs::PyRouter` — Python binding to the native router.
[^flat-routing]: `src/py/vertebra/framework/app/routing.py::build_ingress_route_table` — Flattened routes and fallback mounts.
[^cache-discovery]: `src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache` — Ingress discovery cache.
[^fallback-discovery]: `src/rs/vertebra-http/src/response/mod.rs::DISCOVERY_HANDLER_ID` — Discovery fallback to workers.
[^publish-documents]: `src/py/vertebra/framework/app/discovery.py::publish_discovery_document` — Per-app discovery ownership.
[^wire-events]: `src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge` — Embedded sinks and SHM discovery events.
[^client-cert]: `src/rs/vertebra-http/src/tls.rs` — Peer certificates and trusted forwarding.
[^ws-state]: `src/rs/vertebra-http/src/server.rs::ServerState` — Native WebSocket mount table.
[^ws-owner]: `src/py/vertebra/server/protocols/asgi/ws_bridge.py` — Ownership of ASGI WebSocket sessions.
