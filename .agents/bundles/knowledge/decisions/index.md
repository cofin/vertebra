# Architectural Decision Records (`decisions/`)

Durable architectural decisions governing cross-language boundaries, runtime topologies, data-plane execution, and packaging in Vertebra.

- **[ADR-001: Dual-Topology Embedded and Shared-Memory Runtime](adr-001-dual-topology-embedded-and-shm-runtime.md)** — Why Vertebra supports both in-process embedded and multi-process shared-memory topologies with automatic selection.
- **[ADR-002: Shared-Memory Database Broker and Arrow IPC Data Plane](adr-002-two-tier-shm-database-and-arrow-data-plane.md)** — Why Vertebra pairs Rust native drivers and Arrow IPC transport with a universal shared-memory broker proxy.
- **[ADR-003: PyPI `vertebra-core` Distribution and Wheel-Bundled TypeScript Client](adr-003-pypi-vertebra-core-distribution-and-wheel-bundled-client.md)** — Why the PyPI package is named `vertebra-core` while exposing `import vertebra` and bundling pre-built `@vertebra/client` assets.
- **[ADR-004: Optional Driver Wheels and Shared-Memory Ownership](adr-004-optional-driver-wheels-and-shm-ownership.md)** — Dependency isolation, canonical Python exception/cursor types, and producer-owned Arrow handoff across extension wheels.
- **[ADR-005: Persistent Object-Store TTL Envelopes](adr-005-persistent-object-store-ttl-envelopes.md)** — Why Litestar object-store entries wrap deadlines and payloads in one versioned envelope.
- **[ADR-006: Native Cursor and Connection-Scoped Leases](adr-006-native-cursor-and-connection-scoped-leases.md)** — Why each SQL extension owns a PEP 249-shaped cursor and why broker leases bind to connection checkout.
- **[ADR-007: Agent Streams on the Ingress SSE Hub](adr-007-agent-streams-on-the-ingress-sse-hub.md)** — Why MCP, A2A, and chat streams publish once to the Rust ingress hub and relay across ingress processes through a Redis or Valkey capped log.
- **[ADR-008: Wire Protocol v2](adr-008-wire-protocol-v2.md)** — Carry response flags and custom HTTP methods across shared memory.
- **[ADR-009: Flattened Native Routing & Unified Discovery](adr-009-flattened-native-routing.md)** — Share route matching and discovery semantics across ingress, mounted applications and workers.
- **[ADR-010: Direct DB-to-HTTP Data Plane](adr-010-direct-db-to-http-data-plane.md)** — Encode database results in the requested wire format and transfer the resulting buffer to HTTP.
- **[ADR-011: Route-Scoped SQLSpec Session Teardown](adr-011-route-scoped-sqlspec-plugin.md)** — Resolve transaction policy per route and release sessions through the request DI context.
- **[ADR-012: Keep External Asyncio Event Loops and Defer a Custom Loop](adr-012-custom-event-loop-decision.md)** — Keep `uvloop` and defer building a custom Rust event loop or `vertebra-loop` package after release measurements showed loop scheduling below 15% of worker CPU.
- **[ADR-013: Flat Repository Layout with One Shared Python Tree](adr-013-flat-repository-layout.md)** — Why the crates sit in `crates/` and all 18 wheels build from one `python/vertebra` tree, without a namespace package or a uv workspace.
