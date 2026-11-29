---
type: Task
id: native-hot-paths:ch09:t04
chapter_id: ch09-discovery-and-assets
title: Ingress startup read and change sink
description: Read App.discovery_documents at ingress startup, install the embedded discovery sink, and drain the shared-memory withdraw channel.
status: draft
state: completed
priority: high
verification_strategy: unit-test
worksheet_format: compact
depends_on: ["native-hot-paths:ch09:t02", "native-hot-paths:ch09:t03"]
read_set:
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/discovery.rs
  - src/rs/vertebra-http/src/pubsub.rs
  - src/rs/vertebra-http/tests/it/pubsub_broker.rs
  - .agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md
files:
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/discovery.rs
tests:
  - src/rs/vertebra-http/src/discovery.rs
  - src/rs/vertebra-http/tests/it/mcp_discovery_bridge.rs
estimated_loc: 190
plan_revision: 1
plan_commit: null
commit: bd076ef6
sources:
  - id: topologies
    resource: .agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md
    title: Runtime topologies and Python embedding
tags: [discovery, http-ingress, topologies]
---
# t04 — Ingress startup read and change sink

## Objective & Scope Boundary

After this task the ingress holds every document an `App` published at import, and it reacts to later changes in both topologies. [^topologies] The task wires t02 and t03 together inside `vertebra-http`. It adds no Python code.

## Bounded Read Manifest

- `main.rs::run_server`: the `Python::attach` block that imports the app, `build_route_table_from_app`, and the `pubsub_forwarder` spawn and join.
- `server.rs::ServerState::new`: the `set_pubsub_sink` block.
- `pubsub.rs::spawn_shm_channel_forwarder`: the drain loop this task mirrors.

## Contracts & Edge Cases

`discovery.rs` additions:

```rust
impl From<vertebra_core::bridge::DiscoveryUpdate> for DiscoveryDocument;

impl WellKnownDiscoveryCache {
    pub fn spawn_shm_withdraw_forwarder(
        self: &Arc<Self>,
        lease_table: Arc<ShmLeaseTable>,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<()>;
}
```

The forwarder sleeps 250 ms between drains of `SHM_DISCOVERY_CHANNEL`, decodes each frame, and calls `withdraw_unless_etag`. It exits when `shutdown` is cancelled. A frame that fails to decode is skipped.

`server.rs`, inside the existing `DispatchBackend::Bridge` block and after the config documents are registered:

```rust
let cache = Arc::downgrade(&discovery_cache);
bridge.set_discovery_sink(Arc::new(move |update| {
    cache.upgrade().is_some_and(|cache| cache.register_document(update.into()).is_ok())
}));
```

Config documents are registered before the sink is installed, so pending worker updates, which are newer, win.

`main.rs`:

- New function `collect_discovery_documents(app: &Bound<'_, PyAny>) -> Vec<DiscoveryDocumentConfig>` under `#[cfg(feature = "python")]`. It reads `discovery_documents` and, per item, `path`, `body`, `content_type`, `etag`, `headers`, and `preflight_headers`.
- Call it in the `Python::attach` block after `build_route_table_from_app` and extend `config.discovery` before `Arc::new(config)`.
- Spawn `spawn_shm_withdraw_forwarder` beside `pubsub_forwarder` with the same broker table and shutdown token. Await its handle beside the pub/sub handle at shutdown.
- Call `bridge.clear_discovery_sink()` beside `clear_webtransport_sink()` at shutdown.

| Case | Behavior |
| --- | --- |
| App object has no `discovery_documents` attribute (raw ASGI callable, Litestar) | Empty list, no error |
| A document body is not UTF-8 | `warn!` with the path; the entry is skipped |
| A getattr or extract fails on one item | `warn!`; the item is skipped; the others load |
| Embedded supervisor child | Runs `run_server`, so it reads its own app copy |
| Shared memory on non-Unix | No lease table, so no forwarder; the bridge sink path applies |
| Frame arrives before `ServerState::new` | It waits in its channel slot until the forwarder starts |

## Test Matrix

| Test | Location | Expectation |
| --- | --- | --- |
| `discovery_update_converts_to_document` | `discovery.rs` | Field-for-field conversion |
| `shm_withdraw_forwarder_removes_changed_document` | `tests/it/mcp_discovery_bridge.rs` | With a real `ShmLeaseTable` built as in `tests/it/pubsub_broker.rs`: a frame with the stored ETag keeps the entry; a frame with another ETag removes it within 1 s |
| `shm_withdraw_forwarder_stops_on_shutdown` | same | The join handle resolves after cancel |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib -- discovery
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it mcp_discovery_bridge
cargo build --manifest-path src/rs/Cargo.toml -p vertebra-http --bin vertebra-server
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
```

`main.rs` has no test module. `collect_discovery_documents` is compiled by the build command and exercised by the t05 attribute-shape test and the t05 end-to-end check.

## Acceptance Criteria

- All three tests pass and the server binary builds.
- An idle shared-memory ingress adds four channel drains per second and no other periodic work.
- `discovery_get` from the t01 bench stays within 15 percent of its t02 value. Record the number here at sync time.

## Notes & Discoveries

- Done: `impl From<DiscoveryUpdate> for DiscoveryDocument`, `WellKnownDiscoveryCache::spawn_shm_withdraw_forwarder` (250 ms sleep after each drain, `biased` select on the shutdown token), the bridge discovery sink in `ServerState::new` after the config documents register, and in `main.rs` `collect_discovery_documents`, the `config.discovery.extend(...)` before `Arc::new(config)`, the forwarder spawn beside the pub/sub forwarder, its join at shutdown, and `bridge.clear_discovery_sink()` beside `clear_webtransport_sink()`.
- `collect_discovery_documents` reads `body` as `Vec<u8>`, so a Python `bytes` body extracts and a non-UTF-8 body is logged and skipped.
- Verified: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib -- discovery` (10 passed), `--test it mcp_discovery_bridge` (5 passed, including `shm_withdraw_forwarder_removes_changed_document` and `shm_withdraw_forwarder_stops_on_shutdown`), `cargo build -p vertebra-http --bin vertebra-server` (builds). Clippy: see the t02 note; no ch09 file warns.
- `discovery_get` on the current tree (quiet host, release-derived bench profile, two interleaved runs, method in t02): 485.88 ns and 483.53 ns. No separate after-t02 build exists, so the t04 check compares against the t01 baseline (351.34 and 347.28 ns): +38 percent, the same rise t02 records. The bench state starts no withdraw forwarder, so the figure measures the t02 `serve` path.
- End-to-end check: `vtb run` on an app mounting associations, an `AgentPlugin` with an MCP server card, and A2A with `base_url`, served by a debug `vertebra-server` built with `PYO3_PYTHON=.venv/bin/python` in a scratch target directory (the shared `src/rs/target` binary links the system Python 3.13 framework and cannot start this venv). `DiscoveryDocument.response` was patched in the app module to log each call. `/.well-known/assetlinks.json`, `/mcp/server-card`, `/.well-known/mcp.json`, and `/.well-known/agent-card.json` returned 200 with the Python-computed ETags; `If-None-Match` on the association document returned 304; the patched method logged zero calls across those requests and 40,000 load requests.

- `discovery_get` after the t02 gate fix: 347.76 / 349.86 ns against 342.12 / 344.56 ns for `dd43135e` in the same session (+1.6 percent, bound 15 percent); method and table in t02.
- Remaining: none.

[^topologies]: [Runtime topologies and Python embedding](../../../../../knowledge/architecture/runtime/topologies-and-embedding.md).
