---
type: Task
id: "ch08:t31"
chapter_id: ch08-annotations-docs-verification
title: "Author ADR-008 (Wire Protocol v2) and ADR-009 (Flattened Native Routing)"
description: "Write OKF v0.3 Architectural Decision Records adr-008-wire-protocol-v2.md and adr-009-flattened-native-routing.md under .agents/bundles/knowledge/decisions/ citing live ch01 symbols and commits."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
read_set:
  - ".agents/bundles/knowledge/decisions/adr-007-agent-streams-on-the-ingress-sse-hub.md:1-79"
  - ".agents/bundles/specs/clean-break-overhaul/chapters/ch01-wire-routing-discovery/spec.md:100-175"
  - "src/rs/vertebra-core/src/transport/ring_pair.rs:30-95"
  - "src/rs/vertebra-http/src/routing.rs:1-80"
files:
  - .agents/bundles/knowledge/decisions/adr-008-wire-protocol-v2.md
  - .agents/bundles/knowledge/decisions/adr-009-flattened-native-routing.md
tests: []
estimated_loc: 170
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: adr-007
    resource: "repo:.agents/bundles/knowledge/decisions/adr-007-agent-streams-on-the-ingress-sse-hub.md"
    title: "Reference OKF v0.3 ADR template and style"
  - id: ring-pair
    resource: "repo:src/rs/vertebra-core/src/transport/ring_pair.rs::ResponseFrameView"
    title: "SHM response framing"
  - id: transport-node
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::TransportNode"
    title: "Request descriptor layout"
  - id: http-routing
    resource: "repo:src/rs/vertebra-http/src/routing.rs::Router"
    title: "Native matchit router and RouteTable"
  - id: http-discovery
    resource: "repo:src/rs/vertebra-http/src/discovery.rs::WellKnownDiscoveryCache"
    title: "Rust discovery cache and SHM updates"
tags:
  - adr
  - okf-docs
  - wire-protocol
  - routing
---

# ch08:t31 — Author ADR-008 (Wire Protocol v2) and ADR-009 (Flattened Native Routing)

## Objective & Scope Boundary

Create `.agents/bundles/knowledge/decisions/adr-008-wire-protocol-v2.md` and `.agents/bundles/knowledge/decisions/adr-009-flattened-native-routing.md` documenting the finalized Wire Protocol v2 and flattened native routing architectures shipped by `ch01` and split into clean modules by `ch06`[^adr-007][^ring-pair][^transport-node][^http-routing][^http-discovery].

Out of scope: ADR-010 and ADR-011 (`ch08:t32`) and index linking (`ch08:t33`).

## Bounded Read Manifest

- `.agents/bundles/knowledge/decisions/adr-007-agent-streams-on-the-ingress-sse-hub.md:1-79` — ADR frontmatter, truth block, and four H2 sections (`Context`, `Decision`, `Alternatives Rejected`, `Consequences`).
- `.agents/bundles/specs/clean-break-overhaul/chapters/ch01-wire-routing-discovery/spec.md:100-175` — exact `VRE2`, `TransportNode`, submit-surface, `matchit`, mount-flattening, and discovery contracts.
- `src/rs/vertebra-core/src/transport/ring_pair.rs:30-95` — live `RESPONSE_FRAME_MAGIC` and `RESPONSE_HEADER_SIZE` (verify post-`ch06` path before citing in `sources:`).
- `src/rs/vertebra-http/src/routing.rs:1-80` — live `Router` re-exports and `RouteTable` symbols.

## Symbol & Signature Contracts

### `.agents/bundles/knowledge/decisions/adr-008-wire-protocol-v2.md`

- Frontmatter: `type: Decision`, `title: "ADR-008: Wire Protocol v2"`, `description`, `status: stable`, `tags: [decisions, adr, wire-protocol, ipc, shm]`, `generated`, `verified` (with `verified[0].at >= generated.at` and verified `ch01`/`ch06` implementation commit SHA), and `sources` pointing strictly to live post-`ch06` `repo:` paths.
- Truth block (`<= 40` lines, inline source citations referencing `sources[].id`, source footnotes generated from the frontmatter):
  - 24-byte `VRE2` (`0x56_52_45_32`) unified SHM response frame replacing the 20-byte `VRES` / 22-byte `VRSF` split, keeping `flags: u16` intact on small and `VROV` overflow frames (`#359`).
  - 64-byte `#[repr(C)]` `TransportNode` carrying `custom_method_len: u8` (`METHOD_TAG_CUSTOM = 255`) in the data slab after `peer_addr` (`#346`), verified by compile-time `size_of::<TransportNode>() == 64`.
  - Two-function PyO3 submit surface (`submit_batch_raw`, `submit_stream_frame`), `init_transport(mode)` without dead sizing args/env vars, and fail-loud `BatchBridge` error propagation.
  - Removal of `TIER_BIT_SMALL` and unused slab `BatchWriter` (~17 MiB startup RAM reduction).
- Sections: `## Context`, `## Decision`, `## Alternatives Rejected` (keeping dual `VRES`/`VRSF` magics; adding a separate control-plane ring), `## Consequences`.

### `.agents/bundles/knowledge/decisions/adr-009-flattened-native-routing.md`

- Frontmatter: `type: Decision`, `title: "ADR-009: Flattened Native Routing & Unified Discovery"`, `description`, `status: stable`, `tags: [decisions, adr, routing, discovery, pyo3]`, `generated`, `verified` (with `verified[0].at >= generated.at`), and live post-`ch06` `repo:` `sources`.
- Truth block (`<= 40` lines, inline source citations referencing `sources[].id`):
  - Single Rust `matchit` router in `vertebra-core::router` exposed via `vertebra._vertebra.Router`, replacing deleted `src/py/vertebra/server/_route_matcher.py`.
  - Litestar path normalization (`//` collapse and trailing `/` folding leaving `raw_path` verbatim, `#356`), parameterized mount prefixes populating `scope["path_params"]` (`#349`), and flattened eager mounted `Vertebra` routes in ingress `RouteTable`.
  - Unified discovery routing on `WellKnownDiscoveryCache` with SHA-256 ETag, `DISCOVERY_HANDLER_ID` fallback, and SHM publish/withdraw frames (`#347`, `#348`), deleting `_INSTANCES`, `_BUILDING_MOUNT_TARGET`, and `_worker_discovery_paths`.
  - Wired TLS XFCC/DER client identity (`tls.rs`) and WebSocket mount configuration (`WsConfig` in `ws_mount.rs`, `WsMountConfig` in `config/`, and `ServerState.ws_mounts: Vec<WsMount>` in `server.rs`) in ingress plus `_asgi/_ws_bridge.py` owner-checked session pop and cancellation safety.
- Sections: `## Context`, `## Decision`, `## Alternatives Rejected` (patching Python `RouteMatcher`; per-mount IPC ring routers), `## Consequences`.

## Edge Cases & Error Semantics

- Confirm every `sources[].resource` points to the exact file path existing on disk after `ch06` splits (`transport/mod.rs` vs `transport/`, `bridge.rs` vs `bridge/`, `framework/app/`).
- Zero standalone `---` rules in Markdown bodies, source footnotes generated from the frontmatter, zero retired vocabulary words, and zero exclamation marks.

## Public-Seam Test Blueprint

- Validate both new ADR files with a targeted `ReviewSetupValidator` check (`bundles` and `privacy` rules filtered to these two files) confirming frontmatter, truth line budget `<= 40`, `sources[].resource` existence, commit SHA format, and privacy cleanliness (repo-wide `make review-check` and `bb validate --okf --strict` converge in `ch08:t43`).

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/knowledge/decisions/adr-008-wire-protocol-v2.md .agents/bundles/knowledge/decisions/adr-009-flattened-native-routing.md
```

## Acceptance Criteria

- [x] `adr-008-wire-protocol-v2.md` and `adr-009-flattened-native-routing.md` exist with valid OKF v0.3 `Decision` frontmatter (`verified[0].at >= generated.at`), bounded truth blocks, live `repo:` `sources`, and inline source citations.
- [x] Targeted `ReviewSetupValidator` (`bundles`, `privacy`) exits `0` with zero errors on both files.

## Notes & Discoveries

- Verify exact post-`ch06` Rust and Python file paths on disk before finalizing `sources[].resource` entries.
