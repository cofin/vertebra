---
type: Task
id: "ch08:t35"
chapter_id: ch08-annotations-docs-verification
title: "Curate IPC ring, batch-bridge, and HTTP ingress-routing architecture chapters"
description: "Update ring-buffers-and-shm.md, tiered-rings-and-batch-bridge.md, and ingress-and-routing.md for Wire Protocol v2 (VRE2, 64B TransportNode), BatchWriter deletion (~17 MiB RAM), TIER_BIT_SMALL removal, PyO3 matchit Router, flattened routes, unified discovery, and wired TLS/WS ingress."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
read_set:
  - ".agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md:58-136"
  - ".agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md:67-126"
  - ".agents/bundles/knowledge/architecture/http/ingress-and-routing.md:100-204"
files:
  - .agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md
  - .agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
tests: []
estimated_loc: 175
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: ipc-rings
    resource: "repo:.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md"
    title: "IPC ring buffers and SHM architecture chapter"
  - id: ipc-tiered
    resource: "repo:.agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md"
    title: "Tiered rings and BatchBridge architecture chapter"
  - id: http-ingress
    resource: "repo:.agents/bundles/knowledge/architecture/http/ingress-and-routing.md"
    title: "HTTP ingress and routing architecture chapter"
tags:
  - okf-docs
  - architecture
  - ipc
  - http
  - routing
---

# ch08:t35 — Curate IPC Ring, Batch-Bridge, and HTTP Ingress-Routing Architecture Chapters

## Objective & Scope Boundary

Update `.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md`, `.agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md`, and `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` to document shipped `ch01`, `ch04`, `ch05`, and `ch06` IPC and ingress contracts[^ipc-rings][^ipc-tiered][^http-ingress].

## Bounded Read Manifest

- `.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md:58-136` — truth block, `ShmHeader`, and ring layout sections.
- `.agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md:67-126` — `TransportNode`, `BatchBridge`, and `RingPair` sections.
- `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md:100-204` — routing, mounts, discovery, TLS, and WebSocket ingress sections.

## Contracts & Edge Cases

- **`ring-buffers-and-shm.md`**: Document 24-byte `VRE2` response framing, 64-byte `TransportNode` custom method slab offsets, SHM discovery publish/withdraw opcode framing, and post-`ch06` `vertebra-core/src/channel/` and `broker/` module paths.
- **`tiered-rings-and-batch-bridge.md`**: Replace `VRES`/`VRSF` with unified `VRE2`, update `TransportNode` from 56 B to 64 B (`custom_method_len: u8`, `METHOD_TAG_CUSTOM = 255`), document `TIER_BIT_SMALL` removal (`ch04`), `BatchWriter`/`BufferPool`/`TransportArena`/`DataSlab` deletion (~17 MiB startup RAM reduction) and `BatchBridge::init(max_workers)` (`ch05`), and post-`ch06` `transport/` and `bridge/` module paths.
- **`ingress-and-routing.md`**: Document `vertebra-core::router` exposed via PyO3 `Router`, Litestar path normalization (`//` collapse, trailing `/` folding, verbatim `raw_path`), parameterized mounts, and flattened mounted `Vertebra` routes in ingress `RouteTable`. Also document SHA-256 discovery ETags + `DISCOVERY_HANDLER_ID`, wired TLS XFCC/DER peer identity (`tls.rs`), WebSocket mount wiring (`WsConfig` in `ws_mount.rs`, `WsMountConfig` in `config/`, `ServerState.ws_mounts: Vec<WsMount>` in `server.rs`), and post-`ch06` `response/`, `assets/`, `config/` module paths.
- Update every `sources[].resource` URI and relative link to live post-`ch06` paths, keep truth blocks `<= 40` lines, and stamp `verified[0]` with `verified[0].at >= generated.at` (OKF section 5.3 trust currency).

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| OKF, source URIs & privacy | Targeted `ReviewSetupValidator` (`bundles`, `privacy`) on these 3 files | Exits `0` |

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md .agents/bundles/knowledge/architecture/ipc/tiered-rings-and-batch-bridge.md .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
```

## Acceptance Criteria

- [x] All three architecture chapters reflect Wire Protocol v2, `BatchWriter` removal, flattened routing, unified discovery, wired TLS/WS ingress, post-`ch06` paths, and `verified[0].at >= generated.at`.
- [x] Targeted `ReviewSetupValidator` (`bundles`, `privacy`) exits `0` with zero broken `sources[].resource` entries and truth blocks `<= 40` lines.
