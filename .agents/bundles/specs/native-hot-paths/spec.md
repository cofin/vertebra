---
type: Spec
flow_id: native-hot-paths
title: Native hot paths and protocol naming
description: Move agent, MCP, A2A, realtime, and asset hot paths onto the Rust runtime, remove Python per-request waste, and rename version-relative symbols on feat/agents-update.
status: draft
state: active
planning_quality: standard
planning_degraded_reason: null
has_chapters: true
chapters: [ch01-protocol-naming, ch02-sse-framing-and-broker, ch03-mcp-request-path, ch04-a2a-request-path, ch05-agent-turn-streaming, ch06-native-sse-hub, ch07-native-outbound-http, ch08-native-realtime-auth, ch09-discovery-and-assets, ch10-sidecar-startup, ch11-client-realtime, ch12-a2a-native-grpc]
current_chapter: ch03-mcp-request-path
current_task: null
parent_flow: null
chapter_id: null
planning_status: complete
stop_check: advisory
depends_on_chapters: []
replan_trigger: null
plan_revision: 1
plan_commit: null
last_verified_checkpoint: null
last_reviewed_chapter: null
last_reviewed_commit: null
generated: {by: flow/0.35.0, at: "2026-11-29T03:22:02Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: Product and engineering guidelines
tags: [performance, rust-boundary, naming, agent, mcp, a2a]
---
# Native hot paths and protocol naming

<!-- truth: start -->
The branch `feat/agents-update` ships only after every finding in the review brief is fixed on this branch. Per-request, per-frame, and per-token work for the agent, MCP, A2A, realtime, and asset features runs in Rust, with Python holding orchestration and authorization. Outbound HTTP is native first and `httpx2` otherwise. Supported protocol versions are named by version or mode, with no `legacy`, `fallback`, `compat`, or `modern` symbols and no aliases. No chapter or task is deferred.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

The reviewed range `627c6942..dd43135e` adds features whose hot paths are pure Python and whose names describe age instead of role. The review brief lists each finding with file, line, measured cost, and fix. [^research] The objective is to fix all of them before release.

### 1.2 Upstream Execution Baseline

Work starts from `dd43135e` on `feat/agents-update`. Commits stay local, signed, and conventional. No tags are created.

### 1.3 Code Analysis & Interface Summary

| Area | Files | Rust already has | Chapter |
| --- | --- | --- | --- |
| Naming | `agent/mcp/**`, `agent/a2a/**`, `agent/bridges/mcp.py`, `build/**`, `cli/build.py`, TS `agent/index.ts`, docs, tests | n/a | ch01 |
| SSE framing | `agent/core/sse.py` | `sse.rs` | ch02, ch06 |
| MCP | `agent/mcp/**`, `agent/core/jsonrpc.py`, `vertebra-py/src/agent.rs` | `SchemaDigestCache` | ch03 |
| A2A | `agent/a2a/**`, `agent/controller.py` | gRPC framing | ch04, ch12 |
| Agent runtime | `agent/runtime.py`, `agent/workflow*.py`, `agent/providers/**` | `reqwest`, `py_async` | ch05, ch07 |
| Realtime auth | `framework/realtime_auth.py` | `ws_mount.rs`, `PubSubBroker` | ch08 |
| Discovery and assets | `framework/auth/**`, `agent/mcp/routes.py`, `vertebra-http/src/{assets,response,discovery}.rs` | `WellKnownDiscoveryCache` | ch09 |
| Sidecar and build | `build/packaging/**`, `build/spa.py`, `cli/build.py` | `vertebra-bundler` | ch10 |
| TS client | `src/ts/vertebra-client/src/**` | n/a | ch11 |

### 1.4 Relevant OKF Knowledge Chapters & Skills

Read `knowledge/patterns/python/hot-path-and-async-dispatch.md`, `knowledge/patterns/rust/ffi-and-gil-discipline.md`, `knowledge/architecture/http/protocol-and-offload-modules.md`, `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`, and `knowledge/domains/framework/live-state.md`. Use the matching skill under `.agents/skills/` for each touched area. [^guidelines]

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1 Naming**: Apply every rename in brief section 2 across Python, TypeScript, Rust, tests, and docs, with no aliases.
- **R2 SSE correctness**: Frames are built from bytes; payload line separators other than LF and CR never split a frame; replay never truncates silently.
- **R3 MCP request path**: Fix brief section 4 items 1–13 and its correctness notes.
- **R4 A2A request path**: Fix brief section 5 items 1–13 and its correctness notes.
- **R5 Agent turns and workflows**: Fix brief section 6 items 1–8 and its correctness notes.
- **R6 Native SSE**: MCP, A2A, and chat-controller streams publish to and subscribe through the Rust SSE hub per brief section 7.
- **R7 Native outbound HTTP**: Provider streams and plain outbound requests use a native pooled client per brief section 8; remaining Python clients use `httpx2`; `httpx` is removed.
- **R8 Native realtime authorization**: Authorized LiveState WebSockets run on the Vertebra ingress per brief section 9, with the in-place items fixed.
- **R9 Discovery and assets**: Fix brief section 10 items 1–10.
- **R10 Sidecar startup and build output**: Fix brief section 11 items 1–8.
- **R11 Client**: Fix brief section 12 items 1–5.
- **R12 A2A gRPC**: Serve A2A gRPC on the native ingress when native routes support server-streaming with trailers; otherwise add that support first.
- **R13 Evidence**: Each hot-path fix lands with a public-seam test and a before/after measurement recorded in its worksheet.

### 2.2 Shared Contracts

Chapters that add `_vertebra` symbols own their Rust module and extend `src/py/vertebra/_vertebra.pyi` in the same task. Names follow `PY-07`.

| Contract | Owner | Consumers |
| --- | --- | --- |
| Renamed MCP and A2A symbols (brief section 2) | ch01 | all later chapters |
| `SseFrame` byte framing and broker replay semantics | ch02 | ch03, ch04, ch06 |
| Native SSE publish and topic-subscription response | ch06 | MCP, A2A, chat controller |
| Native async HTTP client and provider stream | ch07 | providers, MCP client, A2A webhooks, OAuth, bridges |
| Authorized WebSocket mount and ingress ticket store | ch08 | `LiveStateTicketMount` |
| Discovery registration from Python mounts | ch09 | associations, MCP routes, A2A routes |
| Sorted-order JSON encode in `vertebra.utils.serializers` | ch04 | ch03, signing |

### 2.3 Caller to Collaborator Map

Rust ingress → native route or mount → Python handler for authorization and orchestration → native primitive for framing, fan-out, transport, or caching.

### 2.4 Edge-Case & Failure-Mode Matrix

| Case | Required behavior |
| --- | --- |
| Payload contains U+2028 or U+0085 | One `data:` line; client parses the JSON |
| Replay window exceeded | Explicit error or resync signal, never silent truncation |
| Multiple workers | Tickets, replay, and task indexes are correct across workers or fail closed |
| Free-threaded 3.14t/3.15t | No shared mutable state without a lock or loop sharding |
| Non-Vertebra ASGI ingress | Python mounts keep working where the brief says they stay |
| Feature disabled | No added request-path cost |

### 2.5 Acceptance Scenarios

Each chapter spec states measurable acceptance for its findings. The flow closes when all twelve chapters are completed and reviewed.

### 2.6 Alternatives Considered

Fixing only Python paths leaves the largest costs in place. Deferring Rust work to a later branch is excluded because release waits for all findings.

## 3. Documentation & OKF Knowledge Plan

[9/9 files documented]

- `docs/reference/mcp.md`, `docs/reference/agent.md`, `docs/usage/agent-protocols.md`, `docs/usage/a2a-and-workflows.md`
- `docs/usage/queues-and-realtime.md`, `docs/usage/native-webview.md`, `docs/reference/typescript-client.md`
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`, `knowledge/architecture/http/protocol-and-offload-modules.md`

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter |
| --- | --- |
| R1 | ch01-protocol-naming |
| R2 | ch02-sse-framing-and-broker |
| R3 | ch03-mcp-request-path |
| R4 | ch04-a2a-request-path |
| R5 | ch05-agent-turn-streaming |
| R6 | ch06-native-sse-hub |
| R7 | ch07-native-outbound-http |
| R8 | ch08-native-realtime-auth |
| R9 | ch09-discovery-and-assets |
| R10 | ch10-sidecar-startup |
| R11 | ch11-client-realtime |
| R12 | ch12-a2a-native-grpc |
| R13 | every chapter |

## 5. Implementation Plan

- [x] [b45d97e1] ch01-protocol-naming — Rename version-relative symbols (chapters/ch01-protocol-naming/spec.md)
- [x] [c1bf5e7c] ch02-sse-framing-and-broker — Byte framing and lossless replay (chapters/ch02-sse-framing-and-broker/spec.md)
- [~] ch03-mcp-request-path — MCP per-request costs (chapters/ch03-mcp-request-path/spec.md)
- [x] [fa1fc070] ch04-a2a-request-path — A2A per-request costs (chapters/ch04-a2a-request-path/spec.md)
- [~] ch05-agent-turn-streaming — Turn plumbing and workflow persistence (chapters/ch05-agent-turn-streaming/spec.md)
- [~] ch06-native-sse-hub — Rust SSE hub for agent streams (chapters/ch06-native-sse-hub/spec.md)
- [~] ch07-native-outbound-http — Native HTTP client and provider streams (chapters/ch07-native-outbound-http/spec.md)
- [x] [4341f381] ch08-native-realtime-auth — Authorized WebSockets on the ingress (chapters/ch08-native-realtime-auth/spec.md)
- [~] ch09-discovery-and-assets — Discovery cache and asset serving (chapters/ch09-discovery-and-assets/spec.md)
- [x] [6136d5a6] ch10-sidecar-startup — Sidecar launch and build output (chapters/ch10-sidecar-startup/spec.md)
- [x] [8bb5661b] ch11-client-realtime — TypeScript client fixes (chapters/ch11-client-realtime/spec.md)
- [~] ch12-a2a-native-grpc — A2A gRPC on the ingress (chapters/ch12-a2a-native-grpc/spec.md)

### Chapter Recovery Checkpoint

Run the chapter's targeted test files and the lint for its languages in under 60 seconds. Full suites run at finish.

## 6. Current State & Remaining Plan Snapshot

Six chapters are completed: ch01, ch02, ch04, ch08, ch10, and ch11. Six chapters are active, each with landed code and named remaining items:

- ch03 t02: restate the dispatch-saving bound through `/flow:revise`.
- ch05 t02 and t07: measure native Interactions accumulation and quiet-host `load` latency, or restate the bounds.
- ch06 t04 and t09: record the `server_throughput` comparison; run shared mode against live Redis and Valkey and record its caller cost.
- ch07 t13 and t14: record the 1,000-call webhook and `tools/call` measurements.
- ch09 t02, t04, t09, t10, and t11: quiet-host discovery and `frontend_miss` runs, a release-build RSS re-measurement, a `begin_authentication` revise, and the unowned `subdomains.md` knowledge update.
- ch12 t03, t04, t06, and t07: release-build `closed` and benchmark runs, a native-sink route comparison, and router path parameters on `Request`.

No chapter or task is deferred. Correctness and quality review run before `/flow:finish`.

[^research]: [Branch hot-path and naming review](../../research/native-hot-paths_20261128.md).
[^guidelines]: [Product and engineering guidelines](../../product/product-guidelines.md).
