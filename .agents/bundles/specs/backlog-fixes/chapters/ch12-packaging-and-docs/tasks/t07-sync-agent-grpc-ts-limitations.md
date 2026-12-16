---
type: Task
id: "ch12:t07"
chapter_id: ch12-packaging-and-docs
title: "Sync workflow, gRPC/APEX/broker, and TypeScript client limitation chapters (#529)"
description: "Update providers-ui-and-workflow-limitations.md, codegen-grpc-apex-broker-limitations.md, and typescript-client-limitations.md for bugs and missing features resolved in ch02, ch03, ch08, and ch11."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md:126-182"
  - ".agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:129-147"
  - ".agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:217-250"
  - ".agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:121-200"
files:
  - .agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md
  - .agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md
  - .agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md
tests: []
estimated_loc: 160
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: agent-workflow-limits
    resource: "repo:.agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md"
    title: "Agent providers, UI, and workflow limitation chapter"
  - id: codegen-grpc-broker-limits
    resource: "repo:.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md"
    title: "Codegen, gRPC, Oracle APEX, and broker limitation chapter"
  - id: ts-client-limits
    resource: "repo:.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md"
    title: "TypeScript client SDK limitation chapter"
tags:
  - okf-docs
  - limitations
  - agent
  - grpc
  - broker
  - typescript
  - issue-529
---

## Objective & Scope Boundary

Sync `providers-ui-and-workflow-limitations.md`, `codegen-grpc-apex-broker-limitations.md`, and `typescript-client-limitations.md` against live code after `ch02`, `ch03`, `ch08`, and `ch11` land, removing claims for bugs fixed in those chapters and verifying any remaining open limits.

Scope boundaries:
- Edit only `.agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md`, `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md`, and `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md`.
- Preserve `<!-- truth: start --> ... <!-- truth: end -->` bounds (`<= 40` lines), valid `sources:` `repo:` URIs, inline `[^id]` citations, and zero standalone `---` rules.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/agent/providers-ui-and-workflow-limitations.md:126-182` — `WorkflowEngine` timeouts, `cancel_plan`, `GoogleGenAIProvider`/`BedrockProvider`, `a2ui.py`, `html_fallback.py`, and `SQLiteWorkflowCheckpointStore` bullets[^agent-workflow-limits]
- `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md:129-147`, `217-250` — OpenAPI/Zod/Protobuf/Procedures, gRPC compression/deadlines/details/`INTERNAL`, `ApexOfflineSyncEngine`, `BrokerEngineDiscovery`, `DBRPCOp.CLOSE`, `BrokerPlugin` shutdown, and `reclaim_worker` bullets[^codegen-grpc-broker-limits]
- `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md:121-200` — `HttpClient`, SSE/WS, `ApexOfflineOutbox`, `LiveStateClient`, `AgentStreamClient`, `A2UI`, `WebMCP`, `ACPClient`, and `ArrowStreamClient` bullets[^ts-client-limits]

## Contracts & Edge Cases

1. **`providers-ui-and-workflow-limitations.md`**:
   - Remove resolved bug claims from `ch02` (`GoogleGenAIProvider` `thinking`/`base_url`/401/headers, `BedrockProvider` region/`replay_key`, `a2ui.py` catalog ID/`a2ui_*` gating/`a2ui_artifact` metadata, `html_fallback.py` RFC 6901 `"/"` pointer, `WorkflowEngine` timeouts/`max_concurrent_steps`/`cancel_plan`/durable confirmations/SQLite schema lock, and `AgentRuntime` provider `aclose()`).
   - Keep only genuine remaining boundaries (e.g. text-only streaming contract, single-host SQLite store limits, or loopback-verified provider tests) verified against live files.
2. **`codegen-grpc-apex-broker-limitations.md`**:
   - Remove resolved bug claims from `ch03` and `ch08` (`OpenAPIGenerator` 3.1 bounds, `ZodGenerator` regex escaping, `ProcedureRegistry` locking, `ProtobufParser` nested blocks, gRPC LPM compression/`grpc-timeout`/`grpc-status-details-bin`/`INTERNAL` redaction, `ApexOfflineSyncEngine` persistence/roles/`workspace_id`/empty-token guard, `BrokerEngineDiscovery` Db2/Sybase, `DBRPCOp.CLOSE`, `BrokerPlugin` shutdown/state key, and `reclaim_worker` counters).
   - Keep only genuine remaining constraints verified against live files.
3. **`typescript-client-limitations.md`**:
   - Remove resolved bug claims from `ch11` (`HttpClient` headers/`GET`/`HEAD`/timeout/`Retry-After`/cleanup, SSE `id`/`retry`, WebSocket hooks, `ApexOfflineOutbox` HLC precision, `LiveStateClient` actions/deletes, `AgentStreamClient` `resp.ok`/encoding, `A2UI` `//` URL sanitization, `WebMCP` header trust, `ACPClient` fs/terminal/origin/binary/Streamable HTTP, `ArrowStreamClient` streaming decode, and adapter `AbortSignal`/cleanup).

## Test Matrix

- Every updated bullet matches post-`ch11` live files with verified `sources:` `repo:` URIs.
- `bb okf validate --strict --json` reports zero findings.

## Verification

- `bb okf validate --strict --json`
- `make review-check`

## Acceptance Criteria

- Resolved bugs from `ch02`, `ch03`, `ch08`, and `ch11` are no longer listed as open defects in the three limitation chapters.
- Remaining operational limits are accurate and cited against live source symbols.
- `bb okf validate --strict --json` passes with zero findings.
