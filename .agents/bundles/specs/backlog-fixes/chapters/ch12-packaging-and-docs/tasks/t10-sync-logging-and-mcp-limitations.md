---
type: Task
id: "ch12:t10"
chapter_id: ch12-packaging-and-docs
title: "Sync logging, dispatch logging, and MCP limitation chapters (#529)"
description: "Update logging-limitations.md, dispatch-and-runtime-logging-limitations.md, and mcp-limitations.md against live source after ch01 and ch02 fixes."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/telemetry/logging-limitations.md:53-89"
  - ".agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md:54-120"
  - ".agents/bundles/knowledge/domains/agent/mcp-limitations.md:88-112"
files:
  - .agents/bundles/knowledge/domains/telemetry/logging-limitations.md
  - .agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md
  - .agents/bundles/knowledge/domains/agent/mcp-limitations.md
tests: []
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: logging-limits
    resource: "repo:.agents/bundles/knowledge/domains/telemetry/logging-limitations.md"
    title: "Logging formatter, CLI option, and telemetry handler limitations"
  - id: dispatch-logging-limits
    resource: "repo:.agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md"
    title: "Native dispatch guard, exception, access log, and worker logging limitations"
  - id: mcp-limits
    resource: "repo:.agents/bundles/knowledge/domains/agent/mcp-limitations.md"
    title: "MCP, A2A, ACP, and OAuthProxy implementation limitations"
tags:
  - okf-docs
  - limitations
  - logging
  - mcp
  - issue-529
---

## Objective & Scope Boundary

Sync `logging-limitations.md`, `dispatch-and-runtime-logging-limitations.md`, and `mcp-limitations.md` against live source after `ch01` (`#436`–`#441`) and `ch02` (`#442`–`#446`, `#543`–`#545`) land, removing resolved defect statements and retaining only verified operational boundaries.

Scope boundaries:
- Edit only `.agents/bundles/knowledge/domains/telemetry/logging-limitations.md`, `.agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md`, and `.agents/bundles/knowledge/domains/agent/mcp-limitations.md`.
- Preserve `<!-- truth: start --> ... <!-- truth: end -->` bounds (`<= 40` lines), valid `sources:` `repo:` URIs, inline `[^id]` citations, and zero standalone `---` rules.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/telemetry/logging-limitations.md:53-89` — `StructuredFormatter`/`JsonFormatter` `extra=`, `LoggingConfig` validation/`log_format`, `ServerLaunchEnv`, startup summary, exit codes, and verification gaps[^logging-limits]
- `.agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md:54-120` — `before_send`, worker logging bootstrap, and `vertebra-server` tracing/exit `78` boundaries[^dispatch-logging-limits]
- `.agents/bundles/knowledge/domains/agent/mcp-limitations.md:88-112` — `OAuthProxy`, `CacheMRTRStore`, `A2AConfig.enable_rest`, `ACPMount` Streamable HTTP shared sessions, and SSE fan-out/object-store reservation notes[^mcp-limits]

## Contracts & Edge Cases

1. **`domains/telemetry/logging-limitations.md`**:
   - Remove resolved `#436`–`#441` defect claims (dropped `extra=` fields in `JsonFormatter` and `LogHandler`, unvalidated `LoggingConfig` `format`/`level`/boolean TOML values, unused `log_format`, `configure_logging_from_env` traceback flags, `preserve_user_handlers`, startup summary/exit-code inconsistencies, and `docs/reference/cli.md` / `configuration.md` doc gaps closed by `ch01:t08`).
   - Keep only genuine remaining boundaries verified against live `cli/` and `telemetry/logger.py`.
2. **`domains/server/dispatch-and-runtime-logging-limitations.md`**:
   - Sync `ch01` worker/embedded logging and exit-code fixes plus `ch10` `before_send` and dispatch guard/error-path updates against live source.
   - Keep genuine remaining runtime and verification limits (such as non-TTY test harnesses and `vertebra-http` feature flags).
3. **`domains/agent/mcp-limitations.md`**:
   - Remove resolved `ch02` defect claims (`OAuthProxy` in-memory-only persistence, `CacheMRTRStore` L1+L2 rejection / process-local fallback when shared cache exists, `A2AConfig` lacking `enable_rest`, `ACPMount` process-local-only Streamable HTTP sessions, non-atomic object-store reservation claims, and missing ASGI-host/non-Redis SSE fan-out).
   - Retain verified operational boundaries (for example optional `[oauth]`/`[acp]` extras and opt-in ACP HTTP transport).

## Test Matrix

- Every updated bullet matches post-`ch02` and post-`ch10` live files with verified `sources:` `repo:` URIs.
- `bb okf validate --strict --json` reports zero errors or trust-currency warnings on all three files.

## Verification

- `bb okf validate --strict --json`
- `make review-check`

## Acceptance Criteria

- Resolved `ch01` and `ch02` bugs are removed from all three chapters.
- Remaining operational limits match live code and pass `bb okf validate --strict --json` and `make review-check`.
