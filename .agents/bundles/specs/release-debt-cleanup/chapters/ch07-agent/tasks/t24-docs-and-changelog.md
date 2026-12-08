---
type: Task
id: "ch07-agent:t24"
chapter_id: ch07-agent
title: "Sync agent docs, knowledge, and changelog"
description: "Update docs, knowledge chapters, and CHANGELOG.md for every path and behavior the internal ch07 tasks change."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch07-agent:t01"
  - "ch07-agent:t02"
  - "ch07-agent:t03"
  - "ch07-agent:t04"
  - "ch07-agent:t05"
  - "ch07-agent:t06"
  - "ch07-agent:t07"
  - "ch07-agent:t08"
  - "ch07-agent:t10"
  - "ch07-agent:t11"
  - "ch07-agent:t13"
  - "ch07-agent:t14"
  - "ch07-agent:t15"
  - "ch07-agent:t16"
  - "ch07-agent:t17"
  - "ch07-agent:t18"
  - "ch07-agent:t19"
read_set:
  - "CHANGELOG.md"
  - "docs/reference/mcp.md"
  - "docs/reference/agent/runtime.md"
  - "docs/usage/agent-protocols.md"
  - ".agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md"
  - ".agents/bundles/knowledge/domains/agent/mcp-limitations.md"
  - ".agents/bundles/knowledge/domains/extensions/litestar.md"
  - ".agents/bundles/knowledge/domains/extensions/oracle-apex.md"
  - ".agents/bundles/knowledge/architecture/http/outbound-http-client.md"
files:
  - "CHANGELOG.md"
  - "docs/reference/mcp.md"
  - "docs/reference/agent/runtime.md"
  - "docs/usage/agent-protocols.md"
  - ".agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md"
  - ".agents/bundles/knowledge/domains/agent/mcp-limitations.md"
  - ".agents/bundles/knowledge/domains/extensions/litestar.md"
  - ".agents/bundles/knowledge/domains/extensions/oracle-apex.md"
  - ".agents/bundles/knowledge/architecture/http/outbound-http-client.md"
tests:
  - "src/py/tests/unit/tools/test_docs_tooling.py"
estimated_loc: 80
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T00:25:00Z"
last_verified_commit: f112e766
last_reviewed_commit: null
verification_evidence: "test_docs_tooling 31 passed, validate.py 0 knowledge errors, review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 77c6d15d
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
tags:
  - agent
  - docs
---

# Sync agent docs, knowledge, and changelog

## Objective & Scope Boundary

Bring docs and knowledge in step with the internal `ch07` tasks (R9)[^root-spec][^scout-agent]. Approved public-API tasks `t20`, `t21`, and `t23` run after `t24` and carry their own doc and `CHANGELOG.md` edits (`t09` and `t22` are deferred).

## Bounded Read Manifest

- Every file in `files`
- `git diff --stat <chapter base>..HEAD -- src/py/vertebra/agent src/py/vertebra/embeddings` to list moved code

## Contracts & Edge Cases

- Knowledge chapters cite `agent/mcp/service.py`, `agent/runtime.py`, and `agent/core/sse.py` paths. Point each citation at the module that now holds the cited code (for example, `agent/mcp/_core/http.py`). Drop line numbers that no longer match.
- `docs/reference/mcp.md` keeps `::: vertebra.agent.mcp.service.MCPCore`. Confirm the page still renders its public methods with `make docs` once before closing the chapter.
- `CHANGELOG.md` gets entries only for observable changes from internal tasks: narrowed decode errors in the stdio bridge and A2A body parsing (`t05`, `t10`), and the lazy-export `ImportError` message (`t15`) if `t15` recorded a dependency on it.
- Write in present tense with no history notes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Stale paths | `git grep` below | No hits. |
| Docs tooling | `test_docs_tooling.py` | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_docs_tooling.py -q --tb=short
git grep -n "_is_host_allowed\|_maybe_await" docs .agents/bundles/knowledge && exit 1 || true
```

## Acceptance Criteria

- Every knowledge citation into `src/py/vertebra/agent` resolves to an existing file.
- `CHANGELOG.md` covers each observable change listed above.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
