---
type: Task
id: "ch04:t11"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Sync OKF testing knowledge chapters and AGENTS.md"
description: "Update polyglot-test-matrix.md, workflow.md, agentic-review.md, distributed-queues-and-email.md, live-state.md, logging-tracing-and-genai.md, database-driver-limitations.md, and AGENTS.md in present tense to document the overhauled test architecture and coverage gates."
status: stable
state: completed
priority: medium
verification_strategy: static_validation
worksheet_format: compact
depends_on:
  - "ch03:t06"
  - "ch04:t10"
read_set:
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/workflow.md
  - .agents/bundles/knowledge/testing/agentic-review.md
  - .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
  - .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - AGENTS.md
  - Makefile
  - pyproject.toml
files:
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/workflow.md
  - .agents/bundles/knowledge/testing/agentic-review.md
  - .agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md
  - .agents/bundles/knowledge/domains/framework/live-state.md
  - .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - AGENTS.md
tests: []
estimated_loc: 200
plan_revision: 3
plan_commit: f9db7db3
commit: 0dc8feb7
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: ch04-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: root-spec
    resource: ../../../spec.md
    title: "Root specification for polyglot-test-suite-overhaul"
  - id: makefile
    resource: repo:Makefile
    title: "Workspace coverage and test targets"
  - id: agents-md
    resource: repo:AGENTS.md
    title: "Repository agent instructions and quick verification commands"
tags:
  - okf
  - documentation
  - testing
  - workflow
---

# ch04:t11 — Sync OKF testing knowledge chapters and AGENTS.md

## Objective & Scope Boundary

Update all eight documentation targets tracked in root `spec.md` Section 3 (`C4-R10`) after `ch03:t06` and `ch04:t10` complete so OKF knowledge chapters and `AGENTS.md` describe the finalized polyglot test suite in present tense without historical notes or dangling citations[^ch04-spec][^root-spec][^agents-md]. Do not edit code or test files outside these eight documentation files.

## Bounded Read Manifest

- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Polyglot test architecture, fixture isolation, and coverage matrix chapter.
- `.agents/bundles/knowledge/workflow.md` — Canonical `Makefile` targets and verification loop chapter.
- `.agents/bundles/knowledge/testing/agentic-review.md` — Review expectations for test strength and coverage gates.
- `.agents/bundles/knowledge/domains/framework/distributed-queues-and-email.md` — Framework queue/channel chapter citing retired `test_queue_backends_and_channels.py`.
- `.agents/bundles/knowledge/domains/framework/live-state.md` — Framework live-state chapter citing retired `unit/testing/test_client.py`.
- `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md` — Telemetry chapter citing retired `src/py/tests/unit/telemetry/test_db_propagation.py`.
- `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` — Database driver limitations chapter referencing retired `adapters/{spanner,bigquery}/_doubles.py` paths.
- `AGENTS.md` — Quick Verification Commands section[^agents-md].
- `Makefile` and `pyproject.toml` — Ground-truth command names and thresholds after `ch03:t06` and `ch04:t10`[^makefile].

## Contracts & Edge Cases

- Rewrite all eight documents in present tense with zero changelog/history prose, zero standalone `---` rules in OKF bodies, and `<= 40`-line truth blocks in OKF knowledge chapters.
- Document every delivered capability from `ch01`–`ch04` accurately against disk reality:
  - `polyglot-test-matrix.md`: integration-only `pytest_databases` plugins, `src/py/tests/_support/` protocol-verified doubles, xdist worker isolation, 17 Cargo integration binaries + `vertebra-test-support`, sync/async `mode` parametrization, `AdapterContractCase`, `hypothesis`/`proptest` equivalence tests, and Python/Rust/TS line+branch coverage thresholds.
  - `workflow.md`: unified `%-test` engine rule, `cargo nextest` auto-detect in `rs-test`, parallel `coverage` combine + threshold gate, `make rs-coverage`, `make ts-coverage`, and `tools.benchmarks.sqlspec_micro --check`.
  - `agentic-review.md`: branch-coverage enforcement, anti-monolith and anti-tiny-file test-hygiene rules, and property-equivalence expectations.
  - `distributed-queues-and-email.md`: replace retired `src/py/tests/unit/framework/test_queue_backends_and_channels.py` citations in frontmatter `sources:` and footnotes with the split modules (`test_queue_backends_{sql,resp,shm_memory}.py` and `test_channels.py`).
  - `live-state.md`: replace retired `src/py/tests/unit/testing/test_client.py` citations in footnotes/references with the split modules (`test_client_{http,realtime,di_overrides}.py`).
  - `logging-tracing-and-genai.md`: replace the retired `repo:src/py/tests/unit/telemetry/test_db_propagation.py` frontmatter source, relative Markdown link, and footnote with `src/py/tests/unit/telemetry/test_otel.py` (which absorbs DB trace propagation coverage in `ch04:t05`).
  - `database-driver-limitations.md`: update retired `src/py/tests/unit/db/adapters/{spanner,bigquery}/_doubles.py` prose paths to `src/py/tests/_support/sql_adapters/{spanner,bigquery}.py`.
  - `AGENTS.md`: Quick Verification Commands entries for `make rs-coverage`, `make ts-coverage`, updated `make coverage`, and unified `<engine>-test` targets (`bigquery-test`, `spanner-test`, `datafusion-test`, `postgres-test`).
- Verify every `repo:` citation and relative Markdown link across the entire OKF bundle points to an existing file after the `ch04` monolith splits and tiny-file absorptions (zero dangling references to deleted `test_queue_backends_and_channels.py`, `unit/testing/test_client.py`, `test_db_propagation.py`, `adapters/{spanner,bigquery}/_doubles.py`, or `*_events.py` files).

## Test Matrix

| Validation Check | Command | Expected Outcome |
|---|---|---|
| OKF v0.3 strict validation | `flow okf validate --strict --json` | Zero schema, truth-block, citation, or broken relative-link errors |
| Review manifest integrity | `make review-check` | Skills, agents, and review manifests pass validation |
| Command accuracy | Cross-check `AGENTS.md` and `workflow.md` commands against `Makefile` | Every documented `make` target exists in `Makefile` |

## Verification

```bash
flow okf validate --strict --json && make review-check
```

## Acceptance Criteria

- All eight files (`polyglot-test-matrix.md`, `workflow.md`, `agentic-review.md`, `distributed-queues-and-email.md`, `live-state.md`, `logging-tracing-and-genai.md`, `database-driver-limitations.md`, `AGENTS.md`) reflect the finalized `ch01`–`ch04` test architecture in present tense.
- `flow okf validate --strict --json` and `make review-check` exit `0` with zero warnings or broken links.
- Root `spec.md` and Chapter 04 `spec.md` Section 3 documentation checklists update cleanly to `[8/8 files documented]` upon completion.

[^ch04-spec]: `../spec.md`
[^root-spec]: `../../../spec.md`
[^makefile]: `Makefile`
[^agents-md]: `AGENTS.md`
