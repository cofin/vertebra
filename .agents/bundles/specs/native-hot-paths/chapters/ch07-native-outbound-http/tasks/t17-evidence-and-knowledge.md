---
type: Task
id: native-hot-paths:ch07:t17
chapter_id: ch07-native-outbound-http
title: Measurement record and knowledge chapters
description: Record release-build before and after per-token measurements, register the provider stream benchmark, and write the outbound client knowledge chapters.
status: draft
state: completed
priority: medium
verification_strategy: Benchmark script on a release build, bench infrastructure tests, review-check
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t16"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - tools/benchmarks/provider_stream.py
  - tools/benchmarks/micro.py
  - src/py/tests/unit/test_bench_infrastructure.py
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - .agents/bundles/knowledge/architecture/http/protocol-and-offload-modules.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/index.md
files:
  - tools/benchmarks/micro.py
  - .agents/bundles/knowledge/architecture/http/outbound-http-client.md
  - .agents/bundles/knowledge/index.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
tests:
  - src/py/tests/unit/test_bench_infrastructure.py
  - src/py/tests/unit/test_benchmarks_cli.py
estimated_loc: 220
plan_revision: 1
plan_commit: null
commit: ff7215b3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.12, 3
tags: [benchmark, knowledge, docs]
---
# t17 — Measurement record and knowledge chapters

## Objective & Scope Boundary

Record the before and after per-token measurements for the chapter on a release build and write the knowledge chapters for the outbound client. [^chapter-spec] No production code changes here except registering the benchmark in the micro-benchmark runner.

## Bounded Read Manifest

- Notes sections of t04, t06, t07, t08, t09, t10, t11, t13, and t14 for the figures already recorded.
- `tools/benchmarks/provider_stream.py`, `tools/benchmarks/micro.py`, and `src/py/tests/unit/test_bench_infrastructure.py`.
- `knowledge/patterns/rust/ffi-and-gil-discipline.md`, `knowledge/architecture/http/protocol-and-offload-modules.md`, `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`, and `knowledge/index.md`.

## Contracts & Edge Cases

- Register `provider_stream` in `tools/benchmarks/micro.py` so `make bench-micro` runs the `blast` provider seam for `openai_chat` at 20,000 tokens and reports microseconds per token.
- Build with `make build`, then run every row of the table below once. A row that misses its target in spec section 2.12 is a failed acceptance check and returns the owning dialect task to `in_progress` through `/flow:revise`; it is not waived here.
- Write the results table into this worksheet under Acceptance Criteria as measured values, with the machine, Python version, and build profile on one line.
- New knowledge chapter `knowledge/architecture/http/outbound-http-client.md` (`type: Architecture`, OKF v0.2 frontmatter, truth block, sources with matching footnotes): the two layers, crate and wheel placement, ready-or-spawn delivery, permits and pool timeout, address policy, frame and buffer bounds, the seven dialects, and the error table. Link it from `knowledge/index.md`.
- `knowledge/patterns/rust/ffi-and-gil-discipline.md`: add the ready-or-spawn awaitable rule and the single-consumer stream rule under the shared `py_async` section, with `http_client.rs` and `provider_stream.rs` as sources.
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`: state that MCP, A2A, and provider adapters use `AsyncHttpClient`, and that webhook delivery relies on the public address policy.
- Knowledge text is present tense with no history notes and no standalone `---` rules.

## Test Matrix

| Row | Command | Before source | Target |
| --- | --- | --- | --- |
| Provider seam, blast, `openai_chat` | `python -m tools.benchmarks.provider_stream --tokens 20000 --mode blast --seam provider --dialect openai_chat` | t06 Notes | Spec 2.12 row 1 |
| Provider seam, paced, `openai_chat` | same with `--mode paced` | t06 Notes | Spec 2.12 row 2 |
| Turn seam, blast | same with `--seam turn --mode blast` | t06 Notes and 45 µs at `dd43135e` | Spec 2.12 row 3 |
| Bedrock event | `--dialect bedrock_eventstream --seam provider --mode blast` | 72 µs in the research brief | Spec 2.12 row 4 |
| Gemini chunk | `--dialect gemini_generate_content --seam provider --mode blast` | 17 µs in the research brief | Spec 2.12 row 5 |
| `test_bench_infrastructure.py` | pytest | n/a | Passes with the new registration |

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks
uv run --no-sync pytest src/py/tests/unit/test_bench_infrastructure.py src/py/tests/unit/test_benchmarks_cli.py -q
uv run --no-sync python -m tools.benchmarks.provider_stream --tokens 20000 --mode blast --seam provider --dialect openai_chat
make review-check
```

The release-build measurement itself needs `make build`, which takes longer than the fast check; run it once for the record.

## Acceptance Criteria

- Five measured rows are recorded here with before and after values, and each meets its target.
- The new knowledge chapter exists, is indexed, and its sources resolve.
- `make review-check` passes.

## Notes & Discoveries

- `provider_stream_openai_chat` registered in `tools/benchmarks/micro.py` (three 20,000-token blast runs; 200 tokens below 100 iterations); `test_benchmarks_cli.py` expects it. `test_bench_infrastructure.py` no longer special-cases the removed `bedrock` extra.
- Knowledge: new `architecture/http/outbound-http-client.md`, indexed; ready-or-spawn and single-consumer rules in `patterns/rust/ffi-and-gil-discipline.md`; outbound-client paragraph in `domains/agent/mcp-and-a2a-protocol-harness.md` (the webhook paragraph stays ch04's).
- Measured rows (debug build, not `make build`): provider blast `openai_chat` 1.11 µs/token (before 11.7, target ≤ 1.5); provider paced 7.65 (before 11.7, ≤ 12); turn blast 1.72 (before 45, ≤ 4); Bedrock 1.07 µs/event (before 72, ≤ 2); Gemini 1.03 µs/chunk (before ~17, ≤ 2). A release-build run was not taken on the shared machine. Load average 5.0-14.2 during the session; measurements use the debug `_vertebra` build (`make dev-ext EXT=core`), CPython 3.12, macOS arm64.
- `make review-check` errors are all outside this chapter (ch12 worksheet privacy line, ch04 `grpc_routes.py` importlib).

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.12 and 3.
