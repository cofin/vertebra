---
title: "TypeScript, frontend, agents and remaining optimized surfaces"
description: "Implement and verify TypeScript, frontend, agents and remaining optimized surfaces"
status: stable
type: Task
id: "ch08:t01"
chapter_id: ch08-client
state: in_progress
priority: P0
worksheet_format: compact
verification_strategy: integration_acceptance
depends_on: []
files: [src/ts/vertebra-client, src/py/vertebra/agent]
---

# TypeScript, frontend, agents and remaining optimized surfaces

- Correct React Suspense query cancellation and shared-request ownership using real React lifecycle tests.
- Verify Angular, Vue, Svelte and React adapter behavior.
- Benchmark query-cache operations, SSE parsing, Arrow decoding, realtime subscriptions and request construction.
- Verify bundler, SSR, WASM, MCP, agent workflows and provider streaming performance.
- Measure generated bundle sizes, including dynamically imported chunks, and retain tree-shaking improvements.
- Investigate any remaining regression across the complete optimization diff.


## Verification

Run `make ts-coverage` and verify each acceptance condition against the approved release gates.

## Evidence and remaining checks

`15a7357aa` · 531 TypeScript tests pass with 90% line and 81.39% branch coverage. Check full chunk sizes, streaming and agent workloads. A render abandoned before mount needs explicit cancellation.
