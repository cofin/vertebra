---
title: "TypeScript, frontend, agents and remaining optimized surfaces"
description: "Implement and verify TypeScript, frontend, agents and remaining optimized surfaces"
status: stable
type: Spec
parent_flow: stacked-pr-ci-and-performance-recovery
chapter_id: ch08-client
state: in_progress
planning_status: complete
depends_on_chapters: []
current_task: "ch08:t01"
---

# TypeScript, frontend, agents and remaining optimized surfaces

- Correct React Suspense query cancellation and shared-request ownership using real React lifecycle tests.
- Verify Angular, Vue, Svelte and React adapter behavior.
- Benchmark query-cache operations, SSE parsing, Arrow decoding, realtime subscriptions and request construction.
- Verify bundler, SSR, WASM, MCP, agent workflows and provider streaming performance.
- Measure generated bundle sizes, including dynamically imported chunks, and retain tree-shaking improvements.
- Investigate any remaining regression across the complete optimization diff.

## Tasks

- [x] [15a7357] [ch08:t02](tasks/t02-implementation.md) Share React request ownership and scan SSE incrementally
- [~] [ch08:t01](tasks/t01-verify.md) Verify chapter acceptance and resolve open findings
