---
title: "HTTP, SSE and realtime performance"
description: "Implement and verify HTTP, SSE and realtime performance"
status: stable
type: Task
id: "ch05:t01"
chapter_id: ch05-http
state: in_progress
priority: P0
worksheet_format: compact
verification_strategy: integration_acceptance
depends_on: []
files: [src/rs/vertebra-http, src/ts/vertebra-client]
---

# HTTP, SSE and realtime performance

- Profile the 20 KiB SSE fanout regressions at both one and 100 subscribers.
- Reduce redundant payload copies, per-subscriber allocations, lock contention and wakeups.
- Restore static route-miss performance.
- Replace quadratic TypeScript SSE delimiter scanning with a linear-time implementation.
- Verify ordering, backpressure, cancellation, fragmented UTF-8, split CRLF boundaries and oversized event handling.
- Benchmark HTTP/1.1, HTTP/2, HTTP/3, streaming, gRPC and realtime fanout across applicable embedded and SHM topologies.

Acceptance requires No reproducible throughput or tail-latency regression. SSE parsing scales approximately linearly with input size and recovers the previous implementation's performance.


## Verification

Run `make ts-test` and verify each acceptance condition against the approved release gates.

## Evidence and remaining checks

`157222a2e` · The client suite covers fragmented input and cancellation. Compare both fanout sizes and static misses against 924529de8 and c8ff8481f.

## Open issues at handoff

The TypeScript SSE diagnostic improves at all four sizes. Rust fanout at one and 100 subscribers, static misses and the protocol matrix still require comparable release measurements. Earlier measurements overlapping builds cannot establish parity.
