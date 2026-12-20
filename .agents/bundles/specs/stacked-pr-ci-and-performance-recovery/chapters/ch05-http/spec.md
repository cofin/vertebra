---
title: "HTTP, SSE and realtime performance"
description: "Implement and verify HTTP, SSE and realtime performance"
status: stable
type: Spec
parent_flow: stacked-pr-ci-and-performance-recovery
chapter_id: ch05-http
state: in_progress
planning_status: complete
depends_on_chapters: []
---

# HTTP, SSE and realtime performance

- Profile the 20 KiB SSE fanout regressions at both one and 100 subscribers.
- Reduce redundant payload copies, per-subscriber allocations, lock contention and wakeups.
- Restore static route-miss performance.
- Replace quadratic TypeScript SSE delimiter scanning with a linear-time implementation.
- Verify ordering, backpressure, cancellation, fragmented UTF-8, split CRLF boundaries and oversized event handling.
- Benchmark HTTP/1.1, HTTP/2, HTTP/3, streaming, gRPC and realtime fanout across applicable embedded and SHM topologies.

Acceptance requires No reproducible throughput or tail-latency regression. SSE parsing scales approximately linearly with input size and recovers the previous implementation's performance.


## Tasks

- [~] [ch05:t01](tasks/t01-verify.md) HTTP, SSE and realtime performance
