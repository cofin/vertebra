---
title: "Stacked PR remediation and performance recovery"
description: "Implement and verify Stacked PR remediation and performance recovery"
status: stable
type: Spec
flow_id: stacked-pr-ci-and-performance-recovery
state: in_progress
has_chapters: true
chapters: ["ch01-packaging", "ch02-ci", "ch03-canary", "ch04-ipc", "ch05-http", "ch06-framework", "ch07-data", "ch08-client", "ch09-certification"]
current_chapter: ch02-ci
planning_status: complete
plan_commit: e522c3c73
current_task: "ch02:t01"
---

# Stacked PR remediation and performance recovery

## 1. Objectives

Stabilize [#623](https://github.com/cofin/vertebra/pull/623), [#626](https://github.com/cofin/vertebra/pull/626) and [#627](https://github.com/cofin/vertebra/pull/627), resolve every identified correctness and CI issue, and demonstrate performance parity or improvement against the pre-optimization baseline.

- **Minimum requirement:** Zero reproducible performance regressions.
- **Optimization target:** At least 20% improvement on targeted hot paths where achievable.
- Preserve existing performance gains, memory safety, API compatibility and free-threaded correctness.
- Require successful automatic CI on all three PRs and the full optional matrix on #627.

## 2. Establish trustworthy performance measurements

Use the existing `pre-perf-20261219` baseline at `924529de8`, which predates the optimization work, as the historical reference. Preserve it unchanged.

- Establish a fresh same-machine reference using the original revision and identical release toolchains, dependency versions, worker counts and benchmark configurations.
- Record #627's current performance before remediation so existing improvements remain measurable.
- Alternate baseline and candidate runs on an idle host. Use at least five independent measurements for variable workloads and increase repetitions for inconclusive results.
- Compare throughput, median latency, P95, P99, CPU consumption, allocation behavior, peak memory and errors where supported.
- Compare individual workloads rather than relying on aggregate averages.
- Fix the benchmark comparator to detect missing required metrics, invalid measurements, stale Criterion artifacts and incompatible benchmark configurations.
- Include the independently stored free-threaded and adapter results in the final comparison.
- Capture a live Redis and Valkey reference under equivalent conditions because the historical RESP benchmark was skipped.

The existing 3% throughput and 5% latency thresholds remain automated regression alarms. Investigate smaller consistent slowdowns as well. Classify differences as measurement noise only when repeated paired measurements support that conclusion.

## 3. Remediation chapters



- [x] [859f30c] [#623 documentation and packaging accuracy](chapters/ch01-packaging/spec.md)

- [~] [#626 failing CI and test infrastructure](chapters/ch02-ci/spec.md)

- [~] [#627 immediate CI failures](chapters/ch03-canary/spec.md)

- [~] [Rust IPC, concurrency and memory safety](chapters/ch04-ipc/spec.md)

- [~] [HTTP, SSE and realtime performance](chapters/ch05-http/spec.md)

- [~] [Python framework and free-threaded runtime](chapters/ch06-framework/spec.md)

- [~] [Database, SQLSpec, queues and storage](chapters/ch07-data/spec.md)

- [~] [TypeScript, frontend, agents and remaining optimized surfaces](chapters/ch08-client/spec.md)

- [~] [Final performance certification and review](chapters/ch09-certification/spec.md)

## 4. Verification gates

Run focused regression tests during each chapter. Complete the following gates before closeout.

| Gate | Requirement |
|---|---|
| `make lint-all` | All Python, Rust, TypeScript and native stub checks pass |
| `make docs` | Complete documentation build passes |
| `make rs-test` | Workspace, integration, doctests and feature checks pass |
| `make rs-coverage` | Every measured crate reaches 70% |
| `make py-test` | All applicable Python suites pass |
| `make coverage` | 85% line, 71% branch, 90% SQLSpec paths |
| `make ts-coverage` | 85% lines, 80% branches |
| `make bench-check BASELINE=pre-perf-20261219` | No threshold violations or missing required measurements |
| `make bench-micro` | No reproducible regressions |
| `make bench-ft` | Free-threaded parity or improvement with zero errors |
| Adapter and targeted benchmarks | Every applicable workload meets or exceeds baseline |
| Wheel verification | Correct isolated installations and native module ownership |
| Flow validation | Zero errors or unresolved important findings |

Performance measurements must use release builds. Debug, instrumented coverage and mismatched native artifacts cannot establish performance acceptance.

## 5. GitHub Actions and delivery

Preserve the existing stacked branches and propagate corrections from #623 through #626 into #627. Use signed conventional commits and retain Git history.

Delivery is authorized for the existing stack.

1. Update #623 and verify its automatic checks.
2. Update #626 and verify all automatic checks, including Oracle and complete Rust coverage.
3. Update #627 with the corrected parent and performance remediation.
4. Run all automatic checks and enable `full-ci` on #627.
5. Verify Linux, macOS, Windows, Python 3.12–3.15, free-threaded 3.14t/3.15t and the full configured database matrix.
6. Resolve newly exposed failures and repeat verification against the final commit SHAs.

Keep credential-dependent live-cloud jobs opt-in.

## 6. Current State & Remaining Plan Snapshot

Work is paused at user request. The implementation is pushed through `01507dece`. The local benchmark processes and queued repeats are stopped. Keep the recovery spec open.

- #623 passes all three automatic checks at `859f30ca3`. #626 at `7507c651b` still needs [coverage and matrix confirmation](chapters/ch02-ci/spec.md). The [full #627 matrix](chapters/ch03-canary/spec.md) remains enabled. Verify the latest head after this handoff.
- The [3.15t I/O tail](chapters/ch06-framework/spec.md) and [Redis and Valkey results](chapters/ch07-data/spec.md) show unresolved slowdowns. The initial measurements overlap other activity. No noise classification is justified yet.
- [Rust IPC](chapters/ch04-ipc/spec.md), [HTTP](chapters/ch05-http/spec.md) and [frontend and agent](chapters/ch08-client/spec.md) comparisons remain incomplete. The [certification worksheet](chapters/ch09-certification/tasks/t01-verify.md) lists remaining gates. No final performance certification or archive is complete.

## 7. Definition of done

- All identified correctness, safety and testing defects are resolved.
- All expected GitHub Actions jobs execute and pass.
- Every required benchmark has a valid comparison.
- No reproducible performance regressions remain.
- Existing performance improvements are preserved or exceeded.
- No baseline replacement, relaxed thresholds, weakened assertions or suppressed failures.
- Final benchmark evidence and review results are recorded before archive.
