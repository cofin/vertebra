---
title: "Final performance certification and review"
description: "Implement and verify Final performance certification and review"
status: stable
type: Task
id: "ch09:t01"
chapter_id: ch09-certification
state: in_progress
priority: P0
worksheet_format: compact
verification_strategy: integration_acceptance
depends_on: []
files: [tools/benchmarks, Makefile]
---

# Final performance certification and review

- Rebuild optimized release artifacts for the final combined revision.
- Run the complete benchmark inventory and compare every required case.
- Profile and remediate outstanding regressions until each is resolved or demonstrated to be measurement noise.
- Conduct independent correctness review followed by fresh quality and performance review.
- Produce a machine-readable comparison report and concise human-readable summary covering every workload, including unchanged and inconclusive measurements.


## Verification

Run `make bench-check BASELINE=pre-perf-20261219` and verify each acceptance condition against the approved release gates.

## Evidence and remaining checks

`dac162d3e` · Compare each release workload with the preserved historical inventory and alternating local runs. Retain raw samples, incomplete cases and alarms. Recheck all three remote heads before archive.

## Open issues at handoff

Local measurements stop at user request. The final combined adapter and microbenchmark runs, isolated I/O repeats and release bench-check are outstanding. Rebuild the final head, retain the original reference and thresholds, and record machine-readable and human-readable results including inconclusive cases. Verify full lint, docs, tests, coverage, wheels and all remote jobs against the final revisions. Run independent correctness review followed by fresh quality and performance review before archive.
