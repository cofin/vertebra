---
title: "Final performance certification and review"
description: "Implement and verify Final performance certification and review"
status: stable
type: Spec
parent_flow: stacked-pr-ci-and-performance-recovery
chapter_id: ch09-certification
state: in_progress
planning_status: complete
depends_on_chapters: []
current_task: "ch09:t01"
---

# Final performance certification and review

- Rebuild optimized release artifacts for the final combined revision.
- Run the complete benchmark inventory and compare every required case.
- Profile and remediate outstanding regressions until each is resolved or demonstrated to be measurement noise.
- Conduct independent correctness review followed by fresh quality and performance review.
- Produce a machine-readable comparison report and concise human-readable summary covering every workload, including unchanged and inconclusive measurements.

## Open issues at handoff

Local measurements stop at user request. The final combined adapter and microbenchmark runs, isolated I/O repeats and release bench-check are outstanding. Rebuild the final head, retain the original reference and thresholds, and record machine-readable and human-readable results including inconclusive cases. Verify full lint, docs, tests, coverage, wheels and all remote jobs against the final revisions. Run independent correctness review followed by fresh quality and performance review before archive.

## Tasks

- [x] [dac162d] [ch09:t02](tasks/t02-implementation.md) Reject stale, missing and incompatible benchmark inputs
- [~] [ch09:t01](tasks/t01-verify.md) Verify chapter acceptance and resolve open findings
