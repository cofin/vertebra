## Files Written

- `chapters/ch04-makefile-docs-and-okf-sync/spec.md`
- `chapters/ch04-makefile-docs-and-okf-sync/tasks/t01-makefile-and-docs.md`
- `chapters/ch04-makefile-docs-and-okf-sync/tasks/t02-okf-knowledge-and-verification.md`

## Task Summaries

- `ch04:t01`: Add `bench-pg-ablation` (`$${BENCH_ARGS:-}`) and `bench-external-check` (per-entry `mypy` + offline tests) to `Makefile`.
- `ch04:t02`: Sync `AGENTS.md`, `.agents/bundles/knowledge/workflow.md`, `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`, and `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md`, then run `bb okf validate --strict`, `make lint-all`, `make review-check`, and `make bench-external-check`.

## Root Spec Issues

None

## Open Questions

None
