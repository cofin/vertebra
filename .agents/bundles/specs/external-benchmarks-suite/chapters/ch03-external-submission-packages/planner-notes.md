## Files Written

- `chapters/ch03-external-submission-packages/spec.md`
- `chapters/ch03-external-submission-packages/tasks/t01-http-arena-submission.md`
- `chapters/ch03-external-submission-packages/tasks/t02-the-benchmarker-v2-submission.md`
- `chapters/ch03-external-submission-packages/tasks/t03-tfb-local-reference-suite.md`
- `chapters/ch03-external-submission-packages/tasks/t04-external-submission-contract-tests.md`

## Task Summaries

- `ch03:t01`: Create `tools/benchmarks/external/http_arena/` with shared compliant app (`_shared/app_common.py`) and 6 framework/engine/ORM directories (`vertebra`, `vertebra-ft`, `vertebra-asgi`, `vertebra-rsgi`, `vertebra-sqlspec`, `vertebra-alchemy`).
- `ch03:t02`: Create `tools/benchmarks/external/the_benchmarker/python/vertebra/` satisfying the mandatory v2 6-route contract on port `3000`.
- `ch03:t03`: Create `tools/benchmarks/external/techempower/frameworks/Python/vertebra/` with `benchmark_config.json`, `app.py`, and 6 Dockerfiles covering all PostgreSQL driver and runtime permutations.
- `ch03:t04`: Add `test_external_benchmark_submissions.py` validating all manifests, Dockerfile `INSTALL_SOURCE` args, dynamic JSON encoding, upload body reads, and XSS escaping offline.

## Root Spec Issues

None

## Open Questions

None
