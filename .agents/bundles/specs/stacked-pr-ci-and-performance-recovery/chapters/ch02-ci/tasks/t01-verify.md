---
title: "#626 failing CI and test infrastructure"
description: "Implement and verify #626 failing CI and test infrastructure"
status: stable
type: Task
id: "ch02:t01"
chapter_id: ch02-ci
state: in_progress
priority: P0
worksheet_format: compact
verification_strategy: integration_acceptance
depends_on: []
files: [src/py/tests, src/rs, tools, Makefile]
---

# #626 failing CI and test infrastructure

- Fix the PostgreSQL embedded Python `SystemExit` behavior and diagnose the LLVM coverage SIGSEGV.
- Correct Oracle AQ physical queue naming and cleanup.
- Eliminate missed shutdown notifications and unbounded broker cancellation waits.
- Restore exact PostgreSQL cancellation error assertions.
- Enforce zero-skip conformance from every supported pytest invocation.
- Isolate MySQL and MSSQL shared-memory leak assertions by process.
- Ensure SQLSpec benchmarks import checkout sources with matching native binaries.
- Apply coverage requirements to combined measurements.
- Validate benchmark arguments and synchronize testing documentation.


## Verification

Run `uv run --no-sync pytest -q src/py/tests/unit -k conformance` and verify each acceptance condition against the approved release gates.

## Evidence and remaining checks

`7507c651b` · The Oracle, PostgreSQL, Python and wheel jobs pass on c2a1a8abb. Verify the complete run on 7507c651b, including the 70% per-crate coverage gate.
