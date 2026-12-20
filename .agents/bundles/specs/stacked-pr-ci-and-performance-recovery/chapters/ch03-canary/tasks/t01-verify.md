---
title: "#627 immediate CI failures"
description: "Implement and verify #627 immediate CI failures"
status: stable
type: Task
id: "ch03:t01"
chapter_id: ch03-canary
state: in_progress
priority: P0
worksheet_format: compact
verification_strategy: integration_acceptance
depends_on: []
files: [src/py/vertebra/db/adapters, src/py/tests/unit/db/dialer]
---

# #627 immediate CI failures

- Correct all ten native stub overload docstrings.
- Stabilize the credential HTTP test fixture while preserving redirect and oversized-response protection.
- Run documentation, canary and downstream integration checks.
- Resolve additional failures exposed after the canary succeeds.


## Verification

Run `uv run --no-sync pytest -q src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py` and verify each acceptance condition against the approved release gates.

## Evidence and remaining checks

`4cc8cbf1f` · The documentation build and 49 core-only tests pass. The lease cancellation fix at `797af891a` passes 56 local MSSQL tests. Verify the new canary and all downstream jobs on macOS, Linux and Windows.
