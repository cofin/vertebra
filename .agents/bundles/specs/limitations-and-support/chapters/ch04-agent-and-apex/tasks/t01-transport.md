---
type: Task
id: "t01"
chapter_id: ch04-agent-and-apex
title: "Limit native provider requests"
description: "Limit native provider requests and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/providers/_http.py::ProviderTransport"
  - "src/py/vertebra/agent/providers/_http.py:66-118"
  - "src/py/tests/unit/agent/providers/test_http.py:43-102"
files: ["src/py/vertebra/agent/providers/_http.py"]
tests: ["src/py/tests/unit/agent/providers/test_http.py"]
estimated_loc: 132
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 20626e04
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/providers/_http.py::ProviderTransport"
    title: "Limit native provider requests"
tags: [agents, compatibility]
---
# Limit native provider requests

## Objective & Scope Boundary

Limit native provider requests through `ProviderTransport`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/_http.py::ProviderTransport`
- `src/py/vertebra/agent/providers/_http.py:66-118`
- `src/py/tests/unit/agent/providers/test_http.py:43-102`

## Contracts & Edge Cases

Add keyword-only `max_frame_bytes: int = 16_777_216`, `max_buffered_bytes: int = 1_048_576`, `timeout_s: float | None = None` and `max_hops: int = 16` to each constructor. Apply these options to ProviderTransport after client. Validate positive integer byte and hop limits excluding bool, and finite positive timeouts or None. Raise ValueError before creating a client. Store max_hops for callers. Forward the other three by name in open to provider_stream. Default request_json to the configured timeout unless overridden. Keep injected clients open.

Preserve response body/detail in `ProviderHttpError` (`_http.py:117`), delete zero-production-caller retry helpers (`_http.py:49-63`), and add `__aenter__`/`__aexit__` support across providers.

## Test Matrix

An oversized line fails at the configured limit. Capture the native options and test defaults, delayed responses, zero, negatives, bool and nonfinite values. A borrowed client remains usable after two closes.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/providers/test_http.py
uv run --no-sync ruff check src/py/vertebra/agent/providers/_http.py src/py/tests/unit/agent/providers/test_http.py
```

## Acceptance Criteria

- [x] An oversized line fails at the configured limit.
- [x] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
