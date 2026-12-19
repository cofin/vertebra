---
type: Task
id: "t20"
chapter_id: ch04-agent-and-apex
title: "Encode ORDS paths and propagate trace context"
description: "Encode ORDS paths and propagate trace context and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/apex/openapi.py::ORDSMCPSynthesizer"
  - "src/py/vertebra/extensions/apex/openapi.py:104-169"
  - "src/py/vertebra/extensions/apex/openapi.py:190-279"
  - "src/py/tests/unit/extensions/apex/test_apex.py:739-824"
files: ["src/py/vertebra/extensions/apex/openapi.py"]
tests:
  - "src/py/tests/unit/extensions/apex/test_apex_ords.py"
estimated_loc: 195
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 5fdab9df
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/apex/openapi.py::ORDSMCPSynthesizer"
    title: "Encode ORDS paths and propagate trace context"
tags: [apex, compatibility]
---
# Encode ORDS paths and propagate trace context

## Objective & Scope Boundary

Encode ORDS paths and propagate trace context through `ORDSMCPSynthesizer`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/apex/openapi.py::ORDSMCPSynthesizer`
- `src/py/vertebra/extensions/apex/openapi.py:104-169`
- `src/py/vertebra/extensions/apex/openapi.py:190-279`
- `src/py/tests/unit/extensions/apex/test_apex.py:739-824`

## Contracts & Edge Cases

Handle whole path segments `{name}` and `:name`. Require all values and percent-encode UTF-8 with safe empty, including duality IDs and view names. Reject missing, null, empty or dot segments with ValueError. Keep zero valid. Consume keyword `context: AgentContext | None = None` outside payloads and inject W3C trace headers on endpoint and duality calls. Encode query parameters separately. Send an empty JSON object on empty POST, PUT or PATCH. Require confirmation on generated methods other than GET, HEAD and OPTIONS and on combined duality tools capable of PUT. For etag_checked PUT require a nonblank non-wildcard etag and send If-Match. Raise RuntimeError with method and status only on non-2xx. Never retry stale writes.

Avoid colliding injected `context` parameter name with OpenAPI parameters literally named `context`.

## Test Matrix

Missing tags send no checked writes and a 412 ends the call. Capture paths for slashes, spaces, Unicode, percent signs and both placeholder styles. Verify traceparent, empty body encoding, no context in JSON, unchecked writes, sanitized errors and confirmation flags.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/apex/test_apex.py
uv run --no-sync ruff check src/py/vertebra/extensions/apex/openapi.py src/py/tests/unit/extensions/apex/test_apex.py
```

## Acceptance Criteria

- [x] Missing tags send no checked writes and a 412 ends the call.
- [x] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
