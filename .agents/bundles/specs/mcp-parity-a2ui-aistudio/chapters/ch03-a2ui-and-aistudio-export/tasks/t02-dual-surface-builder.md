---
type: Task
id: "ch03-a2ui-and-aistudio-export:t02"
chapter_id: ch03-a2ui-and-aistudio-export
title: "Add native msgspec dual Surface builder emitting A2UI v1.0 and SEP-1865 HTML fallback"
description: "Build native msgspec.Struct declarative UI components (Surface, Card, Row, Column, Text, Metric, Table, Form, Button, Tabs) validating UAX #31 IDs and emitting both A2UI v1.0 envelopes and self-contained SEP-1865 ui:// HTML fallback resources."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on:
  - ch03-a2ui-and-aistudio-export:t01
read_set:
  - "src/py/vertebra/agent/mcp/models.py:1-120"
  - "src/py/vertebra/agent/__init__.py:1-120"
files:
  - src/py/vertebra/agent/ui/builder.py
  - src/py/vertebra/agent/ui/html_fallback.py
  - src/py/vertebra/agent/ui/__init__.py
  - src/py/vertebra/agent/mcp/server.py
  - src/py/vertebra/agent/__init__.py
tests:
  - src/py/tests/unit/agent/ui/test_surface_builder.py
estimated_loc: 280
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-a2ui-spec
    resource: https://a2ui.org/
    title: "A2UI v1.0 Specification"
tags:
  - a2ui
  - ui
  - mcp
---

# Task t02: Add native msgspec dual Surface builder emitting A2UI v1.0 and SEP-1865 HTML fallback

## Objective & Scope Boundary

Create a native `msgspec.Struct` declarative `Surface` builder (`Card`, `Row`, `Column`, `Text`, `Metric`, `Table`, `Form`, `Button`, `Tabs`) that projects one Python definition to both A2UI v1.0 JSON envelopes and self-contained SEP-1865 `ui://` HTML fallback resources.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/models.py:1-120`: Resource and UI metadata types.
- `src/py/vertebra/agent/__init__.py:1-120`: Lazy export conventions.

## Symbol & Signature Contracts

- Expose `Surface`, `Card`, `Row`, `Column`, `Text`, `Metric`, `Table`, `Form`, `Button`, `Tabs` from `vertebra.agent.ui` (and lazily from `vertebra.agent`).
- Support `@mcp.tool(ui=Surface.template("a2ui://...", ...))` automatically registering both `a2ui://...` and `ui://...` resources.

## Edge Cases & Error Semantics

- Validate component IDs against UAX #31 identifier syntax (rejecting hyphens such as `row-label`).
- HTML-escape all user-provided strings in `to_sep1865_html()` to prevent script injection.

## Public-Seam Test Blueprint

- Add `src/py/tests/unit/agent/ui/test_surface_builder.py` verifying A2UI v1.0 JSON output, invalid ID rejection, XSS escaping in SEP-1865 HTML fallback, and `@mcp.tool(ui=...)` dual registration.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/ui/test_surface_builder.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/ui
```

## Acceptance Criteria

- [ ] Dual `Surface` builder uses native `msgspec.Struct` with zero Pydantic dependencies.
- [ ] Both A2UI v1.0 and SEP-1865 HTML fallback outputs pass validation and unit tests.

## Notes & Discoveries

- Keep `vertebra.agent.ui` lazily imported from `vertebra.agent`.
