---
type: Task
id: "ch02:t13"
chapter_id: ch02-agent-protocols
title: "Unify A2UI catalog IDs, preserve DataPart metadata, and fix html_fallback (#544)"
description: "Align A2UI catalog constants, preserve with_a2ui_capabilities overrides and a2ui_artifact DataPart metadata, pin mimeType, and fix html_fallback RFC 6901 '/' lookup and HTML attributes."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/ui/a2ui.py:60-165"
  - "src/py/vertebra/agent/ui/a2ui.py:287-380"
  - "src/py/vertebra/agent/ui/builder.py:194-225"
  - "src/py/vertebra/agent/ui/builder.py:310-349"
  - "src/py/vertebra/agent/ui/html_fallback.py:164-188"
  - "src/py/vertebra/agent/ui/html_fallback.py:282-440"
  - "src/py/tests/unit/agent/ui/test_a2ui_extensions.py::test_a2ui_constants_and_peer_capability_validation"
  - "src/py/tests/unit/agent/ui/test_surface_builder.py::test_surface_builder_emits_a2ui_v1_envelopes_for_all_ten_components"
files:
  - src/py/vertebra/agent/ui/a2ui.py
  - src/py/vertebra/agent/ui/builder.py
  - src/py/vertebra/agent/ui/html_fallback.py
tests:
  - src/py/tests/unit/agent/ui/test_a2ui_extensions.py
  - src/py/tests/unit/agent/ui/test_surface_builder.py
estimated_loc: 165
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: ui-a2ui
    resource: repo:src/py/vertebra/agent/ui/a2ui.py::with_a2ui_capabilities
    title: "A2UI catalog constants, capability merging, and artifact builders"
  - id: ui-fallback
    resource: repo:src/py/vertebra/agent/ui/html_fallback.py::_resolve_pointer_raw
    title: "SEP-1865 static HTML fallback renderer"
tags:
  - a2ui
  - html-fallback
  - ui
completed_at: 2026-12-16T00:49:00Z
blocked_reason: null
---

# Task ch02:t13 — Unify A2UI catalog IDs, preserve DataPart metadata, and fix html_fallback (#544)

## Objective & Scope Boundary

Fix all verified A2UI extension and HTML fallback defects in `a2ui.py`[^ui-a2ui] and `html_fallback.py`[^ui-fallback]. Covers GitHub issue `#544` only.

## Bounded Read Manifest

- `src/py/vertebra/agent/ui/a2ui.py:60-165` (`A2UI_BASIC_CATALOG_ID`, `A2UI_STANDARD_CATALOG_IDS`, `validate_a2ui_peer_settings`)
- `src/py/vertebra/agent/ui/a2ui.py:287-380` (`with_a2ui_capabilities`, `a2ui_data_part`, `a2ui_data_parts`, `a2ui_artifact`)
- `src/py/vertebra/agent/ui/builder.py:194-225,310-349` (`FormField`, `Row`, `Column`)
- `src/py/vertebra/agent/ui/html_fallback.py:164-188` (`_resolve_pointer_raw`)
- `src/py/vertebra/agent/ui/html_fallback.py:282-440` (`_render_button`, `_render_flex`, `_render_form`, `_render_form_field`, `_render_tabs`)
- `src/py/tests/unit/agent/ui/test_a2ui_extensions.py` and `src/py/tests/unit/agent/ui/test_surface_builder.py`

## Contracts & Edge Cases

- In `a2ui.py`:
  - Align `A2UI_BASIC_CATALOG_ID` and `A2UI_DEFAULT_CATALOG_ID` cleanly: keep `A2UI_BASIC_CATALOG_ID` as an alias or member of `A2UI_STANDARD_CATALOG_IDS` alongside `A2UI_DEFAULT_CATALOG_ID`, and update `validate_a2ui_peer_settings` so catalog IDs validate cleanly against non-empty URIs / standard catalog defaults when inline catalogs are disabled.
  - In `with_a2ui_capabilities`, replace any existing `A2UI_A2A_EXTENSION` entry with an updated extension built from the explicit `catalog_ids`, `accept_inline_catalogs`, and `required` arguments instead of silently returning stale capabilities.
  - In `a2ui_artifact`, pass `metadata=metadata` into `a2ui_data_parts(payload, metadata=metadata)` so inner `DataPart` items retain caller metadata, and pin `artifact_meta["mimeType"] = A2UI_MIME_TYPE` after `artifact_meta.update(metadata)` so caller `mimeType` cannot spoof non-A2UI artifacts.
- In `builder.py`:
  - Add optional typed fields to `FormField`: `disabled: bool = False`, `min: int | float | str | None = None`, `max: int | float | str | None = None`, and `pattern: str | None = None`.
- In `html_fallback.py`:
  - Fix `_resolve_pointer_raw`: `""` returns `data_model` (root), while `"/"` parses `pointer[1:].split("/")` -> `[""]` to look up the empty-string key `""` per RFC 6901.
  - Render `disabled` / `aria-disabled="true"` and `data-a2ui-action-context` (JSON-escaped) on `_render_button` including `<a>` links; render `align` on `Row`/`Column` and guard `justify` in `_render_flex` with `isinstance(node, Row)` (since only `Row` defines `justify`); add `hidden` attribute on inactive `_render_tabs` panels; render `FormField` `disabled`, `min`, `max`, and `pattern` attributes directly from the typed `FormField` fields without `getattr` probing.

## Test Matrix

- Extend `src/py/tests/unit/agent/ui/test_a2ui_extensions.py` verifying unified catalog IDs, `with_a2ui_capabilities` updating existing extensions, `a2ui_artifact` forwarding metadata to inner `DataPart`s, and `mimeType` remaining pinned to `A2UI_MIME_TYPE`.
- Extend `src/py/tests/unit/agent/ui/test_surface_builder.py` verifying RFC 6901 `"/"` looks up `data_model[""]` (while `""` returns root) and rendered HTML emits button `disabled`/`action_context`, flex `align`/`justify`, inactive tab `hidden`, and form field attributes.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/ui/a2ui.py src/py/vertebra/agent/ui/builder.py src/py/vertebra/agent/ui/html_fallback.py src/py/tests/unit/agent/ui/test_a2ui_extensions.py src/py/tests/unit/agent/ui/test_surface_builder.py && uv run --no-sync mypy src/py/vertebra/agent/ui/a2ui.py src/py/vertebra/agent/ui/builder.py src/py/vertebra/agent/ui/html_fallback.py src/py/tests/unit/agent/ui/test_a2ui_extensions.py src/py/tests/unit/agent/ui/test_surface_builder.py && uv run --no-sync pytest src/py/tests/unit/agent/ui/ -q --tb=short
```

## Acceptance Criteria

- Issue `#544` criteria pass across A2UI catalog IDs, `with_a2ui_capabilities`, `a2ui_artifact`, RFC 6901 `"/"` resolution, and HTML fallback attributes.
- `ruff`, `mypy`, and `tests/unit/agent/ui/` pass with zero errors.
