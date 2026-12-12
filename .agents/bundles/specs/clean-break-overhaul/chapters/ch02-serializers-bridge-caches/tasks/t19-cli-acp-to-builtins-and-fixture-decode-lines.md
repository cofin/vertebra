---
type: Task
id: "ch02:t19"
chapter_id: ch02-serializers-bridge-caches
title: "Replace CLI ACP roundtrip with to_json_builtins & use decode_json_lines in fixtures"
description: "Replace the final decode_json(encode_json_bytes(...)) roundtrip in cli/ai/acp.py with to_json_builtins and adopt single-pass decode_json_lines in testing/fixtures.py preserving exact line-number diagnostics on error."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t04"
read_set:
  - "src/py/vertebra/cli/ai/acp.py:72-109"
  - "src/py/vertebra/testing/fixtures.py:254-281"
  - "src/py/tests/unit/testing/test_fixtures.py:35-55"
  - "src/py/tests/unit/testing/test_fixtures.py:198-216"
files:
  - src/py/vertebra/cli/ai/acp.py
  - src/py/vertebra/testing/fixtures.py
tests:
  - src/py/tests/unit/testing/test_fixtures.py
estimated_loc: 75
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: cli-acp
    resource: "repo:src/py/vertebra/cli/ai/acp.py::_run_connect_prompt"
    title: "CLI ACP prompt update collector"
  - id: testing-fixtures
    resource: "repo:src/py/vertebra/testing/fixtures.py::_parse_fixture_text"
    title: "JSON, JSONL, and YAML fixture parser"
tags:
  - cli
  - fixtures
  - serializers
  - msgspec
completed_at: 2026-12-12T20:47:25Z
blocked_reason: null
---

## Objective & Scope Boundary

Replace the final `decode_json(encode_json_bytes(update))` roundtrip in `src/py/vertebra/cli/ai/acp.py` with `to_json_builtins` (`#343`) and switch `src/py/vertebra/testing/fixtures.py::_parse_fixture_text` JSONL parsing to single-pass C-level `decode_json_lines` (`#342`) while preserving exact `"Invalid JSONL at line {line_no}"` error reporting on malformed lines[^cli-acp][^testing-fixtures].

Out of scope: YAML parsing and path confinement logic in `testing/fixtures.py`.

## Bounded Read Manifest

- `src/py/vertebra/cli/ai/acp.py:72-109` — `_run_connect_prompt` `on_update` callback.
- `src/py/vertebra/testing/fixtures.py:254-281` — `_parse_fixture_text` JSON and JSONL branches.
- `src/py/tests/unit/testing/test_fixtures.py:35-55, 198-216` — JSONL blank-line and malformed-line error tests.

## Contracts & Edge Cases

1. **`src/py/vertebra/cli/ai/acp.py`**[^cli-acp]:
   - Replace `updates.append(decode_json(encode_json_bytes(update)))` at line 86 with `updates.append(to_json_builtins(update))`. Clean up any unused `decode_json`/`encode_json_bytes` imports in `cli/ai/acp.py`.
2. **`src/py/vertebra/testing/fixtures.py`**[^testing-fixtures]:
   - In `_parse_fixture_text(raw_text, fmt, path)` for `fmt == "jsonl"`:
     - Fast path: `try: return decode_json_lines(raw_text)`. (`msgspec.json.Decoder.decode_lines` parses valid JSONL in C and ignores empty/whitespace-only lines natively).
     - Cold error path (`except msgspec.DecodeError as exc:`): scan `for line_no, line in enumerate(raw_text.splitlines(), start=1):` skipping blank lines and decoding each line to locate the exact offending `line_no`, raising `FixtureError(f"Invalid JSONL at line {line_no} in fixture {str(path)!r}: {line_exc}")` (or raising with the original `exc` if the scan cannot isolate a single line).

## Test Matrix

- `test_fixtures.py`:
  - Valid multi-line JSONL with leading/trailing/interior blank lines parses via `decode_json_lines` in one call.
  - Whitespace-only JSONL returns `[]`.
  - Malformed JSONL at line 2 still raises `FixtureError` matching `"Invalid JSONL at line 2"`.
  - Verify `rg "decode_json\(encode_json" src/py/vertebra/` returns zero remaining matches after `t16`–`t19`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/cli/ai/acp.py src/py/vertebra/testing/fixtures.py src/py/tests/unit/testing/test_fixtures.py
uv run --no-sync ruff format --check src/py/vertebra/cli/ai/acp.py src/py/vertebra/testing/fixtures.py
uv run --no-sync mypy src/py/vertebra/cli/ai/acp.py src/py/vertebra/testing/fixtures.py
uv run --no-sync pytest src/py/tests/unit/testing/test_fixtures.py -q --tb=short
```

## Acceptance Criteria

- `cli/ai/acp.py` uses `to_json_builtins(update)` with zero `decode_json(encode_json_bytes(...))` roundtrips.
- `testing/fixtures.py` parses valid JSONL via `decode_json_lines` in one C pass while keeping exact `"Invalid JSONL at line N"` errors on failure.
- All ruff, mypy, and pytest checks exit `0`.
