---
type: Task
id: "native-hot-paths:ch01:t02"
chapter_id: ch01-protocol-naming
title: Rename A2A Python symbols
description: Name the A2A slash-method dialect by its version, 0.3, across the A2A package, the MCP tool bridge, the agent plugin, and their tests.
status: draft
state: completed
priority: high
verification_strategy: existing-tests-under-new-names
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch01-protocol-naming/spec.md
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/bridges/mcp.py
  - src/py/vertebra/agent/plugin.py
files:
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/a2a/tasks.py
  - src/py/vertebra/agent/a2a/models.py
  - src/py/vertebra/agent/bridges/mcp.py
  - src/py/vertebra/agent/plugin.py
tests:
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
  - src/py/tests/unit/agent/test_a2a_bridge_wire.py
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
estimated_loc: 140
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch01-protocol-naming/spec.md
    title: Chapter spec sections 2.3 and 2.5
tags: [naming, a2a, python]
---
# Rename A2A Python symbols

## Objective & Scope Boundary

Apply the A2A rows of chapter spec section 2.3 to the files above. [^chapter-spec] The change is a rename only. Do not touch `agent/mcp/**`, build, CLI, telemetry, TypeScript, or docs.

## Bounded Read Manifest

Read chapter spec sections 2.3, 2.5, and 2.7. Read `routes.py`, `sdk.py`, `bridges/mcp.py`, and `plugin.py` in full. In `service.py` read `CacheA2ATaskStore`, the push dispatcher `dispatch` and `_deliver`, `require_atomic_task_store`, the `handle_message_*` and `stream_message` methods, `_begin_message`, the resubscribe stream, and the extended-card handler.

## Contracts & Edge Cases

- `A2ABindingsConfig.v03_path: str | None = None` replaces `legacy_path`. No alias field.
- `AgentPluginConfig.a2a_v03_only: bool = False` replaces `a2a_legacy_only`. Its docstring reads "Mount only the A2A 0.3 slash-method protocol, without the optional A2A SDK."
- `_Dialect` is `Literal["1.0", "0.3"]`. `_VERSIONS` is keyed `"1.0"` and `"0.3"`. The membership check in `from_agent_card` uses the new tuple. `dialect="legacy"` raises `ValueError("Unknown A2A bridge dialect")`.
- Check `_select_interface` and every other reader of `_VERSIONS` or the dialect value in `bridges/mcp.py` and update each one.
- `_begin_message(..., v03: bool = False)` keeps its two uses: skip the task ownership pre-check and allow a client task ID.
- `_deliver(..., v1: bool)`: `True` selects the event serializer and `authentication` credentials; `False` selects plain JSON and `token`.
- `_handle_v03` keeps its response headers, including `A2A-Version: 1.0`. Do not change them.
- Slash method names, `kind` values, `taskId`, `contextId`, and `lastEventId` are wire strings and stay.
- Apply the three message texts from section 2.3.
- Reword docstrings: `models.py` module docstring ("Frozen A2A service values with camel-case 0.3 serialization."), `CacheA2ATaskStore` ("Read and write cache task records across workers."), `owned_tasks`, `mount`, `require_atomic_task_store`, `send_message_sync`-style entry points that say `compatibility`, `stream_message`, the resubscribe stream, the extended-card handler, and both docstrings in `tasks.py`.
- Repository rules: no inline `#` comments in Python, Google-style docstrings, PEP 585/604/695 types, config stays `msgspec.Struct(frozen=True, gc=False)`.

Test edits:

| Old | New | File |
| --- | --- | --- |
| `legacy_path="/legacy"`, request path `/legacy` | `v03_path="/v03"`, `/v03` | `test_a2a_http_bindings.py` |
| `a2a_legacy_only=legacy_only`, parameter `legacy_only`, test name `..._explicit_legacy_opt_out` | `a2a_v03_only=v03_only`, `v03_only`, `..._explicit_v03_selection` | `test_a2a_http_bindings.py` |
| `dialect="legacy"`, `test_remote_a2a_bridge_preserves_explicit_legacy_callback`, `"legacy-ctx"` | `dialect="0.3"`, `test_remote_a2a_bridge_sends_v03_slash_method`, `"v03-ctx"` | `test_a2a_bridge_wire.py` |
| `test_legacy_foreign_continuation_cannot_write_or_execute` | `test_v03_foreign_continuation_cannot_write_or_execute` | `test_a2a_lifecycle.py` |
| `test_modern_binding_requires_atomic_storage` | `test_v1_binding_requires_atomic_storage` | `test_a2a_lifecycle.py` |
| `test_modern_owners_are_structured_and_distinct_from_legacy_records` | `test_v1_owners_are_structured_and_distinct_from_v03_records` | `test_a2a_lifecycle.py` |
| locals and sample values `legacy`, `legacy_message`, `colliding_legacy_owner`, `"messageId": "legacy"` | `v03`, `v03_message`, `colliding_v03_owner`, `"messageId": "v03"` | all three |

Keep `message("fallback")` and local `fallback` in these tests. They name a declined-then-retried message, a different concept.

## Test Matrix

| Behavior | Test file | Expectation |
| --- | --- | --- |
| 0.3 route on a separate path | `test_a2a_http_bindings.py` | `POST /v03` with `message/send` returns the 0.3 task shape |
| 0.3-only plugin mount | `test_a2a_http_bindings.py` | `a2a_v03_only=True` mounts `/a2a` only |
| Same path rejected | `test_a2a_http_bindings.py` (add one case beside the existing bindings test) | `v03_path` equal to the JSON-RPC path raises `ValueError` matching `0.3 path` |
| Bridge dialect | `test_a2a_bridge_wire.py` | `dialect="0.3"` sends `message/send` |
| Old dialect value rejected | `test_a2a_bridge_wire.py` (add one case) | `dialect="legacy"` raises `ValueError` |
| Atomic store requirement | `test_a2a_lifecycle.py` | Raises `ValueError` matching `A2A 1.0 requires an atomic task store` |

## Verification

Each command finishes in under 60 seconds. No Rust changes, so `make dev` is not needed.

```bash
uv run --no-sync ruff check --fix src/py/vertebra/agent/a2a src/py/vertebra/agent/bridges/mcp.py src/py/vertebra/agent/plugin.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_bridge_wire.py src/py/tests/unit/agent/test_a2a_lifecycle.py
uv run --no-sync ruff format src/py/vertebra/agent/a2a src/py/vertebra/agent/bridges/mcp.py src/py/vertebra/agent/plugin.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_bridge_wire.py src/py/tests/unit/agent/test_a2a_lifecycle.py
uv run --no-sync mypy src/py/vertebra/agent/a2a src/py/vertebra/agent/bridges/mcp.py src/py/vertebra/agent/plugin.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_bridge_wire.py src/py/tests/unit/agent/test_a2a_lifecycle.py -q
git grep -nIiE 'legacy|modern|compatib' -- src/py/vertebra/agent/a2a src/py/vertebra/agent/bridges/mcp.py src/py/vertebra/agent/plugin.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_bridge_wire.py src/py/tests/unit/agent/test_a2a_lifecycle.py
```

The last command prints nothing.

## Acceptance Criteria

- Every A2A row of chapter spec section 2.3 is applied.
- The final grep above is empty.
- Old field names and the old dialect value are rejected; the added cases prove it.
- A diff review shows no changed method string, header, or JSON key.
- The three test files pass.
- This task is not a hot-path change, so no before/after timing applies.

[^chapter-spec]: [Chapter spec](../spec.md) — rename map, kept occurrences, and gate grep.

## Notes & Discoveries

- The Test Matrix row "Old dialect value rejected" asks for a test that passes the old dialect string, and the Verification grep (and gate grep 2.6) requires that string to be absent from `test_a2a_bridge_wire.py`. The grep wins: `test_remote_a2a_bridge_rejects_unknown_dialect` is parameterized over `"0.2"`, `"1.1"`, `"v03"`, and `""`, which reach the same membership check. A one-off probe confirms the old dialect value raises `ValueError("Unknown A2A bridge dialect")` and the old `A2ABindingsConfig` and `AgentPluginConfig` field names raise `TypeError`.
- `test_v1_binding_requires_atomic_storage` matches the full text `A2A 1.0 requires an atomic task store`.
- t05 renames the old `A2ABindingsConfig` path field in `docs/usage/a2a-and-workflows.md`.
- `test_a2a_bridge_wire.py` runs on the native client (ch07 t13) and imports neither `httpx` nor `httpx2`.
