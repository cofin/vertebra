---
type: Task
id: "native-hot-paths:ch01:t01"
chapter_id: ch01-protocol-naming
title: Rename MCP Python symbols
description: Apply the MCP rename map to the Python MCP package and every test that imports it, with no aliases and no wire change.
status: draft
state: completed
priority: high
verification_strategy: existing-tests-under-new-names
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch01-protocol-naming/spec.md
  - src/py/vertebra/agent/mcp/models.py
  - src/py/vertebra/agent/mcp/protocol.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/client.py
  - src/py/vertebra/agent/mcp/bridge.py
  - src/py/vertebra/agent/mcp/skills_binding.py
files:
  - src/py/vertebra/agent/mcp/__init__.py
  - src/py/vertebra/agent/mcp/models.py
  - src/py/vertebra/agent/mcp/protocol.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/client.py
  - src/py/vertebra/agent/mcp/bridge.py
  - src/py/vertebra/agent/mcp/skills_binding.py
  - src/py/vertebra/agent/mcp/sessions.py
  - src/py/vertebra/agent/mcp/tasks.py
  - src/py/vertebra/agent/mcp/stdio.py
  - src/py/vertebra/agent/mcp/skills.py
  - src/py/vertebra/agent/mcp/registry.py
  - src/py/vertebra/agent/mcp/experimental/variants.py
  - src/py/vertebra/agent/core/schema.py
tests:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
  - src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py
  - src/py/tests/unit/agent/test_mcp_skills_wire.py
  - src/py/tests/unit/agent/test_mcp_tasks_wire.py
  - src/py/tests/unit/agent/test_mcp_client_wire.py
  - src/py/tests/unit/agent/test_mcp_event_binding.py
  - src/py/tests/unit/agent/test_mcp_experimental_bindings.py
  - src/py/tests/unit/agent/test_mcp_native_mount.py
  - src/py/tests/unit/agent/test_mcp_auth_extensions.py
  - src/py/tests/unit/cli/test_mcp_cli.py
  - src/py/tests/unit/docs/test_examples.py
  - src/py/tests/unit/extensions/test_django_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py
estimated_loc: 650
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch01-protocol-naming/spec.md
    title: Chapter spec sections 2.2 and 2.5
tags: [naming, mcp, python]
---
# Rename MCP Python symbols

## Objective & Scope Boundary

Apply every row of chapter spec section 2.2 to the files above. [^chapter-spec] The change is a rename only: no branch, default, or wire byte changes. The task is one unit because the package imports its own constants, so a partial rename does not import. Do not touch `agent/a2a/**`, `agent/bridges/**`, `agent/plugin.py`, TypeScript, or docs.

## Bounded Read Manifest

Read chapter spec sections 2.2, 2.5, and 2.7 first. Then read each production file in `files` in full before editing it. Test files need only the lines that a search for `legacy`, `modern`, `LEGACY`, or `FALLBACK` returns.

## Contracts & Edge Cases

- Section 2.2 is the contract. Use the exact new names. Add no alias, no `__getattr__` shim, and no accepted old `mode` value.
- `__all__` in `models.py` and `mcp/__init__.py` lists the new names in sorted position.
- `MCPMode` is `Literal["stateless", "session", "auto"]`. The default selection in `MCPClient.__init__` picks `"session"` when a session revision or `session_id` is given, otherwise `"stateless"`.
- `NegotiatedProtocol.stateless` keeps the docstring meaning: true for revision 2026-07-28.
- Every `context.metadata` read and write of `mcp_modern_mode` in `service.py` becomes `mcp_stateless_mode`. Confirm no other module reads the key.
- `_slug_skills`, `can_read_slug_resource`, and `can_view_slug_skill` name the slug-addressed skill projection served to session revisions. Their behavior is unchanged.
- In `registry.py`, `legacy_uri` becomes `flat_uri`. The popped key `"ui/resourceUri"` is a wire key and stays.
- In `bridge.py`, `_CallableTokenSource` docstring reads "Adapter wrapping a zero-argument token_provider callable."
- In `core/schema.py`, only the `ui/resourceUri` docstring changes. `_fallback_schema_hook` and the `_PySchemaDigestCache` docstring stay.
- Wire strings in section 2.5 do not change. Check each edited string literal against that table before saving.
- Reword every remaining `legacy` and `modern` in docstrings, comments, and message texts per the wording rule and the message table.
- Repository rules: no inline `#` comments in Python, Google-style docstrings, PEP 585/604/695 types, value objects stay `msgspec.Struct(frozen=True, gc=False)` or `FrozenBaseStruct`.

Test edits:

| Old | New | Files |
| --- | --- | --- |
| imports and calls of renamed symbols | new names | all listed tests |
| `_modern_request` | `_stateless_request` | `test_mcp_core_and_plugin.py` |
| helper `modern` | `stateless` | `test_mcp_native_mount.py`, imported by `test_mcp_auth_extensions.py` |
| `_modern_wire` | `_stateless_wire` | `test_mcp_skills_and_ui_extensions.py` |
| `_init_legacy_session` | `_init_session` | `test_mcp_protocol_sessions_and_sse.py`, `test_mcp_skills_and_ui_extensions.py` |
| `_modern_mcp_request` | `_stateless_mcp_request` | `test_django_plugin.py`, `test_flask_plugin.py` |
| `mode` parameter values `"legacy"` | `"session"` | `test_mcp_client_wire.py` |
| `MCPConfig(legacy_task_dialect=…)`, parameter `legacy_compatibility` | `session_task_dialect=…`, `session_tasks` | `test_mcp_tasks_wire.py` |
| test function names, ids, locals, and docstrings with `legacy` or `modern` | `session` or `stateless` (`flat` for the `ui/resourceUri` cases, for example `flat-dangling`, `t_flat`) | all listed tests |
| sample values such as `"legacy"`, `"legacy-host"`, `"sess-legacy-1"` | `"session"`, `"session-host"`, `"sess-1"` | where present |

Keep `test_litestar_fallback_*`, `text_fallback`, and local `fallback` names. They describe a real alternate path.

## Test Matrix

| Behavior | Test file | Expectation |
| --- | --- | --- |
| Session handshake, ping, logging, GET stream | `test_mcp_protocol_sessions_and_sse.py` | Passes unchanged apart from names |
| Stateless dispatch and method gating | `test_mcp_core_and_plugin.py` | `SESSION_ONLY_METHODS` gated with `-32601` |
| Client modes | `test_mcp_client_wire.py` | `"session"` and `"auto"` negotiate a session; `"stateless"` is the default |
| Old mode value rejected | `test_mcp_client_wire.py` (add one case to the existing mode test module) | `MCPClient(..., mode="legacy")` raises `ValueError` |
| Session task dialect | `test_mcp_tasks_wire.py` | Admitted only with `session_task_dialect=True` on a 2025-11-25 session |
| Slug skill authorization | `test_mcp_skills_wire.py` | `can_read_slug_resource` grants and denies as before |
| Old names absent | `test_mcp_core_and_plugin.py` (add one test) | `vertebra.agent.mcp` has none of `LEGACY_ONLY_METHODS`, `LEGACY_PROTOCOL_VERSIONS`, `MCP_FALLBACK_SESSION_VERSION` |
| Stdio bridge | `test_mcp_cli.py` | Passes unchanged apart from names |
| Framework mounts and docs example | `test_*_plugin.py`, `test_litestar_ecosystem_mcp.py`, `test_examples.py` | Import `stateless_request_meta` and pass |

## Verification

Each command finishes in under 60 seconds. No Rust changes, so `make dev` is not needed.

```bash
uv run --no-sync ruff check --fix src/py/vertebra/agent/mcp src/py/vertebra/agent/core/schema.py src/py/tests/unit/agent src/py/tests/unit/cli/test_mcp_cli.py src/py/tests/unit/docs/test_examples.py src/py/tests/unit/extensions
uv run --no-sync ruff format src/py/vertebra/agent/mcp src/py/vertebra/agent/core/schema.py src/py/tests/unit/agent src/py/tests/unit/cli/test_mcp_cli.py src/py/tests/unit/docs/test_examples.py src/py/tests/unit/extensions
uv run --no-sync mypy src/py/vertebra/agent/mcp
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_client_wire.py src/py/tests/unit/agent/test_mcp_tasks_wire.py src/py/tests/unit/agent/test_mcp_skills_wire.py -q
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_mcp_auth_extensions.py src/py/tests/unit/agent/test_mcp_event_binding.py src/py/tests/unit/agent/test_mcp_experimental_bindings.py src/py/tests/unit/cli/test_mcp_cli.py -q
uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py src/py/tests/unit/extensions/test_django_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py -q
git grep -nIiE 'legacy|modern|MCP_FALLBACK|_COMPAT_' -- src/py/vertebra/agent/mcp src/py/vertebra/agent/core/schema.py
```

The last command prints nothing.

## Acceptance Criteria

- Every row of chapter spec section 2.2 is applied in every listed file.
- The final grep above is empty.
- No alias or old option value is accepted; the two added tests prove it.
- A diff review shows no changed header name, method name, protocol version string, metadata key under `io.modelcontextprotocol/`, or error code.
- All listed test files pass.
- This task is not a hot-path change, so no before/after timing applies.

## Notes & Discoveries

- The client class is `MCPStreamableHttpClient`; the mode test constructs it directly and covers both `"legacy"` and `"modern"`.
- `test_fastapi_plugin.py` keeps "without legacy state keys" in one docstring. It describes fastpath app-state keys, not an MCP revision.
- Ruff runs on the 31 owned files only, because the directory arguments in Verification cover files owned by t02 and t03.
- Ruff does not enforce `__all__` order here; the renamed entries are placed in sorted position by hand in `models.py` and `mcp/__init__.py`.

[^chapter-spec]: [Chapter spec](../spec.md) — rename map, kept occurrences, and gate grep.
