---
type: Spec
flow_id: native-hot-paths
parent_flow: native-hot-paths
chapter_id: ch01-protocol-naming
title: Protocol naming
description: Rename version-relative MCP, A2A, build, CLI, and telemetry symbols to version or mode names across Python, TypeScript, tests, docs, and knowledge, with no aliases.
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
has_chapters: false
depends_on_chapters: []
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: null
last_verified_checkpoint: b45d97e1
last_reviewed_commit: "b4dcd32a2e2f7a6b17bbd5ea86e0c2239840c450"
generated: {by: flow/0.35.0, at: "2026-11-29T03:27:02Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 2
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirement R1
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: Clean-break domain naming (PY-07)
  - id: mcp-models
    resource: src/py/vertebra/agent/mcp/models.py
    title: MCP protocol version constants and MCPConfig
  - id: a2a-routes
    resource: src/py/vertebra/agent/a2a/routes.py
    title: A2A HTTP handler and 0.3 route
tags: [naming, mcp, a2a, typescript-client, build, docs]
---
# Protocol naming

<!-- truth: start -->
MCP names say `stateless` for revision 2026-07-28 and `session` for the three session revisions. A2A names say `v03` in identifiers and `"0.3"` in option values for the slash-method dialect. Build, CLI, and telemetry names state their role. No alias, re-export, or deprecated spelling remains. Bytes on the wire do not change: this chapter renames identifiers, option values, config fields, human-readable messages, test names, and prose only. Rust has no occurrence of the renamed concepts and is not edited. After the chapter, the gate grep in section 2.6 returns only the kept occurrences listed in section 2.5.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 What changes

Supported protocol versions lose the names `legacy`, `fallback`, `compat`, and `modern`. [^research] The root spec assigns this to R1. [^root-spec] Renames are clean breaks under `PY-07`. [^guidelines]

### 1.2 Baseline

Work starts from `dd43135e` on `feat/agents-update`. This chapter runs first and alone. Later chapters use the new names.

### 1.3 Verified facts

- The three MCP session revisions are `2025-11-25`, `2025-06-18`, and `2025-03-26`. [^mcp-models]
- The A2A dialect called `legacy` matches agent-card versions `0.3` and `0.3.x` in both the Python bridge and the TypeScript client.
- `A2AHttpHandler` serves the 0.3 dialect on the JSON-RPC path when no bindings are given, and on a separate path otherwise. [^a2a-routes]
- `mcp_modern_mode` is an in-process `AgentContext.metadata` key. Only `agent/mcp/service.py` reads or writes it.
- No test asserts any of the error message texts that change.
- `src/py/vertebra/server/_js/bundle/` is git-ignored. `make ts-build` regenerates it from the TypeScript sources.
- No Rust file uses the words for these concepts. All Rust hits are kept terms from section 2.5.

### 1.4 Knowledge and skills

Read `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`, `knowledge/domains/agent/mcp-limitations.md`, and `knowledge/workflow.md`. Use `.agents/skills/python-framework` and `.agents/skills/typescript-client`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1.1**: Apply every row of sections 2.2 to 2.4 in every listed file.
- **R1.2**: Add no alias, re-export, or accepted old option value. An old value raises the existing unknown-value error.
- **R1.3**: Leave every wire string in section 2.5 unchanged.
- **R1.4**: Reword docstrings, error messages, test names, test locals, docs, and knowledge prose for these concepts to the version or mode name.
- **R1.5**: The gate grep in section 2.6 returns only kept occurrences.

Wording rule for prose and test names: MCP `modern` becomes `stateless` or `2026-07-28`; MCP `legacy` becomes `session`; A2A `modern` or `official` contrast becomes `1.0`; A2A `legacy` or `compatibility` becomes `0.3` (`v03` in identifiers).

### 2.2 MCP rename map

Python files: `src/py/vertebra/agent/mcp/{__init__,models,protocol,service,client,bridge,skills_binding,sessions,tasks,stdio,skills,registry}.py`, `agent/mcp/experimental/variants.py`, `agent/core/schema.py`.

| Old | New | Kind | Files |
| --- | --- | --- | --- |
| `MCP_FALLBACK_SESSION_VERSION` | `MCP_SESSION_PROTOCOL_VERSION` | public constant | `models.py`, `__init__.py`, `service.py`, `client.py`, `bridge.py` |
| `LEGACY_PROTOCOL_VERSIONS` | `SESSION_PROTOCOL_VERSIONS` | public constant | `models.py`, `__init__.py`, `service.py`, `client.py`, `bridge.py` |
| `LEGACY_ONLY_METHODS` | `SESSION_ONLY_METHODS` | public constant | `models.py`, `__init__.py`, `service.py` |
| `LEGACY_NAME_FIELDS` | `SESSION_NAME_FIELDS` | public constant | `protocol.py`, `service.py`, `client.py` |
| `decode_legacy_mcp_header_value` | `decode_session_header_value` | public function | `protocol.py`, `service.py` |
| `modern_request_meta` | `stateless_request_meta` | public function | `protocol.py`, `client.py`, `bridge.py` |
| `NegotiatedProtocol.modern` | `NegotiatedProtocol.stateless` | struct field | `models.py`, `service.py` |
| `MCPConfig.legacy_task_dialect` | `MCPConfig.session_task_dialect` | public config field | `models.py`, `service.py` |
| `MCPMode` values `"modern"`, `"legacy"` | `"stateless"`, `"session"` (`"auto"` stays) | public option value | `client.py` |
| `_MODERN_ERRORS` | `_STATELESS_ERRORS` | private constant | `client.py` |
| `self._legacy`, local `legacy_version` | `self._session_mode`, `session_version` | private | `client.py` |
| `_normalize_legacy_response` | `_normalize_transport_response` | private function | `bridge.py` |
| `_EXTENSION_COMPAT_METHODS` | `_EXTENSION_OWNABLE_METHODS` | private constant | `service.py` |
| keyword and local `modern` | `stateless` | private | `service.py` (`_make_sse_frame`, `_dispatch_decoded`, `_dispatch_request`, batch dispatch, locals) |
| metadata key `"mcp_modern_mode"` | `"mcp_stateless_mode"` | in-process key | `service.py` |
| `_modern_method_not_allowed` | `_stateless_method_not_allowed` | private | `service.py` |
| `_validate_modern_parameter_headers` | `_validate_stateless_parameter_headers` | private | `service.py` |
| `_legacy_tasks_admitted` | `_session_tasks_admitted` | private | `service.py` |
| `_require_legacy_session` | `_require_initialized_session` | private | `service.py` |
| `_legacy_skills` | `_slug_skills` | private | `service.py` |
| `_legacy_skill_subscribers`, `_legacy_skill_cleanup_at` | `_session_skill_subscribers`, `_session_skill_cleanup_at` | private | `service.py` |
| locals `legacy_frame`, `legacy_targets` | `session_frame`, `session_targets` | local | `service.py` |
| `can_read_legacy_resource`, `can_view_legacy_skill` | `can_read_slug_resource`, `can_view_slug_skill` | public method | `skills_binding.py`, `service.py` |
| local `legacy_uri` | `flat_uri` | local | `registry.py` |

Message texts:

| Old | New | File |
| --- | --- | --- |
| `Protocol version does not match the legacy session` | `Protocol version does not match the session` | `service.py` (three sites) |
| `Resource subscriptions require an initialized legacy MCP session` | `Resource subscriptions require an initialized MCP session` | `service.py` |
| `Use legacy mode with an older MCP revision` | `Use session mode with an MCP revision before 2026-07-28` | `client.py` |
| `Unsupported legacy MCP revision selected by server` | `Unsupported session MCP revision selected by server` | `client.py`, TS `agent/index.ts` |
| `Unexpected modern MCP server request` | `Unexpected stateless MCP server request` | `bridge.py` |

Docstrings and comments with `legacy` or `modern` change in every file above, including the module docstrings of `models.py`, `service.py`, `bridge.py`, `sessions.py`, `stdio.py`, and `variants.py`, the `MCPConfig` field docstrings, `skills.py`, `tasks.py`, and the `ui/resourceUri` docstring in `core/schema.py` (say `flat`).

### 2.3 A2A, build, CLI, and telemetry rename map

| Old | New | Kind | Files |
| --- | --- | --- | --- |
| `A2ABindingsConfig.legacy_path` | `A2ABindingsConfig.v03_path` | public config field | `agent/a2a/sdk.py`, `agent/a2a/routes.py` |
| `_legacy_path`, `_handle_legacy`, local `legacy_card` | `_v03_path`, `_handle_v03`, `v03_card` | private | `agent/a2a/routes.py` |
| `_LEGACY_MEDIA_TYPES` | `_V03_MEDIA_TYPES` | private constant | `agent/a2a/sdk.py` |
| `_legacy_message` | `_v03_message` | private | `agent/a2a/service.py` |
| `_begin_message(compatibility=)` | `_begin_message(v03=)` | private keyword | `agent/a2a/service.py` |
| `_deliver(modern=)` | `_deliver(v1=)` | private keyword | `agent/a2a/service.py` |
| `AgentPluginConfig.a2a_legacy_only` | `AgentPluginConfig.a2a_v03_only` | public config field | `agent/plugin.py` |
| dialect value `"legacy"`, `_VERSIONS["legacy"]` | `"0.3"` | public option value | `agent/bridges/mcp.py` |
| `send_legacy` | `send_v03` | local function | `agent/bridges/mcp.py` |
| `build/_fallback.py` | `build/_vite.py` | module path | importers: `build/_orchestrator.py`, `tests/unit/framework/test_vite_fallback.py`, `tests/unit/framework/test_wasm_static_assets.py` |
| `BuildOrchestrator._run_vite_fallback` | `BuildOrchestrator._run_vite` | private | `build/_orchestrator.py`, `tests/unit/framework/test_orchestrator.py` |
| `tests/unit/framework/test_vite_fallback.py` | `tests/unit/framework/test_vite.py` | test module | n/a |
| `_LEGACY_SERVER_ENV` | `_EMBEDDED_SERVER_ENV` | private constant | `build/packaging/standalone.py` |
| `_LEGACY_TARGETS` | `_SCOPE_TARGETS` | private constant | `cli/build.py` |
| local `legacy_cost` | `usd_decimal` | local | `telemetry/otel.py` |
| test class `LegacyPricing` | `TwoArgumentPricing` | test local | `tests/unit/agent/test_core_and_observability.py` |

Message texts:

| Old | New | File |
| --- | --- | --- |
| `The A2A compatibility path must differ from the JSON-RPC path` | `The A2A 0.3 path must differ from the JSON-RPC path` | `agent/a2a/routes.py` |
| `Modern A2A requires an atomic task store. Supply an atomic store or omit the legacy cache task store.` | `A2A 1.0 requires an atomic task store. Supply an atomic store or omit the cache task store.` | `agent/a2a/service.py` |
| `Legacy-only A2A cannot also configure official A2A bindings` | `A2A 0.3-only mode cannot also configure A2A 1.0 bindings` | `agent/plugin.py` |

The `else` branch in `GenAiRecorder.record_model` stays. `cost_table` is typed `Any`, and a test covers an injected two-argument calculator. Only the local name changes.

Docstrings change in `agent/a2a/{models,routes,service,tasks}.py`, `agent/plugin.py`, `build/_vite.py`, and `build/_orchestrator.py`.

### 2.4 TypeScript rename map

Files: `src/ts/vertebra-client/src/agent/index.ts`, `src/ts/vertebra-client/tests/agent.test.ts`.

| Old | New | Kind |
| --- | --- | --- |
| `MCP_LEGACY_VERSIONS` | `MCP_SESSION_VERSIONS` | module constant |
| `MCP_MODERN_ERRORS` | `MCP_STATELESS_ERRORS` | module constant |
| `LEGACY_MCP_NAMES` | `MCP_SESSION_NAMES` | module constant |
| `McpMode` values `"modern"`, `"legacy"` | `"stateless"`, `"session"` (`"auto"` stays) | public option value |
| `McpClient` private field `legacy` | `sessionMode` | private field |
| SSE reader option `legacy?: boolean` | `sessionMode?: boolean` | internal option |
| `A2aClientOptions.dialect` value `"legacy"` | `"0.3"` | public option value |
| `A2A_LEGACY_METHODS` | `A2A_V03_METHODS` | module constant |
| `A2aClient` private field `legacy`, `a2aRpcResult` parameter `legacy` | `v03` | private |

### 2.5 Occurrences that stay

Wire strings, unchanged because a peer reads them:

| String | Where it travels |
| --- | --- |
| `2026-07-28`, `2025-11-25`, `2025-06-18`, `2025-03-26` | `MCP-Protocol-Version` header, `protocolVersion`, `supportedVersions` |
| `Mcp-Session-Id`, `MCP-Protocol-Version`, `Mcp-Method`, `Mcp-Name`, `Mcp-Param-*`, `Last-Event-ID` | HTTP headers |
| `initialize`, `ping`, `logging/setLevel`, `resources/subscribe`, `resources/unsubscribe`, `subscriptions/listen`, `server/discover`, `tasks/*`, `skills/get` | JSON-RPC methods |
| `io.modelcontextprotocol/*` metadata keys, `ui/resourceUri`, `inputs`, `inputResponses`, `name`, `uri`, `taskId` | JSON-RPC params |
| `-32020`, `-32021`, `-32022`, `=?base64?…?=` | error codes and header codec |
| `message/send`, `message/stream`, `tasks/resubscribe`, `agent/authenticatedExtendedCard`, `SendMessage` | A2A JSON-RPC methods |
| `A2A-Version: 1.0`, agent-card `protocolVersion` values, `kind` discriminators | A2A headers and bodies |
| `allow_fallbacks` | OpenRouter request field |

`_handle_v03` keeps sending `A2A-Version: 1.0` on 0.3 responses. That is current wire behavior and this chapter does not change it.

Option values `"stateless"`, `"session"`, and `"0.3"` are constructor arguments. They select behavior locally and are never sent.

Identifiers and prose that stay, with reason:

| Occurrence | Reason |
| --- | --- |
| `spa_fallback`, `accepts_spa_fallback`, `is_excluded_from_spa_fallback*` | Standard SPA term |
| `OpenAICompatibleProvider`, `S3-compatible`, `Litestar v2 compatible`, `V8-compatible` | Industry term for an interface match |
| `hyper_util::client::legacy`, `DYLD_FALLBACK_LIBRARY_PATH`, otool `compatibility version` fixtures | Upstream names |
| `_FALLBACK_CLIENT_SUBPATHS` (`build/_import_map.py`) | A real default used when package metadata is unreadable |
| `_PySchemaDigestCache` docstring and `_fallback_schema_hook` (`agent/core/schema.py`) | A real pure-Python path and msgspec hook role |
| `test_litestar_fallback_*`, `text_fallback`, local `fallback` in agent tests | Describe a real alternate mount or content path |
| `layout: Literal["modern", "classic"]` (`framework/openapi.py`), `variant = "modern"` and `modernize_annotations` (`zensical.toml`) | Third-party option values |
| `emit_legacy_html_redirects` (`tools/docs/postbuild.py`), `LEGACY_MARKER` (`tests/integration/conformance_gate.py`) | Unrelated concepts outside R1 |
| Released sections of `CHANGELOG.md` and `docs/changelog/index.md` | Record of shipped versions |
| `test_legacy_*_removed`-style tests in `tests/unit/extensions/{test_alchemy_cache_backend,test_gcp_adapters_and_sqlalchemy,test_sqlspec_driver_dispatch}.py` and `tests/unit/framework/test_app.py` | Guard removed aliases unrelated to protocol versions; the gate filters these four files |
| `/legacy` mount paths and `"legacy"` queue or channel names in server, utils, and database tests and `README.md` | Sample data |
| All hits under `db/`, `extensions/`, `storage/`, `server/`, `utils/`, `tools/benchmarks/`, and Rust crates | Unrelated to protocol versions |
| `pyproject.toml` | No occurrence |
| `zensical.toml` nav | No doc file is renamed |

### 2.6 Gate grep

Run from the repository root. Expected output is empty.

```bash
git grep -nIE 'MCP_FALLBACK_SESSION_VERSION|LEGACY_(PROTOCOL_VERSIONS|ONLY_METHODS|NAME_FIELDS|MCP_NAMES)|MCP_LEGACY_VERSIONS|MCP_MODERN_ERRORS|_MODERN_ERRORS|decode_legacy_mcp_header_value|modern_request_meta|mcp_modern_mode|legacy_task_dialect|_legacy_|legacy_(path|card|cost)|a2a_legacy_only|compatibility=|_LEGACY_(MEDIA_TYPES|SERVER_ENV|TARGETS)|A2A_LEGACY_METHODS|_EXTENSION_COMPAT_METHODS|_run_vite_fallback|build[./]_fallback|test_vite_fallback|modern=|\.modern\b|"legacy"|"modern"' -- src/py/vertebra/agent src/py/vertebra/build src/py/vertebra/cli src/py/vertebra/telemetry src/py/tests/unit/agent src/py/tests/unit/cli src/py/tests/unit/build src/py/tests/unit/framework src/py/tests/unit/docs src/py/tests/unit/extensions src/ts/vertebra-client docs .agents/bundles/knowledge ':!docs/changelog' | grep -vE 'test_alchemy_cache_backend|test_gcp_adapters_and_sqlalchemy|test_sqlspec_driver_dispatch|framework/test_app\.py'
git grep -nIiE 'legacy|modern' -- src/py/vertebra/agent src/ts/vertebra-client/src/agent src/ts/vertebra-client/tests/agent.test.ts docs/usage/agent-protocols.md docs/usage/a2a-and-workflows.md docs/reference/mcp.md docs/reference/agent.md .agents/bundles/knowledge/domains/agent
```

### 2.7 Edge cases

| Case | Required behavior |
| --- | --- |
| Caller passes `mode="legacy"` or `mode="modern"` | `ValueError` (Python) or `TypeError` (TypeScript) from the existing unknown-mode check |
| Caller passes `dialect="legacy"` | `ValueError("Unknown A2A bridge dialect")`; TypeScript rejects at compile time |
| Caller passes `legacy_path=`, `a2a_legacy_only=`, or `legacy_task_dialect=` | `TypeError` from the struct constructor |
| `git mv` of `_fallback.py` and its test | History follows the file; no stub module remains at the old path |
| Stale `src/py/vertebra/server/_js/bundle/` | `make ts-build` refreshes it; nothing is committed |

### 2.8 Alternatives considered

Keeping the old option values as accepted synonyms is excluded by `PY-07`. Renaming `send_official` and `_official_*` helpers is out of scope because `official` is not a version-relative word.

## 3. Documentation & OKF Knowledge Plan

[9/9 files documented]

- `docs/usage/agent-protocols.md`, `docs/usage/a2a-and-workflows.md`, `docs/reference/mcp.md`, `docs/reference/agent.md`
- `CHANGELOG.md`, `docs/changelog/index.md` (Unreleased entry only)
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`, `knowledge/domains/agent/mcp-limitations.md`
- `knowledge/architecture/frontend/bundler-hmr-and-ssr.md`, `knowledge/domains/frontend/bundler-and-client-sdk.md`, `knowledge/testing/polyglot-test-matrix.md` (counted as one knowledge sweep)

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Brief rows | Task |
| --- | --- | --- |
| R1.1 MCP Python | `MCP_FALLBACK_SESSION_VERSION`, `LEGACY_PROTOCOL_VERSIONS`, `MCPMode`, `_legacy`, `LEGACY_NAME_FIELDS`, `LEGACY_ONLY_METHODS`, `decode_legacy_mcp_header_value`, `legacy_task_dialect`, skill and slug names, `_EXTENSION_COMPAT_METHODS` | t01 |
| R1.1 A2A Python | dialect `"legacy"`, `legacy_path` family, `a2a_legacy_only`, `compatibility=`, `_LEGACY_MEDIA_TYPES` | t02 |
| R1.1 build, CLI, telemetry | `_LEGACY_SERVER_ENV`, `_LEGACY_TARGETS`, `legacy_cost`, `build/_fallback.py` | t03 |
| R1.1 TypeScript | `MCP_LEGACY_VERSIONS`, `McpMode`, `legacy`, `LEGACY_MCP_NAMES`, dialect, `A2A_LEGACY_METHODS` | t04 |
| R1.4 docs and knowledge | wording row | t05 |
| R1.2, R1.3 | no aliases, wire unchanged | t01, t02, t03, t04 |
| R1.5 | gate grep | t05 |
| R13 | Not a hot-path change; public-seam tests are the existing suites under the new names | t01–t04 |

## 5. Implementation Plan

- [x] [b45d97e1] t01 — Rename MCP Python symbols (tasks/t01-mcp-python-names.md)
- [x] [b45d97e1] t02 — Rename A2A Python symbols (tasks/t02-a2a-python-names.md)
- [x] [b45d97e1] t03 — Rename build, CLI, and telemetry symbols (tasks/t03-build-cli-telemetry-names.md)
- [x] [8bb5661b] t04 — Rename TypeScript client symbols (tasks/t04-typescript-client-names.md)
- [x] [b45d97e1] t05 — Reword docs and knowledge and run the gate (tasks/t05-docs-knowledge-gate.md)

t01 through t04 touch disjoint files and can run in parallel. t05 runs after them.

### Chapter Recovery Checkpoint

Finishes in under 60 seconds on a built checkout:

```bash
uv run --no-sync ruff check src/py/vertebra/agent src/py/vertebra/build src/py/vertebra/cli/build.py src/py/vertebra/telemetry/otel.py src/py/tests/unit/agent src/py/tests/unit/framework
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_client_wire.py src/py/tests/unit/agent/test_mcp_tasks_wire.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_bridge_wire.py src/py/tests/unit/framework/test_vite.py src/py/tests/unit/framework/test_orchestrator.py -q
(cd src/ts/vertebra-client && bunx biome check . && bunx tsc --noEmit && bunx vitest run tests/agent.test.ts)
```

Then run both commands from section 2.6.

## 6. Current State & Remaining Plan Snapshot

All five tasks are completed. The renames landed in `b45d97e1` (Python, docs, and knowledge) and `8bb5661b` (TypeScript client), and the section 2.6 gate grep returns only the kept occurrences. No Rust or PyO3 change was needed.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 2.
[^root-spec]: [Root spec](../../spec.md), requirement R1.
[^guidelines]: [Product and engineering guidelines](../../../../product/product-guidelines.md), `PY-07`.
[^mcp-models]: `src/py/vertebra/agent/mcp/models.py` — MCP protocol version constants and `MCPConfig`.
[^a2a-routes]: `src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler` — 0.3 route selection.
