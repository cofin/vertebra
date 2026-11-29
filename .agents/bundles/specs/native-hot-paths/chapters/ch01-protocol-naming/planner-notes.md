# Planner notes: ch01-protocol-naming

## Files Written

- `chapters/ch01-protocol-naming/spec.md`
- `chapters/ch01-protocol-naming/tasks/t01-mcp-python-names.md`
- `chapters/ch01-protocol-naming/tasks/t02-a2a-python-names.md`
- `chapters/ch01-protocol-naming/tasks/t03-build-cli-telemetry-names.md`
- `chapters/ch01-protocol-naming/tasks/t04-typescript-client-names.md`
- `chapters/ch01-protocol-naming/tasks/t05-docs-knowledge-gate.md`
- `chapters/ch01-protocol-naming/planner-notes.md`

## Task Summaries

- `native-hot-paths:ch01:t01` — Rename MCP Python symbols in 14 production files and 17 test files; about 650 changed lines; no dependencies.
- `native-hot-paths:ch01:t02` — Rename A2A Python symbols in `agent/a2a/**`, `agent/bridges/mcp.py`, and `agent/plugin.py` plus three test files; about 140 lines; no dependencies.
- `native-hot-paths:ch01:t03` — Move `build/_fallback.py` to `build/_vite.py` and rename build, CLI, and telemetry names plus six test files; about 60 lines; no dependencies.
- `native-hot-paths:ch01:t04` — Rename TypeScript agent client symbols and option values in `src/agent/index.ts` and `tests/agent.test.ts`; about 90 lines; no dependencies.
- `native-hot-paths:ch01:t05` — Reword four docs pages, the Unreleased changelog, and five knowledge chapters, then run the gate grep; about 70 lines; depends on t01 to t04.

## Root Spec Issues

- The root shared-contract row "Renamed MCP and A2A symbols (brief section 2)" is narrower than this chapter. The chapter also renames siblings the brief does not list. Later chapters must use these names: `stateless_request_meta` (was `modern_request_meta`), `NegotiatedProtocol.stateless`, metadata key `mcp_stateless_mode`, keyword `stateless=` on `MCPCore._make_sse_frame`, `_dispatch_decoded`, and `_dispatch_request`, `_stateless_method_not_allowed`, `_validate_stateless_parameter_headers`, `_require_initialized_session`, `_STATELESS_ERRORS`, TS `MCP_STATELESS_ERRORS`, `_normalize_transport_response`, A2A `_deliver(v1=)`, `send_v03`, TS `A2aClient.v03`, and `BuildOrchestrator._run_vite`. The full map is chapter spec sections 2.2 to 2.4.
- t01 exceeds the brief's size guide (about 250 lines, three production files). The MCP package imports its own constants, so a partial rename does not import and cannot be verified. Splitting would leave a broken intermediate commit.
- Files this chapter edits that later chapters also plausibly edit: `agent/mcp/service.py`, `agent/mcp/client.py`, `agent/mcp/bridge.py`, `agent/mcp/protocol.py`, `agent/mcp/models.py`, `agent/core/schema.py` (ch03, ch06, ch07, ch09); `agent/a2a/{service,routes,sdk,tasks}.py`, `agent/bridges/mcp.py`, `agent/plugin.py` (ch04, ch06, ch07, ch12); `build/packaging/standalone.py`, `cli/build.py`, `build/_orchestrator.py`, `tests/unit/build/test_spa_export.py`, `tests/unit/build/test_tauri_sidecar.py` (ch10); `telemetry/otel.py` (ch05); `src/ts/vertebra-client/src/agent/index.ts` and `tests/agent.test.ts` (ch11); `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` and the four docs pages (root section 3). ch01 runs first and alone, so none of these conflict if the order holds.
- Root spec R1 says "across Python, TypeScript, Rust". No Rust file carries these words for these concepts. Every Rust hit is a kept term (`spa_fallback`, `hyper_util::client::legacy`, unrelated database and IPC fallbacks). The chapter plans no Rust edit.
- This chapter needs no contract from another chapter.

## Open Questions

- `_handle_legacy` (planned name `_handle_v03`) answers A2A 0.3 requests with the header `A2A-Version: 1.0`. This looks wrong for a 0.3 dialect, but it is wire behavior and outside a naming chapter. The plan keeps it. ch04 owns the A2A request path and is the place to decide.
- The brief offers two choices for `legacy_cost`: rename to `usd_decimal`, or remove the branch when only `CostTable` remains. `GenAiRecorder.__init__` types `cost_table` as `Any`, and `test_agent_telemetry_accepts_a_two_argument_cost_calculator` covers an injected two-argument calculator. The branch is live, so the plan renames the local and keeps the branch.
- The brief does not name replacements for the boolean `modern` used throughout `MCPCore`, the `mcp_modern_mode` metadata key, or `modern_request_meta`. The plan uses `stateless`, matching the brief's `"stateless"` mode value. `modern_request_meta` is a public function imported by 17 test files, so its rename is the widest edit in the chapter.
- The brief maps the TS `legacy` field to `sessionMode` for MCP clients only. For `A2aClient` the plan uses `v03`, matching the A2A row.
- `_FALLBACK_CLIENT_SUBPATHS` (`build/_import_map.py`), `_fallback_schema_hook`, and the `_PySchemaDigestCache` docstring (`agent/core/schema.py`) are kept. They name real default or alternate paths, not a supported protocol version. If the user wants the word gone everywhere in `build/` and `agent/`, these are three more small renames.
- `registry.py` local `legacy_uri` and the `core/schema.py` docstring refer to the flat `ui/resourceUri` MCP Apps key, not to a protocol version. The plan renames them to `flat` so that `agent/` has no `legacy` at all. The wire key is unchanged.
- The Unreleased changelog entry depends on which old names exist on `origin/main`. t05 decides per name with `git grep` against `origin/main`. I did not resolve this at plan time.
- Released changelog sections in `CHANGELOG.md` and `docs/changelog/index.md` keep the word `legacy`. The plan treats them as a record of shipped versions.
