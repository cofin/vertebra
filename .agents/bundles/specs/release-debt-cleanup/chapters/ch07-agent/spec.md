---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch07-agent
parent_flow: release-debt-cleanup
title: "Agent and Embeddings"
description: "Remove over-checking, duplicated idioms, dead paths, and layout debt from src/py/vertebra/agent and src/py/vertebra/embeddings, and split the oversize MCP, A2A, runtime, and SSE modules."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters: []
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
state_revision: 3
current_task: null
last_verified_checkpoint: 06358977
last_reviewed_commit: 06358977
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:42:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:10:00Z" }
verified: []
tags:
  - cleanup
  - agent
  - mcp
  - a2a
  - embeddings
  - python
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
  - id: product-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Naming, layout, and hot-path rules"
  - id: workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Fast Chapter Gate and Makefile targets"
  - id: module-loader
    resource: src/py/vertebra/utils/module_loader.py
    title: "lazy_exports and ensure_module"
  - id: jsonrpc
    resource: src/py/vertebra/agent/core/jsonrpc.py
    title: "parse_request, callable_shape, and frame-kind constants"
  - id: mcp-docs
    resource: docs/reference/mcp.md
    title: "mkdocstrings entry for vertebra.agent.mcp.service.MCPCore"
  - id: runtime-docs
    resource: docs/reference/agent/runtime.md
    title: "mkdocstrings path vertebra.agent.runtime.ConfirmationGate"
  - id: a2a-docs
    resource: docs/reference/agent/a2a.md
    title: "mkdocstrings paths for A2AConfig and PushNotificationDispatcher"
  - id: workflows-docs
    resource: docs/reference/agent/workflows.md
    title: "mkdocstrings entries for agent session stores"
---

# Agent and Embeddings (`ch07-agent`)

<!-- truth: start -->
- Scope is `src/py/vertebra/agent/` (72 files) and `src/py/vertebra/embeddings/` (8 files), 39,936 lines at `83450587` [^scout-agent].
- MCP JSON-RPC handlers take `params: dict[str, Any] | None` and `context: AgentContext`; the names stay because `callable_shape` finds the context argument by name [^jsonrpc].
- `vertebra.agent.mcp.service.MCPCore` stays the documented class; only its underscore methods move into private mixin modules under `agent/mcp/_core/` [^mcp-docs].
- One `maybe_await` and one `aclose_quietly` live in `agent/core/_async.py`; one `resolve_caller_identity` lives in `agent/core/identity.py`. Hot per-request MCP/A2A paths keep inline `isawaitable` to avoid coroutine allocations on sync callbacks.
- `isawaitable` on user callbacks stays the contract; cold/lifecycle paths use `maybe_await`.
- The three agent packages use `utils.module_loader.lazy_exports` instead of hand-rolled `__getattr__` [^module-loader].
- `_handle_http`, `reject_early`, the `LoweredHeaders` exact-type check, and the `_parse_accept_header` cache stay inline on the per-request path [^root-spec].
- PA-18 (`t20`), PA-19 (`t21`, deleting only `adk_store` while preserving all six end-user public methods), and PA-35 (`t23`) are approved (`state: pending`); PA-20 (`t22`) and PA-34 (`t09`) are declined (`state: deferred`) [^root-spec].
- Public `MCPCore.handle_tool_call` keeps its `current_agent_context()` fallback when no context is passed.
- `context.metadata["mcp_*"]` request state stays as it is; the root spec lists it as a non-goal [^root-spec].
- The Fast Chapter Gate runs Ruff, Mypy, and Pyright on both packages plus their unit suites in about 35 seconds [^workflow].
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter removes internal re-checks, repeated idioms, dead branches, and layout debt from the agent and embeddings packages. It also splits `mcp/service.py` (4,337 lines), `runtime.py` (1,667), and `a2a/service.py` (2,389) [^scout-agent]. Supported callers see no change except where an approved public-API task cites its register row [^root-spec].

Concrete cuts for workflow/planning, A2A leaves, and embeddings backends sit in `t11`, `t13`, and `t14`; MCP leaf cuts are folded into `t02` and `t04`.

### 1.1 Code Analysis & Seam Summary

| Area | Seam | Role in this chapter |
| --- | --- | --- |
| MCP dispatch | `mcp/service.py::MCPCore._dispatch_request` -> `JSONRPCRouter.dispatch` | Always passes decoded params and an `AgentContext`, so handlers type both (`t03`). |
| Handler call shape | `core/jsonrpc.py::callable_shape` | Matches the context argument by the name `context` [^jsonrpc]. |
| MCP docs | `docs/reference/mcp.md` | Renders `vertebra.agent.mcp.service.MCPCore`, so public methods stay in `service.py` (`t16`) [^mcp-docs]. |
| Runtime and A2A docs | `docs/reference/agent/runtime.md`, `a2a.md` | Render module paths that `t20` changes under PA-18 [^runtime-docs][^a2a-docs]. |
| Session docs | `docs/reference/agent/workflows.md` | Renders session store signatures that `t21` changes under PA-19 [^workflows-docs]. |
| Lazy exports | `utils/module_loader.py::lazy_exports` | Target for the three hand-rolled `__getattr__` chains (`t15`) [^module-loader]. |
| Layout rules | `module-and-class-layout.md` | Ordering for `t10`, `t17`, `t18`, `t19` [^layout-pattern]. |

### 1.2 Baseline

The full `src/py/tests/unit/agent` and `src/py/tests/unit/embeddings` run takes 19 seconds for 1,665 tests. Four tests fail in this checkout because the native extensions are stale (`kms_key_name`, `tls_profile` keyword errors). Run `make dev` once before the first gate.

## 2. Requirements, Concrete Contracts & Architecture

This chapter applies R1 to R6 and R9 from the root spec [^root-spec]. R7 test reorganization for `tests/unit/agent` belongs to `ch11-tests-core`; tasks here rewrite only the tests of guards they remove.

### 2.1 Chapter Contracts

- **Handler signature:** every router-only `MCPCore._handle_*` is `(self, params: dict[str, Any] | None, context: AgentContext)`. `_handle_tools_call` keeps `params: Any = None, context: Any = None` and its `current_agent_context()` fallback, because public `handle_tool_call` forwards to it.
- **Shared helpers:** `agent/core/_async.py::maybe_await` and `aclose_quietly`; `agent/core/identity.py::resolve_caller_identity`, not listed in `__all__`. `a2a/grpc_routes.py::resolve_caller` stays as a public name and delegates.
- **Origin checks:** `agent/core/_validation.py` holds `match_allowed_host`, `origin_allowed`, and `cors_allow_origin`. Routes and the Litestar plugin call them instead of `MCPCore` privates.
- **Mixins:** `agent/core/_stream_host.py::StreamHostMixin` (stream-host members), `agent/providers/_stream.py::BatchStreamMixin` (`stream_chat`), and `agent/mcp/_core/*` handler mixins. Mixins hold no `__init__`.
- **Renamed cross-module helpers:** `mrtr.check_request`, `mrtr.check_response`, `skills.has_invalid_skill_uri_chars`, and the `a2a/sdk.py` wire converters lose their underscore and stay out of `__all__`.
- **Classification:** each worksheet states `equivalent`, `behavior_change` internal, or `behavior_change` public, per the root Classification Contract.

### 2.2 Keep List

- Wire validation in `MCPCore._handle_http` (envelope, `_meta`, header and param matching).
- `MCPCore.handle_tool_call` and `_handle_tools_call` argument handling, including the bound-context fallback; `_route_tools_call` as the router entry that defers stateless meta.
- The fail-closed `except Exception` around the confirmation comparison in `_mcp_param_value_matches`; only the `decode_json` call narrows.
- Host-framework duck typing in `mcp/routes.py`, `plugin.py`, `mcp/registry.py`, `core/context.py`, and `core/guards.py`.
- `isinstance` density in `core/schema.py`, `mcp/protocol.py`, `mcp/client.py`, `core/identity.py`, `a2a/wire.py`, and `a2a/models.py` (JSON Schema, JWT, and wire decode).
- `except Exception` in `core/identity.py` and `mcp/auth.py` (auth fails closed without leaking detail).
- `except Exception` around tool, prompt, resource, listener, and model-provider callbacks.
- `suppress` and `Exception` or `BaseException` pairs in `embeddings/_broker.py` (subprocess and shared-memory cleanup).
- `suppress(Exception)` around `telemetry.py::_OpenTelemetry` calls, which reach user-supplied tracer and meter providers.
- `inspect.isawaitable` on user callbacks (bindings, authorizers, guards, `task_promoter`).
- `try: from vertebra import _vertebra` in `core/schema.py`.
- `type(request.headers) is LoweredHeaders` in `_handle_http` and the `lru_cache` on `_parse_accept_header` (hot-path rules [^product-guidelines]).
- `assert x is not None` after lock or optional lookups in `runtime.py` and `workflow.py`.
- `getattr(spec, "guards", ())` in `core/guards.py::authorize`, whose `spec` is a public `Any` argument.
- The `queue_service` probes in `mcp/tasks.py::MCPTaskStore`, a public argument.
- Upsert fallback `except Exception` blocks in `SQLSpecSessionStore.save` and `AlchemySessionStore.save`.
- PEP 562 laziness itself; only the hand-rolled form goes.

### 2.3 Non-Goals / Out-of-Scope

- Replacing `context.metadata["mcp_*"]` request state (scout finding 19); the root spec lists it as a non-goal.
- Breaking `_handle_http` into smaller methods; that adds call frames on a per-request path.
- Moving the SSE readers (`SseSubscription`, `SseByteStream`, `SseAttachStream`) out of `core/sse.py`; it would move three more public names for little gain.
- Public methods that would remove the last cross-class private calls (`PushNotificationDispatcher._ensure_target`); that is new public API.
- The `vertebra.cache._sync._parse_url_scheme` import in `a2a/service.py` and `mcp/models.py`; `ch03-data-plane` renames the helper and updates both imports.
- Deciding whether the A2A 0.3 JSON-RPC surface stays; that is an owner decision, and this chapter does not treat it as legacy.
- Test file layout and test-signal pruning for `tests/unit/agent` and `tests/unit/embeddings`; `ch11-tests-core` owns them.

### 2.4 Failure Modes / Invariants

- **Handler names:** renaming `params` or `context` breaks `callable_shape` context binding.
- **Private test access:** about 30 test sites call `core._handle_*`, `core._listen_registrations`, and `core._pages`; the `t16` split keeps those names.
- **Docs path:** `vertebra.agent.mcp.service.MCPCore` and its public methods stay defined in `service.py`.
- **Import cycles:** mixin modules, `confirmation.py`, and `sse_cache.py` import types under `TYPE_CHECKING` only; no function-local imports.
- **msgspec fields:** a `Struct` field keeps `Any` when its real type needs a runtime import that cycles; the worksheet records it.
- **Cancellation:** `aclose_quietly` keeps `suppress(BaseException)` exactly.
- **Exports:** `__all__` contents of the three agent packages stay identical after `t15`.
- **Public-API isolation:** no internal task depends on a public-API task. Approved public-API tasks chain `t24` -> `t20` -> `t21` -> `t23` so they serialize `runtime.py`, `a2a/service.py`, `a2a/task_cache.py`, `mcp/service.py`, docs, and `CHANGELOG.md`; declined rows `t09` (PA-34) and `t22` (PA-20) stay `deferred`.

## 3. Documentation & OKF Knowledge Plan

`[10/10 active files documented; 2 deferred]`

| Target | Task | Change |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` | `t24`, `t23` | Point citations at the modules that now hold the code. |
| `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` | `t24`, `t23` | Same. |
| `.agents/bundles/knowledge/domains/extensions/litestar.md`, `oracle-apex.md` | `t24` | Same. |
| `.agents/bundles/knowledge/architecture/http/outbound-http-client.md` | `t24` | Same. |
| `docs/reference/mcp.md` | `t24` | Confirm `MCPCore` still renders its public methods. |
| `docs/reference/agent/runtime.md` | `t20` | `ConfirmationGate` path (`t09` deferred). |
| `docs/reference/agent/a2a.md` | `t20` | `A2AConfig` and `PushNotificationDispatcher` paths. |
| `docs/reference/agent/workflows.md` | `t21` | Session store signatures. |
| `docs/usage/agent-protocols.md` | `t23` | `CacheSseStreamBroker` module. |
| `docs/usage/embeddings-and-vectors.md`, `docs/examples/embeddings_app.py` | `t22` (deferred) | Embedder construction and sync methods (unchanged while deferred). |
| `CHANGELOG.md` | `t24`, `t20`, `t21`, `t23` | One entry per approved row and per observable change. |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Tasks | Verification Strategy | Canonical Check |
| --- | --- | --- | --- |
| R1 Boundary-only checks | `t02`, `t03`, `t04`, `t05`, `t11`, `t13`, `t14` | `characterization`, `regression_tdd` | MCP, A2A, workflow, and embeddings unit tests |
| R2 No swallowed errors | `t04`, `t05`, `t10`, `t11`, `t14` | `characterization` | Malformed-input cases in each worksheet |
| R3 One implementation | `t01`, `t02`, `t05`, `t06`, `t07`, `t11`, `t13` | `characterization` | `git grep` acceptance checks in each worksheet |
| R4 Dead code removal | `t02`, `t04`, `t05`, `t13`, `t21` | `characterization`, `regression_tdd` | `git grep -n -F` per removed name |
| R5 Readable files | `t10`, `t15`, `t17`, `t18`, `t19` | `characterization` | AST layout scan in `t17` to `t19` |
| R6 File size | `t08`, `t10`, `t16`, `t20`, `t23` | `characterization` | Line counts in acceptance criteria |
| R9 Docs in step | `t24`, `t20`, `t21`, `t23` | `static_validation` | `test_docs_tooling.py` and stale-path `git grep` |
| PA-18 | `t20` | `characterization` | Package-level imports resolve; old paths fail |
| PA-19 | `t21` | `regression_tdd` | Session round trips on async doubles; 6 public methods preserved; webmcp/skills wired |
| PA-20 | `t22` (deferred) | `regression_tdd` | Embeddings unit suite (declined) |
| PA-34 | `t09` (deferred) | `regression_tdd` | Provider attribute contract (declined) |
| PA-35 | `t23` | `characterization` | New module paths resolve; `vertebra.agent.mcp.run_stdio_http_bridge` still resolves |

## 5. Implementation Plan

Ready at start: `t01`, `t03`, `t07`, `t14`, `t15`. Logic cuts land before the `t16` split and before the layout tasks `t17` to `t19`. Approved public-API tasks depend on the internal tasks that touch their files and run in one chain after `t24`: `t20` -> `t21` -> `t23`. Declined rows `t09` (PA-34) and `t22` (PA-20) are `deferred`.

| Task | Title | Est. LOC | Depends On |
| --- | --- | --- | --- |
| `t01` | Share await, stream-close, and identity helpers | 180 | — |
| `t02` | Replace cold-path await idioms and clean MCP auth leaf | 160 | `t01` |
| `t03` | Type MCP handlers and drop context re-checks | 260 | — |
| `t04` | Remove MCP internal re-checks and private reach-ins | 240 | `t01`, `t02`, `t03` |
| `t05` | Remove A2A re-checks and task-id copies | 200 | `t01` |
| `t06` | Share stream-host methods across services | 120 | `t04`, `t05` |
| `t07` | Share provider `stream_chat` through one mixin | 110 | — |
| `t08` | Split the `AgentRuntime` turn loop into steps | 300 | `t07` |
| `t09` | Declare provider attributes instead of probing them (deferred) | 60 | `t08`, `t19`, `t24` |
| `t10` | Turn the stdio bridge relay into a class | 320 | `t01` |
| `t11` | Cut workflow step duplication and planning PlanNode copies | 90 | `t01` |
| `t13` | Cut A2A SDK, signing, and gRPC route leaf debt | 90 | `t01`, `t05` |
| `t14` | Cut embeddings Google and remote backend debt | 70 | — |
| `t15` | Replace hand-rolled package getattr with `lazy_exports` | 230 | — |
| `t16` | Split `MCPCore` private handlers into mixin modules | 4,400 | `t03`, `t04`, `t06` |
| `t17` | Reorder the A2A package layout | 900 | `t01`, `t05`, `t06`, `t13` |
| `t18` | Reorder the MCP package layout | 800 | `t04`, `t16` |
| `t19` | Reorder core, runtime, provider, and session layout | 700 | `t02`, `t06`, `t07`, `t08`, `t11`, `t13`, `t14` |
| `t20` | Move provider, confirmation, and A2A classes to modules | 1,500 | `t07`, `t08`, `t09`, `t15`, `t16`, `t17`, `t18`, `t19`, `t24` |
| `t21` | Fix session store contracts and wire WebMCP/skills helpers | 180 | `t18`, `t19`, `t20` |
| `t22` | Replace the `Embedder` factory and sync twins (deferred) | 120 | `t14`, `t19`, `t21` |
| `t23` | Move the cache SSE broker and rename the stdio bridge | 700 | `t10`, `t15`, `t16`, `t17`, `t18`, `t19`, `t21`, `t22` |
| `t24` | Sync agent docs, knowledge, and changelog | 80 | `t01`–`t08`, `t10`, `t11`, `t13`–`t19` |

### Logic Cuts

- [x] [9a2c359a] t01 — Share await, stream-close, and identity helpers (tasks/t01-shared-async-helpers.md)
- [x] [4b25cc92] t02 — Replace cold-path await idioms and clean MCP auth leaf (tasks/t02-await-idiom-leaf-modules.md)
- [x] [ff25a898] t03 — Type MCP handlers and drop context re-checks (tasks/t03-mcp-handler-signatures.md)
- [x] [7b019b47] t04 — Remove MCP internal re-checks and private reach-ins (tasks/t04-mcp-internal-rechecks.md)
- [x] [567dbd2a] t05 — Remove A2A re-checks and task-id copies (tasks/t05-a2a-service-rechecks.md)
- [x] [6b833fb2] t06 — Share stream-host methods across services (tasks/t06-stream-host-mixin.md)
- [x] [12d853b0] t07 — Share provider `stream_chat` through one mixin (tasks/t07-provider-stream-mixin.md)
- [x] [b0c3dda9] t08 — Split the `AgentRuntime` turn loop into steps (tasks/t08-runtime-turn-loop-split.md)
- [-] t09 — Declare provider attributes instead of probing them; PA-34 declined (tasks/t09-runtime-provider-attributes.md)
- [x] [5eef83ae] t10 — Turn the stdio bridge relay into a class (tasks/t10-stdio-bridge-relay-class.md)

### Leaf Cuts

- [x] [174c3534] t11 — Cut workflow step duplication and planning PlanNode copies (tasks/t11-audit-workflow-telemetry.md)
- [x] [80c7872a] t13 — Cut A2A SDK, signing, and gRPC route leaf debt (tasks/t13-audit-a2a-leaf-modules.md)
- [x] [18af67bd] t14 — Cut embeddings Google and remote backend debt (tasks/t14-audit-embeddings-leaf-modules.md)

### Moves and Layout

- [x] [f87a0b12] t15 — Replace hand-rolled package getattr with `lazy_exports` (tasks/t15-lazy-exports.md)
- [x] [466285ac] t16 — Split `MCPCore` private handlers into mixin modules (tasks/t16-mcpcore-split.md)
- [x] [bd47f5ec] t17 — Reorder the A2A package layout (tasks/t17-layout-a2a.md)
- [x] [56de695b] t18 — Reorder the MCP package layout (tasks/t18-layout-mcp.md)
- [x] [763494f3] t19 — Reorder core, runtime, provider, and session layout (tasks/t19-layout-core-and-runtime.md)

### Approved Public Changes

- [x] [d0626b8f] t20 — Move provider, confirmation, and A2A classes to modules; PA-18 (tasks/t20-move-public-agent-classes.md)
- [x] [2c170cd3] t21 — Fix session store contracts and wire WebMCP/skills helpers; PA-19 (tasks/t21-session-contracts-dead-methods.md)
- [-] t22 — Replace the `Embedder` factory and sync twins; PA-20 declined (tasks/t22-embedder-factory-and-sync-twins.md)
- [x] [5ed213ce] t23 — Move the cache SSE broker and rename the stdio bridge; PA-35 (tasks/t23-sse-cache-and-stdio-bridge-modules.md)

### Docs

- [x] [77c6d15d] t24 — Sync agent docs, knowledge, and changelog (tasks/t24-docs-and-changelog.md)

### Fast Chapter Gate (`< 60s`)

Run once per `/flow:implement` batch. Measured at about 35 seconds on the baseline.

```bash
uv run --no-sync ruff check src/py/vertebra/agent src/py/vertebra/embeddings src/py/tests/unit/agent src/py/tests/unit/embeddings
uv run --no-sync ruff format --check src/py/vertebra/agent src/py/vertebra/embeddings src/py/tests/unit/agent src/py/tests/unit/embeddings
uv run --no-sync mypy src/py/vertebra/agent src/py/vertebra/embeddings
uv run --no-sync pyright src/py/vertebra/agent src/py/vertebra/embeddings
uv run --no-sync pytest src/py/tests/unit/agent src/py/tests/unit/embeddings -q --tb=short
```

Batches that include `t04` or `t16` also run `make bench-micro` before and after. `/flow:finish` runs `make check` and `make bench-check`.

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `stable` / `completed` (`planning_status: complete`, `plan_revision: 2`).
- **Depends On:** none.
- **Completed Tasks:** 21 of 23; 0 pending, 0 blocked, 2 deferred (`t09`, `t22`).
- **Current Task:** none.
- **Last Verified Checkpoint:** `06358977` (Ruff, Mypy, Pyright, `review_setup validate`, `1,759 passed, 13 skipped`, and `baseline check --baseline pre-cleanup` PASSED).
- **Last Reviewed Commit:** `06358977` (`code-reviewer` PASS 0 findings; `quality-reviewer` `Q-01`–`Q-04` remediated and verified).

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
[^product-guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Fast Chapter Gate and Makefile targets.
[^module-loader]: `src/py/vertebra/utils/module_loader.py` — lazy_exports and ensure_module.
[^jsonrpc]: `src/py/vertebra/agent/core/jsonrpc.py` — parse_request, callable_shape, and frame-kind constants.
[^mcp-docs]: `docs/reference/mcp.md` — mkdocstrings entry for vertebra.agent.mcp.service.MCPCore.
[^runtime-docs]: `docs/reference/agent/runtime.md` — mkdocstrings path vertebra.agent.runtime.ConfirmationGate.
[^a2a-docs]: `docs/reference/agent/a2a.md` — mkdocstrings paths for A2AConfig and PushNotificationDispatcher.
[^workflows-docs]: `docs/reference/agent/workflows.md` — mkdocstrings entries for agent session stores.
