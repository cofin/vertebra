---
okf_version: "0.2"
kind: task
flow_id: ecosystem-parity-and-toolchain
task_id: t02
title: litestar-mcp 0.22.0 Core Parity (DI in @mcp_tool, Frozen AgentContext.meta, Async MRTRStore, Async SkillSource, Annotations)
state: completed
commit: 5937eccf
---

# t02: `litestar-mcp 0.22.0` Core Parity (DI in `@mcp_tool`, Frozen `AgentContext.meta`, Async `MRTRStore`, Async `SkillSource`, Annotations)

## Read List

- `src/py/vertebra/agent/core/{schema.py,context.py,__init__.py}`
- `src/py/vertebra/agent/mcp/{mrtr.py,skills.py,skills_binding.py,controllers.py,models.py,registry.py,service.py,routes.py,__init__.py,_core/{base.py,tools.py,tasks.py,resources.py,skills.py}}`
- `src/py/vertebra/agent/plugin.py`

## Scope

1. **DI in `@mcp_tool` & `MCPCore`**: Strip `vertebra.framework.di.Dependency` (`NamedDependency`/`TypeDependency`) and `DIRegistry`/`DIContext` in `SchemaBuilder.is_stripped_annotation()`, bind `app.dependency_registry` and `app.dependency_context` in `AgentPlugin._mount_native_protocols()`, and resolve request/handler-scoped DI (with LIFO generator teardown and zero-overhead fast path) in both `ToolHandlers._handle_tools_call` and `TaskHandlers._run_task_tool`.
2. **Deeply frozen `AgentContext.meta`**: Add `meta` field on `AgentContext` (preserved across `.fork()`), iterative stack-based `freeze_request_meta()` (`dict` -> `FrozenDict`, `list` -> `tuple`), and attach caller `params._meta` in `_handle_tools_call` and promoted tool tasks.
3. **Shared async `MRTRStore` & `confirm_tool_call()`**: Add `AsyncMCPContinuationStore`, `RedisMRTRStore` (`SET NX EX` / `GETDEL`), `CacheMRTRStore`, `MRTRManager.aissue()` / `aconsume()` / `namespace`, and imperative `confirm_tool_call(message, *, confirmation_id)` with `-32021` elicitation capability check and `CONFIRMED_ACTION_CONTEXT_KEY`.
4. **Async request-aware `SkillSource` & `from_content()`**: Add `SkillFile.from_content()`, `Skill.from_content()`, `AsyncSkillSource` protocol, async methods on `FilesystemSkillSource`, `SkillCatalog` async methods (`alist_skills`, `aget_skill`, `aget_file_descriptor`, `aresource_entries`, `aread_directory`, `aread_file`, `notify_list_changed`, `has_dynamic_sources`), dynamic `SkillsBinding` dispatch, and omit dynamic skills from unauthenticated `/.well-known/mcp.json`.
5. **Docstring section stripping & HTTP-method `ToolAnnotations` inference**: Add `strip_docstring_sections`, `infer_http_method_annotations`, `MCPConfig.infer_http_method_annotations = True`, precedence overlay in `ToolRegistry.register_route_handler`, and recursive nested router walk in `ToolRegistry.register_routes()`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/agent/mcp/ src/py/tests/unit/agent/test_tools.py -q`
- `uv run --no-sync ruff check src/py/vertebra/agent src/py/tests/unit/agent`
