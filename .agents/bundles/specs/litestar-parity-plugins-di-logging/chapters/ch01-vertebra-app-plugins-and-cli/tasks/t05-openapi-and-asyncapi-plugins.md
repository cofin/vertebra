---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t05"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Implement OpenAPIPlugin and AsyncAPIPlugin"
description: "Add OpenAPIPlugin (InitPlugin, ReceiveRoutePlugin) to openapi.py with DI-aware OpenAPISpecBuilder.add_route, and add AsyncAPIPlugin (InitPlugin, ReceiveRoutePlugin) to asyncapi.py."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "src/py/vertebra/framework/openapi.py:1-40"
  - "src/py/vertebra/framework/openapi.py:346-537"
  - "src/py/vertebra/framework/asyncapi.py:1-88"
  - "src/py/vertebra/framework/_plugins.py::InitPlugin"
  - "src/py/vertebra/framework/_plugins.py::ReceiveRoutePlugin"
files:
  - src/py/vertebra/framework/openapi.py
  - src/py/vertebra/framework/asyncapi.py
tests:
  - src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
estimated_loc: 195
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Litestar Parity Research Dossier"
  - id: vtb-openapi
    resource: src/py/vertebra/framework/openapi.py::OpenAPISpecBuilder
    title: "OpenAPI 3.1/3.2 builder and docs portal config"
tags:
  - plugins
  - openapi
  - asyncapi
  - framework
commit: 713518f2
---

# t05: Implement OpenAPIPlugin and AsyncAPIPlugin

## Objective & Scope Boundary

Compose Vertebra's OpenAPI and AsyncAPI subsystems as first-party plugins (`OpenAPIPlugin` and `AsyncAPIPlugin`). Both configure `AppConfig`, observe registered routes incrementally via `receive_route`, preserve DI parameter exclusion, and mount schema and portal routes automatically.

Out of scope: `vtb schema` CLI registration on root CLI (`t14`).

## Bounded Read Manifest

- `src/py/vertebra/framework/openapi.py:1-40,346-537` (`OpenAPIConfig`, `OpenAPISpecBuilder`, `from_app`)
- `src/py/vertebra/framework/asyncapi.py:1-88` (`AsyncAPIConfig`, `AsyncChannelDef`, `AsyncAPISpecBuilder`)
- `src/py/vertebra/framework/_plugins.py::InitPlugin` and `ReceiveRoutePlugin`

## Symbol & Signature Contracts

### `src/py/vertebra/framework/openapi.py`

- Add `OpenAPISpecBuilder.add_route(self, route: Route, *, excluded_paths: frozenset[str] = ..., schema_plugins: Sequence[OpenAPISchemaPlugin] = (), container: Container | None = None, dependency_graph: DependencyGraph | None = None) -> None`.
- Share this helper between `from_app` and `OpenAPIPlugin.receive_route`. When `container` or `dependency_graph` is supplied, merge `route.dependencies` into a child graph and exclude any parameter whose resolved key is in `graph.providers` from `requestBody` (preserving `from_app` DI exclusion parity).
- `class OpenAPIPlugin(InitPlugin, ReceiveRoutePlugin)`:
  - `__init__(self, config: OpenAPIConfig | None = None) -> None`
  - Properties: `.config -> OpenAPIConfig`, `.builder -> OpenAPISpecBuilder`
  - `on_app_init(self, app_config: AppConfig) -> AppConfig`:
    - Sets `app_config.openapi_config = self._config`, stores `app_config.state["openapi_plugin"] = self` and `app_config.state["openapi_builder"] = self._builder`.
    - Retains a reference to `app_config.dependencies` and captures `OpenAPISchemaPlugin` instances from `app_config.plugins` for custom field schema delegation.
    - Appends `Route(method="GET", path=self._config.schema_path, handler=..., tags=())` returning `self._builder.build()` onto `app_config.route_handlers` if unoccupied.
    - Appends one `Route` per rendered portal path in `self._config.render_docs_routes()` returning `Response(200, html_bytes, [("content-type", "text/html; charset=utf-8")])` if unoccupied.
  - `receive_route(self, route: Route) -> None`: ignores excluded schema/docs paths, lazily compiles `self._dependency_graph = DependencyGraph(self._app_dependencies)` once after `on_app_init`, and calls `self._builder.add_route(route, schema_plugins=self._schema_plugins, dependency_graph=self._dependency_graph)`.
- Export `"OpenAPIPlugin"` in `__all__`.

### `src/py/vertebra/framework/asyncapi.py`

- `class AsyncAPIPlugin(InitPlugin, ReceiveRoutePlugin)`:
  - `__init__(self, config: AsyncAPIConfig | None = None, *, channel_bus: ChannelBus | None = None, channels: Mapping[str, AsyncChannelDef] | None = None) -> None`
  - Properties: `.config -> AsyncAPIConfig`, `.builder -> AsyncAPISpecBuilder`
  - `on_app_init(self, app_config: AppConfig) -> AppConfig`:
    - Stores `app_config.state["asyncapi_plugin"] = self` and `app_config.state["asyncapi_builder"] = self._builder`.
    - Imports channel names from `self._channel_bus` (or `app_config.state.get("channels")` when it exposes `.channels`) and any explicit `channels` mapping.
    - Appends `Route(method="GET", path=self._config.schema_path, handler=...)` returning `self._builder.build()` onto `app_config.route_handlers`.
  - `receive_route(self, route: Route) -> None`: skips `self._config.schema_path`. When `route.method.upper() in {"WS", "WEBSOCKET"}` or any tag in `route.tags` is in `{"ws", "websocket", "sse", "realtime", "channel"}`, registers an `AsyncChannelDef` with protocol `"sse"` for `"sse"` tag or `"ws"` otherwise.
- Export `"AsyncAPIPlugin"` in `__all__`.
- Keep both modules free of function-scoped `import` statements outside `__getattr__` per `test_typing.py`.

## Edge Cases & Error Semantics

- Passing `Vertebra(openapi_config=OpenAPIConfig(title="Demo"))` auto-attaches `OpenAPIPlugin` once without duplicating schema or portal routes.
- Registering both `OpenAPIPlugin(cfg)` in `plugins=[...]` and `openapi_config=cfg` does not attach a second `OpenAPIPlugin` or register duplicate `/openapi.json` routes.
- A handler taking a DI-injected `msgspec.Struct` parameter (registered in `dependencies`) is NOT classified as an HTTP `requestBody` during `receive_route`.
- Routes added after `Vertebra(...)` construction via `@app.get("/late")` still invoke `receive_route` and appear in `/openapi.json`.
- `OpenAPISchemaPlugin` instances registered on `Vertebra(plugins=[CustomSchemaPlugin(), OpenAPIPlugin()])` are consulted for custom field types.
- `AsyncAPIPlugin` ignores standard HTTP routes lacking realtime tags and avoids overwriting explicitly registered channels of the same name.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Auto-attached `OpenAPIPlugin` | `Vertebra(route_handlers=[hello], openapi_config=OpenAPIConfig(title="API"))` | `app.plugins.get(OpenAPIPlugin)` present; `/openapi.json` and `/docs` mounted; `/hello` present in schema |
| DI struct excluded from `requestBody` | `Vertebra(route_handlers=[handler_taking_di_struct], dependencies={"ctx": lambda: Ctx()}, openapi_config=OpenAPIConfig())` | `Ctx` is excluded from operation `requestBody` via `receive_route` |
| Incremental `receive_route` | `@app.get("/added")` after init | `/added` appears in `plugin.builder.build()["paths"]` |
| Custom `OpenAPISchemaPlugin` delegation | Custom schema plugin + `OpenAPIPlugin` on `Vertebra` | Custom schema emitted in operation response schema |
| `AsyncAPIPlugin` channel & route discovery | `AsyncAPIPlugin(channels=...)` + route tagged `("sse",)` | `/asyncapi.json` mounted; both explicit channel and SSE route appear in `build()["channels"]` |
| No duplicate routes | `Vertebra(openapi_config=cfg, plugins=[OpenAPIPlugin(cfg)])` | Single `OpenAPIPlugin` instance in `app.plugins` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py src/py/tests/unit/framework/test_app.py -q
uv run --no-sync ruff check src/py/vertebra/framework/openapi.py src/py/vertebra/framework/asyncapi.py src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
uv run --no-sync mypy src/py/vertebra/framework/openapi.py src/py/vertebra/framework/asyncapi.py
uv run --no-sync pyright src/py/vertebra/framework/openapi.py src/py/vertebra/framework/asyncapi.py
```

## Acceptance Criteria

- `OpenAPIPlugin` and `AsyncAPIPlugin` implement `InitPlugin` and `ReceiveRoutePlugin`, preserve DI parameter exclusion in `add_route`, and pass unit tests, Ruff, Mypy, and Pyright.

## Notes & Discoveries

- `OpenAPISpecBuilder.from_app` continues to exist for standalone inspection and `vtb schema` fallback when `OpenAPIPlugin` was not attached.
- Root `vtb schema` is registered directly on the root CLI in `t14`, so `OpenAPIPlugin` omits a redundant `CLIPlugin` mixin.
- `OpenAPIPlugin` preserves `Vertebra.openapi_schema` and `Vertebra.docs_<slug>` handler `__qualname__` values so `Vertebra(openapi_config=...)` retains qualname parity with `Vertebra.enable_docs`.
- `_build_dependency_graph` registers both string-keyed and type-keyed providers so `OpenAPIPlugin.receive_route` matches `Vertebra`'s `DependencyGraph` DI exclusion semantics.
- Repo-wide mutating `make lint` (`ruff check --fix`, `cargo clippy --fix`) was not run during this worker turn to avoid mutating files owned by concurrent workers; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` all passed on all owned files and tests.
- Running `test_app.py` inside the sandbox proxy required `NO_PROXY=127.0.0.1,localhost` so `test_jwks_verifier_fetches_over_native_client` reached the local loopback `WireServer`.
