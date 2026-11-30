---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t02"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Rename App to Vertebra, Wire AppConfig, Dynamic on_app_init, PluginRegistry, and Internal Imports"
description: "Rename App to Vertebra with zero legacy alias across _app.py, package exports, and all 14 internal src/py/vertebra modules; wire AppConfig, dynamic on_app_init, PluginRegistry, receive_route, discovery_documents, and on_app_ready."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t01"
read_set:
  - "src/py/vertebra/framework/_app.py:1-410"
  - "src/py/vertebra/framework/_app.py:575-715"
  - "src/py/vertebra/framework/__init__.py:1-150"
  - "src/py/vertebra/__init__.py:1-156"
  - "src/py/tests/unit/framework/test_app.py:1-190"
files:
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/__init__.py
  - src/py/vertebra/__init__.py
  - src/py/vertebra/framework/_welcome.py
  - src/py/vertebra/framework/assets/welcome.html
  - src/py/vertebra/framework/auth/associations.py
  - src/py/vertebra/framework/openapi.py
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/server/_mounts.py
  - src/py/vertebra/server/_realtime.py
  - src/py/vertebra/supervisor/_worker.py
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/grpc_routes.py
  - src/py/vertebra/build/codegen/_metadata.py
  - src/py/vertebra/build/codegen/protobuf.py
  - src/py/vertebra/cli/plugin_registry.py
  - src/py/vertebra/cli/init.py
  - src/py/vertebra/cli/workers.py
tests:
  - src/py/tests/unit/framework/test_app.py
estimated_loc: 275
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
  - id: vtb-app
    resource: src/py/vertebra/framework/_app.py::App
    title: "Native App container, route registration, and plugin duck-typing"
  - id: vtb-init
    resource: src/py/vertebra/__init__.py
    title: "Top-level vertebra lazy export surface"
  - id: vtb-framework-init
    resource: src/py/vertebra/framework/__init__.py
    title: "Framework package lazy export surface"
tags:
  - vertebra-app
  - plugins
  - config
  - framework
commit: 713518f2
---

# t02: Rename App to Vertebra, Wire AppConfig, Dynamic on_app_init, PluginRegistry, and Internal Imports

## Objective & Scope Boundary

Rename `App` to `Vertebra` in `_app.py`, `framework/__init__.py`, `vertebra/__init__.py`, and every internal Python import site under `src/py/vertebra/` with zero `App` alias. Rework `Vertebra.__init__` to execute the mutable `AppConfig` pipeline, dynamic `on_app_init` expansion, `PluginRegistry` freeze, `receive_route`, `discovery_documents`, `on_app_ready`, and store cleanup.

Updating all 14 internal Python modules alongside `_app.py` keeps `test_app.py`, `mypy`, and `pyright` green right after Step 2 without a legacy alias.

Out of scope: Rust `vertebra-http` (`t03`), new plugin classes (`t05`–`t10`), CLI fixes (`t11`, `t14`), other tests (`t04`, `t12`), tooling (`t13`), and docs (`t15`, `t16`).

## Bounded Read Manifest

- `src/py/vertebra/framework/_app.py:1-410,575-715` (`App` constructor, properties, `add_route`, `register`, `enable_docs`, `startup`, `shutdown`)
- `src/py/vertebra/framework/__init__.py:1-150` (`_EXPORT_MAP`, `__all__`, `__lazy_modules__`)
- `src/py/vertebra/__init__.py:1-156` (`_APP_EXPORTS`, `__all__`, `__getattr__`)
- `src/py/tests/unit/framework/test_app.py:1-190` (existing container unit tests)
- Use `git grep -n -E '\bApp\b' -- src/py/vertebra/` to verify the exact lines across the 14 internal Python modules before editing.

## Symbol & Signature Contracts

### `src/py/vertebra/framework/_app.py`

- Rename `class App` to `class Vertebra` (zero `App` alias in `__all__` or module namespace). Re-export `CrossOriginIsolationPolicy` from `vertebra.framework._config`.
- Import `ensure_module` at module level from `vertebra.utils.module_loader` (zero function-scoped `import` statements, honoring `src/py/tests/unit/framework/test_typing.py::test_chapter_modules_have_no_disallowed_function_scoped_imports`).
- Constructor signature:
  ```python
  def __init__(
      self,
      route_handlers: Sequence[Any] = (),
      *,
      dependencies: Mapping[Any, Any] | None = None,
      dependency_scopes: Sequence[str] = ("app", "request", "handler"),
      guards: Sequence[Callable[..., Any]] | None = None,
      exception_handlers: Mapping[int | type[Exception], Callable[..., Any]] | None = None,
      after_exception: Sequence[Callable[..., Any]] = (),
      before_send: Sequence[Callable[..., Any]] = (),
      on_startup: Sequence[LifecycleHook] = (),
      on_shutdown: Sequence[LifecycleHook] = (),
      plugins: Sequence[Any] = (),
      state: Mapping[str, Any] | None = None,
      stores: Mapping[str, Any] | None = None,
      openapi_config: Any = None,
      type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
      tags: Sequence[str] = (),
      on_app_init: Sequence[Callable[[AppConfig], AppConfig]] = (),
      discovery_documents: Sequence[Any] = (),
      on_app_ready: Sequence[Callable[[Any], None]] = (),
      container: Container | None = None,
      debug: bool = False,
      cross_origin_isolation: CrossOriginIsolationMode | CrossOriginIsolationPolicy = "off",
  ) -> None:
  ```
- Pre-freeze and post-freeze initialization sequence:
  1. Assemble mutable `app_config = AppConfig(...)` from constructor inputs.
  2. Append `MsgspecDIPlugin()` onto `app_config.plugins` if no `MsgspecDIPlugin` instance is present.
  3. If `app_config.openapi_config is not None`, resolve `openapi_mod = ensure_module("vertebra.framework.openapi")` and check `getattr(openapi_mod, "OpenAPIPlugin", None)`. When present and absent from `app_config.plugins`, append `OpenAPIPlugin(app_config.openapi_config)`.
  4. Run each hook in `list(app_config.on_app_init)`; if a hook returns an `AppConfig`, replace `app_config`.
  5. Run the dynamic `on_app_init` loop using `seen: set[int] = set()`, iterating `list(app_config.plugins)` until a full pass initializes zero new `InitPluginProtocol` instances. Never suppress exceptions raised by `on_app_init`.
  6. Freeze fields onto `self`, including `self._plugins = PluginRegistry(app_config.plugins)`.
  7. Initialize DI `self._container` with `self._dependencies` and `self._procedure_router`.
  8. Publish every entry in `app_config.discovery_documents` via `self.publish_discovery_document(doc)`.
  9. Register every entry in `app_config.route_handlers` via `self.register(item)` (triggering `receive_route(route)` on registered `ReceiveRoutePlugin` instances).
  10. Invoke every callback in `app_config.on_app_ready` with `self` without suppressing exceptions.
  11. If `app_config.openapi_config is not None` and no `OpenAPIPlugin` was attached yet, call `self.enable_docs(app_config.openapi_config)`.
- `add_route(self, route: Route) -> None`: after indexing `effective_route`, call `plugin.receive_route(effective_route)` for every plugin in `self._plugins.receive_route`.
- `register(self, target: Any) -> Any`: for imperative plugin registration after init, run `on_app_init` against a live `AppConfig` view without suppressing exceptions and expand appended child plugins. Merge mutated state, dependencies, guards, hooks, stores, and route handlers onto `self`, rebuild `self._plugins = PluginRegistry(...)`, replay `receive_route` on existing routes for newly added `ReceiveRoutePlugin` instances, publish new `discovery_documents`, and invoke new `on_app_ready` callbacks with `self`.
- Expose read properties: `plugins -> PluginRegistry`, `stores -> dict[str, Any]`, `exception_handlers -> dict[int | type[Exception], Callable[..., Any]]`, `after_exception -> tuple[Callable[..., Any], ...]`, `before_send -> tuple[Callable[..., Any], ...]`, `type_encoders -> dict[Any, Callable[[Any], Any]]`, `tags -> tuple[str, ...]`, `openapi_config -> Any`, `dependency_scopes -> tuple[str, ...]`.
- `shutdown(self)`: after running shutdown hooks and closing databases, close each store in `self._stores.values()` that exposes `aclose()` or `close()` (awaiting awaitables), then close `self._container.aclose()`.
- Update internal `__qualname__` strings from `"App.openapi_schema"`, `"App.docs_..."`, `"App.rpc_..."` to `"Vertebra.openapi_schema"`, `"Vertebra.docs_..."`, `"Vertebra.rpc_..."`.

### `src/py/vertebra/framework/__init__.py` & `src/py/vertebra/__init__.py`

- Remove `"App"` from `__all__`, `TYPE_CHECKING`, and lazy export tables; add `"Vertebra"`.
- Export `AppConfig`, `PluginRegistry`, `InitPlugin`, `InitPluginProtocol`, `CLIPlugin`, `CLIPluginProtocol`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`, `PluginProtocol`, and `MsgspecDIPlugin` lazily from `vertebra.framework` (adding `_config` and `_plugins` to `__lazy_modules__`).
- Export `Vertebra`, `AppConfig`, `PluginRegistry`, `InitPlugin`, `CLIPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, and `OpenAPISchemaPlugin` lazily from top-level `vertebra`.

### Atomic Internal `src/py/vertebra/` Mechanical Rename (14 Modules + `welcome.html`)

- Replace only `App` imports, `isinstance(..., App)` checks, type annotations, quickstart snippet (`welcome.html` lines 61–63), and docstrings with `Vertebra` across `_welcome.py`, `welcome.html`, `auth/associations.py`, `openapi.py` (lines 17, 424–425), `realtime_auth.py` (line 228), `server/_mounts.py`, `server/_realtime.py`, `supervisor/_worker.py`, `agent/plugin.py`, `agent/mcp/routes.py`, `agent/a2a/routes.py`, `agent/a2a/grpc_routes.py`, `build/codegen/_metadata.py`, `build/codegen/protobuf.py`, `cli/plugin_registry.py`, `cli/init.py`, and `cli/workers.py`.
- Leave `server/_mounts.py:242` free of any function-scoped `import` if refactoring, or keep existing server module structure intact while renaming `App` to `Vertebra`.

## Edge Cases & Error Semantics

- `from vertebra import App` and `from vertebra.framework import App` raise `ImportError` (zero legacy alias).
- A root plugin appending child plugins A and B (where A appends grandchild C) initializes Root -> A -> B -> C in order, each once.
- A plugin appending itself onto `app_config.plugins` does not trigger infinite recursion because `id(plugin)` is tracked in `seen`.
- Any exception raised inside `plugin.on_app_init(app_config)` or `on_app_ready(app)` propagates directly without suppression.
- `app.plugins.get(MsgspecDIPlugin)` succeeds on a default `Vertebra()` instance.
- Passing `route_handlers=[hello]` or positional `Vertebra([hello])` both work.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Clean rename & no alias | `hasattr(vertebra, "App")`, `from vertebra import Vertebra` | `False` for `App`; `Vertebra` instantiates cleanly |
| Dynamic child plugin expansion | Root plugin appends child plugin; child appends grandchild plugin | Init order `[root, child, grandchild]`; all three present in `app.plugins` |
| Self-appending plugin guard | Plugin appends `self` to `app_config.plugins` in `on_app_init` | Runs once; no infinite loop |
| Unsuppressed plugin error | Plugin raising `TypeError("bad config")` in `on_app_init` | `TypeError("bad config")` propagates out of `Vertebra(plugins=[...])` |
| `receive_route` dispatch | `ReceiveRoutePlugin` registered on `Vertebra(route_handlers=[...], plugins=[...])` plus later `@app.get(...)` | Receives every route in order |
| `discovery_documents` & `on_app_ready` | Plugin appends a `DiscoveryDocument` and an `on_app_ready` callback in `on_app_init` | Document published on `app`; `on_app_ready` receives live `app` after route registration |
| Default `MsgspecDIPlugin` | `app = Vertebra()` | `isinstance(app.plugins.get(MsgspecDIPlugin), MsgspecDIPlugin)` |
| Store shutdown cleanup | `Vertebra(stores={"cache": fake_store})` then `await app.shutdown()` | `fake_store.aclose()` awaited once |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_plugins.py -q
uv run --no-sync ruff check src/py/vertebra/__init__.py src/py/vertebra/framework/__init__.py src/py/vertebra/framework/_app.py src/py/vertebra/framework/_welcome.py src/py/vertebra/framework/openapi.py src/py/vertebra/server/_mounts.py src/py/vertebra/build/codegen/_metadata.py src/py/tests/unit/framework/test_app.py
uv run --no-sync mypy src/py/vertebra/__init__.py src/py/vertebra/framework/__init__.py src/py/vertebra/framework/_app.py src/py/vertebra/framework/_welcome.py src/py/vertebra/server/_mounts.py src/py/vertebra/build/codegen/_metadata.py
uv run --no-sync pyright src/py/vertebra/__init__.py src/py/vertebra/framework/__init__.py src/py/vertebra/framework/_app.py src/py/vertebra/framework/_welcome.py src/py/vertebra/server/_mounts.py src/py/vertebra/build/codegen/_metadata.py
```

## Acceptance Criteria

- All tests in `test_app.py` (migrated to `Vertebra`) and `test_plugins.py` pass with zero `ImportError`.
- Zero `from vertebra... import App` references remain anywhere under `src/py/vertebra/`.
- Ruff, Mypy, and Pyright pass cleanly with zero function-scoped `import` statements added in `framework/`.

## Notes & Discoveries

- `Vertebra.dependencies` continues to return a shallow copy after freeze so post-freeze callers cannot bypass container compilation. `AppConfig.dependencies` is the mutable dict mutated by plugins during `on_app_init`.
- Type-keyed entries in `AppConfig.dependencies` are registered on `DependencyGraph` via `register_type`, while string-keyed entries are forwarded to `ProcedureRouter` and `Route.with_context` so route child containers inherit type-keyed providers cleanly.
- Repo-wide `make lint` was deferred to chapter closeout because `make lint` runs auto-fix and mypy over unowned test/tool files still importing `App` prior to `t04`, `t12`, and `t13`; read-only `ruff check`, `ruff format --check`, `mypy src/py/vertebra`, and `pyright` were verified across `src/py/vertebra` and owned tests.
- In sandboxed environments with `HTTP_PROXY` set and `NO_PROXY` unset, `test_jwks_verifier_fetches_over_native_client` requires `NO_PROXY=127.0.0.1,localhost` so `AsyncHttpClient` connects directly to the local `WireServer`.
