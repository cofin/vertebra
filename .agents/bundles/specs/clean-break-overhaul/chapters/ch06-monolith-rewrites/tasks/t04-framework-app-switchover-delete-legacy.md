---
type: Task
id: "ch06:t04"
chapter_id: ch06-monolith-rewrites
title: "Switch all Python, Rust main.rs, docs, stub, tool, and test callers to framework/app and delete framework/_app.py"
description: "Atomically migrate every vertebra.framework._app import, ensure_module string, mkdocstrings directive, and test reference across src/py, src/rs/vertebra-http/src/main.rs, docs/reference, and tools/benchmarks to vertebra.framework.app and delete framework/_app.py."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t03"
  - "ch06:t06"
  - "ch06:t15"
  - "ch06:t17"
  - "ch06:t23"
  - "ch06:t25"
  - "ch06:t27"
  - "ch06:t29"
  - "ch06:t33"
  - "ch06:t50"
read_set:
  - "src/py/vertebra/__init__.py:15-30"
  - "src/py/vertebra/__init__.py:400-415"
  - "src/py/vertebra/framework/__init__.py:30-42"
  - "src/py/vertebra/framework/__init__.py:315-322"
  - "src/py/vertebra/framework/__init__.py:430-445"
  - "src/py/vertebra/_vertebra.pyi:1-15"
  - "src/rs/vertebra-http/src/main.rs:220-236"
  - "src/rs/vertebra-http/src/main.rs:475-490"
  - "src/py/vertebra/framework/procedures.py:935-945"
  - "src/py/vertebra/server/_mounts.py:270-285"
  - "docs/reference/vertebra/application.md:1-40"
  - "src/py/tests/unit/cli/test_cli_inspect.py:110-143"
  - "src/py/tests/unit/server/test_discovery_documents.py:18-25"
  - "src/py/tests/unit/test_typing.py:87-100"
files:
  - docs/reference/vertebra/application.md
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/__init__.py
  - src/py/vertebra/framework/__init__.py
  - src/py/vertebra/_vertebra.pyi
  - src/rs/vertebra-http/src/main.rs
  - src/py/vertebra/agent/mcp/oauth_proxy.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/server.py
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/build/codegen/_metadata.py
  - src/py/vertebra/build/codegen/protobuf.py
  - src/py/vertebra/cli/inspect_cmd.py
  - src/py/vertebra/cli/plugin_registry.py
  - src/py/vertebra/cli/workers.py
  - src/py/vertebra/extensions/alchemy/native.py
  - src/py/vertebra/extensions/alchemy/providers.py
  - src/py/vertebra/extensions/grpc/plugin.py
  - src/py/vertebra/extensions/sqlspec/native.py
  - src/py/vertebra/framework/_plugins.py
  - src/py/vertebra/framework/_welcome.py
  - src/py/vertebra/framework/inertia/__init__.py
  - src/py/vertebra/framework/openapi.py
  - src/py/vertebra/framework/procedures.py
  - src/py/vertebra/framework/queues/plugin.py
  - src/py/vertebra/framework/realtime_auth.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/vertebra/framework/sessions.py
  - src/py/vertebra/framework/static.py
  - src/py/vertebra/server/_args.py
  - src/py/vertebra/server/_guards.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_mounts.py
  - src/py/vertebra/server/_realtime.py
  - src/py/vertebra/server/_vertebra_mount.py
  - src/py/vertebra/server/_websocket_routes.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/supervisor/_worker.py
  - src/py/vertebra/testing/_client.py
  - src/py/vertebra/testing/_ingress.py
  - src/py/vertebra/testing/_mounts.py
  - tools/benchmarks/a2a_grpc.py
  - tools/benchmarks/apps/data_asgi.py
  - tools/benchmarks/apps/data_grpc.py
  - tools/benchmarks/apps/data_native.py
  - tools/benchmarks/apps/data_rsgi.py
  - tools/benchmarks/apps/data_wsgi.py
  - tools/benchmarks/apps/vertebra_app.py
  - tools/benchmarks/micro.py
  - tools/benchmarks/realtime_fanout.py
tests:
  - src/py/tests/integration/server/conftest.py
  - src/py/tests/integration/server/test_a2a_grpc_ingress.py
  - src/py/tests/integration/server/test_realtime_ingress.py
  - src/py/tests/unit/agent/a2a/test_grpc.py
  - src/py/tests/unit/agent/mcp/test_skills.py
  - src/py/tests/unit/agent/test_aistudio_export.py
  - src/py/tests/unit/agent/test_plugin.py
  - src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py
  - src/py/tests/unit/build/codegen/test_codegen_manifest.py
  - src/py/tests/unit/build/codegen/test_codegen_typescript.py
  - src/py/tests/unit/build/codegen/test_codegen_valibot.py
  - src/py/tests/unit/build/codegen/test_codegen_zod.py
  - src/py/tests/unit/build/test_orchestrator.py
  - src/py/tests/unit/cli/test_ai_cli.py
  - src/py/tests/unit/cli/test_cli_commands.py
  - src/py/tests/unit/cli/test_cli_inspect.py
  - src/py/tests/unit/cli/test_cli_js.py
  - src/py/tests/unit/cli/test_mcp_cli.py
  - src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/grpc/test_routes.py
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  - src/py/tests/unit/framework/security/_security_doubles.py
  - src/py/tests/unit/framework/security/test_csrf.py
  - src/py/tests/unit/framework/security/test_openapi_security_schemes.py
  - src/py/tests/unit/framework/security/test_plugin.py
  - src/py/tests/unit/framework/security/test_policy_authorization_and_di_guards.py
  - src/py/tests/unit/framework/security/test_rate_limit.py
  - src/py/tests/unit/framework/security/test_security_platform_runtime.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_app_associations.py
  - src/py/tests/unit/framework/test_autowire.py
  - src/py/tests/unit/framework/test_channels.py
  - src/py/tests/unit/framework/test_exception_handlers_hierarchy.py
  - src/py/tests/unit/framework/test_htmx.py
  - src/py/tests/unit/framework/test_kv_stores.py
  - src/py/tests/unit/framework/test_live_state.py
  - src/py/tests/unit/framework/test_oauth_pkce.py
  - src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
  - src/py/tests/unit/framework/test_openapi_params_and_generics.py
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/framework/test_passkeys.py
  - src/py/tests/unit/framework/test_realtime_auth.py
  - src/py/tests/unit/framework/test_ssr.py
  - src/py/tests/unit/framework/test_storage.py
  - src/py/tests/unit/framework/test_stores.py
  - src/py/tests/unit/framework/test_vertebra_di.py
  - src/py/tests/unit/framework/test_websocket_routes.py
  - src/py/tests/unit/server/test_discovery_documents.py
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_lazy_mounts.py
  - src/py/tests/unit/server/test_platform.py
  - src/py/tests/unit/server/test_realtime_dispatch.py
  - src/py/tests/unit/server/test_routing.py
  - src/py/tests/unit/server/test_websocket_asgi.py
  - src/py/tests/unit/server/test_websocket_route_app.py
  - src/py/tests/unit/server/test_websocket_route_origin.py
  - src/py/tests/unit/server/test_websocket_route_security.py
  - src/py/tests/unit/server/test_websocket_router.py
  - src/py/tests/unit/server/test_websocket_seeds.py
  - src/py/tests/unit/server/test_worker.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/server/test_worker_websocket_routes.py
  - src/py/tests/unit/telemetry/test_plugin.py
  - src/py/tests/unit/test_typing.py
  - src/py/tests/unit/testing/test_client_proxy_headers.py
  - src/py/tests/unit/testing/test_client_websocket_routes.py
  - src/py/tests/unit/tools/test_data_apps_gateways.py
estimated_loc: 210
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: framework-app
    resource: "repo:src/py/vertebra/framework/_app.py::Vertebra"
    title: "Legacy application monolith slated for deletion"
  - id: http-main
    resource: "repo:src/rs/vertebra-http/src/main.rs::build_route_table_from_app"
    title: "Rust server entry point importing vertebra.framework._app"
  - id: docs-application
    resource: "repo:docs/reference/vertebra/application.md"
    title: "API reference page with mkdocstrings directives for Vertebra and HandlerInfo"
tags:
  - refactoring
  - python
  - rust
  - clean-break
---

# Task ch06:t04 — Switch all Python, Rust main.rs, docs, stub, tool, and test callers to framework/app and delete framework/_app.py

## Objective & Scope Boundary

Perform the atomic clean-break switchover from `vertebra.framework._app` to `vertebra.framework.app` across the entire repository and delete `src/py/vertebra/framework/_app.py` without leaving a compatibility shim (`PY-07`)[^framework-app][^http-main][^docs-application]. Runs solo in Step 7 after all independent Phase 1 Python splits and all `vertebra-core` Rust splits finish, and before `ch06:t07` and downstream splits of `server/worker.py`, `testing/_client.py`, `framework/security/plugin.py`, and `agent/mcp/oauth_proxy.py`, so no concurrent task runs `pytest` or compiles `vertebra-http` while `_app.py` is deleted.

## Bounded Read Manifest

- `src/py/vertebra/__init__.py:15-30` and `:400-415` — `TYPE_CHECKING`, `__lazy_modules__`, and `__getattr__` branch for `_APP_EXPORTS`.
- `src/py/vertebra/framework/__init__.py:30-42`, `:315-322`, and `:430-445` — lazy export map entries for `State` and `Vertebra`.
- `src/py/vertebra/_vertebra.pyi:1-15` — stub import of `Vertebra`.
- `src/rs/vertebra-http/src/main.rs:220-236` and `:475-490` — `py.import("vertebra.framework._app")` sites.
- `src/py/vertebra/framework/procedures.py:935-945` and `src/py/vertebra/server/_mounts.py:270-285` — dynamic `ensure_module("vertebra.framework._app")` calls.
- `docs/reference/vertebra/application.md:1-40` — prose and `:::` mkdocstrings directives for `Vertebra` and `HandlerInfo`.
- `src/py/tests/unit/cli/test_cli_inspect.py:110-143`, `src/py/tests/unit/server/test_discovery_documents.py:18-25`, and `src/py/tests/unit/test_typing.py:87-100` — module-path assertions and `discovery_publish` monkeypatches.

## Contracts & Edge Cases

- Update `src/py/vertebra/__init__.py` (`TYPE_CHECKING` import, `__lazy_modules__`, and `__getattr__` `from vertebra.framework import app`) to reference `vertebra.framework.app`.
- Update `src/py/vertebra/framework/__init__.py` (`TYPE_CHECKING`, `__lazy_modules__`, and `_EXPORT_MAP` for `"State"` and `"Vertebra"`) to `"vertebra.framework.app"`.
- Update `src/py/vertebra/_vertebra.pyi` line 8 to `from vertebra.framework.app import Vertebra`.
- Update `src/rs/vertebra-http/src/main.rs` lines 226 and 478 from `py.import("vertebra.framework._app")?` to `py.import("vertebra.framework.app")?`.
- Update `docs/reference/vertebra/application.md` lines 4, 7, and 35 from `vertebra.framework._app` to `vertebra.framework.app` (`::: vertebra.framework.app.Vertebra` and `::: vertebra.framework.app.HandlerInfo`) so `make docs` resolves both classes cleanly.
- Update dynamic calls `ensure_module("vertebra.framework._app")` in `framework/procedures.py` and `server/_mounts.py` to `ensure_module("vertebra.framework.app")`.
- Update every match reported by `rg -l --no-ignore-vcs "framework\._app|from vertebra\.framework import.*\b_app\b" src/py/ src/rs/vertebra-* tools/ docs/reference/` (using `--no-ignore-vcs` so `src/py/vertebra/build/` and `src/py/tests/unit/build/` are never skipped by `.gitignore`'s `build/` rule, and skipping `server/_route_matcher.py` already deleted in `ch01`):
  - In `src/py/tests/unit/server/test_discovery_documents.py`: change `from vertebra.framework import _app as app_module` (line 20) to `from vertebra.framework.app import discovery as app_discovery` and retarget `monkeypatch.setattr(app_module, "discovery_publish", ...)` (lines 190 and 385) to `app_discovery`.
  - In `src/py/tests/unit/cli/test_cli_inspect.py`: update lines 116 and 140 from `"vertebra.framework._app.Vertebra"` to `"vertebra.framework.app.core.Vertebra"` matching `f"{app_cls.__module__}.{app_cls.__qualname__}"` in `cli/inspect_cmd.py`.
  - In `src/py/tests/unit/test_typing.py`: update line 93 `'vertebra.framework._app'` to `'vertebra.framework.app'`.
  - Update string mount paths (`"vertebra.framework._app:Vertebra"` -> `"vertebra.framework.app:Vertebra"`) in `test_stores.py`, `test_worker.py`, `test_cli_js.py`, `test_lazy_mounts.py`, and `test_orchestrator.py`.
- Delete `src/py/vertebra/framework/_app.py`.
- Confirm zero matches remain across code, tests, tools, and reference docs via the expanded `rg` check below.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Zero stale references | Run `rg -l --no-ignore-vcs "framework\._app\|from vertebra\.framework import.*\b_app\b" src/py/ src/rs/vertebra-* tools/ docs/reference/` | Zero matches |
| Lazy root import identity | Import `Vertebra` from `vertebra`, `vertebra.framework`, and `vertebra.framework.app` | All three resolve to the exact same class object (`is`) |
| Rust ingress compilation | Run `cargo check -p vertebra-http --features tls,http3,compression` | Clean compile with updated `py.import("vertebra.framework.app")` |
| Framework, inspect, discovery, typing, and build suites | Run `test_app.py`, `test_app_associations.py`, `test_cli_inspect.py`, `test_discovery_documents.py`, `test_typing.py`, `test_orchestrator.py` | All pass with zero errors |

## Verification

```bash
test -z "$(rg -l --no-ignore-vcs "framework\._app|from vertebra\.framework import.*\b_app\b" src/py/ src/rs/vertebra-* tools/ docs/reference/)"
rustfmt --edition 2024 --check src/rs/vertebra-http/src/main.rs
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression
uv run --no-sync ruff check src/py/vertebra/__init__.py src/py/vertebra/framework/ src/py/vertebra/_vertebra.pyi src/py/tests/unit/cli/test_cli_inspect.py src/py/tests/unit/server/test_discovery_documents.py src/py/tests/unit/test_typing.py src/py/tests/unit/build/test_orchestrator.py
uv run --no-sync mypy src/py/vertebra/__init__.py src/py/vertebra/framework/app/ src/py/vertebra/framework/__init__.py
uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_app_associations.py src/py/tests/unit/cli/test_cli_inspect.py src/py/tests/unit/server/test_discovery_documents.py src/py/tests/unit/test_typing.py src/py/tests/unit/build/test_orchestrator.py -q --tb=short
```

## Acceptance Criteria

- `src/py/vertebra/framework/_app.py` is deleted with zero compatibility shim left behind.
- `rg -l --no-ignore-vcs "framework\._app|from vertebra\.framework import.*\b_app\b" src/py/ src/rs/vertebra-* tools/ docs/reference/` returns zero matches.
- `docs/reference/vertebra/application.md` directives reference `vertebra.framework.app.Vertebra` and `vertebra.framework.app.HandlerInfo`.
- `vertebra-http` compiles cleanly under `--features tls,http3,compression` and all targeted suites pass.
