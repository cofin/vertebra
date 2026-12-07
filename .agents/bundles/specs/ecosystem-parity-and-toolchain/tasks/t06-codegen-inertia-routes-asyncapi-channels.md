---
okf_version: "0.2"
kind: task
flow_id: ecosystem-parity-and-toolchain
task_id: t06
title: Inertia TypeGen, Route Filters, CSRF Constants in routes.ts, and AsyncAPI channels.ts Codegen
state: completed
commit: ba04166d
---

# t06: Inertia TypeGen, Route Filters, CSRF Constants in `routes.ts`, and AsyncAPI `channels.ts` Codegen

## Read List

- `src/py/vertebra/build/codegen/{_metadata.py,_typescript.py,plugin.py,__init__.py}`
- `src/py/vertebra/framework/{inertia/__init__.py,asyncapi.py}`

## Scope

1. **Inertia TypeGen (`build/codegen/inertia.py`)**: Implement `InertiaPageMetadata`, `extract_inertia_pages`, `generate_inertia_pages_json`, `render_page_props_ts` (`FlashMessages`, `SharedProps`, `PagePropsMap`, `PageName`, `PageProps<T>`), and `render_inertia_dts` (`declare module "@inertiajs/core"`).
2. **Route filters & `routes.ts` polish**: Add `component` on `RouteMetadata`, skip `opt={"type_gen": False}`, add `only_routes` / `exclude_routes` filtering after collision checks in `RouteCollector.collect`, and emit `CSRF_COOKIE_NAME`, `CSRF_HEADER_NAME`, `hasRoute`, `getRouteNames`, `toRoute`, and `isRoute` in `render_routes_ts`.
3. **AsyncAPI 3.0 normalization & `channels.ts` (`build/codegen/asyncapi.py`)**: Implement `normalize_asyncapi_document`, `extract_ws_server_url`, `AsyncAPIGenerator`, and `render_channels_ts` (`WS_SERVER_URL`, `ChannelName`, `ChannelParams`, `ChannelMessages`, `createTypedChannels`).
4. Wire `CodegenConfig` / `CodegenPlugin.emit_all` / `build/codegen/__init__.py` and verify all generated TS compiles cleanly under `tsc --strict --noUncheckedIndexedAccess` (including 0-page / 0-channel cases).

## Verification

- `uv run --no-sync pytest src/py/tests/unit/build/codegen/ -q`
