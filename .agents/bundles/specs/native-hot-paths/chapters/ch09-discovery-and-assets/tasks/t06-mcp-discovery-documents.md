---
type: Task
id: native-hot-paths:ch09:t06
chapter_id: ch09-discovery-and-assets
title: MCP discovery documents
description: Publish MCP metadata, catalog, server card, mcp.json, and the WebMCP manifest as discovery documents, memoize the manifests, and republish on registry change.
status: draft
state: pending
priority: high
verification_strategy: unit-test
worksheet_format: compact
depends_on: ["native-hot-paths:ch09:t05"]
read_set:
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/server_card.py
  - src/py/vertebra/agent/mcp/auth.py
  - src/py/vertebra/agent/mcp/registry.py
  - src/py/vertebra/agent/mcp/skills.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/server/_discovery.py
  - src/py/tests/unit/agent/test_mcp_native_mount.py
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
files:
  - src/py/vertebra/agent/mcp/server_card.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/plugin.py
tests:
  - src/py/tests/unit/agent/test_mcp_native_mount.py
estimated_loc: 230
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 10 item 2
tags: [discovery, mcp, python-framework]
---
# t06 — MCP discovery documents

## Objective & Scope Boundary

MCP static metadata and both public manifests run through async Python handlers, and `well_known()` rebuilds its tool list on every GET. [^research] After this task each of them is a `DiscoveryDocument` published on the `App`, the manifests are memoized, and a registry or skill change republishes them. The transport routes and JSON-RPC dispatch are out of scope and belong to ch03.

## Bounded Read Manifest

- `routes.py`: `MCPHttpHandler.__init__`, `_public_tools`, `well_known`, `webmcp`, `metadata_paths`, `metadata_response`, `mount`.
- `server_card.py`: `_DISCOVERY_CORS`, `_DiscoveryDocument`.
- `registry.py::add_listener` and `skills.py::add_listener`.
- `plugin.py`: `_litestar_mcp_metadata`, `_litestar_mcp_well_known`, `_litestar_webmcp_well_known`.

## Contracts & Edge Cases

`server_card.py`: delete `_DiscoveryDocument`. Add:

```python
def discovery_document(path: str, document: Mapping[str, Any], media_type: str, max_age: int) -> DiscoveryDocument
```

It encodes with `encode_json_bytes` and returns a `DiscoveryDocument` whose `headers` are the four `_DISCOVERY_CORS` pairs plus `("Cache-Control", f"public, max-age={max_age}")`. Its `preflight_headers` are the four CORS pairs plus `("Allow", "GET, HEAD, OPTIONS")`.

`routes.py`, `MCPHttpHandler`:

- `_discovery: dict[str, DiscoveryDocument]` is built with `discovery_document(...)`. Max ages stay as they are: the card's `max_age` for the card and catalog, 300 for authorization metadata.
- `metadata_response(method, path, if_none_match)` keeps its signature and returns `MCPHttpResponse` built from `self._discovery[path].response(...)`.
- New `well_known_document() -> DiscoveryDocument` and `webmcp_document() -> DiscoveryDocument`. Each returns a memo held in one attribute, or builds it from `well_known()` or `webmcp()` with `Cache-Control: public, max-age=60` and no preflight headers.
- `__init__` registers `self._invalidate_manifests` with `service.registry.add_listener` and, when a skill catalog exists, `service.skill_catalog.add_listener`.
- `_invalidate_manifests(*_args)` sets both memo attributes to `None`. When `self._app` is set, it rebuilds both enabled manifests and calls `self._app.publish_discovery_document` for each.
- `mount(app, ...)` stores `self._app = app`, registers sync handlers, and publishes every entry of `_discovery` plus each enabled manifest.
- The three inner handlers become sync functions taking `request: Request`:
  - `discovery`: `self._discovery[request.path].response(request.method, request.headers.get("if-none-match") or "")`.
  - `well_known` and `webmcp`: the same call on the memoized document.
- The manifest paths gain `HEAD` routes beside `GET`, added with `Route(..., preserve_trailing_slash=True)`.

`plugin.py`: the three Litestar handlers become sync functions registered with `sync_to_thread=False`. The well-known and WebMCP handlers return `litestar_mod.Response` built from the memoized document's `response(...)`, so Litestar hosts get the ETag and 304 too.

| Case | Behavior |
| --- | --- |
| Tool registered after `mount` | Both manifests are rebuilt once and republished |
| Tool registered before `mount` | The memo is cleared; nothing is published |
| A burst of N registrations after `mount` | N rebuilds; the burst happens at startup discovery, which runs before `mount` in `AgentPlugin.mount_native` |
| Authorization policy set | `_public_tools` returns no tools; the manifest lists none, as today |
| Shared-memory worker whose registry diverges | `discovery_publish` withdraws the ingress entry; this worker's sync route serves its memo |
| Free-threaded build | The memo is one attribute holding an immutable struct; readers see the old or the new document |
| Server card name mismatch, duplicate metadata path, path collision with transport | `ValueError` as today |

Repository rules: no inline `#` comments, Google-style docstrings, JSON through `vertebra.utils.serializers`, no `legacy`, `fallback`, `compat`, or `modern` names.

## Test Matrix

All in `src/py/tests/unit/agent/test_mcp_native_mount.py`, driven through the existing `NativeRoutes` helper. Update the helper to call sync handlers without awaiting.

| Test | Expectation |
| --- | --- |
| Existing `test_native_cards_are_opt_in_static_and_conditionally_cached` | Passes unchanged in its assertions |
| `test_mcp_documents_are_published_on_the_app` | `app.discovery_documents` holds the server card, catalog, protected-resource metadata, `mcp.json`, and WebMCP paths with media types and CORS headers equal to the route responses |
| `test_well_known_manifest_is_memoized_and_conditional` | Two GETs return the same `bytes` object; a GET with the ETag returns 304; HEAD returns an empty body |
| `test_registry_change_republishes_manifest` | After `registry.register_tool`, `app.discovery_documents` holds a new ETag for `mcp.json` and the body lists the tool |
| `test_skill_change_republishes_manifest` | After a skill catalog change, the `skills` list in the published body changes |
| Existing `test_public_manifests_do_not_disclose_guarded_tools_or_protected_skills` | Passes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q
uv run --no-sync ruff check src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/mcp/server_card.py src/py/vertebra/agent/plugin.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/mcp/server_card.py src/py/vertebra/agent/plugin.py
```

## Acceptance Criteria

- All listed tests pass.
- `well_known_document()` on a registry of 200 public tools costs under 1 µs per call after the first. Record the `well_known()` cost before and the memoized cost after, using the script below, at sync time.

```bash
uv run --no-sync python - <<'PY'
import timeit
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.routes import MCPHttpHandler
from vertebra.agent.mcp.service import MCPCore
registry = ToolRegistry()
for index in range(200):
    def tool(value: int) -> int:
        return value
    tool.__name__ = f"tool_{index}"
    registry.register_tool(tool)
handler = MCPHttpHandler(MCPCore(config=MCPConfig(), registry=registry))
print("well_known", timeit.timeit(handler.well_known, number=2000) / 2000 * 1e6, "us")
if hasattr(handler, "well_known_document"):
    print("memoized", timeit.timeit(handler.well_known_document, number=200000) / 200000 * 1e6, "us")
PY
```

- With `vtb run` on an `AgentPlugin` app, `curl -i /.well-known/mcp.json` and `curl -i <mcp path>/server-card` return without entering Python. Record the check here.

## Notes & Discoveries

- Done: `discovery_document(path, document, media_type, max_age)` replaces `_DiscoveryDocument`; `_DISCOVERY_CORS` is a tuple of pairs. `MCPHttpHandler` gains `well_known_path`, `webmcp_path`, `well_known_document`, `webmcp_document`, `_invalidate_manifests`, and publication in `mount`; manifest routes are sync `GET` and `HEAD` routes. The Litestar metadata, well-known, and WebMCP handlers are sync with `sync_to_thread=False` and serve the memoized documents.
- `metadata_response` keeps its signature and wraps `DiscoveryDocument.response` in `MCPHttpResponse`.
- `test_mcp_core_and_plugin.py` called the old async manifest handlers directly; its two call sites now pass a native `Request` and decode the returned bytes. The file is named in this worksheet's Verification section.
- Verified: `uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py -q` (84 passed); ruff, mypy, pyright clean on the three sources and two test files. Related suites (`test_runtime_and_workflows`, `test_mcp_auth_extensions`, `test_mcp_skills_and_ui_extensions`, `test_vite_and_docs_portal`, `test_starlette_plugin`) pass (194).
- Measurement, 200 public tools, minimum of 5 repeats, load average 21: `well_known()` 84.05 µs per call, memoized `well_known_document()` 0.031 µs per call.
- End-to-end check: `vtb run` on an app mounting associations, an `AgentPlugin` with an MCP server card, and A2A with `base_url`, served by a debug `vertebra-server` built with `PYO3_PYTHON=.venv/bin/python` in a scratch target directory (the shared `src/rs/target` binary links the system Python 3.13 framework and cannot start this venv). `DiscoveryDocument.response` was patched in the app module to log each call. `/.well-known/assetlinks.json`, `/mcp/server-card`, `/.well-known/mcp.json`, and `/.well-known/agent-card.json` returned 200 with the Python-computed ETags; `If-None-Match` on the association document returned 304; the patched method logged zero calls across those requests and 40,000 load requests. `oha -n 20000 -c 16 --no-tui` on `/.well-known/mcp.json`: 38,948 requests/s, p50 0.365 ms, p99 1.31 ms (debug build, load average 11).
- Not done: `docs/reference/mcp.md` and `docs/usage/agent-protocols.md` (chapter spec section 3) are not in this worksheet's file list and were not edited.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
