---
type: Task
id: native-hot-paths:ch03:t09
chapter_id: ch03-mcp-request-path
title: Serve list pages from cached bytes and decide 304 first
description: Add CatalogPageCache, serve cacheable MCP list methods from encoded page bytes per visibility key, answer 304 before building, read the registry ETag only in cacheable branches, and cache the combined prompt map.
status: draft
state: completed
priority: high
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-hot-paths:ch03:t01", "native-hot-paths:ch03:t03", "native-hot-paths:ch03:t04", "native-hot-paths:ch03:t08"]
read_set:
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/registry.py
  - src/py/vertebra/agent/mcp/skills.py
  - src/py/vertebra/agent/mcp/extensions.py
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
files:
  - src/py/vertebra/agent/mcp/_catalog_pages.py
  - src/py/vertebra/agent/mcp/service.py
tests:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
estimated_loc: 300
plan_revision: 1
plan_commit: null
commit: 11dfa042
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 items 4 and 5
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Section 2.8
tags: [mcp, caching, etag, lists]
---
# t09 — Serve list pages from cached bytes and decide 304 first

## Objective & Scope Boundary

Cacheable list methods rebuild their payload per request, encode it once for the ETag and again for the body, and answer `304` only after building. `registry.etag()` runs on every POST. `_combined_prompts_map` builds a closure per skill on every `prompts/get`. [^research] This task removes all four costs.

Cacheable methods are the members of `CACHEABLE_METHODS`: `server/discover`, `tools/list`, `resources/list`, `resources/templates/list`, `prompts/list`, `skills/list`.

Out of scope: registry listing caches (t04), skill index (t03), header handling (t10).

## Bounded Read Manifest

- `service.py` — `_dispatch_request`, `_handle_http` from the ETag block to the response, `_open_post_progress_stream`, `_with_meta`, `_handle_discover`, `_handle_tools_list`, `_handle_resources_list`, `_handle_resources_templates_list`, `_handle_prompts_list`, `_handle_prompts_get`, `_handle_skills_list`, `_combined_prompts_map`, `_catalog_scopes`, `_active_tool_bindings`, `_client_supports_ui`, `_on_registry_changed`, `_on_skills_changed`, `_match_etag`.
- `registry.py` — `generation`, `project_mcp_tool` after t04.
- `skills.py` — `SkillCatalog.generation` after t03.
- `extensions.py` — `ExtensionBinding.project_tool`, `catalog_scope`.

## Symbol & Signature Contracts

New module `src/py/vertebra/agent/mcp/_catalog_pages.py` with `CatalogPage`, `CatalogPageCache`, and `page_etag` as in chapter spec section 2.8. [^chapter-spec]

`service.py`:

```python
def _page_key(self, method: str, params: Mapping[str, Any], context: AgentContext) -> Hashable | None: ...
def _cached_page(self, method: str, params: Mapping[str, Any], context: AgentContext) -> CatalogPage | None: ...
```

- `_page_key` returns `None` when the request bypasses the cache (rules in section 2.8). Otherwise it returns `(method, protocol_version, cursor, private, apps_enabled, audience, active_binding_ids)`. `private` is the value `_with_meta` computes for `cacheScope`.
- `MCPCore.__init__` creates `self._pages = CatalogPageCache()`. `_on_registry_changed` and `_on_skills_changed` call `self._pages.clear()` first.
- `_dispatch_request`, for a method in `CACHEABLE_METHODS`: compute the key. On a hit return `{"jsonrpc": "2.0", "id": req.id, "result": msgspec.Raw(page.body)}`. On a miss dispatch, apply `_with_meta`, encode the result once with `encode_json_bytes`, `put` it, and return the envelope with `msgspec.Raw`. In both cases set `context.metadata["mcp_response_etag"] = page_etag(page, owner)` in stateless mode.
- When the key is `None`, keep the current path, but compute the ETag from one `encode_json_bytes(payload)` call and reuse those bytes in the envelope through `msgspec.Raw`.
- `_handle_http`, stateless mode, cacheable method, `If-None-Match` present: call `_cached_page` before dispatch. On a hit whose `page_etag` matches, return `304` with `ETag` and `MCP-Protocol-Version` without dispatching.
- `_handle_http`, session mode: call `self.registry.etag()` only inside the branch that already tests `frame_method in CACHEABLE_METHODS`. `_open_post_progress_stream` receives `current_etag: str | None` and the caller computes it only for cacheable methods.
- `_combined_prompts_map` stores its result with `(registry.generation, skill_catalog.generation)` and rebuilds only when either changes. `prompts/get` reads the stored map.
- `_handle_tools_list` copies a projected tool mapping (`dict(item)`) before a scope or binding mutates it.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Tool registered after a cached `tools/list` | Next response includes it; ETag differs |
| Skill added | `resources/list`, `prompts/list`, `skills/list` pages rebuilt |
| Authenticated caller and anonymous caller | Different `private` flag, different pages, different ETags |
| Two owners, same page | Same body bytes, different ETags |
| Catalog scope active | Cache bypassed; response built per request |
| Binding with `project_tool` active | Cache bypassed for `tools/list` |
| Skill authorizer configured | Cache bypassed for skill-bearing methods |
| `skills/list` with `tags` or `query` | Cache bypassed |
| Error result from a handler | Not cached |
| More than 256 keys | Least recently used page evicted |
| `If-None-Match: *` | `304` on any cached page |
| Batch request in session mode | Each entry may return a `msgspec.Raw` result; the array encodes correctly |

## Public-Seam Test Blueprint

All tests go through `MCPCore.handle` with real registries.

- Two stateless `tools/list` calls return byte-identical bodies; a spy on `ToolRegistry.project_mcp_tool` shows no call during the second.
- A stateless `tools/list` with the ETag from the first response returns `304` and no body; a spy on `_handle_tools_list` shows no call.
- Registering a tool between calls yields `200` with the new tool for the old ETag.
- A session-mode `tools/call` does not call `registry.etag`; assert with a recording `SchemaDigestCache` subclass or wrapper passed to `ToolRegistry`.
- A session-mode `tools/list` with a matching `If-None-Match` returns `304`.
- `prompts/get` for a skill prompt returns the skill body; two calls return equal messages; the prompt map is built once.
- Catalog-scope and protected-skill requests return the same content as before this task.
- The response body for a cached page parses as JSON and equals the uncached body for the same request.

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py -q
```

## Acceptance Criteria

- Warm stateless `tools/list` with 40 tools through `MCPCore.handle` drops from the 110 µs baseline to under 40 µs. Record before and after with a script that times 5000 awaited `handle` calls.
- A `304` answer for `tools/list` takes under 25 µs; record it.
- `tools/call` through `MCPCore.handle` with 2000 registered tools no longer includes the 282 µs digest walk; record before and after.
- Each cacheable response encodes its result object once.
- No inline `#` comments; `CatalogPage` is `msgspec.Struct(frozen=True, gc=False)`.

## Notes & Discoveries

- Stateless ETag values change with this task. They are opaque validators.
- `_catalog_pages.py` holds no reference to `MCPCore`; it is a plain bounded map.

- The page cache serves stateless requests only. Session-mode list results carry no stateless `_meta`, and their `304` keeps using `registry.etag()`, which is read only for cacheable methods.
- The page key also holds the registry, skill-catalog, and binding generations, so a page built across a catalog change is never served; `clear()` only frees memory. `register_binding` and `register_extension` advance the binding generation.
- `_page_key` bypasses the cache when a catalog scope raises `JSONRPCException` (the experimental variants binding rejects unknown variants); the handler then returns that error as before.
- Measurement through `MCPCore.handle`, 40 tools, stateless (load average 5–28 during the run): warm `tools/list` 76.8 µs before, 13.0 µs after; `304` 77.4 µs before (built the body first), 10.5 µs after; `tools/call` with 2000 tools 30.2 µs before, 28.6 µs after (t01 already removed the digest walk at the base commit).
- Verified: `test_mcp_core_and_plugin.py` and `test_mcp_skills_and_ui_extensions.py` pass; ruff, mypy, pyright clean.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 items 4 and 5.
[^chapter-spec]: [Chapter spec](../spec.md), section 2.8.
