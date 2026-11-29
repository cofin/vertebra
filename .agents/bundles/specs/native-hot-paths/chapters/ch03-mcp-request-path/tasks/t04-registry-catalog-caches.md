---
type: Task
id: native-hot-paths:ch03:t04
chapter_id: ch03-mcp-request-path
title: Cache registry listings and compile templates once
description: Keep sorted registry listings and projected tool mappings between mutations, compile resource templates at registration, and store completion callback shapes.
status: draft
state: completed
priority: high
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-hot-paths:ch03:t02"]
read_set:
  - src/py/vertebra/agent/mcp/registry.py
  - src/py/vertebra/agent/core/jsonrpc.py
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
files:
  - src/py/vertebra/agent/mcp/registry.py
tests:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
estimated_loc: 170
plan_revision: 1
plan_commit: null
commit: 11dfa042
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 items 3, 5, and 9
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Requirements M3, M5, M9
tags: [mcp, registry, caching]
---
# t04 — Cache registry listings and compile templates once

## Objective & Scope Boundary

`ToolRegistry` stops sorting on every listing, stops rebuilding the projected tool mapping per request, and stops compiling one regex per template per `match_resource_template` call. [^research]

Out of scope: response page bytes (t09) and `MCPCore` call sites.

## Bounded Read Manifest

- `registry.py` — `entries`, `list_specs`, `list_tools`, `project_mcp_tool`, `list_resources`, `list_resource_templates`, `list_prompts`, `match_resource_template`, `register_*`, `register_completion`, `get_completion`, `_notify`, `_accepts_kind_arg`.

## Contracts & Edge Cases

- `ToolRegistry.generation: int` is a read-only property that increases by one on every `register_tool`, `register_resource`, `register_resource_template`, and `register_prompt`, before listeners run. t09 uses it. [^chapter-spec]
- Sorted views are stored per family and cleared by the matching `register_*` call: tool entries (all, and per exposure), resources, templates, prompts. Listing methods return a new `list` built from the stored tuple, so callers may mutate the result.
- `project_mcp_tool` becomes an instance method with the same parameters. It stores the projected mapping per `(spec.name, apps_enabled)` and validates the stored entry with `stored_spec is spec`. It returns the stored mapping. The docstring states that callers copy before mutating. `register_tool` clears the entry for that name.
- `register_resource_template` compiles `re.compile("^" + re.sub(r"\{[a-zA-Z0-9_]+\}", r"([^/]+)", template) + "$")` once and stores `(pattern, param_names, template_entry)`. `match_resource_template` iterates the stored tuples in registration order and returns the first match, as now.
- `register_completion` stores `(callback, callable_shape(callback))`. Add `get_completion_shape(name) -> tuple[Callable[..., Any], CallableShape] | None`. `get_completion` keeps its return type.
- `add_listener` uses `callable_shape` and removes `_accepts_kind_arg`.
- Mutations happen at startup and rarely afterwards. Assign each rebuilt view with one attribute assignment so a concurrent reader sees the old or the new tuple.
- Rules: no inline `#` comments, PEP 585 and 604 types.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `list_specs(exposure="mcp")` twice | Equal content; mutating the first result leaves the second intact |
| Register a tool after listing | Next listing includes it in name order |
| `project_mcp_tool` twice for one spec | Same mapping object |
| Re-register a tool under the same name | Projection reflects the new description |
| `match_resource_template` for 30 templates | Correct variables for first, middle, and last template; `None` for no match |
| Template with two variables | Both extracted |
| `generation` | Increases per registration of each family |
| `get_completion_shape` | Returns the callback and a shape with its positional names |
| Listener with and without a kind parameter | Both called |

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q
```

## Acceptance Criteria

- `match_resource_template` with 30 templates takes under 5 µs for a last-template match. Record before and after with `timeit` over 20000 calls.
- `list_specs(exposure="mcp")` with 2000 tools performs no sort after the first call; record before and after timings.
- `tools/list`, `resources/templates/list`, and `resources/read` wire output is unchanged.


## Notes & Discoveries

- `ToolRegistry` stores sorted entry views per exposure, sorted resources, templates, prompts, projected tool mappings keyed by `(name, apps_enabled)` and validated with `stored_spec is spec`, and compiled template patterns rebuilt in registration order from `_templates`. `project_mcp_tool` is an instance method; `_handle_tools_list` copies the mapping with `dict(item)` only when a scope or binding may change it.
- Measurement (load average 5–28 during the run): `match_resource_template` last of 30 templates 28.3 µs before, 2.7 µs after; `list_specs(exposure="mcp")` at 2000 tools 179 µs before, 31.9 µs after (the remaining cost is building the new list).
- Verified: `test_mcp_core_and_plugin.py` and `test_mcp_extension_registration.py` pass; ruff, mypy, pyright clean.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 items 3, 5, and 9.
[^chapter-spec]: [Chapter spec](../spec.md), requirements M3, M5, and M9.
