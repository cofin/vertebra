---
type: Task
id: native-hot-paths:ch03:t03
chapter_id: ch03-mcp-request-path
title: Cache the skill package index per catalog change
description: Build skill packages, nested-file merges, resource maps, and manifest entries once per SkillCatalog change and store listener call shapes at add_listener.
status: draft
state: completed
priority: high
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-hot-paths:ch03:t02"]
read_set:
  - src/py/vertebra/agent/mcp/skills_binding.py
  - src/py/vertebra/agent/mcp/skills.py
  - src/py/tests/unit/agent/test_mcp_skills_wire.py
files:
  - src/py/vertebra/agent/mcp/skills_binding.py
  - src/py/vertebra/agent/mcp/skills.py
tests:
  - src/py/tests/unit/agent/test_mcp_skills_wire.py
estimated_loc: 200
plan_revision: 1
plan_commit: null
commit: 11dfa042
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 items 1 and 3
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Requirement M1 and section 2.4
tags: [mcp, skills, caching]
---
# t03 — Cache the skill package index per catalog change

## Objective & Scope Boundary

`SkillsBinding._visible_packages` stops rebuilding every package, re-parsing YAML, and re-merging nested files on each skills request, `skill://` read, and listener check. [^research] `SkillCatalog._notify` stops calling `inspect.signature` per notification.

Out of scope: the page cache for list responses (t09) and authorizer semantics.

## Bounded Read Manifest

- `skills_binding.py` — `_Package`, `SkillsBinding`, `_package`, `_include_nested_files`, `_valid_manifest`, `_resource_files`, `_entry`, `_resource_entry`.
- `skills.py` — `SkillCatalog.__init__`, `add_listener`, `register_skill`, `unregister_skill`, `refresh`, `list_wire_skills`, `_listener_accepts_arg`, `_notify`.

## Contracts & Edge Cases

`skills.py`:

- `SkillCatalog.generation: int` is a read-only property. It starts at 0 and increases by one in `_notify` before listeners run.
- `add_listener` stores `(listener, callable_shape(listener))`. `_notify` passes `"skills"` when the shape has varargs or at least one positional parameter. Remove `_listener_accepts_arg`. [^chapter-spec]

`skills_binding.py`:

```python
class _PackageIndex(msgspec.Struct, frozen=True, gc=False):
    generation: int
    packages: tuple[_Package, ...]
    conflicted: frozenset[_Path]
    files: dict[_Path, tuple[_Package, SkillFile]]
    directories: frozenset[_Path]
    entries: dict[_Path, dict[str, Any]]
    resources: tuple[ResourceEntry, ...]
```

- `SkillsBinding._index()` returns the stored index when `index.generation == self.catalog.generation`. Otherwise it builds a new one and stores it with a single attribute assignment.
- The build runs the current steps once: `_package` for each wire skill, sort by root, `_include_nested_files`, `_valid_manifest`, drop packages that hold a conflicted path. `files`, `directories`, `entries`, and `resources` cover the packages that survive.
- `SkillsBinding.__init__` registers a catalog listener that clears the stored index.
- Without an authorizer, `list_skills`, `get_skill`, `resource_entries`, `can_read_resource`, `read_resource`, and `read_directory` read the index directly.
- With an authorizer, each request filters `index.packages` through `_allowed` as now and derives its file map from the filtered packages. No package is rebuilt and no YAML is parsed.
- `_entry` results are stored in `entries`. Return `dict(entry)` copies from `list_skills` and `get_skill`.
- `_include_nested_files` mutates parent packages. It runs only inside the build, on packages that no request has seen.
- A concurrent catalog change during a build yields an index with an older generation, which the next call replaces.
- Rules: no inline `#` comments, Google-style docstrings, `encode_json` from `vertebra.utils.serializers`.

## Test Matrix

Tests go through `SkillsBinding` public methods and `MCPCore.handle`.

| Test | Assertion |
| --- | --- |
| Two `skills/list` calls, no catalog change | `SkillSource.load_skills` and the YAML parser run once; counted with a recording source and a `SKILL.md` whose bytes are parsed |
| `register_skill` between calls | Second response includes the new skill |
| `unregister_skill` between calls | Second response omits it |
| `refresh()` with changed files | Next read returns new digests |
| Authorizer denies one file | Its package is hidden for that caller and visible for another caller |
| Nested skill with a conflicting file | Both conflicted packages are hidden, same as before |
| Listener with zero parameters and listener with one | Both are called on change |
| `catalog.generation` | Increases on register, unregister, and a changing refresh; unchanged on a no-op refresh |

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_skills_wire.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py -q
```

## Acceptance Criteria

- A warm `skills/list` over 20 skills × 11 files takes under 100 µs without an authorizer. Record before and after from a script that builds an in-memory catalog and times `SkillsBinding.list_skills` with `timeit` over 2000 calls.
- A warm `skill://` read does not call `parse_skill_frontmatter`.
- Wire output of `skills/list`, `skills/get`, `resources/list`, `resources/read`, and `resources/directory/read` is unchanged for existing fixtures.


## Notes & Discoveries

- `SkillCatalog.generation` increases in `_notify` and also when `unregister_skill` removes only a wire-only manual skill without notifying, so the binding never serves a stale index.
- `SkillsBinding` keeps `_PackageIndex` plus a private `_Visible(packages, files)` value for one caller. Without an authorizer `resource_entries` returns the indexed `ResourceEntry` tuple as a list and `read_directory` uses the indexed directory set.
- `get_skill` checks visibility by identity of the indexed package, because a parent package also lists the files of a nested child.
- `list_skills` and `get_skill` return shallow `dict(entry)` copies; nested `frontmatter` and `resources` stay shared with the index.
- The test source carries `SKILL.md` bytes in each descriptor, because `FilesystemSkillSource` descriptors hold no content and `_package` parses nothing for them.
- Measurement, 20 skills × 11 files, warm `list_skills` over 2000 calls, minimum of 5 (load average 5–28 during the run): 2235 µs before, 3.5 µs after.
- Verified: `test_mcp_skills_wire.py` and `test_mcp_skills_and_ui_extensions.py` pass; ruff, mypy, pyright clean.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 items 1 and 3.
[^chapter-spec]: [Chapter spec](../spec.md), requirement M1 and section 2.4.
