---
type: Task
id: "ch07-agent:t15"
chapter_id: ch07-agent
title: "Replace hand-rolled package getattr with lazy_exports"
description: "Replace the three hand-rolled __getattr__ chains in the agent, MCP, and provider packages with one export map each and utils.module_loader.lazy_exports."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/agent/__init__.py"
  - "src/py/vertebra/agent/mcp/__init__.py"
  - "src/py/vertebra/agent/providers/__init__.py"
  - "src/py/vertebra/utils/module_loader.py::lazy_exports"
  - "src/py/vertebra/utils/module_loader.py::ensure_module"
  - "src/py/vertebra/embeddings/__init__.py"
  - "src/py/vertebra/_typing.py::MissingDependencyError"
files:
  - "src/py/vertebra/agent/_lazy.py"
  - "src/py/vertebra/agent/__init__.py"
  - "src/py/vertebra/agent/mcp/__init__.py"
  - "src/py/vertebra/agent/providers/__init__.py"
  - "src/py/tests/unit/agent/test_agent_lazy_exports.py"
tests:
  - "src/py/tests/unit/test_utils_init.py"
  - "src/py/tests/unit/tools/test_docs_tooling.py"
  - "src/py/tests/unit/agent/test_provider_transport.py"
  - "src/py/tests/unit/agent/test_agent_lazy_exports.py"
estimated_loc: 230
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T00:25:00Z"
last_verified_commit: f112e766
last_reviewed_commit: null
verification_evidence: "ruff/mypy/pyright + 73 lazy-export tests + PY-08 fix f112e766"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: f87a0b12
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: module-loader
    resource: src/py/vertebra/utils/module_loader.py
    title: "lazy_exports and ensure_module"
tags:
  - agent
  - lazy-exports
  - indirection
---

# Replace hand-rolled package getattr with lazy_exports

## Objective & Scope Boundary

`agent/__init__.py` (114 lines and 17 frozensets), `agent/mcp/__init__.py`, and `agent/providers/__init__.py` hand-roll PEP 562 `__getattr__`, while 42 other packages use `lazy_exports` (scout finding 10)[^scout-agent][^module-loader]. Switch them. Class: `equivalent`; a submodule that fails to import still raises `MissingDependencyError`, which `docs/getting-started/installation.md` documents for missing integration packages[^root-spec].

## Bounded Read Manifest

- The three `__init__.py` files
- `utils/module_loader.py::lazy_exports` (accepts `(module, attr)` tuples; an empty `attr` returns the module)
- `src/py/vertebra/embeddings/__init__.py` as the reference layout
- `_typing.py::MissingDependencyError` (subclass of `VertebraError` and `ImportError`)

## Contracts & Edge Cases

- Add `agent/_lazy.py::agent_lazy_exports(module_name, exports, mapping) -> tuple[Callable[[str], Any], Callable[[], list[str]]]`. It wraps `lazy_exports(module_name, exports, mapping)`: its getattr calls the inner getattr, re-raises `MissingDependencyError` unchanged, and turns any other `ImportError` into `MissingDependencyError(mapping[name][0])` raised `from` the original. `AttributeError` for unknown names passes through. `utils/module_loader.py` stays unchanged; `ch01-server-runtime` owns it.
- Each package defines one `_EXPORT_MAP: dict[str, tuple[str, str]]` and ends with `__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)`.
- `vertebra.agent.tools` and `vertebra.agent.a2a` map to `("vertebra.agent.tools", "")` and `("vertebra.agent.a2a", "")`.
- Eager imports that exist today stay eager; only the `__getattr__` branches move into the map.
- The error type and the module named in it match what `ensure_module` raises today, so no CHANGELOG entry is needed.
- `__all__` contents stay identical.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Every export resolves | `getattr` on each `__all__` name | No error. |
| Submodule attribute | `vertebra.agent.tools`, `vertebra.agent.a2a` | Module objects. |
| Unknown name | `vertebra.agent.missing` | `AttributeError`. |
| `dir()` | `dir(vertebra.agent)` | Includes every `__all__` name. |
| Missing optional submodule | `sys.modules["vertebra.agent.a2a"] = None` (monkeypatched), cached attribute removed, then `vertebra.agent.a2a` | `MissingDependencyError` naming `vertebra.agent.a2a`; `except ImportError` also catches it. |

## Verification

```bash
uv run --no-sync python -c "import vertebra.agent as a, vertebra.agent.mcp as m, vertebra.agent.providers as p; [getattr(mod, n) for mod in (a, m, p) for n in mod.__all__]"
uv run --no-sync pytest src/py/tests/unit/test_utils_init.py src/py/tests/unit/tools/test_docs_tooling.py src/py/tests/unit/agent/test_provider_transport.py src/py/tests/unit/agent/test_agent_lazy_exports.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/_lazy.py src/py/vertebra/agent/__init__.py src/py/vertebra/agent/mcp/__init__.py src/py/vertebra/agent/providers/__init__.py
uv run --no-sync mypy src/py/vertebra/agent/_lazy.py src/py/vertebra/agent/__init__.py src/py/vertebra/agent/mcp/__init__.py src/py/vertebra/agent/providers/__init__.py
```

## Acceptance Criteria

- `git grep -n "^def __getattr__" src/py/vertebra/agent` returns nothing.
- Every `__all__` name in the three packages resolves.
- A failed submodule import raises `MissingDependencyError`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^module-loader]: `src/py/vertebra/utils/module_loader.py` — lazy_exports and ensure_module.
