---
type: Task
id: sqlspec-native-plugin:t04
chapter_id: null
title: Static import-closure gate and in-process Litestar-free boot
description: Replace the subprocess Litestar check with a static gate over module-level imports and loader calls reachable from native.py and cli.py, plus an in-process boot, request, CLI registration, and shutdown with every Litestar sys.modules key blocked.
status: stable
state: pending
priority: P1
verification_strategy: static_validation
worksheet_format: compact
depends_on: [sqlspec-native-plugin:t02]
read_set:
  - .agents/bundles/specs/sqlspec-native-plugin/spec.md
  - src/py/tests/unit/extensions/test_import_boundaries.py
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  - src/py/vertebra/extensions/sqlspec/native.py
  - src/py/vertebra/extensions/sqlspec/cli.py
files: []
tests:
  - src/py/tests/unit/extensions/test_import_boundaries.py
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
estimated_loc: 120
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: boundary-tests
    resource: repo:src/py/tests/unit/extensions/test_import_boundaries.py::test_native_sqlspec_plugin_and_cli_have_zero_litestar_imports
    title: "Existing AST gate for native.py and cli.py"
  - id: boundary-target
    resource: repo:src/py/tests/unit/extensions/test_import_boundaries.py::_is_forbidden_native_sqlspec_target
    title: "Forbidden-target predicate"
  - id: native-tests
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py::test_litestar_free_subprocess_boot_and_query
    title: "Subprocess Litestar check to replace"
  - id: sqlspec-cli
    resource: repo:src/py/vertebra/extensions/sqlspec/cli.py::register_sqlspec_cli
    title: "CLI registration used by the in-process test"
  - id: store-registration
    resource: repo:src/py/vertebra/framework/_store_utils.py::register_with_litestar_store
    title: "Litestar store registration guarded by sys.modules"
tags: [sqlspec, import-boundaries, litestar, testing]
---

# t04 — Static import-closure gate and in-process Litestar-free boot

## Objective & Scope Boundary

Implement R11 and R12 from the spec.
The current AST gate checks only the import statements written in `native.py` and `cli.py` [^boundary-tests].
The runtime proof spawns a Python subprocess [^native-tests].
This task extends the gate to the import closure and replaces the subprocess with an in-process test.

In scope: test code only. No production file changes.
Out of scope: other import-boundary tests in the same module.

## Bounded Read Manifest

- `test_import_boundaries.py` — `_SRC_PY_ROOT`, `_extract_imported_modules`, `_is_forbidden_native_sqlspec_target` [^boundary-target], `test_native_sqlspec_plugin_and_cli_have_zero_litestar_imports`.
- `test_native_sqlspec_plugin.py` — `test_litestar_free_subprocess_boot_and_query` and its imports (`subprocess`, `sys`).
- `cli.py` — `register_sqlspec_cli` [^sqlspec-cli].

## Contracts & Edge Cases

Static closure gate, added to `test_import_boundaries.py` as `test_native_sqlspec_import_closure_has_no_litestar_modules`:

- Start from `vertebra.extensions.sqlspec.native` and `vertebra.extensions.sqlspec.cli`.
- Collect module-level imports only. Walk `if` / `else` and `try` / `except` / `else` / `finally` bodies. Skip `if TYPE_CHECKING:` bodies (keep their `else`), and skip function and class bodies.
- Resolve relative imports against the importing module. For `from pkg import name`, also try `pkg.name` as a submodule.
- Include parent packages of each module, because importing `a.b.c` runs `a/__init__.py` and `a/b/__init__.py`.
- Follow only modules that resolve to files under `src/py/vertebra/`. Record every target, inside or outside the package, that `_is_forbidden_native_sqlspec_target` flags.
- Also flag module-level calls to `import_optional`, `ensure_module`, and `importlib.import_module` (called as a bare name or an attribute) whose positional or keyword string argument satisfies `_is_forbidden_native_sqlspec_target`. Module-level means outside function and class bodies, including calls inside module-level assignments and expressions.
- Assert the list of `(forbidden_target, importing_module)` pairs is empty, so a failure names the importer.
- A planning probe of this walk on the current branch visited 348 `vertebra` modules and found no Litestar import and no module-level Litestar loader call. Parsing stays well under a second per run.
- Function-local loader calls, such as `import_optional("litestar.stores.base")` inside `register_with_litestar_store` [^store-registration], are not flagged. They run only when `"litestar"` is in `sys.modules`, and the in-process test covers them.
- Keep the existing per-file gate; it also checks private `sqlspec` names and dynamic loader calls, which the closure gate does not.

In-process runtime test, replacing the subprocess test in `test_native_sqlspec_plugin.py` as `test_plugin_boots_and_serves_with_litestar_blocked`:

- Snapshot `list(sys.modules)` and call `monkeypatch.setitem(sys.modules, key, None)` for `"litestar"`, `"sqlspec.extensions.litestar"`, and every key that starts with `"litestar."` or `"sqlspec.extensions.litestar."`. Setting only the two parent keys is not enough: `importlib.import_module`, which `ensure_module` and `import_optional` use, returns submodules other tests have already cached.
- With every key set to `None`, any import of a Litestar module raises `ImportError`, and `import_optional` returns `None`.
- Inside that patch: construct `SQLSpecPlugin(SQLiteSyncConfig(path=":memory:", share_pool=False))`, build `Vertebra(plugins=[plugin])` with a `GET /ping` handler taking `TypeDependency[SQLiteSyncDriver]`, run it with `SyncTestClient`, assert 200 and the JSON body, call `register_sqlspec_cli` on a fresh `click.Group`, and assert `"sqlspec"` is mounted.
- After the client context exits (shutdown), assert every patched `sys.modules` entry is still `None`.
- Remove `test_litestar_free_subprocess_boot_and_query` and the now-unused `subprocess` import. Keep `sys` if other tests use it.
- No inline `#` comments.

## Test Matrix

| Test | Module | Assertion |
| --- | --- | --- |
| `test_native_sqlspec_import_closure_has_no_litestar_modules` | `test_import_boundaries.py` | Empty list of forbidden `(target, importer)` pairs across imports and module-level loader calls |
| `test_plugin_boots_and_serves_with_litestar_blocked` | `test_native_sqlspec_plugin.py` | 200 response, CLI mounted, shutdown clean, every patched entry still `None` |
| Existing `test_native_sqlspec_plugin_and_cli_have_zero_litestar_imports` | `test_import_boundaries.py` | Still passes |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/test_import_boundaries.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
uv run --no-sync ruff format --check src/py/tests/unit/extensions/test_import_boundaries.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
uv run --no-sync pytest src/py/tests/unit/extensions/test_import_boundaries.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py -q --tb=short
```

## Acceptance Criteria

- [ ] The closure gate fails when a module-level `import litestar` or `ensure_module("litestar")` is added anywhere in the closure, and names the importing module. Check both once by hand before committing, then revert the probes.
- [ ] The in-process test passes with every Litestar key, including cached submodules, blocked.
- [ ] `test_native_sqlspec_plugin.py` no longer imports `subprocess`.
- [ ] The two test files together run in under 10 seconds.

[^boundary-tests]: repo:src/py/tests/unit/extensions/test_import_boundaries.py::test_native_sqlspec_plugin_and_cli_have_zero_litestar_imports
[^boundary-target]: repo:src/py/tests/unit/extensions/test_import_boundaries.py::_is_forbidden_native_sqlspec_target
[^native-tests]: repo:src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py::test_litestar_free_subprocess_boot_and_query
[^sqlspec-cli]: repo:src/py/vertebra/extensions/sqlspec/cli.py::register_sqlspec_cli
[^store-registration]: repo:src/py/vertebra/framework/_store_utils.py::register_with_litestar_store
