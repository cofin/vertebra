---
type: Task
id: sqlspec-native-plugin:t03
chapter_id: null
title: Forward plugin options from create_sqlspec_plugin
description: Pass create_sqlspec_plugin keyword options through to the native or Litestar plugin constructor so upstream options apply and unknown options raise TypeError instead of being dropped.
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/sqlspec-native-plugin/spec.md
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_config_generics.py
files:
  - src/py/vertebra/extensions/sqlspec/plugin.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_config_generics.py
estimated_loc: 45
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: factory
    resource: repo:src/py/vertebra/extensions/sqlspec/plugin.py::create_sqlspec_plugin
    title: "Multi-host SQLSpec plugin factory"
  - id: factory-tests
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_config_generics.py::test_create_sqlspec_plugin_framework_selection
    title: "Factory framework selection tests"
  - id: upstream-litestar-plugin
    resource: https://github.com/litestar-org/sqlspec/blob/main/sqlspec/extensions/litestar/plugin.py
    title: "Upstream Litestar plugin constructor options"
tags: [sqlspec, factory, regression]
---

# t03 — Forward plugin options from create_sqlspec_plugin

## Objective & Scope Boundary

Implement R10 from the spec.
`create_sqlspec_plugin` accepts `**kwargs` and never uses them [^factory].
Upstream options such as `pagination_cursor_secret`, `pagination_cursor_ttl`, and `pagination_cursor_encrypted` are lost without an error [^upstream-litestar-plugin].

In scope: forward `**kwargs` to both constructor calls in `create_sqlspec_plugin`, update its docstring to the spec's Google-style text, and keep all three overloads in step.
Out of scope: the `framework` default, the storage alias logic, and `create_alchemy_plugin`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/plugin.py` — `create_sqlspec_plugin` and its overloads, `_load_native_sqlspec_plugin`, `_load_litestar_sqlspec_plugin`.
- `src/py/tests/unit/extensions/sqlspec/test_config_generics.py` — `test_create_sqlspec_plugin_framework_selection` and neighbours [^factory-tests].
- Spec section 2: factory signature and docstring.

## Contracts & Edge Cases

- Native branch: `native_plugin_cls(sqlspec_instance, loader=loader, observability_config=observability_config, **kwargs)`.
- Litestar branch: `plugin_cls(sqlspec_instance, loader=loader, **kwargs)`.
- Do not validate keys in the factory. Each plugin constructor rejects unknown keys with `TypeError`, which is the boundary check.
- The `framework` check and the storage alias registration run before plugin construction, as today.
- No inline `#` comments.

## Test Matrix

Add tests to `test_config_generics.py` next to the framework selection tests.

| Test | Call | Assertion |
| --- | --- | --- |
| `test_create_sqlspec_plugin_rejects_unknown_plugin_option` (parametrize `"vertebra"`, `"litestar"`) | `create_sqlspec_plugin(cfg, framework=fw, unknown_option=1)` | `TypeError` mentioning `unknown_option` |
| `test_create_sqlspec_plugin_forwards_litestar_plugin_options` | `create_sqlspec_plugin(cfg, framework="litestar", pagination_cursor_secret="s" * 32)`, then the same call with `pagination_cursor_secret=123` | The first returns the upstream plugin; the second raises `TypeError` from upstream type validation (sqlspec 0.75.2), proving the value reached the constructor |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/plugin.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py
uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/plugin.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/plugin.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_config_generics.py -q --tb=short
```

## Acceptance Criteria

- [ ] Unknown keyword options raise `TypeError` for both hosts.
- [ ] Upstream Litestar plugin options reach the upstream constructor.
- [ ] Existing factory tests pass unchanged.

[^factory]: repo:src/py/vertebra/extensions/sqlspec/plugin.py::create_sqlspec_plugin
[^factory-tests]: repo:src/py/tests/unit/extensions/sqlspec/test_config_generics.py::test_create_sqlspec_plugin_framework_selection
[^upstream-litestar-plugin]: https://github.com/litestar-org/sqlspec/blob/main/sqlspec/extensions/litestar/plugin.py
