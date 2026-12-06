---
type: Task
id: "ch01-server-runtime:t13"
chapter_id: ch01-server-runtime
title: "Delete unused utilities (PA-03)"
description: "Delete utils/dispatch.py, utils/correlation.py, and utils/deprecation.py, plus the vertebra.utils symbols that only tests and the knowledge chapter reference, with their tests."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t19"
read_set:
  - "src/py/vertebra/utils/dispatch.py"
  - "src/py/vertebra/utils/correlation.py"
  - "src/py/vertebra/utils/deprecation.py"
  - "src/py/vertebra/utils/config_tools.py"
  - "src/py/vertebra/utils/type_guards.py"
  - "src/py/vertebra/utils/uuids.py"
  - "src/py/vertebra/utils/type_converters.py"
  - "src/py/vertebra/utils/module_loader.py"
files:
  - src/py/vertebra/utils/dispatch.py
  - src/py/vertebra/utils/correlation.py
  - src/py/vertebra/utils/deprecation.py
  - src/py/vertebra/utils/config_tools.py
  - src/py/vertebra/utils/type_guards.py
  - src/py/vertebra/utils/uuids.py
  - src/py/vertebra/utils/type_converters.py
  - src/py/vertebra/utils/module_loader.py
  - src/py/tests/unit/utils/test_deprecation_and_correlation.py
  - src/py/tests/unit/utils/test_dispatch_schema_converters.py
  - src/py/tests/unit/utils/test_utils_core.py
  - src/py/tests/unit/test_utils_init.py
  - src/py/tests/unit/framework/test_typing.py
  - .agents/bundles/knowledge/patterns/python/serialization-and-utils.md
  - docs/changelog/index.md
  - CHANGELOG.md
tests:
  - src/py/tests/unit/utils
  - src/py/tests/unit/test_utils_init.py
  - src/py/tests/unit/framework/test_typing.py
estimated_loc: 1400
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout findings 13 and 14, utils part"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register row PA-03"
  - id: utils-pattern
    resource: .agents/bundles/knowledge/patterns/python/serialization-and-utils.md
    title: "Knowledge chapter that lists the utilities"
tags:
  - utils
  - dead-code
  - public-api
---

# Delete unused utilities (PA-03)

## Objective & Scope Boundary

Three utils modules and about 40 symbols have no production caller; only their own tests and a knowledge chapter name them [^scout] [^utils-pattern]. Delete them per PA-03 [^root-spec]. Class: `behavior_change`, public. `estimated_loc` is about 700 source and 700 test lines. Like every blocked task, it runs after the chapter's unblocked tasks and adds its own changelog line.

## Bounded Read Manifest

- The eight utils modules in `files:` and their `__all__` tuples.
- The test files in `files:`.
- `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md` for the names it lists.

## Contracts & Edge Cases

Delete whole modules:

- `utils/dispatch.py` (`TypeDispatcher`), `utils/correlation.py` (`CorrelationContext`, `CorrelationLoggerAdapter`, `correlation_context`, `get_correlation_adapter`), `utils/deprecation.py` (`warn_deprecation`).

Delete symbols, with a planning-time `git grep -lw` over `src/py/vertebra`, `src/rs`, and `tools` showing no caller outside the defining file:

| Module | Symbols |
| --- | --- |
| `config_tools.py` | `SingletonMeta`, `get_env_with_aliases`, `find_pyproject_toml`, `parse_pyproject_config`, `get_config_val`, `get_config_val_with_aliases`, `normalize_connection_config`, `parse_mysql_dsn`, `resolve_config_sync`, `resolve_config_async` |
| `type_guards.py` | `DictProtocol`, `SyncReadable`, `AsyncReadable`, `SupportsClose`, `is_dict`, `is_dict_row`, `is_mapping_like`, `is_iterable_parameters`, `is_readable`, `is_async_readable`, `supports_close`, `is_schema`, `is_schema_or_dict`, `is_schema_or_dict_sequence`, `has_dict_attribute`, `get_msgspec_rename_config`, `extract_dataclass_fields`, `extract_dataclass_items` |
| `uuids.py` | `uuid3`, `uuid5`, `uuid6`, `uuid_from_string`, `uuid_from_bytes`, `uuid_from_int` |
| `type_converters.py` | `build_nested_decimal_normalizer`, `should_json_encode_sequence` |
| `module_loader.py` | `resolve_optional_attr`, `module_to_os_path`, `ensure_numpy`, `ensure_pandas` |

- Re-run `git grep -n -w <name> src/py/vertebra src/rs tools docs` for each name before deleting. A name used inside its own module by a kept symbol stays. A hit in `docs/` turns the name into a kept name and a note under Root Spec Issues.
- `ensure_numpy` and `ensure_pandas` appear in `framework/test_typing.py`; confirm `vertebra/typing.py` does not reach them by string import before deleting.
- If a module becomes empty, delete it and its test file.
- Delete tests of deleted names; keep tests of kept names in place for `ch11-tests-core` to reorganize.
- Remove the deleted names from `serialization-and-utils.md` in present tense, keeping footnotes 1:1 with `sources:`.
- Add one entry to `docs/changelog/index.md` listing the deleted modules and symbols, and mirror it in `CHANGELOG.md` if that file carries release notes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Utils suite | `src/py/tests/unit/utils` | Passes with deleted-name tests removed |
| Import smoke | `import vertebra.utils.config_tools, vertebra.utils.type_guards, vertebra.utils.uuids` | No error |
| Repo search | `git grep -n -w parse_mysql_dsn` | Only changelog files |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/utils src/py/tests/unit/test_utils_init.py src/py/tests/unit/framework/test_typing.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/utils src/py/tests/unit/utils
```

## Acceptance Criteria

- The three modules are gone and each listed symbol is deleted or carries a recorded keep reason.
- The listed tests and Ruff pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout findings 13 and 14, utils part.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register row PA-03.
[^utils-pattern]: `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md` — Knowledge chapter that lists the utilities.
