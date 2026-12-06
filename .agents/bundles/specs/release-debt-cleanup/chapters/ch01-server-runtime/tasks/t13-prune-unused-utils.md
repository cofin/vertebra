---
type: Task
id: "ch01-server-runtime:t13"
chapter_id: ch01-server-runtime
title: "Delete internal port-over cruft in vertebra.utils (PA-03)"
description: "Delete utils/deprecation.py and 14 internal port-over symbols across config_tools.py, type_guards.py, type_converters.py, and module_loader.py while explicitly preserving all end-user utilities and live callers."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t10"
read_set:
  - "src/py/vertebra/utils/deprecation.py"
  - "src/py/vertebra/utils/config_tools.py"
  - "src/py/vertebra/utils/type_guards.py"
  - "src/py/vertebra/utils/type_converters.py"
  - "src/py/vertebra/utils/module_loader.py"
files:
  - src/py/vertebra/utils/deprecation.py
  - src/py/vertebra/utils/config_tools.py
  - src/py/vertebra/utils/type_guards.py
  - src/py/vertebra/utils/type_converters.py
  - src/py/vertebra/utils/module_loader.py
  - src/py/tests/unit/utils/test_deprecation_and_correlation.py
  - src/py/tests/unit/utils/test_dispatch_schema_converters.py
  - src/py/tests/unit/utils/test_utils_core.py
  - src/py/tests/unit/test_utils_init.py
  - .agents/bundles/knowledge/patterns/python/serialization-and-utils.md
  - docs/changelog/index.md
  - CHANGELOG.md
tests:
  - src/py/tests/unit/utils
  - src/py/tests/unit/test_utils_init.py
estimated_loc: 450
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 9742d412
last_reviewed_commit: null
verification_evidence: "pytest utils 280/280, ruff/mypy/pyright exit 0, all end-user utilities preserved, OKF 24/24 parity"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 9742d412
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

# Delete internal port-over cruft in `vertebra.utils` (PA-03)

## Objective & Scope Boundary

Under approved PA-03 [^root-spec], cut only unused internal and port-over scaffolding in `vertebra.utils` [^scout] while preserving every end-user utility module and live caller [^utils-pattern]. Class: `behavior_change`, public. Runs after `t10` so `CHANGELOG.md` and `docs/changelog/index.md` edits stay serialized.

## Bounded Read Manifest

- `src/py/vertebra/utils/deprecation.py`, `config_tools.py`, `type_guards.py`, `type_converters.py`, `module_loader.py` and their `__all__` tuples.
- The test files in `files:`.
- `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md` for the names and `sources:` entries it lists.

## Contracts & Edge Cases

Explicitly **preserve** all end-user utilities and live callers (do not delete or modify their public APIs):

- `utils/uuids.py`: keep all (`uuid3`, `uuid5`, `uuid6`, `uuid_from_string`, `uuid_from_bytes`, `uuid_from_int`, `nanoid`, `uuid4`, `uuid7`).
- `utils/correlation.py`: keep entire module (`CorrelationContext`, `CorrelationLoggerAdapter`, `correlation_context`, `get_correlation_adapter`).
- `utils/dispatch.py`: keep `TypeDispatcher`.
- `utils/config_tools.py`: keep `find_pyproject_toml`, `SingletonMeta`, `get_env_with_aliases`, `get_config_val`, `get_config_val_with_aliases` (plus live helpers such as `get_env`, `is_env_set`, `read_pyproject_section`, `parse_odbc_connection_string`).
- `utils/type_guards.py`: keep `extract_dataclass_fields`, `extract_dataclass_items`, `is_schema`, `is_schema_or_dict`, `is_schema_or_dict_sequence`, `get_msgspec_rename_config`, `is_readable`, `is_async_readable`, `supports_close`, `SyncReadable`, `AsyncReadable`, `SupportsClose` (plus live guards such as `is_typed_dict`, `is_attrs_schema`).
- `utils/type_converters.py`: keep `build_nested_decimal_normalizer` (and all other live converters).
- `utils/module_loader.py`: keep `ensure_numpy`, `ensure_pandas`, `module_to_os_path` (and all other live loader helpers).

**Cut only** the following internal/port-over cruft:

| Module | Symbols / Files to Delete |
| --- | --- |
| `utils/deprecation.py` | Entire module (internal `_VERTEBRA_ROOT` frame-skipping scaffolding, unused pre-1.0) and its deprecation tests in `test_deprecation_and_correlation.py` (preserve all correlation tests) |
| `utils/config_tools.py` | `parse_pyproject_config`, `normalize_connection_config`, `parse_mysql_dsn`, `resolve_config_sync`, `resolve_config_async` |
| `utils/type_guards.py` | `DictProtocol`, `has_dict_attribute`, `is_dict`, `is_dict_row`, `is_mapping_like`, `is_iterable_parameters` |
| `utils/type_converters.py` | `should_json_encode_sequence`, `DEFAULT_SPECIAL_CHARS` |
| `utils/module_loader.py` | `resolve_optional_attr` (duplicates `import_optional_attr`) |

- Re-run `git grep -n -w <name> src/py/vertebra src/rs tools docs` for each cut name before deleting. A name used inside its own module by a kept symbol stays.
- Delete tests covering the cut symbols only; keep every test covering `correlation.py`, `dispatch.py`, `uuids.py`, and every preserved symbol above.
- Update `serialization-and-utils.md` in present tense to remove `deprecation.py` (its `sources:` entry, body mention, and footnote) and the 14 cut symbols while keeping every preserved utility documented and footnotes 1:1 with `sources:`.
- Add one entry to `docs/changelog/index.md` listing `utils/deprecation.py` and the 14 removed internal symbols, and mirror it in `CHANGELOG.md`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Utils suite | `src/py/tests/unit/utils` | Passes with deprecation and cut-symbol tests removed; correlation, dispatch, and uuid tests pass |
| Preserved imports | `import vertebra.utils.{uuids,correlation,dispatch,config_tools,type_guards,type_converters,module_loader}` | All preserved symbols import cleanly |
| Cut search | `git grep -n -w "parse_mysql_dsn\|resolve_optional_attr\|warn_deprecation\|should_json_encode_sequence"` | Only changelog files |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/utils src/py/tests/unit/test_utils_init.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/utils src/py/tests/unit/utils src/py/tests/unit/test_utils_init.py
```

## Acceptance Criteria

- `src/py/vertebra/utils/deprecation.py` and the 14 listed internal/port-over symbols are deleted.
- Every preserved module (`uuids.py`, `correlation.py`, `dispatch.py`) and every preserved symbol listed in Contracts & Edge Cases remains intact with its tests passing.
- `serialization-and-utils.md` has 1:1 `sources:` and footnotes with no reference to deleted symbols, and the changelog carries the PA-03 entry.
- The listed tests and Ruff pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout findings 13 and 14, utils part.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register row PA-03.
[^utils-pattern]: `.agents/bundles/knowledge/patterns/python/serialization-and-utils.md` — Knowledge chapter that lists the utilities.
