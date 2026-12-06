---
type: Task
id: "ch10-tests-data:t06"
chapter_id: ch10-tests-data
title: "Delete data-plane extension tombstones and pins"
description: "Remove removed-symbol tables and structure pins from alchemy, SQLAlchemy, broker, storage, and GCP extension tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_broker_transport.py
tests:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_broker_transport.py
estimated_loc: 500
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
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
tags:
  - tests
  - extensions
  - tombstones
---

# Delete data-plane extension tombstones and pins

## Objective & Scope Boundary

Strip tombstone and structure-pin assertions from the data-plane extension test files. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_drop_in_names_and_generics.py`
- `src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py`
- `src/py/tests/unit/extensions/test_data_storage_integrations.py`
- `src/py/tests/unit/extensions/test_alchemy_cache_backend.py`
- `src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py`
- `src/py/tests/unit/extensions/test_postgres_compiler_transport.py`
- `src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py`
- `src/py/tests/unit/extensions/test_shm_lease_broker.py`
- `src/py/tests/unit/extensions/test_broker_transport.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_drop_in_names_and_generics.py` holds 63 `assert not hasattr(` lines; delete those that pin removed aliases and keep the public drop-in name checks.
- Audit `assert not hasattr(`, `raises(ImportError)`, `__slots__`, and `assert issubclass(` in every listed file with the pin rules below.
- Leave `test_gcp_adapters_and_sqlalchemy.py::test_agent_tool_exports_and_removed_database_module` and `test_broker_transport.py::test_deterministic_bind_keys_partitions_and_clean_break`; they read source and belong to `t29`.
- Delete a test, or the assertion lines inside a test, when it only checks that a removed name stays removed: `assert not hasattr(module, "<old name>")`, `pytest.raises(ImportError)` on a deleted import, or a removed-symbol table.
- Delete runtime structure pins: `"__slots__" in cls.__dict__`, `assert not hasattr(obj, "__dict__")`, TypedDict key-set equality, and `assert issubclass(ours, upstream_base)` when a behavior test in the file already passes the object through the upstream API.
- Replace PEP 562 `assert getattr(pkg, name) is not None` loops with one identity check against the defining module, or delete them when an import test already covers the name.
- When a test mixes a pin with behavior assertions, delete only the pin lines and keep the test.
- Leave every test that reads source text, an AST, `inspect.getsource`, or a repository file. Tasks `t28` and `t29` collect those for PA-26.
- Keep everything on the chapter keep list[^chapter-spec]: boundary `raises(ValueError|TypeError)`, `MissingDependencyError` with `sys.modules[...] = None`, subprocess lazy-import tests, and capability-protocol `isinstance` tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Alias tombstones removed | `git grep -c 'assert not hasattr(' src/py/tests/unit/extensions/test_drop_in_names_and_generics.py` | Only public-surface checks remain. |
| Suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_drop_in_names_and_generics.py src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py src/py/tests/unit/extensions/test_data_storage_integrations.py src/py/tests/unit/extensions/test_alchemy_cache_backend.py src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py -q --tb=short -n auto
uv run --no-sync pytest src/py/tests/unit/extensions/test_postgres_compiler_transport.py src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py src/py/tests/unit/extensions/test_shm_lease_broker.py src/py/tests/unit/extensions/test_broker_transport.py -q --tb=short -n auto
```

## Acceptance Criteria

- No listed file asserts that a removed alias stays absent.
- Runtime structure pins are gone from the listed files.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
