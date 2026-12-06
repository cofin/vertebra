---
type: Task
id: "ch02-mongodb:t24"
chapter_id: ch02-mongodb
title: "Implement adapters/mongodb/core.py and wire the root mongodb extra"
description: "Create core.py (native loader, OIDC adapter, kwargs builder, schema normalizer) and add the mongodb extra, uv source, maturin exclude, and bumpversion entries to root pyproject.toml in one change so check_extras stays green."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t02"
  - "ch02-mongodb:t23"
read_set:
  - "src/py/vertebra/db/adapters/redis/core.py:86-134"
  - "src/py/vertebra/db/driver/_cloud_auth.py:83-98"
  - "tools/scripts/check_extras.py:96-170"
  - "pyproject.toml:85-200"
  - "pyproject.toml:279-325"
  - "pyproject.toml:420-645"
files:
  - src/py/vertebra/db/adapters/mongodb/core.py
  - pyproject.toml
  - uv.lock
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_core.py
estimated_loc: 270
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: redis-core
    resource: src/py/vertebra/db/adapters/redis/core.py
    title: "Client kwargs builder and auth error predicate precedent"
  - id: cloud-auth
    resource: src/py/vertebra/db/driver/_cloud_auth.py::DatabaseTokenProvider
    title: "Cloud authentication token provider protocol"
  - id: check-extras
    resource: tools/scripts/check_extras.py
    title: "Bidirectional extras parity checker"
  - id: root-pyproject
    resource: pyproject.toml
    title: "Optional extras, uv sources, maturin excludes, and bumpversion config"
tags:
  - python
  - mongodb
  - packaging
  - oidc
---

# t24 — Implement `adapters/mongodb/core.py` and wire the root `mongodb` extra

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/mongodb/core.py` with `src/py/tests/unit/db/adapters/mongodb/test_core.py`, and update root `pyproject.toml` and `uv.lock` in the same task [^redis-core] [^root-pyproject]. `check_extras.py` fails if `extra="mongodb"` exists without a declared extra, or the reverse; `test_check_extras.py` runs it in pytest [^check-extras]. `verify_wheels.py`, `build_ci_wheels.py`, and `Makefile` live in `t31`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/core.py:86-134` — `build_*_client_kwargs` and auth error predicate.
- `src/py/vertebra/db/driver/_cloud_auth.py:83-98` — `DatabaseTokenProvider` [^cloud-auth].
- `tools/scripts/check_extras.py:96-170` — Parity rules.
- `pyproject.toml:85-200` — `[project.optional-dependencies]`.
- `pyproject.toml:279-325` — `[tool.uv.sources]` and `[tool.maturin].exclude`.
- `pyproject.toml:420-645` — `current_version` and `[[tool.bumpversion.files]]`.

## Symbol & Signature Contracts

In `core.py`:

- `load_native_mongodb() -> Any` calling `ensure_module("vertebra._mongodb", package="vertebra-core[mongodb]", extra="mongodb")`.
- `adapt_oidc_callback(config: MongoDBConfig) -> Callable[[dict[str, Any]], Any] | None`
- `build_mongodb_client_kwargs(config: MongoDBConfig) -> dict[str, Any]` matching the `t16` constructor keywords.
- `normalize_arrow_schema(schema: Mapping[str, str] | Sequence[tuple[str, str]] | None) -> list[tuple[str, str]] | None`
- `is_mongodb_auth_error(exc: BaseException) -> bool`
- Lazy wrappers `encode_bson`, `decode_bson`, `bson_size`, `bson_type_name` calling `load_native_mongodb()` on first use.

In root `pyproject.toml` (all versions equal `[tool.bumpversion].current_version`, `0.11.0`):

- `mongodb = ["vertebra-mongodb==0.11.0"]`, sorted under `[project.optional-dependencies]`.
- `vertebra-mongodb = { path = "src/rs/vertebra-mongodb", editable = true }` under `[tool.uv.sources]`.
- `{ path = "src/py/vertebra/_mongodb.pyi", format = "wheel" }`, sorted under `[tool.maturin].exclude`.
- Three `[[tool.bumpversion.files]]` blocks: `vertebra-mongodb=={current_version}` in `pyproject.toml`, `version = "{current_version}"` and `vertebra-core=={current_version}` in `src/rs/vertebra-mongodb/pyproject.toml`.

## Edge Cases & Error Semantics

- `adapt_oidc_callback` wraps a `DatabaseTokenProvider` in a one-argument callable returning `provider.resolve_sync()`, and accepts zero- or one-argument user callables.
- When `token_provider` or `oidc_callback` is set and `auth_mechanism is None`, `build_mongodb_client_kwargs` sets `auth_mechanism="MONGODB-OIDC"`.
- `build_mongodb_client_kwargs` passes `use_aws_rds_ca=False`, because `MongoDBConfig` already injected the CA.
- `normalize_arrow_schema` rejects non-string names or types with `ImproperConfigurationError`.
- `uv lock` reads static metadata from `src/rs/vertebra-mongodb/pyproject.toml` (`t02`).
- Follow R5/R8 rules: `__all__` sorted per `RUF022`, top-level imports only (no `PLC0415`), no `BLE001`/`S110`/`S112`, clean under Pyright unnecessary rules and Ruff complexity limits, no inline `#` comments.
- Tests stay offline; they do not import `vertebra._mongodb`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/adapters/mongodb/test_core.py`:

1. `test_adapt_oidc_callback_variants` — provider stub, zero-arg callable, one-arg callable, and `None`.
2. `test_build_kwargs_sets_oidc_mechanism_and_copies_fields` — OIDC defaults, DocumentDB `retry_writes=False`, and `tls_ca_pem` reach the kwargs.
3. `test_normalize_arrow_schema` — mapping, sequence, `None`, and bad entries.
4. `test_load_native_mongodb_raises_missing_dependency` — `sys.modules["vertebra._mongodb"] = None` raises `MissingDependencyError` matching `vertebra-core\[mongodb\]`.

## Verification

```bash
uv lock
uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_core.py src/py/tests/unit/tools/test_check_extras.py -q --tb=short
uv run --no-sync python tools/scripts/check_extras.py
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/core.py src/py/tests/unit/db/adapters/mongodb/test_core.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/core.py src/py/tests/unit/db/adapters/mongodb/test_core.py
uv run --no-sync pyright src/py/vertebra/db/adapters/mongodb/core.py
```

## Acceptance Criteria

- [ ] `core.py` and the root `mongodb` extra land together; `check_extras.py` exits `0`.
- [ ] Root pins and bumpversion entries read `[tool.bumpversion].current_version`.
- [ ] `uv.lock` resolves `vertebra-mongodb` from the editable path.
- [ ] Tests, `ruff check`, and `mypy` pass.

## Notes & Discoveries

None.

[^redis-core]: `src/py/vertebra/db/adapters/redis/core.py` — Core helpers template.
[^cloud-auth]: `src/py/vertebra/db/driver/_cloud_auth.py::DatabaseTokenProvider` — Cloud token provider protocol.
[^check-extras]: `tools/scripts/check_extras.py` — Bidirectional extras parity checker.
[^root-pyproject]: `pyproject.toml` — Root distribution manifest and bumpversion configuration.
