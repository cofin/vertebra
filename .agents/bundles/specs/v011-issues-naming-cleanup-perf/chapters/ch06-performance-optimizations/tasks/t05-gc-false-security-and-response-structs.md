---
type: Task
id: "ch06-performance-optimizations:t05"
chapter_id: ch06-performance-optimizations
title: "Mark acyclic frozen security structs gc=False"
description: "Set gc=False strictly on the 4 genuinely acyclic frozen msgspec.Struct classes in security/_principal.py while keeping cyclic-capable security, background, and Inertia structs GC-tracked."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/security/_principal.py:85-260"
  - "src/py/tests/unit/framework/security/test_principal.py:1-80"
files:
  - src/py/vertebra/framework/security/_principal.py
tests:
  - src/py/tests/unit/framework/security/test_principal.py
estimated_loc: 40
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-principal
    resource: src/py/vertebra/framework/security/_principal.py
    title: "Principal, SecurityContext, and authorization structs"
tags:
  - performance
  - security
  - python
---

# Task t05: Mark Acyclic Frozen Security Structs `gc=False`

## Objective & Scope Boundary

Disable CPython cyclic GC tracking (`gc=False`) strictly on the 4 verified acyclic frozen `msgspec.Struct` classes in `src/py/vertebra/framework/security/_principal.py` [^src-principal] (`perf-10` part 2, `REQ-17`). Omit `gc=False` from every struct holding mutable dicts, callables, or arbitrary `Any`/`UserT` graphs so cyclic references remain collectable. Do not modify `queues/background.py`, `inertia/__init__.py`, or any struct field layout.

## Bounded Read Manifest

- `src/py/vertebra/framework/security/_principal.py:85-260`: Inspect `ResourcePermission`, `AuthenticationEvidence`, `AuthorizationSnapshot`, `CredentialRestrictions`, `AssuranceRequirement`, and already-untracked `AuthorizationDecision`.
- `src/py/tests/unit/framework/security/test_principal.py:1-80`: Inspect existing security struct construction and immutability tests.

## Symbol & Signature Contracts

Update `src/py/vertebra/framework/security/_principal.py` [^src-principal] to add `gc=False` strictly to these 4 verified acyclic structs:

- `ResourcePermission(msgspec.Struct, frozen=True, gc=False, kw_only=True)`: holds only `str` and `frozenset[str]`.
- `AuthenticationEvidence(msgspec.Struct, frozen=True, gc=False, kw_only=True)`: holds only `str`, `datetime | float | None`, `frozenset[str]`, `frozenset[AssuranceTrait]`, and `tuple[str, ...]`.
- `CredentialRestrictions(msgspec.Struct, frozen=True, gc=False, kw_only=True)`: holds only optional `frozenset[str]`, `FrozenDict[str, frozenset[str]]` (coerced in `__post_init__`), and `tuple[ResourcePermission, ...]`.
- `AssuranceRequirement(msgspec.Struct, frozen=True, gc=False, kw_only=True)`: holds only `frozenset[str]`, `frozenset[AssuranceTrait]`, `timedelta | int | float | None`, and `str | None`.

Explicitly keep default cyclic GC tracking (do NOT add `gc=False`) on:

- `AuthorizationSnapshot` (`attributes: Mapping[str, Any]` accepts arbitrary object graphs).
- `_PrincipalBase` and `Principal[UserT]` (`claims: dict[str, Any]` and `user: UserT | None`).
- `AuthenticatedPrincipal` (`claims: dict[str, Any]`).
- `SecurityContext` (`principal`, `authorization`, and mutable `headers: dict[str, str]`).
- `BackgroundResponse`, `DeferredProp`, `MergeProp`, `DeepMergeProp`, `OnceProp`, `ScrollProp`, `OptionalProp`, `InertiaResponse`, and `InertiaHttpResponse` (hold mutable dicts, closures, or `Any` payloads).

## Edge Cases & Error Semantics

- **`__post_init__` normalization**: `msgspec.structs.force_setattr` inside `ResourcePermission`, `AuthenticationEvidence`, `CredentialRestrictions`, and `AssuranceRequirement` continues normalizing input iterables and mappings identically with `gc=False`.
- **`FrozenDict` acyclicity**: `CredentialRestrictions.__post_init__` always coerces `tenant_roles` into an immutable `FrozenDict[str, frozenset[str]]` containing only `str` keys and `frozenset[str]` values, preventing reference cycles.
- **`msgspec.json.encode` and `msgspec.to_builtins`**: Serialization output, equality, and `msgspec.structs.replace` behavior remain unchanged.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/framework/security/test_principal.py`:

- Assert `gc.is_tracked(...)` is `False` for `ResourcePermission`, `AuthenticationEvidence`, `CredentialRestrictions`, `AssuranceRequirement`, and `AuthorizationDecision`.
- Assert `gc.is_tracked(...)` remains `True` for `Principal`, `AuthenticatedPrincipal`, `SecurityContext`, and `AuthorizationSnapshot` so cyclic references through `claims`, `user`, `headers`, or `attributes` stay collectable.

## Verification

Run targeted tests and static checks:

```bash
uv run --no-sync pytest src/py/tests/unit/framework/security/test_principal.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/security/_principal.py src/py/tests/unit/framework/security/test_principal.py
uv run --no-sync mypy src/py/vertebra/framework/security/_principal.py src/py/tests/unit/framework/security/test_principal.py
uv run --no-sync pyright src/py/vertebra/framework/security/_principal.py
```

## Acceptance Criteria

- [x] `ResourcePermission`, `AuthenticationEvidence`, `CredentialRestrictions`, and `AssuranceRequirement` declare `gc=False` and report `gc.is_tracked(instance) is False`.
- [x] Cyclic-capable structs (`Principal`, `AuthenticatedPrincipal`, `SecurityContext`, `AuthorizationSnapshot`) remain GC-tracked (`gc.is_tracked(instance) is True`).
- [x] `queues/background.py` and `inertia/__init__.py` remain unmodified.
- [x] All targeted pytest, Ruff, Mypy, and Pyright checks pass.

## Notes & Discoveries

- `AuthorizationDecision` at `src/py/vertebra/framework/security/_principal.py:242` already sets `gc=False`.
- Synced `_EXPECTED_SECURITY_EXPORTS` in `src/py/tests/unit/framework/security/test_principal.py` with the 12 ch02 refresh-token and token-pair exports already in `vertebra.framework.security.__all__` so the full file passes cleanly.

[^src-principal]: `src/py/vertebra/framework/security/_principal.py` — Principal, SecurityContext, and authorization structs.
