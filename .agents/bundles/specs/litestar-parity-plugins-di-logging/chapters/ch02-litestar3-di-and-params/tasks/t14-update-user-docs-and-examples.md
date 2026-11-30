---
type: Task
id: "ch02-litestar3-di-and-params:t14"
chapter_id: ch02-litestar3-di-and-params
title: "Update user documentation guides, API reference, and runnable examples for DI v3"
description: "Update framework-features.md, routing-and-handlers.md, testing.md, docs/reference/framework.md, embeddings_app.py, and routing_and_dtos.py for DI v3 and unified parameter markers, verified with make docs and test_examples.py."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch02-litestar3-di-and-params:t07"
  - "ch02-litestar3-di-and-params:t08"
  - "ch02-litestar3-di-and-params:t12"
read_set:
  - "docs/usage/framework-features.md:1-60"
  - "docs/usage/routing-and-handlers.md:1-130"
  - "docs/usage/testing.md:1-50"
  - "docs/reference/framework.md:1-25"
  - "docs/examples/embeddings_app.py:1-65"
  - "docs/examples/routing_and_dtos.py:1-95"
  - "src/py/tests/unit/docs/test_examples.py:380-405"
files:
  - docs/usage/framework-features.md
  - docs/usage/routing-and-handlers.md
  - docs/usage/testing.md
  - docs/reference/framework.md
  - docs/examples/embeddings_app.py
  - docs/examples/routing_and_dtos.py
tests: []
estimated_loc: 215
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:00:00Z"
updated_at: "2026-11-30T17:00:00Z"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/litestar-parity-plugins-di-logging/spec.md
    title: "User documentation, reference, and example updates for ch02"
tags:
  - documentation
  - reference
  - examples
  - di
  - params
commit: 713518f2
---

# Update user documentation guides, API reference, and runnable examples for DI v3

## Objective & Scope Boundary

Consolidate all user-facing documentation, mkdocstrings API reference, and snippet-included runnable example updates into one task so `make docs` and `test_examples.py` validate guides, reference directives, and examples together. Update `docs/usage/framework-features.md`, `docs/usage/routing-and-handlers.md`, `docs/usage/testing.md`, `docs/reference/framework.md`, `docs/examples/embeddings_app.py`, and `docs/examples/routing_and_dtos.py` for DI v3 (`Provider`, `@provide`, `NamedDependency[T]`, `TypeDependency[T]`, `DIRegistry`, `DIContext`) and unified parameter markers (`FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `JSONBody`, `MsgPackBody`, `Parameter`, `Body`).

Out of scope: OKF knowledge chapters (`t13`).

## Bounded Read Manifest

- `docs/usage/framework-features.md:1-60` — Dependency Injection guide section.
- `docs/usage/routing-and-handlers.md:1-130` — Controller DI and Path/Query/Header/Cookie parameter sections.
- `docs/usage/testing.md:1-50` — Testing routes, controllers, and dependencies section.
- `docs/reference/framework.md:1-25` — mkdocstrings directives (`::: vertebra.framework.di.Provide` and `::: vertebra.framework.di.Container`).
- `docs/examples/embeddings_app.py:1-65` — `VectorSearchController` using `Provide` and `Inject`.
- `docs/examples/routing_and_dtos.py:1-95` — `ItemController` and `provide_principal` using `Provide` and implicit DI.
- `src/py/tests/unit/docs/test_examples.py:380-405` — `test_native_example_responses` verifying both runnable examples end to end.

## Contracts & Edge Cases

- `docs/usage/framework-features.md`, `docs/usage/routing-and-handlers.md`, and `docs/usage/testing.md`:
  - Replace all `Provide(..., scope="singleton")`, `Inject`, and implicit-name DI snippets with `Provider(..., scope="app")` or `@provide(scope="app")`, `NamedDependency[T]` or `TypeDependency[T]`, and `Vertebra(...)`.
  - Update `docs/usage/routing-and-handlers.md` parameter imports from `vertebra.build.codegen` to `from vertebra import Body, FromCookie, FromHeader, FromPath, FromQuery, JSONBody, MsgPackBody, Parameter`.
  - Document one-shot `msgspec.Struct` validation constraints, case-insensitive header matching, and startup `ParamConflictError` rejection.
- `docs/reference/framework.md`:
  - Replace `::: vertebra.framework.di.Provide` and `::: vertebra.framework.di.Container` (lines 9 and 13) with `::: vertebra.framework.di.Provider`, `::: vertebra.framework.di.DIRegistry`, and `::: vertebra.framework.di.DIContext`, updating the introductory sentence to describe DI v3.
- `docs/examples/embeddings_app.py` and `docs/examples/routing_and_dtos.py`:
  - In `embeddings_app.py`, replace `Provide(build_embedder, scope="singleton")` with `Provider(build_embedder, scope="app")` and annotate `embedder: NamedDependency[Embedder]` and `body: JSONBody[SearchRequest]`.
  - In `routing_and_dtos.py`, replace `Provide(InventoryService, scope="singleton")` and `Provide(provide_principal, scope="request")` with `Provider(..., scope="app")` and `Provider(..., scope="request")`, annotate `inventory: NamedDependency[InventoryService]` and `body: JSONBody[CreateItemRequest]`, and keep `provide_principal(request: Request)` typed with `Request`.
  - Preserve `# --8<-- [start:example]` and `[end:example]` snippet markers used by Zensical docs.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Docs build check | Run `make docs` | Builds Zensical site with zero broken links, missing mkdocstrings symbols, or snippet errors |
| Runnable example suite | `uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py -k test_native_example_responses -q` | Both `routing_and_dtos.py` and `embeddings_app.py` pass HTTP 403/200 response assertions |
| Ruff & legacy DI check | `ruff check` on examples and `git grep` for `Provide(`, `Inject`, `scope="singleton"`, `di.Container` | Zero matches across all six files |

## Verification

- Initial: `git grep -n "Provide(\|Inject\|scope=\"singleton\"\|di\.Container\|di\.Provide" docs/usage/framework-features.md docs/usage/routing-and-handlers.md docs/usage/testing.md docs/reference/framework.md docs/examples/embeddings_app.py docs/examples/routing_and_dtos.py` matches legacy entries.
- Final: `make docs`, `uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py -k test_native_example_responses -q`, and `uv run --no-sync ruff check docs/examples/embeddings_app.py docs/examples/routing_and_dtos.py` exit `0`.

## Acceptance Criteria

- [ ] Maps to `CH02-R7`: usage guides, `docs/reference/framework.md`, and both runnable examples reflect DI v3 and unified parameter markers, preserve Zensical snippet markers, and pass `make docs`, `test_examples.py`, and Ruff.

## Notes & Discoveries

- All six owned files (`docs/usage/framework-features.md`, `docs/usage/routing-and-handlers.md`, `docs/usage/testing.md`, `docs/reference/framework.md`, `docs/examples/embeddings_app.py`, and `docs/examples/routing_and_dtos.py`) are updated for DI v3 and unified parameter markers; `ruff check`, `ruff format --check`, `mypy`, `pyright`, docstring hygiene, diagram freshness, CLI docs check, and direct dispatch tests for both owned examples (`routing_and_dtos.py` 403/200/201 and `embeddings_app.py` 200) all pass.
- Blocker 1 (out-of-scope upstream defect): `uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py -k test_native_example_responses -q` passes `quickstart_app.py`, `routing_and_dtos.py`, and `embeddings_app.py`, then fails at line 411 (`agent_mcp_tools.py`) with `DIRegistrationError: Handler 'AgentPlugin._native_chat_routes.<locals>._chat_endpoint' parameter 'request' has unsupported annotation typing.Any` because `src/py/vertebra/agent/plugin.py:147` (owned by `t12`, outside `t14` write set) annotates `request: Any` instead of `request: Request`.
- Blocker 2 (environment): `make docs` passes `scan_public_docstrings`, `render_diagrams --check`, and `generate_cli_docs --check`, then fails at `uv run --no-sync zensical build --clean` (`Failed to spawn: zensical`, `No such file or directory`) because the `doc` dependency group (`zensical`, `mkdocstrings`, `griffe`) is not installed in `.venv`.
