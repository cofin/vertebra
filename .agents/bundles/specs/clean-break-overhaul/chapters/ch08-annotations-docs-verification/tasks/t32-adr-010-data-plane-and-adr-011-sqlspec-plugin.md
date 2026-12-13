---
type: Task
id: "ch08:t32"
chapter_id: ch08-annotations-docs-verification
title: "Author ADR-010 (Direct DB-to-HTTP Data Plane) and ADR-011 (Route-Scoped SQLSpecPlugin)"
description: "Write OKF v0.3 Architectural Decision Records adr-010-direct-db-to-http-data-plane.md and adr-011-route-scoped-sqlspec-plugin.md under .agents/bundles/knowledge/decisions/ citing live ch03 symbols and commits."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
read_set:
  - ".agents/bundles/knowledge/decisions/adr-007-agent-streams-on-the-ingress-sse-hub.md:1-79"
  - ".agents/bundles/specs/clean-break-overhaul/chapters/ch03-sqlspec-data-plane/spec.md:108-185"
  - "src/rs/vertebra-py/src/response.rs:1-80"
  - "src/py/vertebra/extensions/sqlspec/native.py:1-80"
files:
  - .agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md
  - .agents/bundles/knowledge/decisions/adr-011-route-scoped-sqlspec-plugin.md
tests: []
estimated_loc: 170
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: adr-007
    resource: "repo:.agents/bundles/knowledge/decisions/adr-007-agent-streams-on-the-ingress-sse-hub.md"
    title: "Reference OKF v0.3 ADR template and style"
  - id: py-response
    resource: "repo:src/rs/vertebra-py/src/response.rs::Response"
    title: "PyO3 Response, RawJsonResponse, and RawMsgPackResponse module"
  - id: sqlspec-native
    resource: "repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin"
    title: "Route-scoped native SQLSpecPlugin"
  - id: sqlspec-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/base.py::BaseSyncDriver"
    title: "SQLSpec base drivers supporting return_format and json_decode_mode"
tags:
  - adr
  - okf-docs
  - sqlspec
  - data-plane
---

# ch08:t32 — Author ADR-010 (Direct DB-to-HTTP Data Plane) and ADR-011 (Route-Scoped `SQLSpecPlugin`)

## Objective & Scope Boundary

Create `.agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md` and `.agents/bundles/knowledge/decisions/adr-011-route-scoped-sqlspec-plugin.md` documenting the finalized direct DB-to-HTTP serialization plane and route-scoped `SQLSpecPlugin` shipped by `ch03`[^adr-007][^py-response][^sqlspec-native][^sqlspec-driver].

Out of scope: ADR-008 and ADR-009 (`ch08:t31`) and index linking (`ch08:t33`).

## Bounded Read Manifest

- `.agents/bundles/knowledge/decisions/adr-007-agent-streams-on-the-ingress-sse-hub.md:1-79` — ADR format and section layout.
- `.agents/bundles/specs/clean-break-overhaul/chapters/ch03-sqlspec-data-plane/spec.md:108-185` — `RowWireEncoder`, `RawJsonResponse`/`RawMsgPackResponse`, `RawBytesCapsule`, `return_format`, `json_decode_mode="raw"`, and route-scoped `SQLSpecPlugin` contracts.
- `src/rs/vertebra-py/src/response.rs:1-80` — live `RawJsonResponse` and `RawMsgPackResponse` bindings.
- `src/py/vertebra/extensions/sqlspec/native.py:1-80` — live compile-time route DI inspection and `DIContext` handle lifecycle.

## Symbol & Signature Contracts

### `.agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md`

- Frontmatter: `type: Decision`, `title: "ADR-010: Direct DB-to-HTTP Data Plane"`, `description`, `status: stable`, `tags: [decisions, adr, sqlspec, data-plane, pyo3]`, `generated`, `verified` (with `verified[0].at >= generated.at` and verified `ch03` implementation commit SHA), and live `repo:` `sources`.
- Truth block (`<= 40` lines, inline source citations referencing `sources[].id`, source footnotes generated from the frontmatter):
  - Shared `RowWireEncoder` trait in `vertebra-db` streams native rows directly into JSON or MessagePack `Vec<u8>` buffers under `py.detach` across `vertebra-postgres`, `vertebra-sqlite`, `vertebra-duckdb`, and `ArrowCursor` (`to_json_buffer`, `to_msgpack_buffer`, `to_structs`).
  - Immutable PyO3 `RawJsonResponse` and `RawMsgPackResponse` in `vertebra-py/src/response.rs` own `bytes::Bytes`, export read-only PEP 3118 buffers, transfer ownership across companion driver wheels via `RawBytesCapsule`, implement `to_fastpath_tuple`, and register in `_DIRECT_SUBMIT_TYPES` for zero-copy dispatch inside `drive_native_batch`.
  - `BaseSyncDriver.execute(..., return_format="json_bytes" | "msgpack_bytes")` and `BaseAsyncDriver.execute(...)` return `RawJsonResponse` or `RawMsgPackResponse` directly; `json_decode_mode="raw"` returns `msgspec.Raw` verbatim alongside `select_raw_json_value()`.
  - Companion wheels remain isolated (`ADR-004`) by sharing only `vertebra-db` wire traits and PyCapsule ownership transfer.
- Sections: `## Context`, `## Decision`, `## Alternatives Rejected` (Python-side `msgspec.json.encode` on driver rows; per-engine response classes duplicating PEP 3118 boilerplate), `## Consequences`.

### `.agents/bundles/knowledge/decisions/adr-011-route-scoped-sqlspec-plugin.md`

- Frontmatter: `type: Decision`, `title: "ADR-011: Route-Scoped SQLSpec Session Teardown"`, `description`, `status: stable`, `tags: [decisions, adr, sqlspec, di, concurrency]`, `generated`, `verified` (with `verified[0].at >= generated.at`), and live `repo:` `sources`.
- Truth block (`<= 40` lines, inline source citations referencing `sources[].id`):
  - At application freeze, `SQLSpecPlugin` inspects each compiled route's resolved DI dependency graph (`compile_handler_spec`) to detect which routes request a SQLSpec session or connection.
  - Only a session checkout registers a callback under the request scope lock.
  - DB routes receive a pre-bound teardown callback storing active session handles directly on per-request `DIContext` with pre-bound sync or async commit, rollback, and exit callables, eliminating app-global `before_send` and `self._lock` contention under free-threaded Python `3.14t`/`3.15t`.
- Sections: `## Context`, `## Decision`, `## Alternatives Rejected` (app-global `before_send` + `threading.Lock` session map; `ContextVar`-backed middleware on every request), `## Consequences`.

## Edge Cases & Error Semantics

- Confirm every `sources[].resource` matches live file paths after `ch06` splits (`server/responses/`, `sqlspec/proxy/`, `framework/app/`).
- Zero standalone `---` rules, source footnotes generated from the frontmatter, zero retired vocabulary words, and zero exclamation marks.

## Public-Seam Test Blueprint

- Validate both new ADR files with a targeted `ReviewSetupValidator` check (`bundles` and `privacy` rules filtered to these two files); repo-wide `make review-check` and `bb validate --okf --strict` converge in `ch08:t43`.

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md .agents/bundles/knowledge/decisions/adr-011-route-scoped-sqlspec-plugin.md
```

## Acceptance Criteria

- [x] `adr-010-direct-db-to-http-data-plane.md` and `adr-011-route-scoped-sqlspec-plugin.md` exist with valid OKF v0.3 `Decision` frontmatter (`verified[0].at >= generated.at`), bounded truth blocks, live `repo:` `sources`, and inline source citations.
- [x] Targeted `ReviewSetupValidator` (`bundles`, `privacy`) exits `0` with zero errors on both files.

## Notes & Discoveries

- Verify exact `RowWireEncoder` and `RawBytesCapsule` symbol names in `vertebra-db` and `vertebra-py` on disk after `ch03` lands.
