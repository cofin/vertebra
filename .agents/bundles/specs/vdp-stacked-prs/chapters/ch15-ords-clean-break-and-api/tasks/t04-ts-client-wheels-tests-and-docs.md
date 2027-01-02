---
type: Task
id: "ch15:t04"
chapter_id: ch15-ords-clean-break-and-api
title: "Rename @vertebra/client/ords, update wheel manifests, migrate tests, and sync docs and OKF"
description: "Clean-break rename @vertebra/client/apex to @vertebra/client/ords and @vertebra/client/ords/apex, rebuild JS bundles, update wheel manifests, migrate remaining APEX tests, and synchronize user docs, skills, and OKF chapters."
status: stable
state: completed
priority: P2
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on:
  - "ch15:t01"
  - "ch15:t02"
  - "ch15:t03"
read_set:
  - python/vertebra/extensions/ords/__init__.py
  - python/vertebra/framework/frontend/assets.py
  - js/vertebra-client/package.json
  - js/vertebra-client/src/index.ts
  - js/vertebra-client/src/apex/index.ts
  - js/vertebra-client/tsup.config.ts
  - js/vertebra-client/scripts/sync-bundle.mjs
  - js/vertebra-client/tests/apex.test.ts
  - js/vertebra-client/tests/client.test.ts
  - pyproject.toml
  - crates/vertebra-http/pyproject.toml
  - tools/scripts/_wheel_verify.py
  - tests/unit/build/test_import_map.py
  - tests/unit/db/test_optional_driver_wheels.py
  - tests/unit/agent/mcp/test_controllers.py
  - tests/unit/extensions/apex/test_apex.py
  - zensical.toml
  - docs/reference/extensions/apex.md
  - docs/reference/extensions/index.md
  - docs/usage/extensions.md
  - docs/reference/typescript-client/index.md
  - docs/reference/typescript-client/agents-and-data.md
  - .agents/bundles/index.md
  - .agents/bundles/knowledge/domains/extensions/oracle-apex.md
  - .agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md
  - .agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - .agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md
  - .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
files:
  - python/vertebra/extensions/ords/__init__.py
  - python/vertebra/framework/frontend/assets.py
  - js/vertebra-client/package.json
  - js/vertebra-client/src/index.ts
  - js/vertebra-client/src/ords/index.ts
  - js/vertebra-client/src/ords/apex.ts
  - pyproject.toml
  - crates/vertebra-http/pyproject.toml
  - tools/scripts/_wheel_verify.py
  - zensical.toml
  - docs/reference/extensions/ords.md
  - docs/reference/extensions/index.md
  - docs/usage/extensions.md
  - docs/reference/typescript-client/index.md
  - docs/reference/typescript-client/agents-and-data.md
  - .agents/bundles/index.md
  - .agents/bundles/knowledge/domains/extensions/oracle-ords.md
  - .agents/bundles/knowledge/index.md
  - .agents/bundles/knowledge/domains/index.md
  - .agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md
  - .agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - .agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md
  - .agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/skills/typescript-client/SKILL.md
  - .agents/skills/typescript-client/references/sdk-and-bundler.md
tests:
  - js/vertebra-client/tests/client.test.ts
  - js/vertebra-client/tests/ords.test.ts
  - js/vertebra-client/tests/ords_apex.test.ts
  - tests/unit/extensions/ords/test_ords.py
  - tests/unit/agent/mcp/test_controllers.py
  - tests/unit/db/test_optional_driver_wheels.py
  - tests/unit/build/test_import_map.py
estimated_loc: 720
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T03:15:00Z"
commit: "ae546338e"
last_verified_at: "2027-01-02T04:16:00Z"
last_verified_commit: "ae546338e"
verification_evidence: "Clean-break @vertebra/client/ords and @vertebra/client/ords/apex rename (34/34 Vitest files, 599/599 tests, Biome, tsc, bundle sync), wheel manifest split, check_extras, check_package_metadata, make review-check, zero-extensions.apex clean-break grep, and OKF oracle-ords.md + Zensical doc sync verified."
sources:
  - id: ts-apex
    resource: repo:js/vertebra-client/src/apex/index.ts::ApexRegion
    title: "Current TypeScript APEX module replaced by src/ords/index.ts and src/ords/apex.ts"
  - id: ts-pkg
    resource: repo:js/vertebra-client/package.json
    title: "TypeScript package subpath exports and bundle sync build script"
  - id: frontend-assets
    resource: repo:python/vertebra/framework/frontend/assets.py::FALLBACK_CLIENT_SUBPATHS
    title: "Fallback @vertebra/client subpath table kept in lockstep with package.json exports"
  - id: wheel-verify
    resource: repo:tools/scripts/_wheel_verify.py
    title: "Wheel split verification prefixes for core vs server"
  - id: root-pyproject
    resource: repo:pyproject.toml
    title: "Core wheel exclusion manifest"
  - id: server-pyproject
    resource: repo:crates/vertebra-http/pyproject.toml
    title: "Server wheel inclusion manifest"
  - id: okf-apex
    resource: repo:.agents/bundles/knowledge/domains/extensions/oracle-apex.md
    title: "Existing OKF chapter replaced by oracle-ords.md"
tags:
  - typescript
  - wheels
  - docs
  - okf
  - ords
  - clean-break
---

# `ch15:t04` — Clean-Break TS Rename, Wheel Manifests, Test Migration & Docs/OKF Sync

## Objective & Scope Boundary

Complete the clean-break ORDS migration across `@vertebra/client`, Python wheel manifests, remaining unit tests, user documentation, skills, and OKF knowledge chapters (`#729`, `#730`). Delete `js/vertebra-client/src/apex/`, `js/vertebra-client/tests/apex.test.ts`, `tests/unit/extensions/apex/`, `docs/reference/extensions/apex.md`, and `.agents/bundles/knowledge/domains/extensions/oracle-apex.md` with zero compatibility aliases left behind.

## Bounded Read Manifest

- `python/vertebra/extensions/ords/__init__.py` (created by `ch15:t01`) and `python/vertebra/framework/frontend/assets.py` — Final ORDS package re-exports and `FALLBACK_CLIENT_SUBPATHS` [^frontend-assets].
- `js/vertebra-client/{package.json,src/index.ts,src/apex/index.ts,tsup.config.ts,scripts/sync-bundle.mjs,tests/apex.test.ts,tests/client.test.ts}` — Current TS client subpaths, export-count assertions, and bundle sync script [^ts-apex] [^ts-pkg].
- `pyproject.toml`, `crates/vertebra-http/pyproject.toml`, `tools/scripts/_wheel_verify.py`, `tests/unit/db/test_optional_driver_wheels.py`, and `tests/unit/build/test_import_map.py` — Wheel boundary rules and import-map subpath parity tests [^root-pyproject] [^server-pyproject] [^wheel-verify].
- `tests/unit/extensions/apex/test_apex.py` and `tests/unit/agent/mcp/test_controllers.py` — Remaining Python test suites referencing `extensions.apex`.
- `zensical.toml`, `docs/reference/extensions/{apex.md,index.md}`, `docs/usage/extensions.md`, `docs/reference/typescript-client/{index.md,agents-and-data.md}`, `.agents/bundles/index.md`, `.agents/bundles/knowledge/domains/extensions/oracle-apex.md` [^okf-apex], `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md`, `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md`, `.agents/bundles/knowledge/domains/frontend/{packaging-and-pgo,typescript-client-limitations,bundler-and-client-sdk}.md`, and `.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md`.

## Contracts & Edge Cases

- **Consolidated Python Package Re-Exports (`python/vertebra/extensions/ords/__init__.py`)**:
  - Consolidate final public re-exports from `session.py`, `server.py`, `client.py`, `duality.py`, and `apex/` in `python/vertebra/extensions/ords/__init__.py` (preventing write-set overlap between `ch15:t02` and `ch15:t03`).
- **TypeScript Subpaths & Fallback Import Map**:
  - Replace `"./apex"` in `js/vertebra-client/package.json` `exports` with `"./ords"` (`./dist/ords/index.js` + `.d.ts`) and `"./ords/apex"` (`./dist/ords/apex.js` + `.d.ts`) [^ts-pkg].
  - Update `FALLBACK_CLIENT_SUBPATHS` in `python/vertebra/framework/frontend/assets.py` [^frontend-assets] replacing `("./apex", "./apex/index.js", "./apex/index.d.ts")` with `("./ords", "./ords/index.js", "./ords/index.d.ts")` and `("./ords/apex", "./ords/apex.js", "./ords/apex.d.ts")` so `tests/unit/build/test_import_map.py` stays in lockstep with `package.json`.
  - `src/ords/apex.ts` owns `ApexRegion`, `ApexOfflineOutbox`, `ApexConflictError`, `ApexRegionBridgeOptions`, `ApexGlobalNamespace`, `ApexItemHandle`, `ApexOfflineMutationEntry`, `ApexOfflineOperation`, and `IslandDescriptor` [^ts-apex].
  - `src/ords/index.ts` provides typed `ORDSClient` (`list`, `get`, `create`, `update`, `remove`, `?q=` encoding via `encodeOrdsQbe`, `limit`/`offset`/`orderBy`, optional `Accept: application/vnd.apache.arrow.stream` fetch, and structured `ORDSError`), `ORDSCollectionResponse`, `ORDSLink`, and `ORDSQueryOptions`.
  - `src/index.ts` re-exports from `./ords/index` and `./ords/apex`.
  - Update `js/vertebra-client/tests/client.test.ts` (`toHaveLength(26)` -> `toHaveLength(27)` plus `"./ords"`, `"./ords/apex"`, `"ORDSClient"`, `"ORDSError"`, and `"encodeOrdsQbe"` assertions, removing `"./apex"`).
  - Run `bun run build` in `js/vertebra-client` so `scripts/sync-bundle.mjs` replaces `python/vertebra/server/_js/bundle/apex/` with `bundle/ords/`.
- **Wheel Manifests**:
  - Swap `extensions/apex` -> `extensions/ords` across `pyproject.toml`, `crates/vertebra-http/pyproject.toml`, `tools/scripts/_wheel_verify.py` (`_SERVER_ONLY_EXTENSION_PREFIXES`), and `tests/unit/db/test_optional_driver_wheels.py` (`_SERVER_ONLY_EXTENSION_PREFIX_SENTINELS`).
- **Python Test Migration**:
  - Migrate remaining island/bridge/gateway tests from `tests/unit/extensions/apex/test_apex.py` into `tests/unit/extensions/ords/test_ords.py` and delete `tests/unit/extensions/apex/`.
  - Update `tests/unit/agent/mcp/test_controllers.py` to import from `vertebra.extensions.ords` and `vertebra.extensions.ords.apex` and assert canonical `/ords/<schema>/<view>/` URLs.
- **Docs, Skills & OKF Sync**:
  - Replace `docs/reference/extensions/apex.md` with `docs/reference/extensions/ords.md`, update `zensical.toml`, `docs/reference/extensions/index.md`, `docs/usage/extensions.md`, and `docs/reference/typescript-client/{index,agents-and-data}.md`.
  - Replace `.agents/bundles/knowledge/domains/extensions/oracle-apex.md` with `oracle-ords.md` (present tense, strict OKF v0.3 frontmatter + 1:1 footnotes) and update all cross-chapter links, subpath tables, and `repo:` citations in `.agents/bundles/index.md`, `knowledge/index.md`, `knowledge/domains/index.md`, `codegen-grpc-apex-broker-limitations.md`, `query-pipeline-cdc-and-tenancy.md`, `packaging-and-pgo.md`, `typescript-client-limitations.md`, `bundler-and-client-sdk.md`, `patterns/typescript/client-and-adapter-subpaths.md`, and `.agents/skills/typescript-client/`.

## Test Matrix

| Suite | Focus |
| --- | --- |
| `js/vertebra-client/tests/client.test.ts` | Updated `manifest.exports` length (`27`), `"./ords"` and `"./ords/apex"` subpath presence (zero `"./apex"`), and root re-exports for `ORDSClient`, `ORDSError`, and `encodeOrdsQbe`. |
| `js/vertebra-client/tests/ords.test.ts` | `ORDSClient` QBE query serialization, collection envelope parsing, ETag `If-Match` updates, Arrow stream `Accept` header, and `ORDSError` status/payload handling. |
| `js/vertebra-client/tests/ords_apex.test.ts` | All migrated `ApexRegion`, `<vertebra-island>`, HLC `ApexOfflineOutbox`, and `ApexConflictError` cases imported from `../src/ords/apex` and `../src/index`. |
| `tests/unit/extensions/ords/test_ords.py` | Migrated island registry, offline sync, federated query, and end-to-end ORDS/APEX flows. |
| `tests/unit/agent/mcp/test_controllers.py` | Updated MCP controller synthesis assertions for `vertebra.extensions.ords` and canonical Duality View paths. |
| `tests/unit/db/test_optional_driver_wheels.py` | Wheel-split assertions verifying `vertebra/extensions/ords/` stays in `vertebra-server` and out of `vertebra-core`. |
| `tests/unit/build/test_import_map.py` | Verifies `FALLBACK_CLIENT_SUBPATHS` and `ImportMapGenerator` match `js/vertebra-client/package.json` exports (`./ords` and `./ords/apex`, zero `./apex`). |

## Verification

```bash
(cd js/vertebra-client && bun run build && bun run lint && bun run typecheck && bunx vitest run tests/client.test.ts tests/ords.test.ts tests/ords_apex.test.ts) && uv run --no-sync ruff check python/vertebra/extensions/ords python/vertebra/framework/frontend/assets.py tests/unit/extensions/ords tests/unit/agent/mcp/test_controllers.py tests/unit/db/test_optional_driver_wheels.py tests/unit/build/test_import_map.py tools/scripts/_wheel_verify.py && uv run --no-sync pytest tests/unit/extensions/ords tests/unit/agent/mcp/test_controllers.py tests/unit/db/test_optional_driver_wheels.py tests/unit/build/test_import_map.py -q --tb=short && flow okf validate --strict --json
```

## Acceptance Criteria

1. `rg -n 'extensions[./]apex|@vertebra/client/apex|oracle-apex\.md|"\./apex"|src/apex' python/ js/ tests/ tools/ docs/ pyproject.toml crates/vertebra-http/pyproject.toml zensical.toml .agents/bundles/index.md .agents/bundles/knowledge/` returns zero matches.
2. `python/vertebra/server/_js/bundle/ords/{index,apex}.{js,d.ts}` exist, `python/vertebra/server/_js/bundle/apex/` does not exist, and `tests/unit/build/test_import_map.py` confirms `FALLBACK_CLIENT_SUBPATHS` matches `js/vertebra-client/package.json`.
3. All migrated Python and TypeScript tests pass, Biome and `tsc` pass, and `flow okf validate --strict --json` reports zero errors.
4. At PR closeout, `make core-wheel-check`, `make server-wheel-check`, and `make docs` confirm wheel boundaries and Zensical docs build cleanly.

[^ts-apex]: `js/vertebra-client/src/apex/index.ts::ApexRegion`
[^ts-pkg]: `js/vertebra-client/package.json`
[^frontend-assets]: `python/vertebra/framework/frontend/assets.py::FALLBACK_CLIENT_SUBPATHS`
[^wheel-verify]: `tools/scripts/_wheel_verify.py`
[^root-pyproject]: `pyproject.toml`
[^server-pyproject]: `crates/vertebra-http/pyproject.toml`
[^okf-apex]: `.agents/bundles/knowledge/domains/extensions/oracle-apex.md`
