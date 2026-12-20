---
type: Task
id: "ch04:t06"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Configure Vitest V8 line and branch coverage gate for TypeScript SDK"
description: "Add vitest.config.ts, @vitest/coverage-v8, and test:coverage script in src/ts/vertebra-client enforcing >= 85% lines and >= 80% branches."
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/ts/vertebra-client/package.json
  - src/ts/vertebra-client/biome.json
  - src/ts/vertebra-client/tsconfig.json
  - src/ts/vertebra-client/tsconfig.test.json
files:
  - src/ts/vertebra-client/vitest.config.ts
  - src/ts/vertebra-client/package.json
  - src/ts/vertebra-client/biome.json
  - src/ts/vertebra-client/bun.lock
  - src/ts/vertebra-client/tests/coverage-branches.test.ts
tests:
  - src/ts/vertebra-client/tests/coverage-branches.test.ts
estimated_loc: 280
plan_revision: 3
plan_commit: f9db7db3
commit: 1df9a430
last_verified_at: "2026-12-20T01:55:00Z"
last_verified_commit: 1df9a430
verification_evidence: "vitest --coverage 514/514 passed (89.98% lines, 81.52% branches), biome 91 files clean, tsc clean"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: ch04-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: test-audit
    resource: ../../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: ts-pkg
    resource: repo:src/ts/vertebra-client/package.json
    title: "TypeScript client Vitest scripts and devDependencies"
  - id: makefile
    resource: repo:Makefile
    title: "Existing ts-test localstorage isolation invocation"
tags:
  - typescript
  - vitest
  - coverage
  - testing
---

# ch04:t06 — Configure Vitest V8 line and branch coverage gate for TypeScript SDK

## Objective & Scope Boundary

Add automated TypeScript line and branch coverage enforcement (`C4-R6`) inside `src/ts/vertebra-client/` using `vitest.config.ts` and `@vitest/coverage-v8` aligned to `vitest: "^5.1.2"`[^ch04-spec][^ts-pkg]. Add targeted behavioral tests in `tests/coverage-branches.test.ts` if any `@vertebra/client` source module falls short of the `lines >= 85%` / `branches >= 80%` thresholds[^test-audit]. Do not edit `Makefile` or `.github/workflows/ci.yml` (`ch04:t10` wires `make ts-coverage` and CI).

## Bounded Read Manifest

- `src/ts/vertebra-client/package.json` — Existing Vitest `^5.1.2` dependency and script definitions[^ts-pkg].
- `src/ts/vertebra-client/biome.json` — Existing `files.includes` (`["**", "!**/dist", "!**/node_modules"]`) needing `"!**/coverage"`.
- `src/ts/vertebra-client/tsconfig.json` and `tsconfig.test.json` — Strict TypeScript compiler settings checked by `bun run typecheck`.
- `Makefile::ts-test` — `--localstorage-file` isolation flags used by `ts-test`[^makefile].

## Contracts & Edge Cases

Follow the **Vitest Coverage Contract** in Chapter 04 `spec.md` Section 2[^ch04-spec]:

- `vitest.config.ts` uses `defineConfig` from `vitest/config` with `coverage.provider: "v8"`, `reporter: ["text", "lcov", "json-summary"]`, `reportsDirectory: "./coverage"`, `include: ["src/**/*.ts"]`, `exclude: ["src/**/*.d.ts", "tests/**", "dist/**", "scripts/**"]`, and `thresholds: { lines: 85, branches: 80 }`.
- `package.json` adds `"@vitest/coverage-v8": "^5.1.2"` to `devDependencies` and `"test:coverage": "vitest run --coverage"` to `scripts`, keeping `"test": "vitest run"` fast for normal runs.
- `src/ts/vertebra-client/biome.json` adds `"!**/coverage"` to `files.includes` (`["**", "!**/dist", "!**/node_modules", "!**/coverage"]`) so generated HTML/JS/LCOV coverage artifacts never trigger Biome lint failures during `bun run lint` or `make lint-ts`.
- Ensure `vitest.config.ts` conforms to Biome formatting/lint rules (`bun run lint`) and does not pollute `dist/` or `files: ["dist"]` package output.

## Test Matrix

| Scenario | Verification Target | Expected Outcome |
|---|---|---|
| Standard TS run | `bun run test` | Existing 32 test files + `coverage-branches.test.ts` pass |
| Threshold enforcement | `bun run test:coverage` | Exits `0` with `lines >= 85%`, `branches >= 80%`, emits `coverage/lcov.info` and `coverage/coverage-summary.json` |
| Biome & TypeScript check | `bun run lint && bun run typecheck` | Zero Biome diagnostics and zero `tsc` errors across `vitest.config.ts` and tests |
| Untested TS branches | `tests/coverage-branches.test.ts` | Covers error/fallback branches identified in first V8 coverage report |

## Verification

```bash
cd src/ts/vertebra-client \
  && NODE_OPTIONS="${NODE_OPTIONS:+${NODE_OPTIONS} }--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bun run test:coverage \
  && bun run lint \
  && bun run typecheck
```

## Acceptance Criteria

- `vitest.config.ts`, `@vitest/coverage-v8`, and `biome.json` (`"!**/coverage"` in `files.includes`) are configured and locked in `bun.lock`.
- `bun run test:coverage` passes with `lines >= 85%` and `branches >= 80%` and generates LCOV + JSON summary reports.
- `bun run lint` and `bun run typecheck` pass with zero errors even with `coverage/` present on disk.

[^ch04-spec]: `../spec.md`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^ts-pkg]: `src/ts/vertebra-client/package.json`
[^makefile]: `Makefile`
