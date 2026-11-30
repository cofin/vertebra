---
type: Task
id: "ch02-litestar3-di-and-params:t13"
chapter_id: ch02-litestar3-di-and-params
title: "Update OKF knowledge chapters for DI v3 and unified parameter markers"
description: "Sync routing-and-app.md, subdomains.md, hot-path-and-async-dispatch.md, codegen-and-inertia.md, and pyo3-and-python-runtime.md with DI v3 and unified request parameter compilation."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: documentation_validation
depends_on:
  - "ch02-litestar3-di-and-params:t07"
  - "ch02-litestar3-di-and-params:t08"
  - "ch02-litestar3-di-and-params:t10"
  - "ch02-litestar3-di-and-params:t11"
  - "ch02-litestar3-di-and-params:t12"
read_set:
  - ".agents/bundles/knowledge/domains/framework/routing-and-app.md:67-119"
  - ".agents/bundles/knowledge/domains/framework/subdomains.md:100-140"
  - ".agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md:73-120"
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md:1-100"
  - ".agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md:115-136"
  - ".agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md:158-168"
  - ".agents/bundles/product/product.md:1-120"
  - "src/py/vertebra/framework/di/__init__.py:1-80"
  - "src/py/vertebra/framework/params.py:1-120"
files:
  - .agents/bundles/knowledge/domains/framework/routing-and-app.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
  - .agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
  - .agents/bundles/product/product.md
tests: []
estimated_loc: 150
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
    title: "Documentation and OKF knowledge plan for ch02"
tags:
  - documentation
  - okf
  - di
  - params
commit: 396c1685
---

# Update OKF knowledge chapters for DI v3 and unified parameter markers

## Objective & Scope Boundary

Update the five OKF knowledge chapters referencing Vertebra's DI engine, parameter markers, codegen route extraction, or hot-path dispatch so every symbol, path, and truth block matches the landed DI v3 package and unified parameter compiler.

Out of scope: user-facing Zensical guides, API reference, and runnable examples (`t14`).

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/framework/routing-and-app.md:67-119` — container, routing, and lazy export documentation.
- `.agents/bundles/knowledge/domains/framework/subdomains.md:100-140` — framework subdomain inventory table (`di.py` row).
- `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md:73-120` — `HandlerSpec` compilation and fast-path extractors.
- `.agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md:115-136` — `RouteCollector` DI filtering (`Inject`, `NamedDependencyMarker`, `DependencyGraph`) and marker exports.
- `.agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md:158-168` — obsolete default root route implicit `Inject` and app container note (line 163).
- `src/py/vertebra/framework/di/__init__.py:1-80` and `src/py/vertebra/framework/params.py:1-120` — final symbol names to cite.

## Contracts & Edge Cases

- Update `.agents/bundles/knowledge/domains/framework/subdomains.md`: replace the `di.py` row and relative link with `di/` (`Provider`, `provide`, `ProviderPlan`, `Dependency`, `NamedDependency`, `TypeDependency`, `DIRegistry`, `DIContext`, `app`/`request`/`handler` scopes) and add the `params.py` row (`FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `JSONBody`, `MsgPackBody`, `Parameter`, `Body`, `RequestParams`).
- Update `.agents/bundles/knowledge/domains/framework/routing-and-app.md`: reflect `Vertebra.di_registry`, `Vertebra.app_di_context`, `State(dict)`, single root `app` context closed in `shutdown()`, `extend_dependencies`, and `params` lazy exports.
- Update `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md`: replace reserved-name extractors (`request`/`req`, `body`, `headers`, `method`, `path`, `query`) with typed `Request` seed specialization, flattened async fast path, `DIContext.solve_sync_fast`, and one-shot `RequestParams` `msgspec.Struct` validation.
- Update `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` and `.agents/bundles/product/product.md`: replace broken relative links to `src/py/vertebra/framework/di.py` with `src/py/vertebra/framework/di/__init__.py`.
- Update `.agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md`: replace `Inject`, `NamedDependencyMarker`, and `DependencyGraph` (line 118) with `Dependency`, `NamedDependency`, `TypeDependency`, and `DIRegistry`, and note that `build/codegen/markers.py` re-exports unified markers from `vertebra.framework.params` and `vertebra.framework.di`.
- Update `.agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md`: replace the obsolete line 163 note on implicit `Inject` providers and shared app containers with the DI v3 route `DIRegistry` and root `app` `DIContext` behavior.
- Preserve OKF v0.2 invariants: `<= 40`-line truth blocks, valid relative links, matching `[^id]:` footnotes for `sources[]`, and zero standalone `---` rules.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| OKF bundle validation | Run `make review-check` | Exits `0` with zero broken links or missing source footnotes |
| Stale symbol check | Search all five updated OKF files for `DependencyGraph`, `RequestScope`, `Provide(`, `NamedDependencyMarker`, `Inject` | Zero stale legacy DI references remain |

## Verification

- Initial: `git grep -n "DependencyGraph\|RequestScope\|Provide(\|NamedDependencyMarker\|Inject" .agents/bundles/knowledge/domains/framework/ .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md .agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md` finds legacy entries.
- Final: `make review-check` exits `0` and the same `git grep` returns zero legacy DI references across the five updated chapters.

## Acceptance Criteria

- [ ] Maps to `CH02-R7`: all five OKF chapters accurately describe DI v3 and unified request parameters and pass `make review-check`.
