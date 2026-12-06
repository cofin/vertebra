---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch02-framework
parent_flow: release-debt-cleanup
title: "Framework Package"
description: "Remove over-checking, twin code, the test-only queue executor path, and compat names from src/py/vertebra/framework/, then split security.py, params.py, and queues/base.py."
status: stable
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-server-runtime
replan_trigger: null
plan_revision: 1
plan_commit: 83450587
current_task: ch02-framework:t01
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:10:00Z" }
verified: []
tags:
  - cleanup
  - framework
  - python
  - security
  - queues
  - readability
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification, requirements R1-R9, and Owner Approval Register"
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
  - id: product-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Naming, layout, and hot-path rules"
  - id: workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Fast Chapter Gate and Makefile targets"
  - id: native-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Native Request, Headers, JWTGuard, and RateLimiter stubs"
  - id: security-module
    resource: src/py/vertebra/framework/security.py
    title: "Guards, CSRF, rate limiting, JWT, JWKS, and SecurityPlugin"
  - id: params-module
    resource: src/py/vertebra/framework/params.py
    title: "Parameter markers, declarations, and request extraction"
  - id: queues-base
    resource: src/py/vertebra/framework/queues/base.py
    title: "Queue structs, memory backend, and QueueService"
---

# Framework Package (`ch02-framework`)

<!-- truth: start -->
- Scope is `src/py/vertebra/framework/`: 54 files and 28,205 lines at `83450587` [^scout-framework].
- Request readers take the native `Request` from `vertebra._vertebra`; `Request.from_parts` replaces `SimpleNamespace` doubles in tests [^native-stub].
- Duck-typed request support ends only after PA-04 is approved; that task stays blocked until then [^root-spec].
- The queue `executor=` path, `*QueueExecutor` protocols, and their 1,408-line test doubles go away under PA-05 [^root-spec].
- `enable_iap`, `refill_rate_per_sec`, `EmailService.send`, and `Native*` import aliases go away under PA-06 [^root-spec].
- `RateLimitGuard` keeps only the native limiter; `remaining`, `reset_after`, and the pure-Python `RateLimiter` go away under PA-07 [^root-spec].
- Corrupt queue payloads and native SigV4 failures raise under PA-08 [^root-spec].
- `security.py` becomes package `security/` and `params.py` becomes package `params/`; both import paths keep working [^security-module] [^params-module].
- `queues/base.py` splits into `base.py`, `memory.py`, and `service.py` only after PA-30 approves moving two documented `queues.base` paths [^queues-base].
- `__vertebra_bound_route__` and `__vertebra_app_hooks__` stay on wrapped handlers because `server/_dispatch.py` reads them.
- Per-request tasks (`t01`, `t03`, `t04`, `t07`, `t11`) compare the `params_extract_invoke` and `di_guard_invoke` micro cases from `ch01-server-runtime:t20` before and after [^workflow].
- Unblocked tasks run first on current code. Blocked tasks `t07` to `t11` and `t16` run last, on the `security/` and `params/` paths from `t14` and `t15`, and each adds its own `CHANGELOG.md` entry and knowledge edits.
- A `deferred` dependency counts as satisfied, so a declined register row never stalls later tasks.
<!-- truth: end -->

## 1. Specification, Context & Provenance

The framework package grew request readers that accept any object, a second queue implementation used only by tests, and sync and async copies of security and DI code. This chapter removes those paths and splits the three largest modules so a reader can follow each file top to bottom [^scout-framework] [^root-spec].

The chapter depends on `ch01-server-runtime`. It starts once chapter 1's unblocked tasks are complete, including the micro-benchmark cases and the `server/_dispatch.py` split. Chapter 1's blocked tasks do not hold this chapter. `ch01-server-runtime:t07` removes `vr_cls` from `framework/_exceptions.py` and `framework/problem_details.py` under PA-01, and this chapter leaves that parameter to it.

### 1.1 Chapter Scope & Deliverables

- Request readers in `params.py`, `procedures.py`, `_app.py`, `_router.py`, `_exceptions.py`, and `problem_details.py` typed to `Request`.
- One typed route-layer record replacing five dunder readbacks in `_app.py`.
- Security, DI, and RESP queue adapters with shared non-I/O code and precomputed per-request data.
- Table-driven backend and transport factories in `queues/base.py` and `email/base.py`.
- Removal of the SQL queue `_executor` path and the compat names in PA-05 to PA-07.
- Packages `security/` and `params/`, and modules `queues/memory.py` and `queues/service.py`.
- Audit-and-cut passes over the eight modules the scout never opened.
- Layout order and trimmed property docstrings across the package.

### 1.2 Code Analysis & Seam Summary

| Area | Seam | Finding |
| --- | --- | --- |
| Request extraction | `params.py::RequestParams.extract_and_validate`, `params.py::_lookup_header`, `params.py::_extract_raw_body_bytes` | Request typed `Any`, probed with `getattr` and `hasattr`; six repeated assign loops. |
| Procedure payloads | `procedures.py::_coerce_procedure_payload`, `procedures.py::_lookup_request_content_type`, `procedures.py::_build_proc_request_seeds` | Third copy of header and body readers; `request.principal` probes that the native `Request` never has. |
| RPC mount | `_app.py::Vertebra._register_procedure_and_mount` | `hasattr` probes on a parameter already typed `Request`. |
| Route metadata | `_app.py::Vertebra._refresh_bound_route_metadata` | Reads back five dunder attributes that `add_route` just set. |
| Security | `security.py::JWKSVerifier`, `security.py::JWTAuthGuard`, `security.py::SecurityPlugin` | Sync and async twins, repeated Bearer parsing, per-request pattern normalization. |
| Rate limiting | `security.py::RateLimitGuard`, `security.py::RateLimiter` | Python shadow bucket beside the Rust limiter; `max_keys` never reaches the Rust limiter. |
| DI | `di/_context.py::DIContext._build_kwargs_sync`, `di/_context.py::_resolve_seed_fast` | Twin kwarg builders and twin seed resolvers. |
| Queues | `queues/{postgres,oracle,spanner}.py`, `queues/_sql.py::decode_entry_envelope` | Raw-SQL `_executor` path with no production caller; corrupt payloads become empty envelopes. |
| Factories | `queues/base.py::QueueService._build_backend`, `email/base.py::EmailService._build_transport` | If-ladders with one `cast` per branch, duplicated for kind and URL scheme. |
| Email signing | `email/ses.py::SESEmailTransport` | Native SigV4 failure is swallowed, then a Python re-implementation signs. |

### 1.3 Open Decisions

| Topic | Options |
| --- | --- |
| SES signing without `vertebra._storage` | `(Recommended)` Keep `_fallback_sigv4` for installs without the storage extra, and raise on native failure (PA-08). Alternative: make the storage extra mandatory for SES, which needs a new register row. |

## 2. Requirements, Concrete Contracts & Architecture

This chapter applies R1 to R6 and R9 from the root spec to `src/py/vertebra/framework/` [^root-spec].

- **R1:** Request readers take `Request`. Internal `isinstance`, `getattr` with default, and `callable` checks on our own types go away.
- **R2:** `except Exception` around our own code in `email/ses.py`, `queues/_sql.py`, and `queues/_resp.py` is narrowed or removed.
- **R3:** JWKS, Bearer parsing, context providers, DI kwargs and seeds, and factory ladders each have one implementation.
- **R4:** The queue `_executor` path, the Python rate limiter, and compat names are deleted.
- **R5:** Every module follows the layout pattern [^layout-pattern].
- **R6:** `security.py`, `params.py`, and `queues/base.py` split along the scout seams.
- **R9:** Docs, `CHANGELOG.md`, and knowledge chapters change with each removed name.

### 2.1 Public Surface Contract

| Name | After this chapter |
| --- | --- |
| `vertebra.framework.security.*` | Same names from package `security/__init__.py`, minus PA-06 and PA-07 removals. |
| `vertebra.framework.params.*` | Same names from package `params/__init__.py`. |
| `vertebra.framework.queues.base.{QueueConfig,QueueBackendSettings,TaskRetryPolicy,TaskEnvelope,DeadLetterEntry,CronSchedule}` | Still importable from `queues.base`. |
| `vertebra.framework.queues.base.{QueueService,MemoryQueueBackend}` | Move to `queues.service` and `queues.memory` in `t16`, which waits on PA-30. Package-level `vertebra.framework.queues` names keep working. |
| `RequestParams.extract_and_validate(request: Request, path_map=...)` | Takes the native `Request` (PA-04). |
| `RateLimitGuard(capacity, refill_rate, *, max_keys)` | Passes `max_keys` to the Rust `RateLimiter` (PA-07). |
| `SecurityPlugin.rate_limiter` | Returns `RateLimitGuard \| None` (PA-07). |

### 2.2 Chapter Keep List

These checks guard untrusted input or documented behavior and stay:

- `params.py::LayerParameters.__init__` type checks, `di/_registry.py::coerce_dependencies`, and `di/_registry.py::_validate_dependency_key`: user registration input.
- `_app.py::Vertebra.register` isinstance dispatch and `provide_session` duck typing: polymorphic public entry and third-party DB configs.
- `security.py::IapConfig.__post_init__`, `security.py::SecurityConfig.__post_init__`, `security.py::RequestPathAudience`, and `security.py::OidcInvokerGuard.__init__`: security config validation.
- JWT claim checks in `security.py::JWKSVerifier._decode_with_key`, `security.py::OidcInvokerGuard.verify_header`, and `security.py::_principal_from_claims`: untrusted token content.
- Emptiness checks on token and header strings in `JWTAuthGuard` and `JWKSVerifier`: untrusted header content.
- `isinstance(token, str)` in `JWTAuthGuard.verify_token` and `isinstance(header_value, str)` in `JWTAuthGuard.verify_header` and `JWKSVerifier.verify_header`: documented auth APIs that host extensions, agent, gRPC, and OAuth code call with values from foreign request objects.
- Both `except Exception` blocks in `di/_core.py::_safe_get_type_hints`: they evaluate user annotations, which can raise any exception type. `ch06-host-frameworks` keeps the same boundary in `litestar/fastpath.py::_compile_direct_signature_plan`.
- The 17 `isinstance` checks in `email/providers.py`: webhook and API JSON decode.
- `queues/_resp.py::_normalize_stream_fields`: RESP wire shapes.
- `except BaseException` teardown blocks in `di/_context.py`: cancellation-safe cleanup.
- `ensure_module(...)` and `with suppress(ImportError)` imports: optional extras.
- The SSR native-to-sidecar fallback in `ssr/__init__.py`: documented product behavior that logs.
- Reflection in `live.py`: field discovery on user classes.
- The `path` fallback in `_router.py::_compile_path_extractor`: requests built by `Request.from_parts` carry no matched `path_params`.
- Payload polymorphism in `procedures.py::_coerce_procedure_payload`: in-process callers pass bytes, mappings, or structs.

### 2.3 Non-Goals / Out-of-Scope

- Removing `__vertebra_bound_route__`, `__vertebra_app_hooks__`, or other dunders read by `server/_dispatch.py`, `server/_fastpath.py`, or host-framework fast paths.
- Merging the differing calls in `queues/redis.py` and `queues/valkey.py`: the Redis and Valkey clients take different argument shapes, so merging needs flags (R3 exception).
- Merging the sync and async bodies of `DIContext._build_kwargs_sync` and `_build_kwargs_async` beyond their shared non-I/O loops.
- Removing the frame walk or narrowing the `except` blocks in `di/_core.py::_safe_get_type_hints`: it resolves annotations on locally defined user types.
- `vr_cls` in `_exceptions.py` and `problem_details.py`: `ch01-server-runtime:t07` owns it under PA-01.
- Making the storage extra mandatory for SES signing (see 1.3).
- The `stores.py` Redis and Valkey twin: the scout did not confirm it as a duplicate; `t13` audits it.
- Test-tree layout under `src/py/tests/unit/framework/`; `ch11-tests-core` owns it.

### 2.4 Failure Modes / Invariants

- **Hot path:** If `make bench-check` regresses after `t01`, `t03`, `t04`, `t07`, or `t11`, revert the commit and mark the task `blocked` with the measurement.
- **Extra call frame:** A shared helper that adds a frame per request or per provider resolution stays inline, and the worksheet records it.
- **Import cycles:** Package splits keep type-only imports under `TYPE_CHECKING` and add no function-local imports.
- **Lazy exports:** `framework/__init__.py` lazy map entries for `vertebra.framework.security` and `vertebra.framework.params` keep resolving after the splits.
- **Cross-subsystem readers:** `RateLimitGuard` stays importable for `extensions/django/security.py` and `extensions/litestar/security/ratelimit.py`.
- **Test doubles:** A test that passed a `SimpleNamespace` request moves to `Request.from_parts`; no guard returns for a test.

## 3. Documentation & OKF Knowledge Plan

`[0/10 files documented]`

| Target | Task | Change |
| --- | --- | --- |
| `CHANGELOG.md` | `t19` | One entry for the `security/` and `params/` package splits. |
| `CHANGELOG.md` | `t07` to `t11`, `t16` | Each blocked task adds the entry for its own register row once approved. |
| `docs/reference/auth.md`, `docs/reference/framework.md` | `t19` | Confirm `:::` paths resolve through the package `__init__` files. |
| Knowledge sources naming `security.py` or `params.py` | `t19` | Point at the new package modules. |
| `docs/usage/framework-features.md`, `knowledge/domains/framework/subdomains.md` | `t10` | Remove `enable_iap`; show `iap=IapConfig(...)`. |
| `docs/reference/auth.md`, `knowledge/domains/framework/plugin-limitations.md` | `t11` | Remove `vertebra.framework.security.RateLimiter`. |
| `docs/usage/queues-and-realtime.md`, `knowledge/domains/data/postgres-limitations.md`, `knowledge/domains/framework/distributed-queues-and-email.md` | `t08` | Remove `executor=` and `*QueueExecutor`. |
| `docs/reference/queues.md`, `knowledge/domains/framework/distributed-queues-and-email.md` | `t16` | Point `MemoryQueueBackend` and `QueueService` at their new modules. |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R1 | `t01`, `t02`, `t03`, `t04`, `t07`, `t12`, `t13` |
| R2 | `t06`, `t09` |
| R3 | `t01`, `t03`, `t04`, `t05`, `t06` |
| R4 | `t02`, `t08`, `t10`, `t11` |
| R5 | `t17`, `t18` |
| R6 | `t14`, `t15`, `t16` |
| R9 | `t07`, `t08`, `t09`, `t10`, `t11`, `t16`, `t19` |
| PA-04 | `t07` |
| PA-05 | `t08` |
| PA-06 | `t10` |
| PA-07 | `t11` |
| PA-08 | `t09` |

## 5. Implementation Plan

Unblocked tasks run first on the current code, and blocked tasks run last on the post-split module paths [^root-spec].

- **Independent unblocked tasks:** `t01`, `t02`, `t03`, `t04`, `t05`, `t06`, `t12`, and `t13` touch disjoint files and are ready at start.
- **Splits:** `t14` follows `t03` and `t15` follows `t01`. Both carry PA-04, PA-06, and PA-07 names through unchanged.
- **Layout and docs:** `t17` follows `t02`, `t13`, `t14`, and `t15`. `t18` follows `t04`, `t05`, `t06`, `t12`, and `t13`. `t19` follows `t17` and `t18` and documents only unblocked work.
- **Blocked tail:** `t07` -> `t08` -> `t09` -> `t10` -> `t11` -> `t16` after `t19`. Every blocked task adds a `CHANGELOG.md` entry, and pairs of them share `test_app.py`, `queues/_sql.py`, the `security/` modules, and `test_email_providers.py`, so they run one per batch in this order.
- Later chapters may start once every unblocked task here is complete; the blocked tail does not hold them.

| Task | Title | Est. LOC | Depends On |
| --- | --- | --- | --- |
| `t01` | Collapse params extraction loops | 250 | — |
| `t02` | Typed route-layer record | 90 | — |
| `t03` | Security twins and precompute | 250 | — |
| `t04` | DI seed and kwarg sharing | 150 | — |
| `t05` | Table-driven backend and transport factories | 90 | — |
| `t06` | RESP queue adapters and narrowed suppress | 120 | — |
| `t12` | Audit auth and realtime modules | 250 | — |
| `t13` | Audit openapi, stores, vite, dev, htmx, inertia | 250 | — |
| `t14` | Split `security.py` into package | 2,000 | `t03` |
| `t15` | Split `params.py` into package | 1,500 | `t01` |
| `t17` | Layout reorder: top-level modules | 400 | `t02`, `t13`, `t14`, `t15` |
| `t18` | Layout reorder: subpackages | 400 | `t04`, `t05`, `t06`, `t12`, `t13` |
| `t19` | Docs, changelog, and knowledge paths | 60 | `t17`, `t18` |
| `t07` | Native `Request` readers (PA-04) | 350 | `t19` |
| `t08` | Remove queue executor path (PA-05) | 1,600 | `t07` |
| `t09` | Raise on corrupt payloads and SigV4 (PA-08) | 90 | `t08` |
| `t10` | Remove compat names (PA-06) | 120 | `t09` |
| `t11` | Native-only rate limiting (PA-07) | 220 | `t10` |
| `t16` | Split `queues/base.py` (PA-30) | 1,270 | `t11` |

### Logic Cuts

- [ ] t01 — Collapse `RequestParams` extraction loops and `extract_param_declaration` blocks (tasks/t01-params-extraction-loops.md)
- [ ] t02 — Replace dunder readback with a typed route-layer record (tasks/t02-route-layer-record.md)
- [ ] t03 — Share security twins and precompute per-request data (tasks/t03-security-twins-precompute.md)
- [ ] t04 — Share DI seed and kwarg code (tasks/t04-di-twins-hint-resolution.md)
- [ ] t05 — Make queue and email factories table-driven (tasks/t05-backend-transport-factories.md)
- [ ] t06 — Share RESP adapter members and narrow suppress blocks (tasks/t06-resp-queue-adapters.md)
- [ ] t12 — Audit and cut `auth/oauth.py`, `auth/passkeys.py`, `realtime_auth.py` (tasks/t12-audit-auth-realtime.md)
- [ ] t13 — Audit and cut `openapi.py`, `stores.py`, `vite.py`, `dev.py`, `htmx.py`, `inertia/` (tasks/t13-audit-web-modules.md)

### Splits, Layout, and Docs

- [ ] t14 — Split `security.py` into package `security/` (tasks/t14-split-security-package.md)
- [ ] t15 — Split `params.py` into package `params/` (tasks/t15-split-params-package.md)
- [ ] t17 — Reorder top-level framework modules and trim docstrings (tasks/t17-layout-top-level.md)
- [ ] t18 — Reorder framework subpackages and trim docstrings (tasks/t18-layout-subpackages.md)
- [ ] t19 — Update docs, changelog, and knowledge paths for chapter 2 (tasks/t19-docs-changelog.md)

### Owner-Gated Public Changes

- [ ] t07 — Type request readers to native `Request` (PA-04) (tasks/t07-native-request-readers.md)
- [ ] t08 — Remove the SQL queue executor path (PA-05) (tasks/t08-remove-queue-executor.md)
- [ ] t09 — Raise on corrupt queue payloads and SigV4 failures (PA-08) (tasks/t09-raise-payload-sigv4.md)
- [ ] t10 — Remove `enable_iap`, `refill_rate_per_sec`, `EmailService.send`, `Native*` aliases (PA-06) (tasks/t10-remove-compat-names.md)
- [ ] t11 — Keep only the native rate limiter (PA-07) (tasks/t11-native-rate-limiting.md)
- [ ] t16 — Split `queues/base.py` into `base.py`, `memory.py`, `service.py` (PA-30) (tasks/t16-split-queues-base.md)

### Fast Chapter Gate (`< 60s`)

```bash
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_router_di.py src/py/tests/unit/framework/test_security.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_provider.py src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_email_providers.py -q --tb=short
```

Hot-path tasks also run `make bench-micro` before and after their change. Full Mypy and Pyright run at `/flow:finish`.

## 6. Current State & Remaining Plan Snapshot

All 19 tasks are planned and none has started. Thirteen tasks are unblocked and run first, ending with `t19`. Six tasks are blocked and run last: `t07` to `t11` on rows PA-04 to PA-08, and `t16` on PA-30. Execution starts with `t01` once the unblocked tasks of `ch01-server-runtime` are complete.

Provenance: [^product-guidelines], [^workflow], [^queues-base].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification, requirements R1-R9, and Owner Approval Register.
[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
[^product-guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Fast Chapter Gate and Makefile targets.
[^native-stub]: `src/py/vertebra/_vertebra.pyi` — Native Request, Headers, JWTGuard, and RateLimiter stubs.
[^security-module]: `src/py/vertebra/framework/security.py` — Guards, CSRF, rate limiting, JWT, JWKS, and SecurityPlugin.
[^params-module]: `src/py/vertebra/framework/params.py` — Parameter markers, declarations, and request extraction.
[^queues-base]: `src/py/vertebra/framework/queues/base.py` — Queue structs, memory backend, and QueueService.
