---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch02-framework
parent_flow: release-debt-cleanup
title: "Framework Package"
description: "Remove over-checking, twin code, the test-only queue executor path, and compat names from src/py/vertebra/framework/, optimize params and DI hot paths, and split security.py, params.py, and queues/base.py."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-server-runtime
  - ch08-rust-runtime
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
current_task: null
last_verified_checkpoint: ac968dab
last_reviewed_commit: ac968dab
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:58:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T03:45:00Z" }
verified:
  - by: agent:flow-executor
    at: "2026-12-06T10:58:00Z"
    commit: ac968dab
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
    resource: src/py/vertebra/framework/security/__init__.py
    title: "Guards, CSRF, rate limiting, JWT, JWKS, and SecurityPlugin"
  - id: params-module
    resource: src/py/vertebra/framework/params/__init__.py
    title: "Parameter markers, declarations, and request extraction"
  - id: queues-base
    resource: src/py/vertebra/framework/queues/base.py
    title: "Queue structs, config, and backend protocols"
---

# Framework Package (`ch02-framework`)

<!-- truth: start -->
- Scope is `src/py/vertebra/framework/`: 54 files and 28,205 lines [^scout-framework].
- All register rows in this chapter (PA-04, PA-05, PA-06, PA-07, PA-08, PA-30) are approved; zero tasks are blocked or deferred [^root-spec].
- Request readers take the native `Request` from `vertebra._vertebra` (PA-04); `Request.from_parts` replaces `SimpleNamespace` doubles in tests [^native-stub].
- The queue `executor=` path, `*QueueExecutor` protocols, and their 1,408-line test doubles are removed under PA-05; corrupt queue payloads and native SigV4 failures raise under PA-08 [^root-spec].
- `SecurityConfig.enable_iap`, `RateLimitGuard.refill_rate_per_sec`, and `Native*` aliases are removed under PA-06; `EmailService.send` is preserved [^root-spec].
- `RateLimitGuard` deletes its pure-Python shadow bucket and pure-Python `RateLimiter` under PA-07 while keeping `remaining()` and `reset_after()` backed directly by native Rust methods added in `ch08-rust-runtime:t25` [^native-stub].
- `t07`, `t10`, and `t11` run before `t14` (`security/`) and `t15` (`params/`); `t16` splits `queues/base.py` into `base.py`, `memory.py`, and `service.py` under PA-30 before `t18` [^security-module] [^params-module] [^queues-base].
- Hot-path tasks (`t01`, `t03`, `t04`, `t07`, `t11`) compare `params_extract_invoke` and `di_guard_invoke` from `ch01-server-runtime:t20` before and after [^workflow].
- `__vertebra_bound_route__` and `__vertebra_app_hooks__` stay on wrapped handlers because `server/_dispatch.py` reads them.
<!-- truth: end -->

## 1. Specification, Context & Provenance

The framework package grew request readers that accept any object, a second queue implementation used only by tests, and sync and async copies of security and DI code. This chapter removes those paths, optimizes per-request params extraction and free-threaded DI resolution, and splits the three largest modules so a reader can follow each file top to bottom [^scout-framework] [^root-spec].

The chapter depends on `ch01-server-runtime` (for the micro-benchmark cases and dispatch split) and `ch08-rust-runtime` (specifically `ch08-rust-runtime:t25`, which adds native `remaining(key)` and `reset_after(key, tokens)` to `_vertebra.RateLimiter` for `t11`). `ch01-server-runtime:t07` removes `vr_cls` from `framework/_exceptions.py` and `framework/problem_details.py` under PA-01, and this chapter leaves that parameter to it.

### 1.1 Chapter Scope & Deliverables

- Source-granularity params extraction (`_assign_map`), pre-unpacked declaration tuples, conditional `raw` dict allocation, single-lookup map reads, and native `Request` typing across `params.py`, `procedures.py`, `_app.py`, `_router.py`, `_exceptions.py`, and `problem_details.py`.
- Lock-free `_CELL_READY` fast path in `DIContext._resolve_plan_sync`/`_resolve_plan_async`, precomputed `ProviderPlan.has_params`, and positional seed-resolver consolidation.
- One typed route-layer record replacing five dunder readbacks in `_app.py`.
- Security, DI, and RESP queue adapters with shared non-I/O code and precomputed per-request data.
- Table-driven backend and transport factories in `queues/base.py` and `email/base.py`.
- Removal of the SQL queue `_executor` path (PA-05), `enable_iap`/`refill_rate_per_sec`/`Native*` aliases (PA-06, preserving `EmailService.send`), pure-Python `RateLimiter` and shadow bucket (PA-07, preserving native-backed `remaining()` and `reset_after()`), and silent decode/SigV4 fallbacks (PA-08).
- Packages `security/` and `params/`, and modules `queues/memory.py` and `queues/service.py` (PA-30).
- Concrete R1–R3 cuts in `stores.py`, `dev.py`, and `inertia/__init__.py` (`t13`).
- Layout order and trimmed property docstrings across the package, then docs and knowledge path sync.

### 1.2 Code Analysis & Seam Summary

| Area | Seam | Finding |
| --- | --- | --- |
| Request extraction | `params.py::RequestParams.extract_and_validate`, `_lookup_header`, `_extract_raw_body_bytes` | Request typed `Any`, probed with `getattr`/`hasattr`; six repeated assign loops, unconditional `raw = {}`, two-lookup dict checks. |
| Procedure payloads | `procedures.py::_coerce_procedure_payload`, `_lookup_request_content_type`, `_build_proc_request_seeds` | Third copy of header and body readers; `request.principal` probes that native `Request` never has. |
| RPC mount | `_app.py::Vertebra._register_procedure_and_mount` | `hasattr` probes on a parameter already typed `Request`. |
| Route metadata | `_app.py::Vertebra._refresh_bound_route_metadata` | Reads back five dunder attributes that `add_route` just set. |
| Security | `security.py::JWKSVerifier`, `JWTAuthGuard`, `SecurityPlugin` | Sync and async twins, repeated Bearer parsing, per-request pattern normalization. |
| Rate limiting | `security.py::RateLimitGuard`, `RateLimiter` | Python `OrderedDict` + `threading.Lock` shadow bucket beside Rust limiter; `max_keys` never reaches Rust; native `remaining`/`reset_after` added in `ch08:t25`. |
| DI | `di/_context.py::_resolve_plan_sync`, `_resolve_plan_async`, `_build_kwargs_sync`, `_resolve_seed_fast` | Lock acquired before checking `_CELL_READY`; twin seed resolvers and kwarg builders; missing `ProviderPlan.has_params`. |
| Queues | `queues/{postgres,oracle,spanner}.py`, `queues/_sql.py::decode_entry_envelope` | Raw-SQL `_executor` path with no production caller; corrupt payloads become empty envelopes. |
| Factories | `queues/base.py::QueueService._build_backend`, `email/base.py::EmailService._build_transport` | If-ladders with one `cast` per branch, duplicated for kind and URL scheme. |
| Email signing | `email/ses.py::SESEmailTransport` | Native SigV4 failure is swallowed, then a Python re-implementation signs. |
| Web modules | `stores.py`, `dev.py`, `inertia/__init__.py` | `Any` driver typing + redundant `hasattr`, broad `except` covering `await send`, duplicated version-conflict/JSON helpers; `openapi.py`, `vite.py`, `htmx.py`, `auth/*`, and `realtime_auth.py` are clean for R1–R4. |

### 1.3 Open Decisions

| Topic | Options |
| --- | --- |
| SES signing without `vertebra._storage` | `(Recommended)` Keep `_fallback_sigv4` for installs without the storage extra, and raise on native failure (PA-08). Alternative: make the storage extra mandatory for SES, which needs a new register row. |

## 2. Requirements, Concrete Contracts & Architecture

This chapter applies R1 to R6 and R9 from the root spec to `src/py/vertebra/framework/` [^root-spec].

- **R1:** Request readers take `Request`. Internal `isinstance`, `getattr` with default, and `callable` checks on Vertebra types are deleted.
- **R2:** `except Exception` around Vertebra code in `email/ses.py`, `queues/_sql.py`, `queues/_resp.py`, and `dev.py` is narrowed or removed.
- **R3:** Params extraction (at source granularity), JWKS, Bearer parsing, context providers, DI seeds, inertia middleware helpers, and factory ladders each have one implementation.
- **R4:** The queue `_executor` path, pure-Python `RateLimiter`, and approved PA-06 compat names are deleted.
- **R5:** Every module follows the layout pattern [^layout-pattern].
- **R6:** `security.py`, `params.py`, and `queues/base.py` split along the scout seams after their PA removals land.
- **R9:** Docs, `CHANGELOG.md`, and knowledge chapters change with each removed or moved name.

### 2.1 Public Surface Contract

| Name | After this chapter |
| --- | --- |
| `vertebra.framework.security.*` | Same names from package `security/__init__.py`, minus PA-06 (`enable_iap`, `refill_rate_per_sec`, `Native*`) and PA-07 (pure-Python `RateLimiter`) removals. |
| `vertebra.framework.params.*` | Same names from package `params/__init__.py`. |
| `vertebra.framework.email.base.EmailService.send` | Preserved unchanged (live docs and Django mail caller). |
| `vertebra.framework.queues.base.{QueueConfig,QueueBackendSettings,TaskRetryPolicy,TaskEnvelope,DeadLetterEntry,CronSchedule}` | Still importable from `queues.base`. |
| `vertebra.framework.queues.base.{QueueService,MemoryQueueBackend}` | Move to `queues.service` and `queues.memory` in `t16` (PA-30). Package-level `vertebra.framework.queues` names keep working. |
| `RequestParams.extract_and_validate(request: Request, path_map=...)` | Takes the native `Request` (PA-04). |
| `RateLimitGuard(capacity, refill_rate, *, max_keys)` | Passes `max_keys` to Rust `_vertebra.RateLimiter`; `allow`, `remaining`, and `reset_after` delegate directly to `self._native` (PA-07 + `ch08-rust-runtime:t25`). |
| `SecurityPlugin.rate_limiter` | Returns `RateLimitGuard \| None` (PA-07). |

### 2.2 Chapter Keep List

These checks guard untrusted input or documented behavior and stay:

- `EmailService.send`: preserved public API used by `docs/usage/queues-and-realtime.md:371` and `extensions/django/mail.py:371`.
- `RateLimitGuard.remaining()` and `RateLimitGuard.reset_after()`: preserved public methods backed by native Rust `_vertebra.RateLimiter` from `ch08-rust-runtime:t25`.
- `params.py::LayerParameters.__init__` type checks, `di/_registry.py::coerce_dependencies`, and `di/_registry.py::_validate_dependency_key`: user registration input.
- `_app.py::Vertebra.register` isinstance dispatch and `provide_session` duck typing: polymorphic public entry and third-party DB configs.
- `security.py::IapConfig.__post_init__`, `SecurityConfig.__post_init__`, `RequestPathAudience`, and `OidcInvokerGuard.__init__`: security config validation.
- JWT claim checks in `security.py::JWKSVerifier._decode_with_key`, `OidcInvokerGuard.verify_header`, and `_principal_from_claims`: untrusted token content.
- Emptiness checks on token and header strings in `JWTAuthGuard` and `JWKSVerifier`: untrusted header content.
- `isinstance(token, str)` in `JWTAuthGuard.verify_token` and `isinstance(header_value, str)` in `JWTAuthGuard.verify_header` and `JWKSVerifier.verify_header`: documented auth APIs that host extensions, agent, gRPC, and OAuth code call with values from foreign request objects.
- Both `except Exception` blocks in `di/_core.py::_safe_get_type_hints`: they evaluate user annotations, which can raise any exception type. `ch06-host-frameworks` keeps the same boundary in `litestar/fastpath.py::_compile_direct_signature_plan`.
- The 17 `isinstance` checks in `email/providers.py`: webhook and API JSON decode.
- `queues/_resp.py::_normalize_stream_fields`: RESP wire shapes.
- `except BaseException` teardown blocks in `di/_context.py`: cancellation-safe cleanup.
- `ensure_module(...)` and `with suppress(ImportError)` imports: optional extras.
- The SSR native-to-sidecar fallback in `ssr/__init__.py`: documented product behavior that logs.
- Reflection in `live.py`, `openapi.py`, and external manifest handling in `vite.py` / `htmx.py`.
- The `path` fallback in `_router.py::_compile_path_extractor`: requests built by `Request.from_parts` carry no matched `path_params`.
- Payload polymorphism in `procedures.py::_coerce_procedure_payload`: in-process callers pass bytes, mappings, or structs.

### 2.3 Non-Goals / Out-of-Scope

- Removing `__vertebra_bound_route__`, `__vertebra_app_hooks__`, or other dunders read by `server/_dispatch.py`, `server/_fastpath.py`, or host-framework fast paths.
- Merging the differing calls in `queues/redis.py` and `queues/valkey.py`: the Redis and Valkey clients take different argument shapes, so merging needs flags (R3 exception).
- Merging the sync and async bodies of `DIContext._build_kwargs_sync` and `_build_kwargs_async` beyond their shared non-I/O loops (and keep inline if `di_guard_invoke` regresses).
- Removing the frame walk or narrowing the `except` blocks in `di/_core.py::_safe_get_type_hints`: it resolves annotations on locally defined user types.
- `vr_cls` in `_exceptions.py` and `problem_details.py`: `ch01-server-runtime:t07` owns it under PA-01.
- Making the storage extra mandatory for SES signing (see 1.3).
- R1–R4 edits in `auth/oauth.py`, `auth/passkeys.py`, `realtime_auth.py`, `openapi.py`, `vite.py`, and `htmx.py` (audited clean; layout moves live in `t17` and `t18`).
- Test-tree layout under `src/py/tests/unit/framework/`; `ch11-tests-core` owns it.

### 2.4 Failure Modes / Invariants

- **Hot path:** If `make bench-check BASELINE=pre-cleanup` regresses after `t01`, `t03`, `t04`, `t07`, or `t11`, revert the commit and mark the task `blocked` with the measurement.
- **No per-param call frames:** Fold `params.py` extraction at source granularity (`_assign_map`), never per-parameter `_assign(...)`; pass `parent, seeds` positionally in DI seed resolution; keep DI kwarg loops inline if `di_guard_invoke` regresses.
- **Import cycles:** Package splits keep type-only imports under `TYPE_CHECKING` and add no function-local imports.
- **Lazy exports:** `framework/__init__.py` lazy map entries for `vertebra.framework.security` and `vertebra.framework.params` keep resolving after the splits.
- **Cross-subsystem readers:** `RateLimitGuard` stays importable for `extensions/django/security.py` and `extensions/litestar/security/ratelimit.py`.
- **Test doubles:** A test that passed a `SimpleNamespace` request moves to `Request.from_parts`; no guard returns for a test.

## 3. Documentation & OKF Knowledge Plan

`[10/10 files documented]`

| Target | Task | Change |
| --- | --- | --- |
| `CHANGELOG.md` | `t07`–`t11`, `t16`, `t19` | Entries for PA-04 to PA-08, PA-30, and the `security/` + `params/` package splits. |
| `docs/usage/framework-features.md`, `knowledge/domains/framework/subdomains.md` | `t10` | Remove `enable_iap`; show `iap=IapConfig(...)`. |
| `docs/reference/auth.md`, `knowledge/domains/framework/plugin-limitations.md` | `t11` | Remove pure-Python `vertebra.framework.security.RateLimiter`; document native-backed `RateLimitGuard`. |
| `knowledge/domains/data/postgres-limitations.md`, `knowledge/domains/framework/distributed-queues-and-email.md` | `t08` | Remove `executor=` and `*QueueExecutor`. |
| `docs/reference/queues.md`, `knowledge/domains/framework/distributed-queues-and-email.md` | `t16` | Point `MemoryQueueBackend` and `QueueService` at `queues/memory.py` and `queues/service.py`. |
| `docs/reference/auth.md`, `docs/reference/framework.md` | `t19` | Confirm `:::` paths resolve through `security/__init__.py` and `params/__init__.py`. |
| Knowledge sources naming `security.py` or `params.py` | `t19` | Point at the new package modules. |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R1 | `t01`, `t02`, `t03`, `t04`, `t07`, `t13` |
| R2 | `t06`, `t09`, `t13` |
| R3 | `t01`, `t03`, `t04`, `t05`, `t06`, `t13` |
| R4 | `t02`, `t08`, `t10`, `t11` |
| R5 | `t17`, `t18` |
| R6 | `t14`, `t15`, `t16` |
| R9 | `t07`, `t08`, `t09`, `t10`, `t11`, `t16`, `t19` |
| PA-04 | `t07` |
| PA-05 | `t08` |
| PA-06 | `t10` |
| PA-07 | `t11` |
| PA-08 | `t09` |
| PA-30 | `t16` |

## 5. Implementation Plan

All PA rows are approved, so PA cuts (`t07`, `t10`, `t11`, `t08`, `t09`) run directly before the `security/`, `params/`, and `queues/base.py` splits (`t14`, `t15`, `t16`), followed by layout reorder (`t17`, `t18`) and final docs/knowledge path updates (`t19`) [^root-spec]. Every shared file (`CHANGELOG.md`, `security.py`, `params.py`, `test_app.py`, `test_queue_backends_and_channels.py`, `queues/_sql.py`, `queues/base.py`) is strictly ordered by `depends_on`.

- **Independent starting tasks:** `t01`, `t02`, `t03`, `t04`, `t05`, `t06`, and `t13` touch disjoint files.
- **PA chain (before splits):** `t07` (after `t01`, `t02`) -> `t10` (also after `t03`) -> `t11` (requires `ch08-rust-runtime:t25`) -> `t08` (also after `t06`) -> `t09`.
- **Package/module splits:** `t15` (after `t07`), `t14` (after `t11`), and `t16` (after `t05`, `t09`).
- **Layout and docs:** `t17` (after `t13`, `t14`, `t15`) and `t18` (after `t04`, `t13`, `t16`) run in parallel on disjoint files, then `t19` (after `t17`, `t18`).

| Task | Title | Est. LOC | Depends On |
| --- | --- | --- | --- |
| `t01` | Collapse params extraction loops and optimize lookup | 260 | — |
| `t02` | Typed route-layer record | 90 | — |
| `t03` | Security twins and precompute | 250 | — |
| `t04` | DI seed/kwarg sharing and lock-free cell fast path | 180 | — |
| `t05` | Table-driven backend and transport factories | 90 | — |
| `t06` | RESP queue adapters and narrowed suppress | 120 | — |
| `t13` | Cut R1–R3 sites in `stores.py`, `dev.py`, `inertia/__init__.py` | 140 | — |
| `t07` | Native `Request` readers (PA-04) | 350 | `t01`, `t02` |
| `t10` | Remove `enable_iap`, `refill_rate_per_sec`, `Native*` aliases (PA-06) | 95 | `t03`, `t07` |
| `t11` | Native-only rate limiting with native `remaining`/`reset_after` (PA-07) | 220 | `t10` |
| `t08` | Remove queue executor path (PA-05) | 1,600 | `t06`, `t11` |
| `t09` | Raise on corrupt payloads and SigV4 (PA-08) | 90 | `t08` |
| `t14` | Split `security.py` into package `security/` | 1,800 | `t11` |
| `t15` | Split `params.py` into package `params/` | 1,400 | `t07` |
| `t16` | Split `queues/base.py` into `base`, `memory`, `service` (PA-30) | 1,270 | `t05`, `t09` |
| `t17` | Layout reorder: top-level modules, `security/`, `params/` | 400 | `t13`, `t14`, `t15` |
| `t18` | Layout reorder: subpackages | 400 | `t04`, `t13`, `t16` |
| `t19` | Docs, changelog, and knowledge paths | 60 | `t17`, `t18` |

### Logic Cuts & Approved Public Changes

- [x] [5dff50d5] ch02-framework:t01 — Collapse params extraction loops and optimize request param lookup (tasks/t01-params-extraction-loops.md)
- [x] [8db602d5] ch02-framework:t02 — Replace dunder readback with a typed route-layer record (tasks/t02-route-layer-record.md)
- [x] [04d70ecb] ch02-framework:t03 — Share security twins and precompute per-request data (tasks/t03-security-twins-precompute.md)
- [x] [d948255f] ch02-framework:t04 — Share DI seed/kwarg code and add lock-free cell fast path (tasks/t04-di-twins-hint-resolution.md)
- [x] [2b11bf1c] ch02-framework:t05 — Make queue and email factories table-driven (tasks/t05-backend-transport-factories.md)
- [x] [8c4aab91] ch02-framework:t06 — Share RESP adapter members and narrow suppress blocks (tasks/t06-resp-queue-adapters.md)
- [x] [09b847c5] ch02-framework:t13 — Cut R1, R2, and R3 sites in stores, dev, and inertia (tasks/t13-audit-web-modules.md)
- [x] [9dc90a5a] ch02-framework:t07 — Type request readers to native Request (PA-04) (tasks/t07-native-request-readers.md)
- [x] [8286dbdd] ch02-framework:t10 — Remove enable_iap, refill_rate_per_sec, and Native aliases (PA-06) (tasks/t10-remove-compat-names.md)
- [x] [9105c898] ch02-framework:t11 — Keep only the native rate limiter with native remaining/reset_after (PA-07) (tasks/t11-native-rate-limiting.md)
- [x] [5f2b1ed8] ch02-framework:t08 — Remove the SQL queue executor path (PA-05) (tasks/t08-remove-queue-executor.md)
- [x] [a3b57741] ch02-framework:t09 — Raise on corrupt queue payloads and SigV4 failures (PA-08) (tasks/t09-raise-payload-sigv4.md)

### Splits, Layout, and Docs

- [x] [f8fcdac8] ch02-framework:t14 — Split security.py into package security/ (tasks/t14-split-security-package.md)
- [x] [86e200b6] ch02-framework:t15 — Split params.py into package params/ (tasks/t15-split-params-package.md)
- [x] [a84669c6] ch02-framework:t16 — Split queues/base.py into base, memory, and service modules (PA-30) (tasks/t16-split-queues-base.md)
- [x] [d46258ea] ch02-framework:t17 — Reorder top-level framework modules and trim docstrings (tasks/t17-layout-top-level.md)
- [x] [b9e73c65] ch02-framework:t18 — Reorder framework subpackages and trim docstrings (tasks/t18-layout-subpackages.md)
- [x] [e1595a6b] ch02-framework:t19 — Update docs, changelog, and knowledge paths for chapter 2 (tasks/t19-docs-changelog.md)

### Fast Chapter Gate (`< 60s`)

```bash
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_router_di.py src/py/tests/unit/framework/test_security.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_provider.py src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_email_providers.py -q --tb=short
```

Hot-path tasks also run `make bench-micro` before and after their change. Full Mypy and Pyright run at `/flow:finish`.

## 6. Current State & Remaining Plan Snapshot

All 18 tasks in `ch02-framework` are `completed` and reviewed at `ac968dab`. `ruff`, `mypy` (68 files), `pyright`, full framework/caller pytest (`1,833 passed, 1 skipped`), `baseline check --baseline pre-cleanup`, and dual independent reviews pass.

Provenance: [^product-guidelines], [^workflow], [^queues-base].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification, requirements R1-R9, and Owner Approval Register.
[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
[^product-guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Fast Chapter Gate and Makefile targets.
[^native-stub]: `src/py/vertebra/_vertebra.pyi` — Native Request, Headers, JWTGuard, and RateLimiter stubs.
[^security-module]: `src/py/vertebra/framework/security/__init__.py` — Guards, CSRF, rate limiting, JWT, JWKS, and SecurityPlugin.
[^params-module]: `src/py/vertebra/framework/params/__init__.py` — Parameter markers, declarations, and request extraction.
[^queues-base]: `src/py/vertebra/framework/queues/base.py` — Queue structs, config, and backend protocols.
