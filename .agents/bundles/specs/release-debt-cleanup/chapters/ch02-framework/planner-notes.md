# Planner Notes: ch02-framework

## Files Written

- `chapters/ch02-framework/spec.md`
- `chapters/ch02-framework/tasks/t01-params-extraction-loops.md`
- `chapters/ch02-framework/tasks/t02-route-layer-record.md`
- `chapters/ch02-framework/tasks/t03-security-twins-precompute.md`
- `chapters/ch02-framework/tasks/t04-di-twins-hint-resolution.md`
- `chapters/ch02-framework/tasks/t05-backend-transport-factories.md`
- `chapters/ch02-framework/tasks/t06-resp-queue-adapters.md`
- `chapters/ch02-framework/tasks/t07-native-request-readers.md`
- `chapters/ch02-framework/tasks/t08-remove-queue-executor.md`
- `chapters/ch02-framework/tasks/t09-raise-payload-sigv4.md`
- `chapters/ch02-framework/tasks/t10-remove-compat-names.md`
- `chapters/ch02-framework/tasks/t11-native-rate-limiting.md`
- `chapters/ch02-framework/tasks/t13-audit-web-modules.md`
- `chapters/ch02-framework/tasks/t14-split-security-package.md`
- `chapters/ch02-framework/tasks/t15-split-params-package.md`
- `chapters/ch02-framework/tasks/t16-split-queues-base.md`
- `chapters/ch02-framework/tasks/t17-layout-top-level.md`
- `chapters/ch02-framework/tasks/t18-layout-subpackages.md`
- `chapters/ch02-framework/tasks/t19-docs-changelog.md`

## Task Summaries

- `t01` (pending, hot path): Fold `RequestParams.extract_and_validate` at source granularity (`_assign_map`), pre-unpack declaration tuples in `__init__`, skip `raw = {}` when `validation_struct is None`, use single-lookup `.get(..., _MISSING)`, and collapse `extract_param_declaration`.
- `t02` (pending): One typed route-layer record replaces five dunder readbacks; delete `_normalize_prefix` alias and `OpenAPIPlugin` getattr.
- `t03` (pending, hot path): Security: drop private `_parse_unverified_header` str check and cache re-check, keep public `verify_token`/`verify_header` str checks, share Bearer parsing, JWKS preludes, and context-provider reads, precompute exclude patterns.
- `t04` (pending, hot path): DI: lock-free `_CELL_READY` check in `_resolve_plan_sync`/`_resolve_plan_async` before acquiring `owner._lock`/`cell._cond` or allocating closures; precompute `ProviderPlan.has_params`; merge seed resolver with positional `parent, seeds`; keep kwarg loops inline if `di_guard_invoke` regresses.
- `t05` (pending): Table-driven `QueueService._build_backend` and `EmailService._build_transport`.
- `t06` (pending): Share identical Redis and Valkey adapter members; narrow wakeup publish and `xgroup_create` suppress blocks.
- `t13` (pending): Apply five concrete R1–R3 cuts across `stores.py`, `dev.py`, and `inertia/__init__.py` (`openapi.py`, `vite.py`, `htmx.py`, `auth/*`, `realtime_auth.py` are clean for R1–R4).
- `t07` (pending, PA-04 approved): Type request readers in `params.py`, `procedures.py`, `_app.py`, `_router.py`, `_exceptions.py`, and `problem_details.py` to native `Request` before `t15` splits `params.py`; drop `principal`/`security_context` probes; move tests to `Request.from_parts`.
- `t10` (pending, PA-06 approved): Remove `enable_iap`, `refill_rate_per_sec`, and `Native*` aliases in `security.py` before `t14` splits `security.py`; explicitly preserve `EmailService.send`.
- `t11` (pending, PA-07 approved, depends on `ch08-rust-runtime:t25`): Delete pure-Python `OrderedDict` + `threading.Lock` shadow bucket and pure-Python `RateLimiter` (plus Flask/Starlette exports and `extensions/fastapi/security.py:1` docstring reference) in `security.py`, while keeping `RateLimitGuard.remaining()` and `reset_after()` backed directly by native Rust `self._native.remaining(key)` and `self._native.reset_after(key, max(1, int(tokens)))`.
- `t08` (pending, PA-05 approved): Remove `executor=`, `*QueueExecutor`, every `_executor` branch, and executor test doubles; update two knowledge chapters and `CHANGELOG.md`.
- `t09` (pending, PA-08 approved): Corrupt queue payloads and native SigV4 failures raise.
- `t14` (pending): Pure move of cleaned `security.py` into package `security/` after `t11`.
- `t15` (pending): Pure move of cleaned `params.py` into package `params/` after `t07`; `build/codegen/_json_schema.py` switches to `params._markers`.
- `t16` (pending, PA-30 approved): Split `queues/base.py` into `base.py`, `memory.py`, `service.py` after `t05` and `t09` and before `t18`; switch importers, `docs/reference/queues.md`, knowledge, and `CHANGELOG.md`.
- `t17` (pending): Layout reorder and docstring trim for top-level modules, `security/`, and `params/`.
- `t18` (pending): Layout reorder and docstring trim for `queues/`, `email/`, `di/`, `auth/`, `ssr/`, `inertia/`, `realtime_auth.py`.
- `t19` (pending): `CHANGELOG.md` entry for `security/` and `params/` package splits, docs path checks, and knowledge sources moved to the new package paths.

## Root Spec Issues

- **Cross-chapter dependency on `ch08-rust-runtime:t25`:** `ch02-framework/spec.md` lists `ch08-rust-runtime` in `depends_on_chapters` because `t11` delegates `RateLimitGuard.remaining()` and `reset_after()` directly to native Rust `_vertebra.RateLimiter` methods added in `ch08-rust-runtime:t25`.
- **Cross-chapter edits under PA-06 and PA-07:** `t10` edits `extensions/litestar/security/ratelimit.py`. `t11` edits `extensions/flask/{__init__,security}.py`, `extensions/starlette/{__init__,security}.py`, and `extensions/fastapi/security.py:1`. `extensions/django/mail.py` is untouched because `EmailService.send` is kept.
- **Cross-chapter edits for moved paths:** `t16` switches `QueueService` imports in `server/lanes.py`, `server/worker.py`, and `src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py` to `queues.service`. `t19` points `JWKSVerifier` sources in `knowledge/domains/agent/embeddings-limitations.md`, `embeddings-and-vectors.md`, and `knowledge/domains/extensions/grpc.md` at `security/jwt.py`.

## Open Questions

- **SES signing without the storage extra:** `t09` keeps `_fallback_sigv4` for installs without `vertebra._storage` and only stops swallowing native failures. Making the storage extra mandatory for SES would remove that second SigV4 implementation, which would require a new register row.
- **Benchmark coverage:** `ch01-server-runtime:t20` adds `params_extract_invoke` and `di_guard_invoke`. They exercise params extraction, DI kwargs, and guards through a compiled handler, not `JWKSVerifier` or `SecurityPlugin._is_excluded_path` directly; `t03` relies on the chapter-end `make bench-check BASELINE=pre-cleanup` for those.
