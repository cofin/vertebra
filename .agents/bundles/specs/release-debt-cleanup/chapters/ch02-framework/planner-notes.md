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
- `chapters/ch02-framework/tasks/t12-audit-auth-realtime.md`
- `chapters/ch02-framework/tasks/t13-audit-web-modules.md`
- `chapters/ch02-framework/tasks/t14-split-security-package.md`
- `chapters/ch02-framework/tasks/t15-split-params-package.md`
- `chapters/ch02-framework/tasks/t16-split-queues-base.md`
- `chapters/ch02-framework/tasks/t17-layout-top-level.md`
- `chapters/ch02-framework/tasks/t18-layout-subpackages.md`
- `chapters/ch02-framework/tasks/t19-docs-changelog.md`

## Task Summaries

- `t01` — Collapse the six assign loops in `RequestParams.extract_and_validate` and the seven `ParamDeclaration` blocks (equivalent, hot path).
- `t02` — One typed route-layer record replaces five dunder readbacks; delete the `_normalize_prefix` alias and the `OpenAPIPlugin` getattr.
- `t03` — Security: drop the private `_parse_unverified_header` str check and the cache re-check, keep the public `verify_token` and `verify_header` str checks, share Bearer parsing, JWKS preludes, and context-provider reads, precompute exclude patterns (hot path).
- `t04` — DI: one seed resolver, shared kwarg loops, inline `_invoke_callable` if not slower; `_safe_get_type_hints` stays as a user-annotation boundary (hot path).
- `t05` — Table-driven `QueueService._build_backend` and `EmailService._build_transport`.
- `t06` — Share identical Redis and Valkey adapter members; narrow the wakeup publish and `xgroup_create` suppress blocks.
- `t07` — Blocked on PA-04, runs after `t19`: type request readers in `params/_request.py`, `procedures.py`, `_app.py`, `_router.py`, `_exceptions.py`, and `problem_details.py` to native `Request`; drop `principal` and `security_context` probes; tests move to `Request.from_parts`; adds its changelog entry. `vr_cls` stays with `ch01-server-runtime:t07`.
- `t08` — Blocked on PA-05, after `t07`: remove `executor=`, `*QueueExecutor`, every `_executor` branch, and executor test doubles; update `queues-and-realtime.md`, two knowledge chapters, and the changelog.
- `t09` — Blocked on PA-08, after `t08`: corrupt queue payloads and native SigV4 failures raise; adds its changelog entry.
- `t10` — Blocked on PA-06, after `t09`: remove `enable_iap`, `refill_rate_per_sec`, `EmailService.send`, `Native*` aliases at their `security/` paths; updates `subdomains.md` and the changelog.
- `t11` — Blocked on PA-07, after `t10`: native-only `RateLimitGuard` with `max_keys` in `security/rate_limit.py`; delete Python `RateLimiter`; `SecurityPlugin` builds on the guard; updates `plugin-limitations.md` and the changelog.
- `t12` — Audit and cut `auth/oauth.py`, `auth/passkeys.py`, `realtime_auth.py` (equivalent only).
- `t13` — Audit and cut `openapi.py`, `stores.py`, `vite.py`, `dev.py`, `htmx.py`, `inertia/__init__.py` (equivalent only).
- `t14` — Pure move of `security.py` into package `security/`, after `t03`; PA-06 and PA-07 names move unchanged.
- `t15` — Pure move of `params.py` into package `params/`, after `t01`; PA-04 request probes move unchanged; `build/codegen/_json_schema.py` switches to `params._markers` for its private imports.
- `t16` — Blocked on PA-30, last in the chapter after `t11`: split `queues/base.py` into `base.py`, `memory.py`, `service.py`; switch importers, `docs/reference/queues.md`, knowledge, and the changelog.
- `t17` — Layout reorder and docstring trim for top-level modules and the new packages.
- `t18` — Layout reorder and docstring trim for `queues/`, `email/`, `di/`, `auth/`, `ssr/`, `inertia/`, `realtime_auth.py`.
- `t19` — `CHANGELOG.md` entry for the `security/` and `params/` splits, docs path checks, and knowledge sources moved to the new package paths. Covers no blocked work.

## Root Spec Issues

- **Cross-chapter edits under PA-06 and PA-07:** `t10` edits `extensions/django/mail.py` and `extensions/litestar/security/ratelimit.py`. `t11` edits `extensions/flask/{__init__,security}.py` and `extensions/starlette/{__init__,security}.py`. The root ordering table assigns these to ch02.
- **Cross-chapter edits for moved paths:** `t16` switches `QueueService` imports in `server/lanes.py`, `server/worker.py`, and `src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py` to `queues.service`. `t19` points `JWKSVerifier` sources in `knowledge/domains/agent/embeddings-limitations.md`, `embeddings-and-vectors.md`, and `knowledge/domains/extensions/grpc.md` at `security/jwt.py`. Both edit those files only for the moved path.
- **PA-07 behavior note:** keys beyond `max_keys` follow the Rust limiter's eviction instead of the shared overflow bucket. `RateLimitGuard` today never passes `max_keys` to the Rust limiter.

## Open Questions

- **SES signing without the storage extra:** `t09` keeps `_fallback_sigv4` for installs without `vertebra._storage` and only stops swallowing native failures. Making the storage extra mandatory for SES would remove that second SigV4 implementation, but it needs a new register row.
- **Deferred dependencies:** chapter rule: a `deferred` dependency counts as satisfied. Without that rule, a declined PA row stalls the rest of the blocked tail after it. The root spec could state the rule for every chapter.
- **Benchmark coverage:** `ch01-server-runtime:t20` adds `params_extract_invoke` and `di_guard_invoke`. They exercise params extraction, DI kwargs, and guards through a compiled handler, not `JWKSVerifier` or `SecurityPlugin._is_excluded_path` directly; `t03` relies on the chapter-end `make bench-check` for those.
