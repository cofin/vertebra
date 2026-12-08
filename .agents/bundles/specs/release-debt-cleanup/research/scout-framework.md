---
type: Research
title: "Cleanup Scout: Framework Package"
description: "Read-only scout audit of Framework Package for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: Framework Package

## Framework scope audit: `src/py/vertebra/framework/`

Wrapped up early on the coordinator's instruction; everything below uses only evidence already gathered.

### 1. Scope stats
54 files, 28,205 LOC. Largest: `security.py` 2040, `params.py` 1587, `_app.py` 1402, `queues/base.py` 1272, `di/_context.py` 1210.

Grep counts: `isinstance(` 362, 3-arg `getattr` 123, `callable(` 45, `hasattr(` 31, `cast(` 38, `Any` 877, `except Exception` 30, `except BaseException` 6, `suppress(` 23, runtime `assert` 29, `raise ValueError` 142, `raise TypeError` 12, module-level `def _` 152, legacy/compat/fallback words 47.

Already clean: 0 inline `#` comments, 0 `noqa`/`type: ignore`, 0 phase/task/ticket labels, 1 true function-local import (`email/ses.py:26`).

**Not audited** (counted in the totals, never opened): `auth/oauth.py`, `auth/passkeys.py`, `realtime_auth.py`, `openapi.py`, bodies of `stores.py`, `vite.py`, `dev.py`, `htmx.py`. Dead-symbol proof was only sampled, not exhaustive.

### 2. Findings

| # | cat | pattern | count | representative sites | class | est. net LOC |
|---|---|---|---|---|---|---|
| 1 | over-check, **per-request** | Native `Request` typed `Any` and probed with `getattr`/`hasattr`/`callable`; three parallel copies of header/body/content-type readers | ~45 sites | `params.py:749,764-766,793,875,1456-1587`; `procedures.py:1071-1083,1096-1100,1114`; `_app.py:1317-1338` (param is typed `Request`); `_router.py:893,903`; `security.py:2020-2030` (`raw_path` is `bytes` per `_vertebra.pyi:310`) | behavior_change: duck request doubles stop working (`test_params.py:85-103` uses `SimpleNamespace`; `call_procedure(request=Any)`) | -150 |
| 2 | over-check | `_refresh_bound_route_metadata` reads back six `__vertebra_route_*__` attrs that `add_route` set, each with `getattr` + `isinstance` + fallback | 6 attrs, 12 guards | `_app.py:609-614` (set), `_app.py:825-848` (read) | equivalent | -25 |
| 3 | over-check, per-request | `isinstance(x, str)` on `str`-typed args; JWKS cache validity checked 3x on cached path; `getattr(openapi_mod, "OpenAPIPlugin", None)` on own module; `req_ctx is not None` on non-optional | ~15 | `security.py:807,830,984,1028`; `security.py:924,929,1048`; `_app.py:236,329`; `procedures.py:961`; `di/_core.py:712-713` | equivalent for typed callers | -40 |
| 4 | dead path / test-only | SQL queue backends carry a second raw-SQL `_executor` implementation beside the native `_store`; 29 `assert self._executor is not None`. `git grep 'executor='` over `src/py/vertebra` and `docs`: 0 queue hits; only tests construct it | 3 backends | `queues/postgres.py:160,171,227,262`; `queues/oracle.py:204,238`; `queues/spanner.py:339,408`; `queues/_sql.py:313-320` | behavior_change: public `executor=` kwarg and `*QueueExecutor` Protocols removed | -700 src (rough, unmeasured) |
| 5 | indirection | if-ladder factories duplicated for `kind` and URL scheme, each branch a `cast` | 16 casts | `queues/base.py:1167-1218`; `email/base.py:266-289` | equivalent | -50 |
| 6 | duplication | Sync/async twins and copies: JWKS `verify_token`/`verify_token_sync`, `_fetch_jwks_*`, Bearer parsing x2, context providers x2, `_build_kwargs_*`, `_resolve_seed_param` vs `_resolve_seed_fast`, redis/valkey queue adapters | 7 pairs | `security.py:909-971,1066-1100,819-839 vs 973-993,1721-1755`; `di/_context.py:857,876-925,1108`; `queues/redis.py` vs `queues/valkey.py` | equivalent (DI pair is hot path, benchmark first) | -150 |
| 7 | legacy / compat | `enable_iap` (docstring says "legacy"); `_normalize_prefix = normalize_prefix` alias; `refill_rate_per_sec` duplicate kwarg and property; `EmailService.send` "for backward compatibility"; `NativeJWTGuard`/`NativeRateLimiter` import aliases (PY-07) | 5 | `security.py:401-402,1512-1520`; `_router.py:748`; `security.py:652,678`; `email/base.py:189`; `security.py:17-18` | behavior_change (public names; `enable_iap` is in `docs/usage/framework-features.md:67,131`) | -40 |
| 8 | swallowed errors | Native SigV4 failure hidden by `except Exception: pass`, then pure-Python re-implementation; corrupt queue payload becomes an empty-args `TaskEnvelope`; type-hint resolution walks 12 caller frames then `eval`s strings; blanket `suppress(Exception)` on wakeup publish and `xgroup_create` | 8 | `email/ses.py:110-126,137`; `queues/_sql.py:75-86`; `di/_core.py:1073-1101`; `queues/_resp.py:419,444,498` | behavior_change | -90 |
| 9 | double bookkeeping, per-request | `RateLimitGuard` calls the Rust limiter then re-simulates the bucket in a locked Python `OrderedDict`, only to serve `remaining()`/`reset_after()`; `git grep '\.remaining(\|\.reset_after('` in `src/py/vertebra`: 0 callers. A second pure-Python `RateLimiter` sits in the same file | 2 classes | `security.py:562-640,642-741` | behavior_change (needs Rust accessors or dropping two public methods) | -60 |
| 10 | hot-path waste | Exclude patterns re-normalized per request for every pattern; `list(getattr(jwk_set, "keys", ()))` per token; `_invoke_callable` wrapper at 5 sites | 3 | `security.py:1882-1897`; `security.py:1056`; `di/_context.py:1149` | equivalent | ~0 |
| 11 | readability | `extract_param_declaration` is 230 lines with 7 near-identical `ParamDeclaration(...)` blocks; `extract_and_validate` repeats one assign loop 6x | 2 | `params.py:971-1198`; `params.py:734-838` | equivalent | -110 |
| 12 | layout | Public symbol defined after a private top-level one | 24 of 54 files | `params.py:131→144`; `queues/base.py:85→102`; `security.py:1966→2033`; `auth/oauth.py:388→400`; `_app.py:69→123` | equivalent | 0 |
| 13 | docstrings | Property docstrings restating the name ("Return the ...") | 116 | `security.py:502,601,668-685,905,1242-1252` | equivalent | 0 |

### 3. File organization
- `security.py` → `security/{_principal.py, _config.py, csrf.py, rate_limit.py, jwt.py, oidc.py, plugin.py}`, re-exported from `security/__init__.py`.
- `params.py` → `params/{_markers.py, _layers.py, _declaration.py, _request.py}`; item 1's readers collapse into `_request.py`.
- `queues/base.py` → `base.py` (structs, Protocol), `memory.py`, `service.py`.
- `_app.py`: move `_is_plugin`, `_run_dynamic_plugin_init` (`:89-116`) below the class or onto it.
- Reorder the 24 files in item 12; module `_helpers` used by one class become private methods (`params.py` 22, `realtime_auth.py` 14, `auth/oauth.py` 12 — the last two by count only, not audited).

### 4. Keep list
- `LayerParameters.__init__` type checks (`params.py:366-390`), `coerce_dependencies` and `_validate_dependency_key` (`di/_registry.py:705-780`): user registration input.
- `App.register` isinstance dispatch and `provide_session` duck-typing (`_app.py:631-695`): polymorphic public entry, third-party DB configs.
- `IapConfig`/`SecurityConfig.__post_init__`, `RequestPathAudience`, `OidcInvokerGuard.__init__`: security config validation.
- JWT claim checks (`security.py:1158-1176,1272-1281`, `_principal_from_claims`): untrusted token content.
- `email/providers.py` 17 isinstance: webhook and API JSON decode.
- `_normalize_stream_fields` (`queues/_resp.py:140`): RESP wire shapes.
- `except BaseException` in `di/_context.py` teardown: cancellation-safe cleanup.
- `ensure_module(...)`, `with suppress(ImportError)`: optional extras.
- SSR native→sidecar fallback (`ssr/__init__.py:376-410`): documented product behavior, and it logs.
- `live.py` reflection: metaclass-style field discovery.

### 5. Proposed tasks
All check commands are prefixed with `uv run --no-sync pytest` and suffixed `-q --tb=short`; test paths are under `src/py/tests/unit/`.

1. **Narrow request readers to native `Request`** — `params.py`, `procedures.py`, `_app.py:1310-1345`, `_router.py:880-905`; ~350 LOC. Tests: `framework/test_params.py` (migrate doubles to `Request(...)`), `framework/test_router_di.py`, `server/test_dispatch_exceptions_and_guards.py`.
2. **Typed bound-route record replaces dunder readback** — `_app.py`; ~80 LOC. Dispatch still reads `__vertebra_bound_route__`, so keep that one. Test: `framework/test_app.py`.
3. **Security de-dup and precompute** (items 3, 6, 10) — `security.py`; ~250 LOC. Tests: `framework/test_security.py`, `framework/test_framework_subdomains.py`.
4. **Split `security.py` and `params.py` into packages** — move only, after tasks 1 and 3. Tests: same as 1 and 3, plus `framework/test_typing.py`.
5. **Remove queue `_executor` path** — `queues/{postgres,oracle,spanner,_sql}.py`; ~900 LOC plus `framework/queue_test_doubles.py`. Tests: `framework/test_queue_backends_and_channels.py`, `db/test_spanner_queue_and_cdc.py`.
6. **Table-driven backend and transport factories; merge redis/valkey adapters** — `queues/base.py`, `email/base.py`, `queues/{redis,valkey,_resp}.py`; ~200 LOC. Tests: `framework/test_queue_plugin.py`, `framework/test_email_providers.py`.
7. **Stop swallowing errors** (item 8) — `email/ses.py`, `queues/_sql.py`, `queues/_resp.py`, `di/_core.py`; ~150 LOC. Tests: `framework/test_email_providers.py`, `framework/test_di_provider.py`.
8. **Drop compat names** (item 7) and single rate limiter (item 9) — `security.py`, `_router.py`, `email/base.py`, docs. Test: `framework/test_security.py`.
9. **Collapse `extract_param_declaration` and `extract_and_validate` loops** — `params.py`; ~250 LOC. Test: `framework/test_params.py`.
10. **Layout reorder across the 24 files and trim restating docstrings** — mechanical. Check: `make lint`, then `framework/` whole directory.

### 6. Risks
- **Hot path**: tasks 1, 3, 9 and the DI twins touch per-request code; run `make bench-micro` before and after.
- **Owner sign-off needed**:
  - Task 5 removes public constructor kwargs and Protocols, and rewrites about 1.4K lines of test doubles.
  - Task 8 removes `enable_iap`, `refill_rate_per_sec`, `EmailService.send`, and possibly `RateLimitGuard.remaining`/`reset_after`.
  - Task 7 makes corrupt queue payloads and native SigV4 failures raise instead of degrading.
  - The `di/_core.py` frame-walk and `eval` fallback may be what makes locally defined annotation types resolve.
- **Cross-subsystem**: `__vertebra_*__` attrs are read by `server/_dispatch.py` (10), `server/_fastpath.py`, and the django/flask fastpaths. `RateLimitGuard` is used by `extensions/django/security.py:68` and `extensions/litestar/security/ratelimit.py:33`.
- **Rust parity**: item 9 needs `remaining`/`reset_after` on Rust `RateLimiter` (`_vertebra.pyi:754-762` exposes only `acquire`).
- **Package splits** must keep `vertebra.framework.security` and `.params` import paths and the lazy exports in `framework/__init__.py`.
- **Confidence**: high for cited lines (all read); LOC estimates are rough, item 4's figure is unmeasured, and the `stores.py` Redis/Valkey twin was not confirmed as a duplicate.
