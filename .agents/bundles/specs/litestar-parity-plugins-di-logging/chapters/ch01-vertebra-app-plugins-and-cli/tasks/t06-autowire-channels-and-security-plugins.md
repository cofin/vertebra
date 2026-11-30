---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t06"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Implement AutowirePlugin, ChannelsPlugin, and SecurityPlugin"
description: "Add AutowirePlugin, ChannelsPlugin, and SecurityPlugin implementing InitPlugin on AppConfig across autowire.py, channels.py, and security.py, and update test_framework_subdomains.py."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "src/py/vertebra/framework/autowire.py:1-100"
  - "src/py/vertebra/framework/channels.py:1-157"
  - "src/py/vertebra/framework/security.py:25-60"
  - "src/py/vertebra/framework/security.py:150-265"
  - "src/py/tests/unit/framework/test_framework_subdomains.py:1-80"
files:
  - src/py/vertebra/framework/autowire.py
  - src/py/vertebra/framework/channels.py
  - src/py/vertebra/framework/security.py
tests:
  - src/py/tests/unit/framework/test_framework_subdomains.py
estimated_loc: 205
plan_revision: 2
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
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Litestar Parity Research Dossier"
tags:
  - plugins
  - autowire
  - channels
  - security
  - framework
commit: 713518f2
---

# t06: Implement AutowirePlugin, ChannelsPlugin, and SecurityPlugin

## Objective & Scope Boundary

Wrap Vertebra's autowire loader, channels backend, and security primitives in first-party `InitPlugin` classes (`AutowirePlugin`, `ChannelsPlugin`, `SecurityPlugin`) so applications enable them declaratively via `Vertebra(plugins=[...])`. Migrate `test_framework_subdomains.py` from `App` to `Vertebra` with plugin coverage.

Out of scope: changing `AutowireLoader.scan`, `create_channels_backend`, or `Guard`/`CsrfMiddleware`/`RateLimiter` core logic.

## Bounded Read Manifest

- `src/py/vertebra/framework/autowire.py:1-100` (`AutowireConfig`, `AutowireLoader`)
- `src/py/vertebra/framework/channels.py:1-157` (`ChannelsBackend`, `create_channels_backend`)
- `src/py/vertebra/framework/security.py:25-60,150-265` (`SecurityConfig`, `SecurityContext`, `CsrfMiddleware`, `RateLimiter`, `Guard`)
- `src/py/tests/unit/framework/test_framework_subdomains.py:1-80` (existing subdomain tests)

## Symbol & Signature Contracts

### `src/py/vertebra/framework/autowire.py`

- `class AutowirePlugin(InitPlugin)`:
  - `__init__(self, config: AutowireConfig | None = None, *, service_scope: Scope = "singleton", state_key: str = "autowire_loader") -> None`
  - Properties: `.config -> AutowireConfig`, `.loader -> AutowireLoader`
  - `on_app_init(self, app_config: AppConfig) -> AppConfig`:
    - Scans `self._loader.scan()` when `self.config.domain_packages` is non-empty and not yet scanned.
    - Registers each discovered service class into `app_config.dependencies` via existing `Provide(svc_cls, scope=self._service_scope)` under its snake-case name (preserving existing entries via `setdefault`) and stores `app_config.state[self._state_key] = self._loader`.
    - Appends each discovered `Controller` or `Router` subclass onto `app_config.route_handlers` if not already present.
    - Returns `app_config`.
- Export `"AutowirePlugin"` in `__all__`.

### `src/py/vertebra/framework/channels.py`

- `class ChannelsPlugin(InitPlugin)`:
  - `__init__(self, backend: str | ChannelBus | None = "memory", *, url: str | None = None, history: int = 0, state_key: str = "channels", dependency_key: str = "channels", **kwargs: Any) -> None`
  - Property: `.backend -> ChannelsBackend`
  - `on_app_init(self, app_config: AppConfig) -> AppConfig`:
    - Stores `app_config.state[self._state_key] = self._backend`.
    - Registers a plain zero-argument callable returning `self._backend` (annotated `-> ChannelsBackend`, zero `Provide` import so DI v2 and Chapter 02 DI v3 both accept it) via `app_config.dependencies.setdefault(self._dependency_key, _provide_channels)`.
    - Appends an async or sync close hook for `self._backend` onto `app_config.on_shutdown` if `aclose` or `close` exists.
    - Returns `app_config`.
- Export `"ChannelsPlugin"` in `__all__`.

### `src/py/vertebra/framework/security.py`

- `class SecurityPlugin(InitPlugin)`:
  - `__init__(self, config: SecurityConfig | None = None, *, guards: Sequence[Callable[..., Any]] = (), security_context_provider: Callable[..., Any] | None = None, state_key: str = "security_config") -> None`
  - Properties: `.config -> SecurityConfig`, `.csrf_middleware -> CsrfMiddleware | None`, `.rate_limiter -> RateLimiter | None`
  - `on_app_init(self, app_config: AppConfig) -> AppConfig`:
    - Stores `app_config.state[self._state_key] = self._config` and `app_config.state["security_plugin"] = self`.
    - Appends each guard in `self._guards` onto `app_config.guards`.
    - When `self._config.csrf is not None`, builds `CsrfMiddleware(self._config.csrf)` and stores it on `self._csrf_middleware` and `app_config.state["csrf_middleware"]`.
    - When `self._config.rate_limit is not None`, builds `RateLimiter(self._config.rate_limit)` and stores it on `self._rate_limiter` and `app_config.state["rate_limiter"]`.
    - Registers `security_context_provider` (or default zero-argument callable returning `SecurityContext()`, zero `Provide` import) via `app_config.dependencies.setdefault("security_context", ...)`.
    - Returns `app_config`.
- Export `"SecurityPlugin"` in `__all__`.
- Keep all three modules free of function-scoped `import` statements outside `__getattr__` per `test_typing.py`.

## Edge Cases & Error Semantics

- `AutowirePlugin` with empty `domain_packages` completes cleanly with zero discovered controllers or services.
- `ChannelsPlugin` preserves an existing user-defined `"channels"` dependency key via `setdefault`.
- `SecurityPlugin` with `csrf=None` and `rate_limit=None` sets `csrf_middleware` and `rate_limiter` to `None`.
- All three plugins return `app_config` cleanly and appear in `app.plugins.init` and `app.plugins.get(...)`.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| `AutowirePlugin` discovery | Dynamic test package containing `SampleController` and `SampleService` | Controller routes mounted on `Vertebra`; `sample_service` registered in `app.dependencies`; `app.state["autowire_loader"]` populated |
| `ChannelsPlugin` setup & shutdown | `Vertebra(plugins=[ChannelsPlugin(backend="memory", history=10)])` | `app.state["channels"]` is `ChannelsBackend`; `"channels"` in `app.dependencies`; `await app.shutdown()` closes backend cleanly |
| `SecurityPlugin` guards, CSRF & rate limit | `Vertebra(plugins=[SecurityPlugin(SecurityConfig(csrf=CsrfConfig(secret="s"), rate_limit=RateLimitConfig()), guards=[requires_role("admin")])])` | Guard added to `app.guards`; `csrf_middleware` and `rate_limiter` stored in `app.state` and exposed on plugin; `"security_context"` in `app.dependencies` |
| Existing subdomain tests | `test_framework_subdomains.py` migrated to `Vertebra` | All existing tests pass |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_framework_subdomains.py -q
uv run --no-sync ruff check src/py/vertebra/framework/autowire.py src/py/vertebra/framework/channels.py src/py/vertebra/framework/security.py src/py/tests/unit/framework/test_framework_subdomains.py
uv run --no-sync mypy src/py/vertebra/framework/autowire.py src/py/vertebra/framework/channels.py src/py/vertebra/framework/security.py
uv run --no-sync pyright src/py/vertebra/framework/autowire.py src/py/vertebra/framework/channels.py src/py/vertebra/framework/security.py
```

## Acceptance Criteria

- `AutowirePlugin`, `ChannelsPlugin`, and `SecurityPlugin` are exported and pass all unit tests, Ruff, Mypy, and Pyright.
- Zero `App` references remain in `test_framework_subdomains.py`, and neither `channels.py` nor `security.py` imports `Provide`.

## Notes & Discoveries

- `autowire.py` already imports `Provide` and is explicitly migrated in Chapter 02 (`ch02:t08`). `channels.py` and `security.py` register plain zero-argument callables compatible with both DI v2 and DI v3.
- Verified with `UV_CACHE_DIR=/tmp/uv-cache uv run --no-sync` (`pytest` 28 passed in `test_framework_subdomains.py`, `ruff format --check`, `ruff check`, `mypy`, and `pyright` all clean across all 4 owned files, plus `test_typing.py` function-scoped import check passing). Repo-wide `make lint` was skipped in this parallel worker run because it applies `--fix` across unowned files while sibling `ch01` tasks are in progress; end-of-chapter verifier will run the full workspace lint gate.
