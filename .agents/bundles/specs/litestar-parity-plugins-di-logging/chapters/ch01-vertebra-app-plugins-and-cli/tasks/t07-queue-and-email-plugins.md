---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t07"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Implement QueuePlugin and EmailPlugin"
description: "Create QueuePlugin (InitPlugin) in vertebra.framework.queues.plugin and EmailPlugin (InitPlugin) in vertebra.framework.email.plugin, export both, and add unit tests including QueuePlugin plus EmailPlugin composition."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "src/py/vertebra/framework/queues/__init__.py:1-99"
  - "src/py/vertebra/framework/queues/_asgi.py:1-75"
  - "src/py/vertebra/framework/email/__init__.py:1-49"
  - "src/py/vertebra/framework/email/base.py:98-185"
  - "src/py/vertebra/framework/email/base.py:230-250"
  - "src/py/vertebra/framework/_plugins.py::InitPlugin"
files:
  - src/py/vertebra/framework/queues/plugin.py
  - src/py/vertebra/framework/queues/__init__.py
  - src/py/vertebra/framework/email/plugin.py
  - src/py/vertebra/framework/email/__init__.py
tests:
  - src/py/tests/unit/framework/test_queue_plugin.py
  - src/py/tests/unit/framework/test_email_providers.py
estimated_loc: 185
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
  - queues
  - email
  - framework
commit: 713518f2
---

# t07: Implement QueuePlugin and EmailPlugin

## Objective & Scope Boundary

Implement `QueuePlugin` (`InitPlugin`) in `src/py/vertebra/framework/queues/plugin.py` and `EmailPlugin` (`InitPlugin`) in `src/py/vertebra/framework/email/plugin.py`, and re-export both from their package `__init__.py` modules. Wire state, plain zero-argument DI providers, shutdown cleanup, and automatic `EmailPlugin` pickup of `QueueService` when composed with `QueuePlugin`.

Out of scope: modifying `QueueService`, backends, `WorkerRunner`, or SMTP/Resend/SendGrid/Mailgun/SES transports.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/__init__.py:1-99` (current exports)
- `src/py/vertebra/framework/queues/_asgi.py:1-75` (`QUEUE_SERVICE_STATE_KEY`, `QueueService` construction)
- `src/py/vertebra/framework/email/__init__.py:1-49` (current exports)
- `src/py/vertebra/framework/email/base.py:98-185,230-250` (`EmailConfig`, `EmailService`, `close`)
- `src/py/vertebra/framework/_plugins.py::InitPlugin`

## Symbol & Signature Contracts

### `src/py/vertebra/framework/queues/plugin.py` & `__init__.py`

- `class QueuePlugin(InitPlugin)`:
  - `__init__(self, config: QueueConfig | QueueBackendSettings | None = None, *, queue_service: QueueService | None = None, state_key: str = QUEUE_SERVICE_STATE_KEY, dependency_key: str = "queue_service") -> None`
  - Property: `.service -> QueueService`
  - `on_app_init(self, app_config: AppConfig) -> AppConfig`:
    - Stores `app_config.state[self._state_key] = self._service`.
    - Registers a plain zero-argument callable returning `self._service` (annotated `-> QueueService`, zero `Provide` import) via `app_config.dependencies.setdefault(self._dependency_key, _provide_queue_service)`.
    - Appends `self._service.close` to `app_config.on_shutdown`.
    - Returns `app_config`.
- Re-export `"QueuePlugin"` from `vertebra.framework.queues.__init__`.

### `src/py/vertebra/framework/email/plugin.py` & `__init__.py`

- `class EmailPlugin(InitPlugin)`:
  - `__init__(self, config: EmailConfig | None = None, *, service: EmailService | None = None, transport: EmailTransport | None = None, state_key: str = "email_service", dependency_key: str = "email_service") -> None`
  - Property: `.service -> EmailService` (lazily built on `on_app_init` so it picks up `queue_service` registered by an earlier `QueuePlugin`, or built on demand if `.service` is accessed earlier).
  - `on_app_init(self, app_config: AppConfig) -> AppConfig`:
    - Resolves `queue_service = app_config.state.get(QUEUE_SERVICE_STATE_KEY)` if `self._service is None`.
    - Constructs `self._service = EmailService(self._config, transport=self._transport, queue_service=queue_service)` when not already constructed.
    - Stores `app_config.state[self._state_key] = self._service`.
    - Registers a plain zero-argument callable returning `self._service` (annotated `-> EmailService`, zero `Provide` import) via `app_config.dependencies.setdefault(self._dependency_key, _provide_email_service)`.
    - Appends `self._service.close` to `app_config.on_shutdown`.
    - Returns `app_config`.
- Re-export `"EmailPlugin"` from `vertebra.framework.email.__init__`.
- Keep all modules free of function-scoped `import` statements outside `__getattr__` per `src/py/tests/unit/framework/test_typing.py::test_chapter_modules_have_no_disallowed_function_scoped_imports`.

## Edge Cases & Error Semantics

- Re-using a pre-constructed `QueuePlugin(queue_service=svc)` or `EmailPlugin(service=svc)` does not allocate a duplicate backend or service.
- When `QueuePlugin()` precedes `EmailPlugin()` in `Vertebra(plugins=[QueuePlugin(), EmailPlugin()])`, `email_service.queue_service` binds automatically to the app's `QueueService`.
- When `EmailPlugin()` runs standalone without `QueuePlugin()`, `email_service.queue_service` is `None` and direct `send()` works cleanly.
- `await app.shutdown()` closes both `QueueService` and `EmailService` cleanly.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Default memory `QueuePlugin` | `Vertebra(plugins=[QueuePlugin()])` | `app.state[QUEUE_SERVICE_STATE_KEY]` is `QueueService`; `"queue_service"` in `app.dependencies`; `app.plugins.get(QueuePlugin)` works |
| `QueuePlugin` shutdown | `await app.shutdown()` | `QueueService.close()` awaited |
| Standalone `EmailPlugin` | `Vertebra(plugins=[EmailPlugin()])` | `app.state["email_service"]` is `EmailService`; `"email_service"` in `app.dependencies`; `await app.shutdown()` closes transport |
| `QueuePlugin` + `EmailPlugin` composition | `Vertebra(plugins=[QueuePlugin(), EmailPlugin()])` | `app.state["email_service"].queue_service is app.state[QUEUE_SERVICE_STATE_KEY]` |
| Pre-built service injection | `QueuePlugin(queue_service=q)` and `EmailPlugin(service=e)` | Reuses supplied instances verbatim |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_email_providers.py -q
uv run --no-sync ruff check src/py/vertebra/framework/queues/plugin.py src/py/vertebra/framework/queues/__init__.py src/py/vertebra/framework/email/plugin.py src/py/vertebra/framework/email/__init__.py src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_email_providers.py
uv run --no-sync mypy src/py/vertebra/framework/queues/plugin.py src/py/vertebra/framework/queues/__init__.py src/py/vertebra/framework/email/plugin.py src/py/vertebra/framework/email/__init__.py
uv run --no-sync pyright src/py/vertebra/framework/queues/plugin.py src/py/vertebra/framework/queues/__init__.py src/py/vertebra/framework/email/plugin.py src/py/vertebra/framework/email/__init__.py
```

## Acceptance Criteria

- Both `QueuePlugin` and `EmailPlugin` are exported, register plain zero-argument callables without importing `Provide`, contain zero function-scoped runtime imports, and pass pytest, Ruff, Mypy, and Pyright.

## Notes & Discoveries

- Root `vtb workers` is registered unconditionally on `root_cli` in `src/py/vertebra/cli/__init__.py`, so `QueuePlugin` omits a redundant `CLIPlugin` mixin.
- `QueuePlugin(config=None)` resolves to `QueueConfig()` (`memory://`) rather than `QueueBackendSettings()`'s POSIX `shm` default so zero-config `Vertebra(plugins=[QueuePlugin()])` avoids allocating `/dev/shm` rings while explicit `QueueBackendSettings(kind="shm", ...)` still activates SHM.
- Verification ran with `UV_CACHE_DIR=/tmp/uv-cache` (read-only sandbox cache) and scoped `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` across all declared owned files and tests; repo-wide mutating `make lint` was skipped to avoid touching sibling files owned by concurrent chapter workers.
