---
type: Spec
flow_id: sqlspec-native-plugin
title: Native SQLSpecPlugin Multi-Config Typing, Read Routing, and Litestar Isolation
description: Close the remaining gaps in the native Vertebra SQLSpecPlugin so every distinct driver type injects by type, replica and routing sessions get request-scoped DI keys, create_sqlspec_plugin stops dropping plugin options, and the zero-litestar guarantee is proven without a subprocess.
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
plan_revision: 2
plan_commit: 06acb8fb6
current_task: sqlspec-native-plugin:t01
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-307
    resource: https://github.com/cofin/vertebra/issues/307
    title: "Native Vertebra InitPlugin for SQLSpec without requiring Litestar"
  - id: native-plugin
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
    title: "Native SQLSpecPlugin (InitPlugin and CLIPlugin)"
  - id: native-binding
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::_resolve_binding
    title: "Per-config dependency keys and transaction policy resolution"
  - id: native-default-index
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::_select_default_index
    title: "Default binding selection for type-keyed providers"
  - id: native-before-send
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::_make_before_send_hook
    title: "Request session finalization hook"
  - id: factory
    resource: repo:src/py/vertebra/extensions/sqlspec/plugin.py::create_sqlspec_plugin
    title: "Multi-host SQLSpec plugin factory"
  - id: proxy-async
    resource: repo:src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig
    title: "Shared-memory broker proxy configuration"
  - id: sqlspec-cli
    resource: repo:src/py/vertebra/extensions/sqlspec/cli.py::register_sqlspec_cli
    title: "vtb sqlspec CLI registration"
  - id: init-plugin
    resource: repo:src/py/vertebra/framework/_plugins.py::InitPlugin
    title: "Vertebra InitPlugin base"
  - id: di-provider
    resource: repo:src/py/vertebra/framework/di/_core.py::Provider
    title: "DI v3 Provider"
  - id: alchemy-factory
    resource: repo:src/py/vertebra/extensions/alchemy/plugin.py::create_alchemy_plugin
    title: "Advanced Alchemy multi-host factory with the same framework default"
  - id: native-tests
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py::test_litestar_free_subprocess_boot_and_query
    title: "Native plugin unit tests, including the subprocess Litestar check"
  - id: boundary-tests
    resource: repo:src/py/tests/unit/extensions/test_import_boundaries.py::test_native_sqlspec_plugin_and_cli_have_zero_litestar_imports
    title: "Import-boundary gate for native.py and cli.py"
  - id: factory-tests
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_config_generics.py::test_create_sqlspec_plugin_framework_selection
    title: "create_sqlspec_plugin framework selection tests"
  - id: upstream-litestar-plugin
    resource: https://github.com/litestar-org/sqlspec/blob/main/sqlspec/extensions/litestar/plugin.py
    title: "Upstream SQLSpec Litestar plugin replica and routing key conventions"
  - id: guidelines
    resource: repo:.agents/bundles/product/product-guidelines.md
    title: "Clean-break domain naming (PY-07) and hot-path rules"
  - id: kb-sqlspec
    resource: repo:.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
    title: "SQLSpec extension knowledge chapter"
  - id: kb-sqlspec-limits
    resource: repo:.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
    title: "SQLSpec limitations knowledge chapter"
  - id: docs-extensions
    resource: repo:docs/usage/extensions.md
    title: "Extensions usage guide, SQLSpec section"
  - id: docs-databases
    resource: repo:docs/usage/databases.md
    title: "Databases usage guide, SQLSpec section"
  - id: changelog
    resource: repo:docs/changelog/index.md
    title: "0.12.0 changelog"
  - id: root-changelog
    resource: repo:CHANGELOG.md
    title: "Root changelog, a hand-maintained copy of the docs changelog"
tags: [sqlspec, extensions, plugins, di, read-replicas, framework]
---

# Native SQLSpecPlugin Multi-Config Typing, Read Routing, and Litestar Isolation

<!-- truth: start -->
- Most of issue #307 already ships on this branch: `vertebra.extensions.sqlspec.SQLSpecPlugin` in `native.py` is a native `InitPlugin` + `CLIPlugin` with no `litestar` import.
- The plugin keeps its name. PY-07 forbids the issue's `VertebraSQLSpecPlugin`, and no alias is added.
- `create_sqlspec_plugin` stays a multi-host factory with the `framework="litestar"` default, matching `create_alchemy_plugin`.
- Gap 1: with several configs of one kind, only the default binding is injectable by driver type. Every driver or connection type held by exactly one config now injects by type.
- Gap 2: no replica or routing DI keys exist. Each DI-enabled config now registers `db_replica_session` and `db_replica_connection` (or `<session_key>_replica` / `<connection_key>_replica`).
- Each config can opt into a routing session with `routing_session_key`. It follows the config's `commit_mode`. Replica sessions never commit or roll back.
- Key names match the upstream Litestar plugin, so one shared config registers the same keys under either host.
- Replica and routing sessions finalize in the existing per-binding `before_send` / `after_exception` hooks. These check the secondary bucket whether or not the request had a primary session. No new hooks are added.
- When no replica or routing session is resolved, each hook adds one lock-free emptiness check. The zero-overhead path for unused features holds.
- Gap 3: `create_sqlspec_plugin` silently drops `**kwargs`. It now forwards them to the selected plugin, so unknown options raise `TypeError`.
- Gap 4: the zero-litestar proof spawns a subprocess. It moves to a static import-closure gate, which also checks module-level loader calls, plus an in-process boot with every Litestar `sys.modules` key blocked.
- Files: `extensions/sqlspec/native.py`, `extensions/sqlspec/plugin.py`, three test modules, two usage pages, both changelogs, and two knowledge chapters. No Rust or TypeScript changes.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Issue #307 asks for a native Vertebra plugin for SQLSpec that never imports `litestar` [^issue-307].
That plugin exists today as `SQLSpecPlugin` in `extensions/sqlspec/native.py` [^native-plugin].
It already accepts configs or a `SQLSpec` registry and stores both in app state.
It registers request-scoped session and connection providers, commits or rolls back per `commit_mode`, closes pools on shutdown, and mounts `vtb sqlspec`.

Four gaps remain against the issue's acceptance criteria:

1. **Multi-config type injection.** `_select_default_index` picks one binding per sync/async kind for type keys [^native-default-index]. An app with async PostgreSQL and async SQLite configs cannot inject the SQLite driver by type.
2. **Replica and routing sessions.** The issue asks for read/write routing when configured. The plugin registers no replica or routing providers, while the upstream Litestar plugin does [^upstream-litestar-plugin].
3. **Dropped factory options.** `create_sqlspec_plugin` accepts `**kwargs` and ignores them [^factory]. Upstream options such as `pagination_cursor_secret` vanish without an error.
4. **Subprocess proof.** The zero-litestar runtime check spawns a Python subprocess [^native-tests]. The AST gate covers only `native.py` and `cli.py`, not what they import [^boundary-tests].

Objectives: close all four gaps, keep the request path unchanged for apps that use none of the new keys, and update docs and knowledge in present tense.

### 1.2 Upstream Execution Baseline

The issue was written against 0.11.0 and is stale in three places:

- It says `SQLSpecPlugin` delegates to `sqlspec.extensions.litestar`. On this branch `vertebra.extensions.sqlspec.SQLSpecPlugin` resolves to the native class in both the package root and `plugin.py`.
- It proposes the name `VertebraSQLSpecPlugin`. PY-07 forbids `Vertebra*` prefixes, so the native class keeps `SQLSpecPlugin` [^guidelines].
- It lists CLI integration as future work. `on_cli_init` already mounts `vtb sqlspec` and the `vtb db` alias [^sqlspec-cli].

The 0.12.0 changelog already has an entry for #307 [^changelog]. The root `CHANGELOG.md` is a separate hand-maintained copy with the same entry [^root-changelog]. Version 0.12.0 is not tagged yet, so both entries are extended rather than duplicated.

Probe results on this branch (sqlspec 0.75.2):

- `SQLSpecPlugin([PostgresAsyncConfig(...), SQLiteAsyncConfig(bind_key="cache")])` registers `PostgresAsyncDriver` by type but not `SQLiteAsyncDriver`.
- `supports_read_routing` is `True` on both vertebra adapter configs, even without replicas, because the adapters override `provide_replica_session`.
- Upstream `provide_replica_session()` falls back to the primary when no replica group exists.
- Upstream `create_pool()` and `close_pool()` already create and close replica pools, so lifecycle code needs no change.
- `ProxyAsyncConfig` forwards `create_pool()` and pool close to the wrapped config, and the wrapped pool is gone after shutdown [^proxy-async].
- The three targeted test modules run in about 6 seconds, and Mypy on `native.py` and `plugin.py` takes about 2 seconds.

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined (path::Symbol) | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Native plugin | `extensions/sqlspec/native.py::SQLSpecPlugin`, `::_resolve_binding`, `::_select_default_index`, `::_make_session_provider`, `::_make_before_send_hook` | `InitPlugin` + `CLIPlugin`; SQLSpec configs are in-process | `docs/usage/extensions.md`, `docs/usage/databases.md`, `sqlspec-alchemy-and-dialects.md` |
| Factory | `extensions/sqlspec/plugin.py::create_sqlspec_plugin` | Multi-host factory; upstream Litestar plugin is an external boundary loaded lazily | `docs/usage/databases.md`, `sqlspec-alchemy-and-dialects.md` |
| Proxy configs | `extensions/sqlspec/plugin.py::ProxyAsyncConfig`, `::_BaseProxyConfig` | Delegate replica and routing sessions to the wrapped config or broker | `sqlspec-limitations.md` |
| DI v3 | `framework/di/_core.py::Provider`, `::Dependency` [^di-provider] | Named and type keys at `app` / `request` scope; in-process | None |
| Plugin protocols | `framework/_plugins.py::InitPlugin`, `::CLIPlugin` [^init-plugin] | `on_app_init(AppConfig) -> AppConfig`, `on_cli_init(click.Group)` | None |
| Tests | `tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py`, `test_config_generics.py`, `tests/unit/extensions/test_import_boundaries.py` | Public seams: `Vertebra`, `SyncTestClient` / `AsyncTestClient`, `DIContext`, `create_sqlspec_plugin` | None |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- [SQLSpec, Advanced Alchemy & SQLAlchemy Dialect Extensions](../../knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md) — the "Native `SQLSpecPlugin`" section and the factory row [^kb-sqlspec].
- [SQLSpec Adapter, Proxy & Store Limitations](../../knowledge/domains/extensions/sqlspec-limitations.md) [^kb-sqlspec-limits].
- [Product & Engineering Guidelines](../../product/product-guidelines.md) — PY-07 naming and hot-path rules [^guidelines].
- `.agents/skills/python-framework/SKILL.md` — framework extensions, DI, no inline comments, Google docstrings.
- The `litestar:sqlspec` skill — commit modes, replica groups, and per-host `extension_config` keys.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **R1** — Every DI-enabled config whose concrete `driver_type` is held by no other DI-enabled config registers a request-scoped type provider for it. The same rule applies to `connection_type`.
- **R2** — A driver or connection type shared by several configs goes to the default binding of that kind, as today. On a tie across kinds, the first default binding in config order wins.
- **R3** — Each DI-enabled config registers request-scoped `replica_session_key` and `replica_connection_key` providers backed by `config.provide_replica_session()`.
- **R4** — Replica sessions never commit or roll back. Finalization only exits the context, passing the request's exception when there is one.
- **R5** — A config that sets `routing_session_key` registers a request-scoped provider backed by `config.provide_routing_session()`. It commits or rolls back under the same policy as the primary session.
- **R6** — All dependency keys of all configs (session, connection, pool, replica session, replica connection, routing session) are unique. A clash raises `ImproperConfigurationError` at plugin construction [^native-binding].
- **R7** — Replica and routing handles finalize in the existing per-binding `before_send`, `on_direct_submit`, and `after_exception` hooks, and at shutdown [^native-before-send]. Each hook checks the secondary bucket whether or not it popped a primary handle, so a request that resolves only a replica or routing session still finalizes it. The plugin adds no new hooks.
- **R8** — A request that resolves no replica or routing session pays only one lock-free emptiness check per binding hook. R7 and R8 keep the unused path at today's cost.
- **R9** — When one handle fails to finalize, the remaining handles of that request still finalize. The first error is re-raised afterwards.
- **R10** — `create_sqlspec_plugin` forwards extra keyword arguments to the selected plugin constructor. Unknown options raise `TypeError` from that constructor.
- **R11** — A static gate proves that no module-level import reachable from `native.py` or `cli.py` names `litestar` or `sqlspec.extensions.litestar`. The same gate flags module-level `import_optional`, `ensure_module`, and `importlib.import_module` calls whose string target names either.
- **R12** — An in-process test proves construction, startup, a request, CLI registration, and shutdown succeed with every `sys.modules` key equal to or starting with `litestar.` or `sqlspec.extensions.litestar.` set to `None`. Blocking cached submodules too stops `importlib.import_module` from returning them. The subprocess test is removed.
- **R13** — Docs, both changelogs, and both knowledge chapters describe the shipped behaviour in present tense.

### Public Signatures

The plugin constructor, properties, and `on_app_init` / `on_cli_init` signatures do not change.
The new public surface is three per-config extension keys and the DI keys they produce.

Per-config keys are read from `extension_config["litestar"]`, then overridden by `extension_config["vertebra"]`:

| Key | Type | Default | Effect |
| --- | --- | --- | --- |
| `replica_session_key` | `str` | `"db_replica_session"` when `session_key` is `"db_session"`, else `f"{session_key}_replica"` | Request-scoped replica driver session |
| `replica_connection_key` | `str` | `"db_replica_connection"` when `connection_key` is `"db_connection"`, else `f"{connection_key}_replica"` | Request-scoped replica connection (`replica_session.connection`) |
| `routing_session_key` | `str \| None` | `None` | When set, a request-scoped read/write routing session that follows `commit_mode` |

Internal value objects in `native.py` gain fields. Tasks reference these by name:

```python
class _ConfigBinding(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized per-config dependency keys, transaction policy, and lifecycle flags."""

    config: Any
    is_async: bool
    supports_pooling: bool
    supports_transactions: bool
    session_key: str
    connection_key: str
    pool_key: str
    replica_session_key: str
    replica_connection_key: str
    routing_session_key: str | None
    commit_mode: CommitMode
    extra_commit_statuses: frozenset[int]
    extra_rollback_statuses: frozenset[int]
    disable_di: bool
    manage_lifespan: bool

    @property
    def dependency_keys(self) -> tuple[str, ...]:
        """Return every DI key this binding registers, skipping an unset routing key."""
        ...


class _ActiveSessionHandle(msgspec.Struct, frozen=True, kw_only=True):
    """Entered SQLSpec session paired with its context manager and finalization policy."""

    ctx: Any
    session: Any
    transactional: bool
    """Whether finalization commits or rolls back before exiting. False for replica sessions."""
    follows_commit_mode: bool
    """Whether a successful response may commit. True for primary and routing sessions."""
```

`SQLSpecPlugin` keeps its primary bucket and gains one secondary bucket per binding:

```python
self._active_sessions: tuple[dict[int, _ActiveSessionHandle], ...]
self._secondary_sessions: tuple[dict[int, list[_ActiveSessionHandle]], ...]
```

Type-key ownership is computed once in `on_app_init`:

```python
def _type_key_owners(
    bindings: tuple[_ConfigBinding, ...],
    attr: Literal["driver_type", "connection_type"],
) -> dict[type[Any], int]:
    """Map each concrete type on DI-enabled bindings to the index of the binding that owns its type key.

    Args:
        bindings: Resolved bindings in config order.
        attr: Config attribute naming the type to key.

    Returns:
        A mapping from type to binding index. A type held by one binding maps to that binding.
        A shared type maps to the first default binding of its kind that holds it.
    """
```

The factory keeps its parameters and forwards the variadic keywords:

```python
def create_sqlspec_plugin(
    *configs: Any,
    config: Any = None,
    framework: Literal["vertebra", "litestar"] = "litestar",
    store: SyncObjectStore | AsyncObjectStore | None = None,
    storage_alias: str = "vertebra",
    storage_base_path: str = "",
    loader: Any = None,
    observability_config: Any = None,
    **kwargs: Any,
) -> "SQLSpecPlugin | LitestarSQLSpecPlugin":
    """Create a SQLSpec plugin for the requested framework host with registered configs.

    Args:
        *configs: SQLSpec database configurations to register.
        config: One configuration or a list of configurations, merged with ``configs``.
        framework: Host framework. ``"vertebra"`` returns the native plugin.
        store: Optional object store registered as a SQLSpec storage alias.
        storage_alias: Alias name for ``store``.
        storage_base_path: Base path applied to ``store``.
        loader: Optional SQL file loader attached to the registry.
        observability_config: Optional SQLSpec observability configuration.
        **kwargs: Extra options passed to the selected plugin constructor.

    Returns:
        The native ``SQLSpecPlugin`` or the upstream Litestar plugin.

    Raises:
        ValueError: If ``framework`` is not a supported host.
        TypeError: If the selected plugin rejects an option in ``kwargs``.
    """
```

Handler usage after this spec:

```python
from typing import Any

from vertebra import NamedDependency, TypeDependency, Vertebra, post
from vertebra.extensions.sqlspec import PostgresAsyncConfig, PostgresAsyncDriver, SQLiteAsyncConfig, SQLiteAsyncDriver, SQLSpecPlugin

primary = PostgresAsyncConfig(
    dsn="postgresql://app_user:secret@localhost:5432/app",
    replicas=["postgresql://app_user:secret@replica:5432/app"],
    extension_config={"vertebra": {"routing_session_key": "db_routing"}},
)
cache = SQLiteAsyncConfig(path="cache.db", bind_key="cache")


@post("/orders")
async def create_order(
    db: TypeDependency[PostgresAsyncDriver],
    cache_db: TypeDependency[SQLiteAsyncDriver],
    db_replica_session: NamedDependency[PostgresAsyncDriver],
) -> dict[str, Any]:
    """Write through the primary, read through a replica, and cache through SQLite."""
    ...


app = Vertebra(route_handlers=[create_order], plugins=[SQLSpecPlugin([primary, cache])])
```

### Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| App author | `SQLSpecPlugin(config \| SQLSpec \| Sequence[config])` | `_resolve_binding`, `_validate_multi_config`, `SQLSpec.add_config` |
| `Vertebra` app init | `SQLSpecPlugin.on_app_init(app_config)` | `_type_key_owners`, `_make_session_provider`, `_make_replica_session_provider`, `_make_routing_session_provider`, `_make_connection_provider`, `_make_type_alias`, `Provider` |
| DI v3 request scope | Replica / routing session providers | `config.provide_replica_session()`, `config.provide_routing_session()`, secondary bucket |
| Response pipeline | Per-binding `before_send` and its `on_direct_submit` | Primary bucket, then secondary bucket, then `_finalize_async_handle` / `_finalize_sync_handle` |
| Exception pipeline | Per-binding `after_exception` | Same buckets; rollback with `exc_info` |
| App shutdown | `SQLSpecPlugin._shutdown` | Both buckets, then `config.close_pool()` |
| App author | `create_sqlspec_plugin(..., **kwargs)` | Native `SQLSpecPlugin` or upstream Litestar plugin constructor |
| Test suite | Import-closure gate | `ast` over module-level imports in the `vertebra` package |

### Edge-Case & Failure-Mode Matrix

| Case | Behaviour |
| --- | --- |
| Async SQLite and async aiosqlite configs together | Both driver types inject by type; each binding owns its own type key |
| Two configs with the same driver type and kind | Only the default binding (`bind_key` in `None`, `""`, `"default"`, `"primary"`, else first) gets the type key; others inject by name |
| Same connection type on a sync and an async default binding | The first default binding in config order owns the type key |
| User already registered a provider for a key or type | `setdefault` keeps the user's provider, as today |
| `routing_session_key` equals any other key of any config | `ImproperConfigurationError` at construction |
| Replica keys clash between two configs | `ImproperConfigurationError` at construction |
| Config without replicas | Replica session falls back to the primary through upstream `provide_replica_session()` |
| Replica mode forced with no replica configured | Upstream raises `ReplicaUnavailableError` from the provider; no handle is tracked |
| `disable_di=True` | No replica or routing providers are registered |
| `supports_transactions=False` with routing | Routing session follows `commit_mode`, which must be `manual`; it is exited without commit |
| Request resolves only `db_replica_session` or the routing session (a read-only GET) | The hook finds no primary handle, still checks the secondary bucket, and finalizes the handle; the bucket is empty after the response |
| Handler raises after resolving replica and routing sessions | `after_exception` rolls back the routing and primary sessions and exits the replica session with the exception |
| Commit of the routing session fails | The routing session is rolled back and exited, the remaining handles still finalize, and the commit error is re-raised |
| Direct-submit response path | `on_direct_submit` finalizes secondary handles with the submitted status code |
| Non-HTTP `DIContext` (no `Request` seed) | Replica and routing providers run in generator mode and finalize on scope exit, like the primary provider |
| Shutdown with lingering secondary handles | Exited without commit; errors are logged and skipped |
| `ProxyAsyncConfig` with a broker | `provide_replica_session()` and `provide_routing_session()` go through the proxy's delegation |
| `create_sqlspec_plugin(cfg, framework="vertebra", unknown=1)` | `TypeError` from `SQLSpecPlugin.__init__` |
| `create_sqlspec_plugin(cfg, framework="litestar", pagination_cursor_secret="s")` | Forwarded to the upstream plugin |
| A module in the import closure has a function-local or `TYPE_CHECKING` Litestar import | Not flagged; only module-level imports and loader calls run at import time |
| A module-level `ensure_module("litestar...")`, `import_optional("litestar...")`, or `importlib.import_module("litestar...")` call in the closure | Flagged by the closure gate |
| A function guarded by `"litestar" in sys.modules`, such as `register_with_litestar_store` | Not flagged statically; with every Litestar key set to `None` its `import_optional` returns `None`, which the in-process test exercises |

### Acceptance Scenarios

1. An app with `SQLiteAsyncConfig(bind_key="primary")` and `AiosqliteConfig(bind_key="analytics")` serves a handler that takes `TypeDependency[SQLiteAsyncDriver]` and `TypeDependency[AiosqliteDriver]`. Both writes commit on HTTP 200.
2. An app with two `SQLiteAsyncConfig` bindings registers `SQLiteAsyncDriver` once, for the default binding. The second binding is reachable as `NamedDependency` `analytics_session`.
3. A file-backed `SQLiteAsyncConfig(replicas=True)` serves a handler that writes through `db_session` and reads through `db_replica_session`. The write commits, and the replica session is exited without a commit or rollback call.
4. A handler that resolves only `db_replica_session` returns 200, and the binding's secondary bucket is empty afterwards.
5. A config with `routing_session_key="db_routing"` commits routing writes on HTTP 200 and rolls them back when the handler raises.
6. With every `litestar` and `sqlspec.extensions.litestar` key and cached submodule key set to `None` in `sys.modules`, the plugin constructs, the app starts, `GET /ping` returns 200, `register_sqlspec_cli` mounts `sqlspec`, and shutdown completes.
7. The import-closure gate walks module-level imports and loader calls from `native.py` and `cli.py` through the `vertebra` package and finds no Litestar target.
8. `create_sqlspec_plugin(cfg, framework="litestar", unknown_option=1)` raises `TypeError`, where today it returns a plugin.

### Alternatives Considered

| Option | Decision |
| --- | --- |
| Rename to `VertebraSQLSpecPlugin`, as the issue proposes | Rejected. PY-07 forbids `Vertebra*` prefixes and compatibility aliases. |
| Flip the `create_sqlspec_plugin` default to `framework="vertebra"` | Not chosen. `create_alchemy_plugin` defaults to Litestar too [^alchemy-factory], and flipping one factory makes the pair inconsistent. Listed as an open question. |
| Remove `framework=` and the Litestar branch from the factory | Rejected. Litestar users would lose the storage alias and broker wiring the factory adds. |
| Register replica keys only when `supports_read_routing` is true | Rejected. Vertebra adapters always report true, so the check adds nothing. Upstream registers replica keys for every config. |
| Separate `before_send` hooks for replica and routing sessions | Rejected. They would run on every request even when unused. |
| One bucket keyed by `(request_id, kind)` | Rejected. It adds a pop per kind per request. A separate secondary bucket costs one emptiness check when unused. |
| Keep the subprocess Litestar test | Rejected. It spawns an interpreter per run, and the static gate plus in-process boot cover import time and request time. |
| Type keys for replica and routing sessions | Rejected. A replica driver shares the primary's driver type, so type keys would collide. |

### Non-Goals / Out-of-Scope

- Routing middleware: routing headers, primary-pin cookies, and `default_routing_mode` handling.
- Correlation, sqlcommenter, and tenant middleware from the upstream Litestar plugin.
- A replica pool DI key (`db_replica_pool`).
- Pagination cursor settings on the native plugin.
- Changing `create_alchemy_plugin` or its default host.
- Reporting `ProxyAsyncDriver` as the driver type of brokered proxy configs. The proxy keeps forwarding the wrapped config's `driver_type`, and the limitations chapter records this.
- Removing `from __future__ import annotations` from existing modules.

### Failure Modes / Invariants

- **Unused path cost**: per request and DI-enabled binding, the hook does one locked primary pop and one lock-free emptiness check of the secondary bucket. Nothing more runs unless a replica or routing session was resolved.
- **No leaked secondary sessions**: the secondary check never depends on a primary handle existing, so replica-only and routing-only requests return their connections at response time.
- **No new hooks**: `before_send`, `after_exception`, startup, and shutdown hook counts stay one per binding (startup and shutdown stay one per plugin).
- **Replica safety**: a replica session never receives `commit()` or `rollback()`. This protects a reused primary session under a primary pin.
- **Exactly-once finalization**: a handle is removed from its bucket under the lock before finalization, so no hook or shutdown path finalizes it twice.
- **Finalize all, raise first**: every handle of a request finalizes even when an earlier one fails. The first error propagates.
- **Construction-time validation**: key clashes and invalid `commit_mode` values fail in `SQLSpecPlugin.__init__`, never during a request.
- **Zero Litestar**: no module-level import or loader call reachable from `native.py` or `cli.py` names Litestar, and the request path performs no lazy Litestar import.

## 3. Documentation & OKF Knowledge Plan

`[0/6 files documented]`

- [ ] `docs/usage/extensions.md` — SQLSpec section: type injection for every distinct driver type, replica and routing keys, and an example with a replica read [^docs-extensions].
- [ ] `docs/usage/databases.md` — SQLSpec plugin section: multi-config typing note and the `**kwargs` forwarding of `create_sqlspec_plugin` [^docs-databases].
- [ ] `docs/changelog/index.md` — extend the existing 0.12.0 #307 entry with distinct-type injection, replica and routing session keys, and option forwarding [^changelog].
- [ ] `CHANGELOG.md` — extend its #307 line to match the docs changelog word for word [^root-changelog].
- [ ] `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md` — "Native `SQLSpecPlugin`" section and factory row [^kb-sqlspec].
- [ ] `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md` — native plugin bounds: no routing middleware, no replica pool key, proxy `driver_type` forwarding [^kb-sqlspec-limits].

`docs/reference/extensions.md` renders `SQLSpecPlugin` and `create_sqlspec_plugin` through mkdocstrings and needs no edit.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task(s) | Verification |
| --- | --- | --- |
| R1, R2 | t01 | `test_native_sqlspec_plugin.py` multi-config type-injection tests |
| R3, R4, R5, R6, R7, R8, R9 | t02 | `test_native_sqlspec_plugin.py` replica and routing tests, including `test_replica_only_request_finalizes_secondary_handle` |
| R10 | t03 | `test_config_generics.py` factory forwarding tests [^factory-tests] |
| R11 | t04 | `test_import_boundaries.py` import-closure gate |
| R12 | t04 | `test_native_sqlspec_plugin.py` in-process blocked-Litestar boot test |
| R13 | t05 | Section 3 checklist and `flow okf validate` |

## 5. Implementation Plan

- [ ] sqlspec-native-plugin:t01 — Type keys for every distinct driver and connection type (tasks/t01-distinct-type-keys.md)
- [ ] sqlspec-native-plugin:t02 — Replica and routing session providers with shared finalization (tasks/t02-replica-and-routing-sessions.md)
- [ ] sqlspec-native-plugin:t03 — Forward plugin options from create_sqlspec_plugin (tasks/t03-factory-option-forwarding.md)
- [ ] sqlspec-native-plugin:t04 — Static import-closure gate and in-process Litestar-free boot (tasks/t04-litestar-free-proof.md)
- [ ] sqlspec-native-plugin:t05 — Docs, changelog, and knowledge updates (tasks/t05-docs-and-knowledge.md)

Order: t01, then t02, then t04, because all three edit `test_native_sqlspec_plugin.py` and t01 and t02 both edit `native.py`. t03 is independent and can run beside t01. t05 runs last.

### Chapter / Phase Recovery Checkpoint (< 60s)

Python only. No `make dev` is needed because no Rust changes.

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/native.py src/py/vertebra/extensions/sqlspec/plugin.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py src/py/tests/unit/extensions/test_import_boundaries.py
uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/native.py src/py/vertebra/extensions/sqlspec/plugin.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py src/py/tests/unit/extensions/test_import_boundaries.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/native.py src/py/vertebra/extensions/sqlspec/plugin.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py src/py/tests/unit/extensions/test_import_boundaries.py -q --tb=short
make review-check
```

`make review-check` runs only when t05 has changed `.agents/`.

## 6. Current State & Remaining Plan Snapshot

- **State**: planned at plan revision 2, after independent review. No task has started.
- **Plan defaults pending approval**: `create_sqlspec_plugin` keeps `framework="litestar"`, t02 stays in scope, and t04 removes the subprocess test.
- **Shipped before this spec**: native `SQLSpecPlugin` with config and registry input, app state, request-scoped session and connection providers, commit modes, pool lifecycle, multi-config key validation, `ProxyAsyncConfig` startup and shutdown, and `vtb sqlspec`.
- **Remaining**: t01 through t05.
- **Next command**: `/flow:implement sqlspec-native-plugin` after review and approval.

[^issue-307]: https://github.com/cofin/vertebra/issues/307
[^native-plugin]: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
[^native-binding]: repo:src/py/vertebra/extensions/sqlspec/native.py::_resolve_binding
[^native-default-index]: repo:src/py/vertebra/extensions/sqlspec/native.py::_select_default_index
[^native-before-send]: repo:src/py/vertebra/extensions/sqlspec/native.py::_make_before_send_hook
[^factory]: repo:src/py/vertebra/extensions/sqlspec/plugin.py::create_sqlspec_plugin
[^proxy-async]: repo:src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig
[^sqlspec-cli]: repo:src/py/vertebra/extensions/sqlspec/cli.py::register_sqlspec_cli
[^init-plugin]: repo:src/py/vertebra/framework/_plugins.py::InitPlugin
[^di-provider]: repo:src/py/vertebra/framework/di/_core.py::Provider
[^alchemy-factory]: repo:src/py/vertebra/extensions/alchemy/plugin.py::create_alchemy_plugin
[^native-tests]: repo:src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py::test_litestar_free_subprocess_boot_and_query
[^boundary-tests]: repo:src/py/tests/unit/extensions/test_import_boundaries.py::test_native_sqlspec_plugin_and_cli_have_zero_litestar_imports
[^factory-tests]: repo:src/py/tests/unit/extensions/sqlspec/test_config_generics.py::test_create_sqlspec_plugin_framework_selection
[^upstream-litestar-plugin]: https://github.com/litestar-org/sqlspec/blob/main/sqlspec/extensions/litestar/plugin.py
[^guidelines]: repo:.agents/bundles/product/product-guidelines.md
[^kb-sqlspec]: repo:.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
[^kb-sqlspec-limits]: repo:.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
[^docs-extensions]: repo:docs/usage/extensions.md
[^docs-databases]: repo:docs/usage/databases.md
[^changelog]: repo:docs/changelog/index.md
[^root-changelog]: repo:CHANGELOG.md
