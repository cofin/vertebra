---
okf_version: "0.2"
kind: task
flow_id: native-http-and-data-ergonomics
task_id: t10
title: User Guides, CLI Reference Sync, and Changelogs
state: completed
sources:
  - id: framework_docs
    path: ../../../../../docs/usage/framework-features.md
  - id: queue_docs
    path: ../../../../../docs/usage/queues-and-realtime.md
  - id: ext_docs
    path: ../../../../../docs/usage/extensions.md
  - id: changelog
    path: ../../../../../CHANGELOG.md
commit: c2cfa6da
---

# t10: User Guides, CLI Reference Sync, and Changelogs

## Scope

Document all Spec 3 features and keep reference/changelog artifacts synchronized[^framework_docs][^queue_docs][^ext_docs][^changelog]:
- Update `docs/usage/framework-features.md` (native middleware, `CORSConfig`, `CompressionConfig`, `ProxyHeadersConfig`, `AllowedHostsConfig`, `RequestLoggingConfig`, `KeyValueStoreProtocol`, `ServerSideSessionConfig`).
- Update `docs/usage/queues-and-realtime.md` (callable `@task`, DI-in-Tasks, `TaskExecutionContext`, `NonRetryableError`, introspection/DLQ/events, `BackgroundResponse`, `SQLiteQueueBackend`, `vtb queues`).
- Update `docs/usage/extensions.md` (native `AlchemyPlugin`, `create_service_provider`, `create_filter_dependencies`, `vtb db`, `SQLSpecStore`, `SQLAlchemyStore`).
- Sync `docs/reference/cli.md` (for `vtb queues`), `CHANGELOG.md`, and `docs/changelog/index.md`.
- Keep all code blocks `<= 84` characters wide, `<= 14` H2+H3 headings per page, zero `make` commands, and `gmake docs` exit 0.

## Verification

- `gmake docs`
- `uv run --no-sync pytest src/py/tests/unit/docs -q`

[^framework_docs]: `docs/usage/framework-features.md`
[^queue_docs]: `docs/usage/queues-and-realtime.md`
[^ext_docs]: `docs/usage/extensions.md`
[^changelog]: `CHANGELOG.md`
