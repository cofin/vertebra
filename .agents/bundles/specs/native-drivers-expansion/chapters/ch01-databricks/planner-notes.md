# ch01-databricks Planner Notes

## Files Written

- `spec.md`
- `tasks/t01-fix-tls-doc-comment.md` through `tasks/t36-native-stubs-data-doc.md` (36 worksheets)

## Task Summaries

- `t01`..`t03`: TLS doc fix, crate manifests (version read from bumpversion), workspace member and crate root.
- `t04`..`t09`: errors, token source, codec types, REST models, Arrow IPC writer, Arrow rows.
- `t10`..`t11`: REST submit/poll/cancel with `result_compression` fallback; results and presigned downloads.
- `t12`..`t16`: Thrift protocol, request encoders, response decoders with `directResults`, session flow, fetch loop.
- `t17`: unified facade, Thrift parameter forwarding, `ring` audit.
- `t18`..`t22`: sync cursor, async cursor, sync client, async client and stub, extension tests.
- `t23`..`t29`: CLI auth, token provider, config, core, sync driver, async driver, exports and registry.
- `t30`..`t36`: root pyproject, wheel scripts and Makefile, CI and release, sibling excludes with packaging test, shared tests, docs.

## Open Questions

- Thrift field ids follow `databricks-sql-python`; the opt-in live cluster test in `t34` is the only check against a real server.
