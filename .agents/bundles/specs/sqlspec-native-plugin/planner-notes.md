# Planner Notes: sqlspec-native-plugin

## Files Written

- `spec.md`
- `tasks/t01-distinct-type-keys.md`
- `tasks/t02-replica-and-routing-sessions.md`
- `tasks/t03-factory-option-forwarding.md`
- `tasks/t04-litestar-free-proof.md`
- `tasks/t05-docs-and-knowledge.md`

## Task Summaries

- `sqlspec-native-plugin:t01` — Register a type key for every driver or connection type held by one DI-enabled config. Shared types keep the default-binding rule.
- `sqlspec-native-plugin:t02` — Add replica session, replica connection, and opt-in routing session DI keys. They finalize through the existing per-binding hooks via a secondary bucket.
- `sqlspec-native-plugin:t03` — Forward `create_sqlspec_plugin` keyword options to the selected plugin constructor.
- `sqlspec-native-plugin:t04` — Replace the subprocess Litestar check with a static import-closure gate and an in-process boot with `litestar` blocked.
- `sqlspec-native-plugin:t05` — Update the usage guides, the 0.12.0 changelog entry, and both SQLSpec knowledge chapters.

## Root Spec Issues

None. The issue is stale against this branch: the native `SQLSpecPlugin`, CLI integration, commit modes, pool lifecycle, and multi-config key validation already ship. Section 1.2 of the spec records the differences.

## Open Questions

The plan is at revision 2. Independent review findings SQ-01 to SQ-03 are applied. The first three items below are the plan's current defaults; the user can override any of them at approval.

1. **Factory default host (default: keep `framework="litestar"`).** `create_sqlspec_plugin` and `create_alchemy_plugin` both default to Litestar, and the plan keeps both. Switching both to `"vertebra"` would need a follow-up spec.
2. **Replica and routing scope (default: t02 stays in scope).** The issue asks for read routing. t02 adds replica and routing DI keys without routing middleware.
3. **Subprocess test (default: removed).** t04 replaces it with a static closure gate over imports and module-level loader calls. It adds an in-process boot with every Litestar `sys.modules` key, including cached submodules, set to `None`.
4. **Proxy driver type (documented, not fixed).** A brokered `ProxyAsyncConfig` reports the wrapped config's `driver_type`, while its sessions are `ProxyAsyncDriver` instances. `sqlspec-limitations.md` records this.
