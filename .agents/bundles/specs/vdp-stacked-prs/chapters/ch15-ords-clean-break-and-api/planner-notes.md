# Planner Notes — `ch15-ords-clean-break-and-api`

## Files Written

- `.agents/bundles/specs/vdp-stacked-prs/chapters/ch15-ords-clean-break-and-api/spec.md`
- `.agents/bundles/specs/vdp-stacked-prs/chapters/ch15-ords-clean-break-and-api/tasks/t01-ords-package-session-and-sync.md`
- `.agents/bundles/specs/vdp-stacked-prs/chapters/ch15-ords-clean-break-and-api/tasks/t02-ords-server-qbe-pagination-and-arrow.md`
- `.agents/bundles/specs/vdp-stacked-prs/chapters/ch15-ords-clean-break-and-api/tasks/t03-ords-client-duality-and-gateway.md`
- `.agents/bundles/specs/vdp-stacked-prs/chapters/ch15-ords-clean-break-and-api/tasks/t04-ts-client-wheels-tests-and-docs.md`

## Task Summaries

- `ch15:t01` — Clean-break replaces `python/vertebra/extensions/apex/` with `python/vertebra/extensions/ords/` (including `ords.apex`), fixes real `AsyncOraclePool` (`lease()`/`acquire()`+`release(discard=...)`, `set_session_attrs` without `setattr`) and opt-in `ApexSessionManager` scoping, adds asymmetric JWKS (`RS256`/`ES256` + leeway via `JWKSVerifier`), and backs `ApexOfflineSyncEngine` with `AsyncCacheStore`/`SQLSpecStore`.
- `ch15:t02` — Builds `vertebra.extensions.ords.server` with allowlisted typed ORDS QBE (`?q={...}`) SQL compilation across 12 operators, `limit`/`offset`/`orderBy` pagination, canonical ORDS JSON envelopes (`items`, `hasMore`, `limit`, `offset`, `count`, `links`), and `Accept: application/vnd.apache.arrow.stream` Arrow IPC negotiation.
- `ch15:t03` — Completes `vertebra.extensions.ords.{client,duality,apex/gateway}` with structured `ORDSError`, pluggable OAuth2 client-credentials / Bearer / custom-header auth providers, canonical `/ords/<schema>/<view>/` full CRUD + `If-Match` on `DualityViewMCPHandler`, and all 5 HTTP verbs on `ApexGateway.execute_ords_rest`.
- `ch15:t04` — Clean-break renames `@vertebra/client/apex` to `@vertebra/client/ords` and `@vertebra/client/ords/apex`, rebuilds and syncs `python/vertebra/server/_js/bundle/`, updates wheel exclusion/inclusion manifests, migrates all remaining unit tests, and updates Zensical docs, skills, and OKF chapters (`oracle-ords.md`).

## Root Spec Issues

- None.

## Open Questions

None.
