# Planner Notes: ch08-typescript-client

## Files Written

- `spec.md`
- `tasks/t01-a2ui-path-copy.md`
- `tasks/t02-react-key-snapshot.md`
- `tasks/t03-react-stable-identities.md`
- `tasks/t04-angular-plain-injectable.md`
- `tasks/t05-minify-bundle.md`
- `tasks/t07-svelte-data-dedupe.md`
- `tasks/t08-store-lazy-load.md`
- `tasks/t09-shared-abort-helpers.md`
- `tasks/t10-dead-exports-defaults.md`
- `tasks/t11-message-allocations.md`
- `tasks/t12-knowledge-sync.md`

## Task Summaries

- t01 — A2UI path copy-on-write checked with `toStrictEqual` against a verbatim full-clone oracle at every step of a seeded sequence, plus a `Date`-in-merge-patch row that pins the `rpcObject` check, with `a2ui.bench.ts`; also the `parseComponent` spread and unused child HTML (R8.1, R8.9).
- t02 — `QueryCache.versionOf(key)` stamped before listeners run, and a per-key `useSyncExternalStore` snapshot; the React mock gains bail-out and wake counts (R8.2).
- t03 — `useCallback` for `mutate`, one shared disabled-query promise, `settledPromise ??=` after `set`; kept only if the render count drops (R8.7).
- t04 — Plain `Injectable({ providedIn: "root" })(ClientService)` plus the metadata property the decorator lowering defines; build-output property diff and helper grep (R8.3).
- t05 — `minifyWhitespace` and `minifySyntax`; export, error-message, declaration, and size checks between two builds (R8.4).
- t07 — Identity-deduped Svelte `.data` store; kept only if the emission count drops (R8.8).
- t08 — Lazy `localStorage` load, pinned observable differences including `delete` after a storage error, `store.bench.ts` (R8.10).
- t09 — `src/internal/abort.ts` with the identical abort helpers; `mcp_protocol.ts` re-exports `isRequestCompatibleSignal` for its jsdom test (R8.9).
- t10 — Dead re-exports, `BoundedKeySet.clear`, `toError` export, retry defaults, shared loopback check, a built-entry export diff, and a `.d.ts` hash diff; one commit whose body lists every item (R8.9).
- t11 — SSE line, ACP frame, WASM codec, and clock allocations, with pin tests first; one commit whose body lists every site (R8.9).
- t12 — Knowledge chapters describe the kept changes and name their benchmark cases; no numbers.

## Root Spec Issues

- The root knowledge table's row for `client-and-adapter-subpaths.md` reads "Dev middleware fallback path". t12 also records the plain `Injectable` call and the minified build there; the row could name both.
- The chapter spec's "Task size exceptions" paragraph states why t01 (340 lines), t09, t10, and t11 exceed the per-worksheet limits.
- Task numbers skip t06; R8.6 is unassigned, and the heartbeat timer is a chapter non-goal.
- Lead corrections from verification at `plan_commit`:
  - The `package.json` imports in `acp.ts` and `mcp_protocol.ts` are named imports, which esbuild tree-shakes, so they are not planned.
  - The knowledge chapter calls the idempotency set `BoundedLruSet` in the `SseClient` and `WebSocketClient` rows; the class is `BoundedKeySet`.
  - The subpath pattern chapter says `DevMiddleware` falls back to `dist/`; it falls back to `src/` only.

## Open Questions

- None.
