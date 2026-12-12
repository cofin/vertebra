---
type: Spec
parent_flow: perf-headroom
chapter_id: ch08-typescript-client
title: TypeScript Client
description: Shrink the served client bundle, cut React and Svelte re-renders, copy only the touched A2UI path, defer storage work to first use, and remove duplicated and dead client code.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch01-bench-baseline]
planning_quality: standard
planning_degraded_reason: null
replan_trigger: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: "2026-12-11T22:00:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Ranked non-breaking speed-ups, including client items 6, 13, 14, and 15"
  - id: tsup
    resource: repo:src/ts/vertebra-client/tsup.config.ts
    title: "Client build configuration"
  - id: a2ui
    resource: repo:src/ts/vertebra-client/src/agent/a2ui.ts::upsertAtPointer
    title: "A2UI data model updates clone the whole model"
  - id: react-cache
    resource: repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache
    title: "Query cache with one cache-wide version"
  - id: react-hooks
    resource: repo:src/ts/vertebra-client/src/react/index.tsx::useQuery
    title: "React query and mutation hooks"
  - id: angular
    resource: repo:src/ts/vertebra-client/src/angular/index.ts::ClientService
    title: "Decorated Angular service"
  - id: store
    resource: repo:src/ts/vertebra-client/src/store/index.ts::SessionStore
    title: "Session store that scans storage on import"
  - id: bench-env
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release Benchmark Environment entry point"
tags: [typescript, client, bundle-size, react, a2ui]
---

# TypeScript Client

<!-- truth: start -->
- The client build minifies whitespace and syntax and keeps every identifier, so export names, class names, and error messages stay the same.[^tsup]
- `ClientService` registers through a plain `Injectable({ providedIn: "root" })(ClientService)` call, keeps the decorator metadata property the build defines today, and no build output contains decorator helpers.[^angular]
- A2UI data model updates copy only the containers along the pointer path; earlier snapshots are never mutated.[^a2ui]
- `useQuery` re-renders only when its own key settles, is set, or is invalidated; `cache.version` and `onChange` keep their behaviour.[^react-cache][^react-hooks]
- A stale `useQuery` entry no longer refetches because an unrelated key settled. `QueryCache.versionOf(key)` is the one new public method.
- `mutate`, the disabled-query promise, and the settled promise after `cache.set` keep stable identities.
- The Svelte `.data` store emits only when the data object changes identity.
- `SessionStore` reads `localStorage` on first access; a storage error surfaces there, not at import.[^store]
- Abort helpers with identical bodies exist once in `src/internal/abort.ts`; the dead re-export, repeated retry defaults, unused internal methods, and listed per-message allocations are gone.
- Every `package.json` `exports` entry and every exported symbol and type stays.
<!-- truth: end -->

## 1. Specification, Context & Provenance

The client ships inside the Python wheel and is served unbundled to browsers under `/__vertebra/client/*`, so every byte and every extra module request reaches users who import it natively.[^headroom]

Items 6, 13, 14, and 15 of the research note rank the client work.[^headroom] Byte counts there come from a 2026-11-26 build, before the sources roughly tripled, so this chapter treats them as indicative and measures again.

Verified at `plan_commit`:

- `upsertAtPointer` and `deleteAtPointer` start with `cloneObjectSafe(root)`, and `deepMergeObjects` clones its base at every depth.[^a2ui]
- `useQuery` reads `cache.version` as its external-store snapshot, and `QueryCache.notify` bumps that version on every settle, set, and invalidate.[^react-hooks][^react-cache]
- `ClientService` uses decorator syntax, and `tsconfig.json` has no `experimentalDecorators`, so esbuild lowers it through `__decoratorStart`, `__decorateElement`, and `__runInitializers`.[^angular] The 2026-11-26 build in the primary checkout's `dist/` puts these helpers in one 4,107-byte shared chunk that 17 entry files import. The lowering also gives the class an own enumerable `Symbol.metadata` property (keyed `Symbol.for("Symbol.metadata")` where the runtime has no `Symbol.metadata`, as Node 25 does) holding an empty null-prototype object.
- `tsup.config.ts` sets `minify: false`.[^tsup]
- `export const store = new SessionStore()` scans `localStorage` when the module loads.[^store]

## 2. Requirements, Concrete Contracts & Architecture

| ID | Requirement | Size | Tasks |
| --- | --- | --- | --- |
| R8.1 | A2UI data model updates copy only the containers along the pointer path; earlier snapshots are never mutated. | E | t01 |
| R8.2 | `useQuery` re-renders only when its own key settles, is set, or is invalidated; `cache.version` and `onChange` keep their behaviour. A stale query no longer refetches because an unrelated key settled. | E | t02 |
| R8.3 | The Angular service registers through a plain `Injectable(...)` call and the build emits no decorator helper chunk. | M | t04 |
| R8.4 | The build minifies whitespace and syntax and keeps every identifier. | M | t05 |
| R8.7 | `mutate`, the disabled-query promise, and the settled promise keep stable identities across renders. | E | t03 |
| R8.8 | The Svelte `.data` store emits only when the data object changes identity. | E | t07 |
| R8.9 | Abort helpers with identical bodies exist once; the dead `computeBackoffDelay` re-export, repeated retry defaults, unused internal methods, and listed per-message allocations are removed. | | t01, t09, t10, t11 |
| R8.10 | The session store reads `localStorage` on first access; a storage error surfaces there, not at import. | E | t08 |

### Contracts

**Public surface.** Every `exports` entry of `package.json` and every symbol and type each entry exports stays. Nothing observable at runtime changes except what R8.2 and R8.10 state: a stale query no longer refetches because an unrelated key settled, `QueryCache` gains `versionOf(key: string): number` (t02), and a storage error surfaces on first store access instead of at import (t08). t04 keeps the `ClientService` metadata property the decorator lowering defines today.

**Environment.** Every Verification block and the chapter check start with `source .tmp/bench-env.sh`, the entry point of the ch01 Release Benchmark Environment.[^bench-env] No task edits a Python file. The one Python command in the chapter is t05's two pytest files, run with `uv run --no-sync` inside that environment. `make ts-build` writes only `src/ts/vertebra-client/dist/` and `src/py/vertebra/server/_js/bundle/` inside the worktree.

**Measurement procedure.** Every `M` and `E` task follows one of these and records its numbers in the commit body.

- **Bench runs** (t01, t08) use Vitest bench files under `tests/bench/`. `vitest run` does not collect them; `make lint-ts` type-checks and lints them.
  1. Add the bench file and run it once against the unchanged source.
  2. Copy each source file the task edits to `$SCRATCH/before/`. Make the change, then copy the edited files to `$SCRATCH/after/`.
  3. Five times, alternately: copy the `before` files into place and run `bunx vitest bench --run <bench file> --outputJson $SCRATCH/<task>-before-<i>.json`; copy the `after` files into place and run the same with `after`.
  4. Leave the `after` files in place. Per bench case, record the median `hz` of the five before runs and of the five after runs. The spread is the larger of the two sides' maximum minus minimum `hz`.
  5. Keep rule: the change stays only if the after median exceeds the before median by more than the spread. Otherwise revert the source change, keep the bench file and the tests, and record the result.
- **Count runs** (t02, t03, t07) record deterministic render or emission counts from the task's tests, before and after. The change stays only if the measured count drops.
- **Build-output runs** (t04, t05) build twice back to back with `make ts-build`, once before and once after the change. Copy `src/ts/vertebra-client/dist` to `$SCRATCH/dist-before` after the first build. Run `node $SCRATCH/sizes.mjs <dist dir>` from `src/ts/vertebra-client` on both. The change stays only if `raw` and `gzip` both drop.

`$SCRATCH` is a directory outside the repository, such as `${TMPDIR:-/tmp}/ch08`. `sizes.mjs` prints the JavaScript file count, the raw and gzip byte totals, and the static-import closure size of `index.js` and `react/index.js`:

```js
import { readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { gzipSync } from "node:zlib";

const dist = resolve(process.argv[2] ?? "dist");
const files = [];
const walk = (dir) => {
  for (const name of readdirSync(dir)) {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) walk(path);
    else if (path.endsWith(".js")) files.push(path);
  }
};
walk(dist);
const all = Buffer.concat(files.map((file) => readFileSync(file)));
const STATIC_IMPORT = /(?:^|;|\n)\s*(?:import|export)\s*(?:[^'";]*?from\s*)?["'](\.{1,2}\/[^"']+)["']/g;
const closure = (entry) => {
  const seen = new Set();
  const stack = [join(dist, entry)];
  while (stack.length > 0) {
    const file = stack.pop();
    if (seen.has(file)) continue;
    seen.add(file);
    for (const match of readFileSync(file, "utf8").matchAll(STATIC_IMPORT)) stack.push(resolve(dirname(file), match[1]));
  }
  return [...seen].reduce((total, file) => total + statSync(file).size, 0);
};
console.log(JSON.stringify({
  files: files.length,
  raw: all.length,
  gzip: gzipSync(all, { level: 9 }).length,
  rootClosure: closure("index.js"),
  reactClosure: closure("react/index.js"),
}));
```

**Built-entry export check.** t05 and t10 compare the runtime exports of every built entry before and after their change, and the sha256 of every built `.d.ts` file with the declaration hash command in t05's Test Matrix; both diffs print nothing. Save `exports.mjs` to `$SCRATCH` and run it from `src/ts/vertebra-client` after each `make ts-build`. An entry that fails to import must fail identically in both reports.

```js
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const pkg = JSON.parse(readFileSync("package.json", "utf8"));
const report = {};
for (const [subpath, target] of Object.entries(pkg.exports)) {
  try {
    const mod = await import(pathToFileURL(resolve(target.import)).href);
    report[subpath] = Object.keys(mod)
      .sort()
      .map((name) => [name, typeof mod[name], typeof mod[name] === "function" ? mod[name].name : null]);
  } catch (error) {
    report[subpath] = `import failed: ${String(error)}`;
  }
}
console.log(JSON.stringify(report, null, 1));
```

**Task size exceptions.** Four tasks exceed the plan's per-worksheet limits, and each stays one task:

- t01 (`a2ui-path-copy`, 340 estimated lines) exceeds 250 lines because its test file carries a verbatim copy of today's clone functions as the full-clone oracle.
- t09 (`shared-abort-helpers`, 6 source files), t10 (`dead-exports-defaults`, 7), and t11 (`message-allocations`, 4) each touch more than three source files because each applies one mechanical change across modules. t10 and t11 each land as one commit whose body lists every item.

**Test seams.** Tests go through public exports and the existing test file for each module. They mock peers (`react`, `svelte`, `@angular/core`), globals (`fetch`, `WebSocket`, `localStorage`), and nothing in `src/`. No test asserts build configuration or package versions.

### Architecture

No module gains a responsibility. Three internal seams change:

- `src/internal/abort.ts` holds `abortReason`, `assertNotAborted`, `isRequestCompatibleSignal`, `raceWithAbort`, and `forwardAbort` (t09).
- `src/internal/url.ts` holds the loopback host check shared by `HttpClient` and `WebSocketClient` (t10).
- `QueryCache` keeps a per-key version stamp beside its cache-wide version (t02).

### Non-Goals / Out-of-Scope

- Identifier minification, Vue `shallowRef`, `SessionStore` skipping equal-value notifications, removing the foreign-realm branches in `csrf.ts`, and a synchronous ACP notification path. Each changes observable behaviour.
- A single re-arming WebSocket heartbeat timeout timer; R8.6 is unassigned in this plan. Re-arming from a timer callback is subject to browser timer throttling in hidden tabs: after a chain of five nested timers in a page hidden for more than five minutes, wake-ups align to one minute, so a missed heartbeat could be detected up to about a minute later than today. Every inbound frame keeps clearing and re-creating the timeout.
- Loading the WebSocket module lazily in `HttpClient.subscribe()`. A test pins synchronous socket creation, and a failed chunk load would be a new failure mode.
- Repairing the dev hot-reload script that `DevMiddleware` injects. A complete repair is a feature fix, and the root spec records the defects as leads:
  1. Connecting the injected client starts a 45-second reconnect loop, because the middleware never pings.
  2. An inline module script is blocked under `script-src 'self'`.
  3. Under the native dev server, no code sends events on the middleware's socket.
  4. The source fallback serves TypeScript as JavaScript.
- Dropping source maps from the wheel.
- A new lean HTTP-only subpath. It would be additive and would not help existing imports.
- Removing the `valibot` devDependency. `src/py/tests/unit/build/codegen/test_codegen_valibot.py` needs it.
- Merging the two signal-combining functions in `mcp.ts` and `webmcp.ts`. They differ in reason precedence and in the `AbortSignal.any` feature check.
- Folding `waitForSignal` in `client.ts` into `raceWithAbort`. It rejects with the raw `signal.reason` and passes non-promise values through.
- Removing the second header copy in `TraceContext.injectHeader`. A `__proto__` key in the input makes the one-copy form return an object with a different prototype.

### Failure Modes / Invariants

- No container reachable from an earlier A2UI snapshot is ever written. Every update result deep-equals the result the full-clone functions produce.
- When one key refetches, every component that holds that key's old promise still re-renders.
- `invalidate()` without a pattern and `useMutation` success still re-render every mounted query.
- A stale `useQuery` entry no longer refetches when an unrelated key settles. It refetches when its own key changes, its arguments change, or it remounts.
- A `SessionStore` storage error surfaces from the first `get`, `set`, or `delete` instead of from the module import. Later `get` calls read memory only; a `user:` `delete` still calls `localStorage.removeItem` and throws on every call.
- The `ClientService` registration call carries no `/* @__PURE__ */` annotation, because its result is discarded and a pure mark would let esbuild drop it.
- `ClientService` keeps the own properties it has in today's build, including the metadata property.

## 3. Documentation & OKF Knowledge Plan

| File | Change | Task |
| --- | --- | --- |
| `knowledge/domains/frontend/bundler-and-client-sdk.md` | Per-key query version; storage read on first access; `BoundedKeySet` name in the `SseClient` and `WebSocketClient` rows | t12 |
| `knowledge/patterns/typescript/client-and-adapter-subpaths.md` | Minified build; plain `Injectable` call; source-only fallback for `DevMiddleware` and `sync_wheel_client` | t12 |
| `knowledge/architecture/frontend/bundler-hmr-and-ssr.md` | Checked for stale text; edited only where t01–t11 make it wrong | t12 |

No earlier chapter in the stack edits these files. No user guide under `docs/` changes: no public behaviour changes, and `docs/reference/typescript-client.md` names no removed internal.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R8.1 | ch08:t01 |
| R8.2 | ch08:t02 |
| R8.3 | ch08:t04 |
| R8.4 | ch08:t05 |
| R8.7 | ch08:t03 |
| R8.8 | ch08:t07 |
| R8.9 | ch08:t01, ch08:t09, ch08:t10, ch08:t11 |
| R8.10 | ch08:t08 |
| Knowledge rows | ch08:t12 |

## 5. Implementation Plan

- [ ] **ch08:t01** — A2UI updates copy only the pointer path. ([t01-a2ui-path-copy.md](tasks/t01-a2ui-path-copy.md))
- [ ] **ch08:t02** — `useQuery` subscribes to its own key. ([t02-react-key-snapshot.md](tasks/t02-react-key-snapshot.md))
- [ ] **ch08:t03** — Stable `mutate` and query promises. ([t03-react-stable-identities.md](tasks/t03-react-stable-identities.md))
- [ ] **ch08:t04** — Plain `Injectable` call in the Angular adapter. ([t04-angular-plain-injectable.md](tasks/t04-angular-plain-injectable.md))
- [ ] **ch08:t05** — Whitespace and syntax minification. ([t05-minify-bundle.md](tasks/t05-minify-bundle.md))
- [ ] **ch08:t07** — Svelte `.data` emits on identity change. ([t07-svelte-data-dedupe.md](tasks/t07-svelte-data-dedupe.md))
- [ ] **ch08:t08** — Session store reads storage on first access. ([t08-store-lazy-load.md](tasks/t08-store-lazy-load.md))
- [ ] **ch08:t09** — Shared abort helpers. ([t09-shared-abort-helpers.md](tasks/t09-shared-abort-helpers.md))
- [ ] **ch08:t10** — Dead exports and repeated defaults. ([t10-dead-exports-defaults.md](tasks/t10-dead-exports-defaults.md))
- [ ] **ch08:t11** — Per-message allocations. ([t11-message-allocations.md](tasks/t11-message-allocations.md))
- [ ] **ch08:t12** — Knowledge chapters describe the client. ([t12-knowledge-sync.md](tasks/t12-knowledge-sync.md))

Order: t02 before t03; t04 before t05; t09 before t10; t09 before t11; t12 last. Every other pair is independent and shares no file.

Chapter check (under 60 seconds on a warm install):

```bash
source .tmp/bench-env.sh
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run --reporter=dot tests/agent/a2ui.test.ts tests/react.test.ts tests/client.test.ts tests/angular.test.ts tests/realtime.test.ts tests/svelte.test.ts tests/store.test.ts tests/csrf.test.ts tests/agent/mcp.test.ts tests/agent/a2a.test.ts tests/agent/stream.test.ts tests/webmcp.jsdom.test.ts tests/acp.test.ts tests/wasm.test.ts tests/live.test.ts)
```

The check is TypeScript only, because no task edits a Python file. t05's two pytest files run in its own Verification block, after the `make ts-build` they depend on. Benches, builds, and `make ts-test` run per task, not in the chapter check.

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- The chapter depends on ch01-bench-baseline for `.tmp/bench-env.sh` and stacks after ch07 in the pull-request series.
- `node_modules` is not installed in this worktree; run `make ts-install` once before the first task.
- `src/py/vertebra/server/_js/bundle/` is absent until `make ts-build` runs; `DevMiddleware` then serves TypeScript sources.

[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^tsup]: repo:src/ts/vertebra-client/tsup.config.ts
[^a2ui]: repo:src/ts/vertebra-client/src/agent/a2ui.ts::upsertAtPointer
[^react-cache]: repo:src/ts/vertebra-client/src/react/cache.ts::QueryCache
[^react-hooks]: repo:src/ts/vertebra-client/src/react/index.tsx::useQuery
[^angular]: repo:src/ts/vertebra-client/src/angular/index.ts::ClientService
[^store]: repo:src/ts/vertebra-client/src/store/index.ts::SessionStore
[^bench-env]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
