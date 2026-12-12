---
type: Task
id: "perf-headroom:ch08:t04"
chapter_id: ch08-typescript-client
title: Plain Injectable call in the Angular adapter
description: "ClientService is declared as a plain class, registered with a plain Injectable call, and given the same metadata property the decorator lowering defines, so esbuild emits no decorator helpers and the class's own properties stay the same."
status: stable
state: pending
priority: P2
verification_strategy: build_output_diff
worksheet_format: compact
depends_on: []
read_set:
  - src/ts/vertebra-client/src/angular/index.ts
  - src/ts/vertebra-client/tests/angular.test.ts
  - src/ts/vertebra-client/tsconfig.json
  - src/ts/vertebra-client/tsup.config.ts
files:
  - src/ts/vertebra-client/src/angular/index.ts
  - src/ts/vertebra-client/tests/angular.test.ts
tests:
  - src/ts/vertebra-client/tests/angular.test.ts
estimated_loc: 60
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: angular
    resource: repo:src/ts/vertebra-client/src/angular/index.ts::ClientService
    title: "Decorated Angular service"
  - id: tsconfig
    resource: repo:src/ts/vertebra-client/tsconfig.json
    title: "No experimentalDecorators, target ES2022"
  - id: angular-tests
    resource: repo:src/ts/vertebra-client/tests/angular.test.ts
    title: "Angular adapter tests with a mocked @angular/core"
tags: [angular, bundle-size]
---

# ch08:t04 — Plain Injectable Call in the Angular Adapter

## Objective & Scope Boundary

Remove esbuild's decorator helpers from the build output without changing what `ClientService` looks like at runtime (R8.3).[^angular]

`tsconfig.json` has no `experimentalDecorators` and targets ES2022, and tsup takes its target from it.[^tsconfig] esbuild therefore treats `@Injectable(...)` as a standard decorator. The 2026-11-26 build in the primary checkout's `dist/` lowers it like this:

- `__decoratorStart(null)` creates the decorator state, whose metadata slot is `Object.create(null)`, because the class has no base class.
- `__decorateElement` sets `name` to `"ClientService"` (the value and attributes the class already has), then calls the `Injectable({ providedIn: "root" })` decorator with the class and a context object.
- `__decoratorMetadata` then gives the class an own data property keyed `Symbol.metadata`, or `Symbol.for("Symbol.metadata")` when the runtime lacks `Symbol.metadata` (Node 25 lacks it). The property is enumerable, writable, and configurable, and its value is the empty null-prototype object.
- `__runInitializers` runs no initializer, because `Injectable` registers none.
- The helpers live in one 4,107-byte shared chunk that 17 entry files import. `ClientService` is the only decorated class in `src/`.

Run against that build, `metadata.mjs` below prints the metadata row beside `__annotations__`, `ɵfac`, `ɵprov`, `length`, `name`, and `prototype`. The build predates the current sources, and this worktree has no build output, so the task confirms the lowering on a fresh build before editing.

Out of scope: `injectQuery`, `injectMutation`, and Angular peer ranges.

## Bounded Read Manifest

- `src/angular/index.ts`: `ClientService`.
- `tests/angular.test.ts`: the hoisted `angularRuntime` mock and `loadAngularAdapter`, which transpiles the source with `experimentalDecorators: true`.

## Contracts & Edge Cases

- Declare `export class ClientService { ... }` with no decorator. Directly after it, add `Injectable({ providedIn: "root" })(ClientService);`.
- Then reproduce the metadata property exactly as `__decoratorMetadata` defines it:

  ```ts
  const metadataKey: symbol = (Symbol as { metadata?: symbol }).metadata ?? Symbol.for("Symbol.metadata");
  Object.defineProperty(ClientService, metadataKey, {
    value: Object.create(null),
    enumerable: true,
    writable: true,
    configurable: true,
  });
  ```

  esbuild's helper assigns when the key is not inherited and defines it otherwise; both paths produce this descriptor.
- Angular's `Injectable(options)` returns a type decorator that takes the class and returns it. The lowering called that same function with an extra context argument it ignores, so the registration is the same.
- `Injectable(options)` now runs after the class body instead of before it. It has no side effect of its own; only its returned decorator registers.
- Do not mark the call `/* @__PURE__ */`. Its result is discarded, so a pure mark would let esbuild delete the registration.
- If the fresh build emits something other than the lowering above, reproduce what it emits instead; the metadata check below decides.
- Keep rule: the change stays only if `sizes.mjs` reports lower `raw` and `gzip` totals after the edit. Otherwise restore the decorator and record the numbers.
- The `.d.ts` for `ClientService` keeps the same class shape.

## Test Matrix

Extend `angularRuntime.Injectable` in `tests/angular.test.ts` to record each call's options and each class its returned decorator receives. Leave the record out of `reset()`, because the adapter loads once at file scope.

| Test | Assertion |
| --- | --- |
| Registration | Exactly one `Injectable` call with `{ providedIn: "root" }`, and its decorator receives `ClientService` |
| Metadata property | `ClientService` has an own property at `Symbol.metadata ?? Symbol.for("Symbol.metadata")` that is enumerable, writable, and configurable, whose value is an empty object with a `null` prototype |
| Existing lifecycle test | Passes unchanged |

The registration row passes against the current code too. The metadata row fails against it, because the test transpiles with `experimentalDecorators: true`, which defines no metadata. The build-output metadata check is the equivalence proof.[^angular-tests]

Save `metadata.mjs` to `$SCRATCH`. Run from `src/ts/vertebra-client`, it prints every own property of the built `ClientService` with its attributes. It does not read accessor values, because Angular's `ɵprov` and `ɵfac` getters need the Angular compiler.

```js
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const { ClientService } = await import(pathToFileURL(resolve("dist/angular/index.js")).href);
const shape = (value) =>
  value !== null && typeof value === "object"
    ? { proto: Object.getPrototypeOf(value) === null ? "null" : "object", keys: Reflect.ownKeys(value).map(String) }
    : { type: typeof value, value: typeof value === "string" ? value : null };
const rows = Reflect.ownKeys(ClientService).map((key) => {
  const d = Object.getOwnPropertyDescriptor(ClientService, key);
  return [String(key), d.enumerable, d.configurable, "value" in d ? [d.writable, shape(d.value)] : "accessor"];
});
console.log(JSON.stringify(rows.sort((a, b) => a[0].localeCompare(b[0])), null, 1));
```

## Verification

```bash
source .tmp/bench-env.sh
make lint-ts
(cd src/ts/vertebra-client && NODE_OPTIONS="--localstorage-file=${TMPDIR:-/tmp}/vertebra-vitest-localstorage" bunx vitest run --reporter=dot tests/angular.test.ts)
make ts-build
grep -rlE "__decorateElement|__decoratorStart|__runInitializers" src/ts/vertebra-client/dist --include=*.js
(cd src/ts/vertebra-client && node $SCRATCH/metadata.mjs > $SCRATCH/metadata-<phase>.json && node $SCRATCH/sizes.mjs dist > $SCRATCH/sizes-<phase>.json)
diff $SCRATCH/metadata-before.json $SCRATCH/metadata-after.json
```

Run the build, `grep`, `metadata.mjs`, and `sizes.mjs` steps before the edit with `<phase>` set to `before`, then after it with `after`. Before the edit, confirm that the `grep` lists at least one file and that `metadata-before.json` holds a `Symbol(Symbol.metadata)` row. After the edit, the `grep` lists none and the `diff` prints nothing.

## Acceptance Criteria

- No file under `dist/` contains `__decorateElement`, `__decoratorStart`, or `__runInitializers`.
- The built `ClientService` has the same own properties and attributes before and after.
- `raw` and `gzip` drop, or the decorator is restored under the keep rule.
- The commit body records the before and after `sizes.mjs` output and the before `grep` hits.
- `tests/angular.test.ts` passes.

[^angular]: repo:src/ts/vertebra-client/src/angular/index.ts::ClientService
[^tsconfig]: repo:src/ts/vertebra-client/tsconfig.json
[^angular-tests]: repo:src/ts/vertebra-client/tests/angular.test.ts
