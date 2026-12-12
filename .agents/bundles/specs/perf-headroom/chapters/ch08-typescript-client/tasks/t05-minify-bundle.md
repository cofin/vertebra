---
type: Task
id: "perf-headroom:ch08:t05"
chapter_id: ch08-typescript-client
title: Whitespace and syntax minification
description: tsup minifies whitespace and syntax but not identifiers, and an export, name, and error-message comparison of the before and after builds proves the public runtime surface is unchanged.
status: stable
state: pending
priority: P1
verification_strategy: build_output_diff
worksheet_format: compact
depends_on: ["perf-headroom:ch08:t04"]
read_set:
  - src/ts/vertebra-client/tsup.config.ts
  - src/ts/vertebra-client/package.json
  - src/ts/vertebra-client/scripts/sync-bundle.mjs
files:
  - src/ts/vertebra-client/tsup.config.ts
tests: []
estimated_loc: 5
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: tsup
    resource: repo:src/ts/vertebra-client/tsup.config.ts
    title: "Client build configuration"
  - id: sync
    resource: repo:src/ts/vertebra-client/scripts/sync-bundle.mjs
    title: "Copies dist into the Python wheel bundle"
  - id: import-map
    resource: repo:src/py/vertebra/build/_import_map.py::ImportMapGenerator
    title: "Maps @vertebra/client to the served bundle"
tags: [bundle-size, build]
---

# ch08:t05 — Whitespace and Syntax Minification

## Objective & Scope Boundary

Shrink the bundle that `sync-bundle.mjs` copies into the wheel and the import map serves at `/__vertebra/client/*` (R8.4).[^sync][^import-map] On the 2026-11-26 build this cut raw JavaScript from 97,421 to 70,286 bytes. Today's tree is larger, so the task measures again.

Out of scope: identifier minification and source maps, both chapter Non-Goals.

## Bounded Read Manifest

- `tsup.config.ts`: the `minify: false` option.[^tsup]
- `package.json`: the `exports` map, which the export check walks.

## Contracts & Edge Cases

- Replace `minify: false` with `minifyWhitespace: true` and `minifySyntax: true`. Leave `minifyIdentifiers` and `keepNames` unset, so esbuild renames no identifier.
- `replaceNodeEnv` stays off, and no source reads `process.env.NODE_ENV`, so the build defines nothing new.
- `sourcemap: true` stays. Maps now describe minified output.
- Declaration files are built separately and must come out byte-identical.

## Test Matrix

No unit test asserts the build configuration. The proof compares two builds of one tree, taken back to back, with the chapter's built-entry export check (`exports.mjs`) and these commands, each run from `src/ts/vertebra-client` with `<phase>` set to `before` and then `after`:

```bash
node $SCRATCH/exports.mjs > $SCRATCH/exports-<phase>.json
find dist -name '*.js' -print0 | sort -z | xargs -0 cat | tr '\n' ' ' | grep -oE "Error\([[:space:]]*[\"'\`][^\"'\`]*" | sed -E "s/^Error\([[:space:]]*.//" | sort | uniq -c > $SCRATCH/errors-<phase>.txt
(cd dist && find . -name '*.d.ts' -exec sha256sum {} + | sort -k2) > $SCRATCH/dts-<phase>.txt
node $SCRATCH/sizes.mjs dist > $SCRATCH/sizes-<phase>.json
```

The error-message command joins every file onto one line before searching, because the unminified output puts some messages on the line after `new ...Error(`, for example the `TypeError` and `MCPClientError` throws in `webmcp.ts`. Both phases run the same command.

| Check | Pass condition |
| --- | --- |
| Export names, kinds, and function and class `.name` values | `diff` of the two `exports` reports prints nothing |
| Error messages | `diff` of the two `errors` files prints nothing, or every differing line is a message whose runtime text is equal, such as a constant folded into a template |
| Declarations | `diff` of the two `dts` files prints nothing |
| Sizes | `raw` and `gzip` drop; otherwise revert `tsup.config.ts` under the keep rule and record the numbers |

## Verification

```bash
source .tmp/bench-env.sh
make ts-build
# run the four Test Matrix commands with <phase> = before
make ts-build
# run the four Test Matrix commands with <phase> = after
diff $SCRATCH/exports-before.json $SCRATCH/exports-after.json
diff $SCRATCH/errors-before.txt $SCRATCH/errors-after.txt
diff $SCRATCH/dts-before.txt $SCRATCH/dts-after.txt
make ts-test
uv run --no-sync pytest src/py/tests/unit/framework/test_dev_middleware.py src/py/tests/unit/build/test_import_map.py -q --tb=short
```

Edit `tsup.config.ts` between the two builds. The Python tests serve and copy the rebuilt bundle from `src/py/vertebra/server/_js/bundle/` inside the worktree, with the interpreter that `.tmp/bench-env.sh` selects.

## Acceptance Criteria

- The export, error-message, and declaration checks pass.
- `raw` and `gzip` drop, or the change is reverted under the keep rule.
- The commit body records `sizes-before.json` and `sizes-after.json`.
- `make ts-test` and the two Python test files pass.

[^tsup]: repo:src/ts/vertebra-client/tsup.config.ts
[^sync]: repo:src/ts/vertebra-client/scripts/sync-bundle.mjs
[^import-map]: repo:src/py/vertebra/build/_import_map.py::ImportMapGenerator
