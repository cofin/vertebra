# Planner notes: ch10-sidecar-startup

## Files Written

- `chapters/ch10-sidecar-startup/spec.md`
- `chapters/ch10-sidecar-startup/tasks/t01-sidecar-startup-bench.md`
- `chapters/ch10-sidecar-startup/tasks/t02-launcher-crate-backends-and-profile.md`
- `chapters/ch10-sidecar-startup/tasks/t03-tree-manifest-emission.md`
- `chapters/ch10-sidecar-startup/tasks/t04-launcher-manifest-verification.md`
- `chapters/ch10-sidecar-startup/tasks/t05-streamed-payload-and-zstd-default.md`
- `chapters/ch10-sidecar-startup/tasks/t06-sidecar-bytecode.md`
- `chapters/ch10-sidecar-startup/tasks/t07-build-time-entry-kind.md`
- `chapters/ch10-sidecar-startup/tasks/t08-native-precompress.md`
- `chapters/ch10-sidecar-startup/tasks/t09-spa-precompressed-output.md`
- `chapters/ch10-sidecar-startup/tasks/t10-isolated-dev-rebuild.md`
- `chapters/ch10-sidecar-startup/tasks/t11-docs-knowledge-measurements.md`
- `chapters/ch10-sidecar-startup/planner-notes.md`

## Task Summaries

- t01 — Bench script that builds a synthetic 78 MB, 3,500-file stage, links the real launcher, and reports cold, warm, payload time, and Python-held memory. Records the baseline. About 220 LOC. No dependencies.
- t02 — Launcher crate: `sha2 =0.11.2` for hardware SHA-256 on both targets, `flate2` on `zlib-rs`, release profile with LTO, one codegen unit, abort on panic. Brief items 2, 8, and part of 4. About 60 LOC. Depends on t01.
- t03 — `onefile.py` emits the `VTBTREE1` manifest and passes its path and digest to Cargo. Brief item 1, build side. About 110 LOC. Depends on t01, t02.
- t04 — `main.rs` verifies the cache against the compiled-in manifest with one walk and parallel hashing, and proves each extracted file on the extraction path. Brief item 1, launcher side. About 330 LOC. Depends on t02, t03.
- t05 — Streamed tar-to-compressor payload with incremental SHA-256 and threaded zstd; zstd default for `--tauri-sidecar`. Brief items 6 and 4. About 170 LOC. Depends on t03, t04.
- t06 — `unchecked-hash` bytecode in `__pycache__` layout for standard library, site-packages, and application. Brief item 3, bytecode. About 110 LOC. Depends on t01.
- t07 — Entry kind resolved at build time; server-kind bootstrap starts the server with no application import. Brief item 3, double import. About 190 LOC. Depends on t05, t06.
- t08 — `precompress_assets` in `vertebra-bundler` with stub, parallel, GIL released. Brief item 5, Rust side. About 260 LOC. Depends on t01.
- t09 — Static export calls the native pass before the ownership manifest; `BuildConfig.precompress`. Brief item 5, Python side. About 80 LOC. Depends on t08.
- t10 — Measure the isolated dev rebuild, then skip minification and reuse one SDK copy per session. Brief item 7. About 90 LOC. Depends on t09.
- t11 — User docs, regenerated CLI reference, two knowledge chapters, final measurement table. About 120 LOC. Depends on t04, t05, t07, t10.

## Root Spec Issues

Files this chapter edits that another chapter plausibly edits:

- `src/py/vertebra/build/packaging/standalone.py`, `src/py/vertebra/cli/build.py`, `src/py/vertebra/build/_orchestrator.py`, `src/py/tests/unit/build/test_tauri_sidecar.py`, `src/py/tests/unit/build/test_spa_export.py`, `src/py/tests/unit/framework/test_orchestrator.py`: ch01 task t03 renames symbols in all of them. ch10 depends on ch01 and uses `_EMBEDDED_SERVER_ENV`, `_SCOPE_TARGETS`, `vertebra.build._vite`, and `_run_vite`.
- `docs/usage/native-webview.md`, `docs/reference/cli.md`, and the knowledge chapters `domains/frontend/packaging-and-pgo.md` and `architecture/frontend/bundler-hmr-and-ssr.md`: ch01 task t05 rewords them. ch10 t11 runs after ch01. The root spec's documentation list names `docs/usage/native-webview.md` but not `docs/usage/frontend-and-ssr.md`, `docs/reference/cli.md`, or the two knowledge chapters; ch10 edits all five.
- `src/rs/Cargo.lock`: ch10 t08 adds dependency edges for `vertebra-bundler`. ch06, ch07, ch08, ch09, and ch12 may also change this lockfile. Lockfile edits need to land one chapter at a time.
- `src/rs/vertebra-http/src/assets.rs`: ch09 owns it. ch10 does not edit it, but ch10 depends on two behaviors staying as they are: sibling names are the full file name plus `.zst`, `.br`, or `.gz`, and `manifest.json` is never served. If ch09's startup index for the production directory changes how siblings are found, it must still find siblings written by `precompress_assets`.

Shared contract ch10 needs from another chapter: none beyond the ch01 names. ch10 adds no `_vertebra` symbol; its only new native symbol is `vertebra._bundler.precompress_assets`, with the stub in `src/py/vertebra/_bundler.pyi`.

The root spec truth block and R10 need no change.

## Open Questions

1. Entry kind (t07) is a product decision. The plan resolves the kind by importing the entry once on the build host with the staged interpreter, with `--entry-kind server|command` to skip that import. The alternatives were a static parse, which cannot classify an assigned object such as `app = App()`, and a required explicit flag with no default probe. The chosen design runs application import side effects once at build time. Confirm this is acceptable for sidecar builds, or choose the explicit-flag design.
2. zstd as the sidecar default (t05) makes the `zstandard` extra and a C compiler build requirements for sidecars unless `--compression zlib` is passed. The launcher's `zstd-sys` builds C. The brief asks for this default, so it is planned; the docs task states the requirement.
3. zstd level 19 is about fifteen times slower to build than zlib 9 on the planner's 78 MiB probe (23.5 s on four workers against 1.6 s) for a payload about 20 percent smaller. The plan keeps level 19, which is the current level. A lower level is a one-line change if build time matters more.
4. Brief item 2 says to use the `asm` feature. Evidence says otherwise for the pinned version: `sha2 0.10.9` with `asm` pulls `sha2-asm`, which is not in the Cargo cache, and `cargo generate-lockfile --offline` fails. `sha2 0.11.2` detects hardware SHA at run time on both targets with no feature, is already in the workspace lockfile, and built offline in a scratch copy of the launcher with its tests passing. The plan uses `0.11.2`. Measured on an M1 Max: 333 MB/s before, 1,977 MB/s after.
5. Brief item 3 understates the bytecode gap. The application's bytecode is also unused today: `compileall -b` writes `app/x.pyc` beside `app/x.py`, and CPython ignores a sibling `.pyc` while the source exists. A probe confirmed it. t06 fixes the sidecar path. The ordinary `StandaloneBuilder._build` has the same dead sibling bytecode through `py_file.with_suffix(".pyc")`. That path is outside brief section 11 and its fix is tied to which interpreter the user's machine runs, so it is not planned here. It needs a follow-up decision.
6. Brief item 7 is confirmed and small. Planner measurement on an M1 Max with a four-module fixture: 64 ms per rebuild, of which 28 ms is the SDK copy and 23 ms is Bun. t10 repeats the measurement first. The cost grows with the module graph, which the fixture does not show.
7. Adjacent, not in the brief: `_onefile_extract.py` reads the whole ordinary onefile into memory and decompresses in one call at run time. Brief item 6 cites only the build side in `onefile.py`. Not planned here.
8. Adjacent, not in the brief: each sidecar build compiles the launcher in a fresh temporary target directory, so `zstd-sys` is rebuilt every time. The scratch build took 8 s on an M1 Max. Not planned here.
9. Bytecode for the whole standard library adds files and bytes to the verified tree. t06 records the size increase. Warm verification cost for the larger tree is covered by t04's parallel hashing, and t11's final table shows the combined result.
10. The launcher has no Makefile target for its Rust unit tests, because they need compile-time environment variables. The worksheets give the exact commands. Adding a target is a workflow decision outside this chapter's files.
