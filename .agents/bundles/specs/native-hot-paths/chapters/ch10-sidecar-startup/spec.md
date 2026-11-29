---
type: Spec
flow_id: native-hot-paths
parent_flow: native-hot-paths
chapter_id: ch10-sidecar-startup
title: Sidecar startup and build output
description: Verify the Tauri sidecar cache against a build-time tree manifest with parallel hardware SHA-256, ship usable bytecode, stream and thread payload compression, precompress the static SPA natively, and lighten isolated dev rebuilds.
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
has_chapters: false
depends_on_chapters: [ch01-protocol-naming]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: null
last_verified_checkpoint: 6136d5a6
last_reviewed_commit: "b4dcd32a2e2f7a6b17bbd5ea86e0c2239840c450"
generated: {by: flow/0.35.0, at: "2026-11-29T04:10:00Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 11
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirements R10 and R13
  - id: launcher
    resource: src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs
    title: Native Tauri sidecar launcher
  - id: standalone
    resource: src/py/vertebra/build/packaging/standalone.py
    title: Standalone and sidecar staging
  - id: onefile
    resource: src/py/vertebra/build/packaging/onefile.py
    title: Onefile and native sidecar packaging
  - id: assets
    resource: src/rs/vertebra-http/src/assets.rs::resolve_precompressed_sidecar
    title: Precompressed sidecar lookup in the asset server
  - id: spa
    resource: src/py/vertebra/build/spa.py
    title: Static SPA export and ownership manifest
  - id: packaging-knowledge
    resource: .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
    title: Packaging and PGO knowledge chapter
tags: [performance, sidecar, packaging, integrity, bundler, build]
---
# Sidecar startup and build output

<!-- truth: start -->
A warm sidecar launch verifies every cached file against a per-file tree manifest compiled into the launcher. It does not read, hash, or inflate the embedded archive. Files are hashed in parallel with hardware SHA-256 on aarch64 and x86_64. The extraction path still hashes the archive, and now also proves each extracted file equals its manifest entry before the cache is published. The cache directory stays keyed by the payload checksum, and every tamper case the launcher rejects today is still rejected.

The staged tree carries `unchecked-hash` bytecode for the standard library, site-packages, and the application in `__pycache__` layout. Nothing writes bytecode at run time. The sidecar bootstrap is rendered for an entry kind fixed at build time, so the server kind starts `vertebra-server` without importing the application.

Sidecar payloads default to zstd. Payload creation streams the tar into the compressor with incremental hashing and threaded zstd. The static SPA export writes `.zst`, `.br`, and `.gz` files through a native parallel pass in `vertebra-bundler`. Their names match what the asset server looks up. Isolated dev rebuilds skip minification, precompression, and the per-rebuild SDK copy.

Each startup item records a before and after number from the synthetic-tree bench added in the first task.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 What changes

The review brief lists eight findings for sidecar startup and build output. [^research] The root spec assigns them to R10 and requires evidence under R13. [^root-spec] This chapter plans all eight.

### 1.2 Baseline

Work starts after ch01 on `feat/agents-update`. ch01 renames `_LEGACY_SERVER_ENV` to `_EMBEDDED_SERVER_ENV`, `_LEGACY_TARGETS` to `_SCOPE_TARGETS`, `build/_fallback.py` to `build/_vite.py`, and `_run_vite_fallback` to `_run_vite`. This chapter uses the new names.

### 1.3 Verified facts

Each finding was checked against the code at `dd43135e`.

| Item | Finding | Verified |
| --- | --- | --- |
| 1 | Warm launch hashes the payload, inflates it, and hashes every cached file | Yes. `extracted_runtime` hashes `PAYLOAD`; `validate_cache` calls `materialize(.., false)`, which walks the whole archive. `verify_parents` stats every ancestor for every member. [^launcher] |
| 2 | SHA-256 runs in software on aarch64 | Yes. `sha2 0.10.9` selects its aarch64 hardware backend only under the `asm` feature. See section 2.4. |
| 3 | No usable bytecode; application imported twice | Yes, and wider than reported. See the two notes below. [^standalone] |
| 4 | zlib default; inflate through `miniz_oxide` | Yes. `--compression` defaults to `zlib`, and `flate2 1.1.11` defaults to `rust_backend`. |
| 5 | Static export writes no precompressed files | Yes. The asset server looks up `<name>.zst`, `<name>.br`, and `<name>.gz`. [^assets] The export writes none. [^spa] |
| 6 | Payload held in memory several times; single-threaded zstd | Yes. `BytesIO`, `getvalue()`, and the compressed bytes coexist. `ZstdCompressor(level=19)` has no `threads`. [^onefile] |
| 7 | Isolated dev mode runs the full export per change | Yes, measured. See section 2.11. |
| 8 | Release profile sets only `strip` | Yes. |

Two notes on item 3:

- The application bytecode is dead today. `compileall -b` writes `app/x.pyc` beside `app/x.py`. CPython loads a sibling `.pyc` only when the source file is absent. A probe confirmed the import used the source and reported `__pycache__/mod.cpython-313.pyc` as its cache path.
- The double import happens for every application object. The bootstrap imports the entry module to decide whether to call it or serve it. It then replaces itself with `vertebra-server`, which imports the module again.

### 1.4 Knowledge and skills

Read the packaging knowledge chapter before editing. [^packaging-knowledge] Read `knowledge/architecture/frontend/bundler-hmr-and-ssr.md` and `knowledge/patterns/rust/ffi-and-gil-discipline.md` for the bundler tasks. Use `.agents/skills/pyo3-bridge` for the `_bundler` function and `.agents/skills/python-framework` for the Python tasks.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R10.1** Warm launch verifies cached files against a compiled-in tree manifest without touching the payload, hashing in parallel.
- **R10.2** SHA-256 uses CPU instructions on `aarch64-apple-darwin` and `x86_64-unknown-linux-gnu`.
- **R10.3** The staged tree carries usable `unchecked-hash` bytecode for the standard library, site-packages, and the application.
- **R10.4** The server-kind sidecar bootstrap does not import the application.
- **R10.5** Sidecar payloads default to zstd, with the launcher `zstd` feature enabled; zlib payloads inflate through `zlib-rs`.
- **R10.6** Payload creation streams, hashes incrementally, and compresses zstd on several threads.
- **R10.7** The static SPA export writes precompressed files through a native parallel pass and lists them in the ownership manifest.
- **R10.8** Isolated dev rebuilds take a lighter path, with the measured cost recorded.
- **R10.9** The launcher release profile enables link-time optimization, one codegen unit, and abort on panic.
- **R10.10** Every item has a public-seam test and a recorded before and after number.

### 2.2 Tree manifest format

The builder emits one binary manifest per sidecar. All integers are little-endian.

| Field | Size | Value |
| --- | --- | --- |
| magic | 8 bytes | `VTBTREE1` |
| count | u32 | Number of entries |
| entry kind | u8 | `0x64` directory, `0x66` file |
| entry mode | u16 | `0o700` for a directory; `0o700` for a file with any execute bit in the stage, else `0o600` |
| entry path length | u16 | Byte length of the path |
| entry path | variable | Relative POSIX path bytes from `os.fsencode`, no leading slash |
| entry size | u64 | Files only: byte length |
| entry sha256 | 32 bytes | Files only: SHA-256 of the content |

Rules:

- Entries are sorted by path bytes, strictly ascending.
- Every directory in the stage has an entry, including each ancestor of each file. The stage root has none.
- A path component is never empty, `.`, or `..`. The path `.vertebra-sidecar-complete` never appears.
- The stage files `manifest.json` and `build-manifest.json` are ordinary file entries.
- The stored mode is the mode the launcher writes and checks, not the stage mode.
- The manifest describes the same stage walk the tar is built from, in the same build call.

The tree digest is the lowercase hex SHA-256 of the manifest bytes.

### 2.3 Launcher inputs and cache key

The builder passes four compile-time values to Cargo.

| Variable | Value | Use in `main.rs` |
| --- | --- | --- |
| `VERTEBRA_SIDECAR_PAYLOAD` | Path of the compressed archive | `PAYLOAD` through `include_bytes!` |
| `VERTEBRA_SIDECAR_SHA256` | Hex SHA-256 of the archive | `CHECKSUM`: cache directory name, marker content, extraction check |
| `VERTEBRA_SIDECAR_TREE` | Path of the tree manifest | `TREE` through `include_bytes!` |
| `VERTEBRA_SIDECAR_TREE_SHA256` | Tree digest | `TREE_CHECKSUM`: checked against `TREE` on every launch |

The manifest bytes and their digest are both compiled in. No manifest is read from the cache directory, so nothing on disk is trusted to describe the tree. The cache directory name stays the payload checksum, as documented.

### 2.4 Hardware SHA-256

The launcher depends on `sha2 = "=0.11.2"` with default features removed.

| Candidate | aarch64 backend | x86_64 backend | Offline status |
| --- | --- | --- | --- |
| `sha2 0.10.9`, no features (current) | Software | SHA-NI by runtime detection | Cached |
| `sha2 0.10.9` with `asm` | Intrinsics by runtime detection | SHA-NI | Adds `sha2-asm`, which is not cached; offline resolution fails |
| `sha2 0.11.2` (chosen) | Intrinsics by runtime detection | SHA-NI by runtime detection | Cached with `digest 0.11.3`, `cpufeatures 0.3.1`, `block-buffer 0.12.1`, `crypto-common 0.2.2`, `hybrid-array 0.4.15` |

How this was verified, offline, on an Apple M1 Max with `rustc 1.100.0`:

- Read `sha2-0.10.9/src/sha256.rs` in the Cargo registry source. The aarch64 branch is gated on `all(feature = "asm", target_arch = "aarch64")`. The x86 branch has no feature gate.
- Read `sha2-0.10.9/Cargo.toml`. The `asm` feature enables the optional `sha2-asm` dependency.
- Ran `cargo generate-lockfile --offline` on a probe crate with `features = ["asm"]`. Resolution failed because `sha2-asm` is absent from the cache.
- Read `sha2-0.11.2/Cargo.toml` and `src/sha256.rs`. It has no `asm` feature and depends on `cpufeatures 0.3` for aarch64 and x86.
- Built a probe crate offline against both versions and hashed the same input. The digests matched and the throughput is in section 2.12.
- `format!("{:x}", Sha256::digest(..))` does not compile on `0.11.2`, because `hybrid_array::Array` has no `LowerHex`. The launcher formats hex itself.
- Copied the launcher crate to a scratch directory and applied the dependency, `flate2` `zlib-rs`, and release-profile changes. `cargo build --release --offline --features zstd` and `cargo test --offline --locked --features zstd` both passed.

The workspace lockfile `src/rs/Cargo.lock` already carries `sha2 0.11.2`, so the crate set is one the project fetches today.

### 2.5 Warm launch verification

The launcher runs these steps when the cache directory exists.

1. Resolve and check the cache root with `cache_directory`, unchanged.
2. Check that the SHA-256 of `TREE` equals `TREE_CHECKSUM`, then parse `TREE`.
3. Check the cache directory with `private_directory` and the marker with `read_regular`, unchanged.
4. Walk the cache once with `fs::read_dir`. Reject any path absent from the tree, any entry that is neither a directory nor a regular file, and any kind mismatch. Check each directory once with `private_directory`.
5. Reject the cache when the walk saw fewer paths than the tree holds.
6. Hash the files on worker threads. Each worker opens with `read_regular`, compares size and mode with the entry, and compares the streamed SHA-256.
7. Report the failure with the lowest entry index, so messages are stable.

Workers are `std::thread::scope` threads that pull indexes from one `AtomicUsize`. The count is the smaller of `available_parallelism` and 8. The launcher gains no dependency for this.

The walk checks each directory once. The per-file ancestor walk in `verify_parents` is removed, because every ancestor is a tree entry the walk visits.

### 2.6 Extraction path

Extraction keeps every current check and adds a per-member proof.

- The SHA-256 of `PAYLOAD` equals `CHECKSUM`. This runs before extraction only.
- The SHA-256 of `TREE` equals `TREE_CHECKSUM`.
- Each archive member passes `checked_member`, the duplicate check, and the file-type check, unchanged.
- Each member has a tree entry of the same kind. A file member has the entry's mode class and size.
- Each file is hashed while it is written. The digest equals the entry's digest.
- After the last member, the visited paths and their ancestors equal the tree's path set.
- Files are created with `create_new` inside a `0o700` staging directory, then the marker is written and synced, then the directory is renamed into place, unchanged.
- A lost rename race validates the winner with the warm verification.

### 2.7 Integrity guarantee

The documented guarantee is: the sidecar runs from a private directory keyed by the payload checksum, and the launcher verifies the cache against the embedded archive before each start. The table shows each threat the current checks cover and the check that covers it afterwards.

| Threat | Current check | Check after this chapter |
| --- | --- | --- |
| Embedded archive corrupted or truncated | Payload SHA-256 on every launch | Payload SHA-256 before every extraction; the archive is not read on a warm launch |
| Embedded manifest corrupted | Not applicable | Tree SHA-256 on every launch |
| Cache root reached through a symlink or an unsafe parent | `cache_directory`, `safe_cache_ancestors` | Unchanged |
| Cached file content changed | File SHA-256 against the archive member | File SHA-256 against the tree entry |
| Cached file size or mode changed | Compared with the archive member | Compared with the tree entry |
| Cached file replaced by a symlink, hard-linked, owned by another user, or group or world accessible | `read_regular` | Unchanged function, called per file |
| Cached directory replaced by a symlink, re-owned, or loosened | `private_directory` on each ancestor of each file | `private_directory` on each directory in the walk |
| Extra file, directory, or symlink in the cache | `verify_cache_paths` | Walk rejects any path absent from the tree |
| Path missing from the cache | Leftover expected set | Walk count below the tree count |
| Interrupted extraction | Staging directory, marker, atomic rename | Unchanged |
| Hostile archive member: traversal, link, duplicate | `checked_member`, type and duplicate checks | Unchanged, plus each member must match a tree entry |
| Loader or interpreter environment injection | `DYLD_*` and `LD_*` removal, `-I -S -B` | Unchanged |
| Manifest disagrees with the archive | Not applicable | The builder derives both from one stage; extraction proves archive equals tree before publishing |

A cache that passes warm verification is byte-for-byte the tree the archive holds. That is the same statement the archive comparison makes today.

Two residual limits are unchanged. A party who can rewrite the launcher can replace any compiled-in digest. A process running as the same user can modify a file between verification and the interpreter's read.

A corrupt payload region in a launcher with a valid cache now goes unreported until the next extraction. The payload bytes are not used on that path, so no unverified byte reaches the interpreter.

### 2.8 Bytecode

`build_sidecar` compiles three trees with the staged interpreter after wheels are installed.

| Tree | Location | Failure policy | Source path stored in the code object |
| --- | --- | --- | --- |
| Application | `app/` | Any failure fails the build | Relative to `app/` |
| Site-packages | `site-packages/` | A file that fails to compile is left without bytecode | `../site-packages/...` |
| Standard library | The staged `sysconfig` `stdlib` path, minus `test/` | Same as site-packages | `../runtime/lib/...` |

- Output goes to `__pycache__/<name>.<tag>.pyc`. The `-b` flag is not used, and no sibling `.pyc` is written.
- The invalidation mode is `unchecked-hash`. The import system loads the bytecode without reading or hashing the source.
- This is safe because source and bytecode come from one build and both are tree entries the launcher verifies.
- The sidecar's working directory is `app/`, so the stored relative paths resolve for tracebacks.
- Compilation runs with `-j 0` to use all cores.
- `-B` in the launcher and `PYTHONDONTWRITEBYTECODE` in the server environment stay. Nothing writes into the verified tree, so the warm walk never sees an unexpected path.
- `compiled_modules` in `manifest.json` keeps its meaning: the count of application bytecode files.

### 2.9 Entry kind

The sidecar bootstrap no longer probes the entry at run time. The kind is fixed at build time.

| Kind | Bootstrap behavior | Application imports per launch |
| --- | --- | --- |
| `server` | Build the server environment, change to `app/`, and `execve` the server. Imports only `os` and `sys`. | One, in the server |
| `command` | Import the entry once and call it, or call its zero-argument `run`. Exit 1 when neither applies. | One, in the bootstrap |

`StandaloneBuilder.build_sidecar` takes `entry_kind: Literal["auto", "server", "command"] = "auto"`. The CLI exposes it as `--entry-kind`, valid only with `--tauri-sidecar`.

- `auto` runs the staged interpreter once at build time with `-I -S -B`, a clean environment, no arguments, and `app/` as the working directory. It imports the entry and applies the predicate the bootstrap uses today.
- A failed build-time import raises `ValueError` that names `--entry-kind server` and `--entry-kind command`.
- `manifest.json` records the resolved kind as `entry_kind`.
- The server environment is the one `_SIDECAR_SERVER_ENV` builds today, with the same variables and values.
- The ordinary standalone bootstrap and `_EMBEDDED_SERVER_ENV` are not changed.

### 2.10 Payload compression

- `--compression` has no static default. It resolves to `zstd` with `--tauri-sidecar` and to `zlib` otherwise. An ordinary onefile still needs only the standard library to extract.
- The builder passes `--features zstd` to Cargo for a zstd payload, as it does today.
- The launcher depends on `flate2` with `default-features = false` and the `zlib-rs` feature, so zlib payloads inflate through `zlib-rs`.
- One method writes a payload to a binary sink: the 4-byte tag, then the tar stream through the compressor. The sink wrapper updates a SHA-256 and a byte count on each write.
- The tar is opened in stream mode `w|`. No full tar or full payload buffer exists in Python.
- zstd uses level 19 with the smaller of 8 and the CPU count as `threads`.
- The sidecar build streams into `payload.bin`. The ordinary onefile build streams into a temporary file beside the output, then writes the stub, the payload, and the trailer.
- `threads` is never 0, so a one-CPU host uses one worker. Payload bytes are identical for any worker count of one or more. A test pins this.

### 2.11 Static SPA output and dev rebuilds

The native function lives in `vertebra-bundler` at `src/precompress.rs`.

```rust
#[pyfunction]
#[pyo3(signature = (root, paths, *, min_size=1024, threads=None))]
pub fn precompress_assets(
    py: Python<'_>,
    root: &str,
    paths: Vec<String>,
    min_size: u64,
    threads: Option<usize>,
) -> PyResult<Vec<String>>
```

```python
def precompress_assets(
    root: str, paths: list[str], *, min_size: int = 1024, threads: int | None = None
) -> list[str]: ...
```

- The work runs inside `py.detach`. It returns the sorted relative paths it wrote.
- Each output is the source file name with `.zst`, `.br`, or `.gz` appended. This is the name `resolve_precompressed_sidecar` builds. [^assets]
- Levels are zstd 19, brotli quality 11 with window 22, and gzip 9 with a zero timestamp and no file name.
- A file is skipped when its extension is not compressible, when it is smaller than `min_size`, or when it is not a regular file.
- An output is not written when its path already exists or when it is not smaller than the source. The asset server serves any sidecar it finds, so a larger one would cost bytes.
- Compressible extensions are `js`, `mjs`, `cjs`, `css`, `html`, `htm`, `json`, `map`, `svg`, `txt`, `xml`, `wasm`, `webmanifest`, `ttf`, `otf`, and `eot`.
- Jobs are one per file and encoding, largest first, on `std::thread::scope` workers.
- The crate gains `zstd`, `flate2`, and `brotli = "7.0"`. All three are already in `src/rs/Cargo.lock` through `vertebra-http`.

`export_static_spa` calls it after `_copy_public` and before the ownership manifest is written. `_output_ownership` walks the stage, so the new files appear in `paths` with no format change. `BuildConfig.precompress` defaults to true and maps to `precompress` under `[tool.vertebra]`. The protected file `manifest.json` is not precompressed, because the asset server never serves it. The asset server is not edited by this chapter.

Isolated dev mode was measured before planning, on an Apple M1 Max, with a four-module TypeScript entry, one CSS file, and one public file.

| Measure | Value |
| --- | --- |
| `export_static_spa(development=True)`, median of six | 64 ms |
| Of which `sync_wheel_client` copying 81 SDK files | 28 ms |
| Of which the Bun subprocess | 23 ms |

Item 7 is real. The cost per change is small on this fixture and grows with the module graph and the public directory. The lighter path does three things in development: Bun runs without minification, precompression is skipped, and the SDK client is copied once per dev session. The target is a median at or below 40 ms on the same fixture.

### 2.12 Measurement

The first task adds `tools/scripts/sidecar_startup_bench.py`. It builds a synthetic stage, links a real launcher, and times launches. The stage's `runtime/bin/python3` is a compiled stub that exits at once, so the time is the launcher's.

| Measure | Before | Target after | Source of the before number | After (t11 host) |
| --- | --- | --- | --- | --- |
| Warm launch, 78 MB, about 3,500 files, zlib | 0.90 s | at or below 0.10 s | Review brief | 0.0562 s median (t01 baseline 1.0119 s) |
| SHA-256 throughput, one thread, aarch64 | 333 MB/s | at or above 1,500 MB/s | Planner probe; brief reports about 290 MB/s | Not recorded separately; the warm launch row includes it |
| Hash 3,500 cached files, 78 MB, one thread, software | 0.37 s | at or below 0.06 s on 8 threads | Planner probe | Not recorded separately; the warm launch row includes it |
| Framework import under the staged interpreter | 0.23 s | at or below 0.08 s | Review brief | 0.0234 s (t01 host baseline 0.0678 s) |
| Application imports per server-kind launch | 2 | 1 | Code reading | 1; the server-kind bootstrap imports no application module |
| zstd level 19 payload build | 23.8 s | at or below 0.6 times the one-worker time on the same host | Review brief, which reports 12.6 s threaded | 18.71 s, 0.45 times the 41.65 s t01 baseline |
| Python-held payload buffers during build | Three full copies | None; `tracemalloc` peak below 16 MiB | Code reading | 4,336,452 B (zstd), 2,376,811 B (zlib) |
| Isolated dev rebuild, fixture in 2.11 | 64 ms | at or below 40 ms | Planner probe | 30.9 ms (t10 baseline 58.7 ms) |

The planner probe hashed the same tree with `sha2 0.11.2` in 0.115 s on one thread and 0.045 s on eight. Each task records its own before and after on the executor's host, because the absolute numbers depend on the machine.

A second planner probe compressed 78 MiB of mixed text and random bytes with `zstandard 0.25.0` on ten cores.

| Setting | Time | Output | Output SHA-256 prefix |
| --- | --- | --- | --- |
| zstd 19, `threads=0` | 50.3 s | 35.91 MiB | `8619e2dd9c47` |
| zstd 19, `threads=1` | 47.5 s | 35.93 MiB | `e09baa5999ee` |
| zstd 19, `threads=2` | 27.9 s | 35.93 MiB | `e09baa5999ee` |
| zstd 19, `threads=4` | 23.5 s | 35.93 MiB | `e09baa5999ee` |
| zstd 19, `threads=8` | 23.9 s | 35.93 MiB | `e09baa5999ee` |
| zlib 9 | 1.6 s | 44.75 MiB | n/a |

Output is identical for every worker count of one or more and differs from `threads=0`. Inflating the result took 0.070 s for zstd and 0.209 s for zlib. A zstd level 19 build is about fifteen times slower than zlib 9 on this input; that cost is paid once per build.

### 2.13 Edge cases

| Case | Required behavior |
| --- | --- |
| Tree manifest truncated, unsorted, or with trailing bytes | Launcher exits non-zero before touching the cache |
| Path with non-UTF-8 bytes | Carried as bytes in the manifest; compared as bytes in the launcher |
| Empty directory in the stage | Directory entry in the manifest; created on extraction; required on warm launch |
| Two launches race on a cold cache | One rename wins; the other validates the winner |
| One CPU | One hash worker; zstd runs one worker; outputs are identical |
| A site-packages file that is not valid Python | No bytecode for that file; build continues |
| An application file that is not valid Python | Build fails, as today |
| `zstandard` not installed and `--tauri-sidecar` without `--compression` | Build fails with the existing missing-extra message, which names the `zstandard` extra |
| `vertebra._bundler` not installed and `precompress` true | Static export fails with the existing missing-extra message |
| Public directory already holds `app.js.gz` | That file is kept; no gzip output is written for `app.js` |
| Entry kind differs by argument or environment | The build-time kind wins; pass `--entry-kind` to choose |

### 2.14 Alternatives considered

- Store the manifest in the cache and compile in only its digest. Rejected: embedding the manifest costs about 100 bytes per file and removes a file that would need its own checks.
- Key the cache by the tree digest. Rejected: the documented key is the payload checksum.
- Use `rayon` in the launcher. Rejected: scoped threads need no new offline dependency.
- Classify the entry by parsing its source. Rejected: an assigned object cannot be classified without importing it, and that is the common case.
- Keep a long-lived Bun watcher for dev mode. Rejected: the measured Bun cost is 23 ms, below the SDK copy.

## 3. Documentation & OKF Knowledge Plan

[5/5 files documented]

- `docs/usage/native-webview.md`: zstd default and its build needs, per-file manifest wording for cache verification, bytecode, `--entry-kind`.
- `docs/reference/cli.md`: regenerated from the CLI.
- `docs/usage/frontend-and-ssr.md`: precompressed static output and the `precompress` setting.
- `knowledge/domains/frontend/packaging-and-pgo.md`: sidecar section rewritten for the tree manifest, bytecode, entry kind, and compression.
- `knowledge/architecture/frontend/bundler-hmr-and-ssr.md`: `precompress_assets` and the dev rebuild path.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Brief item | Task |
| --- | --- | --- |
| R10.10 baseline and bench | all | t01 |
| R10.2, R10.9, R10.5 (`zlib-rs`) | 2, 8, 4 | t02 |
| R10.1 build side | 1 | t03 |
| R10.1 launcher side | 1 | t04 |
| R10.5 default, R10.6 | 4, 6 | t05 |
| R10.3 | 3 | t06 |
| R10.4 | 3 | t07 |
| R10.7 native function | 5 | t08 |
| R10.7 export | 5 | t09 |
| R10.8 | 7 | t10 |
| Section 3 docs, R10.10 final table | all | t11 |

## 5. Implementation Plan

- [x] [6136d5a6] t01 — Synthetic sidecar startup bench (tasks/t01-sidecar-startup-bench.md)
- [x] [6136d5a6] t02 — Launcher hash backend, inflate backend, and release profile (tasks/t02-launcher-crate-backends-and-profile.md)
- [x] [6136d5a6] t03 — Tree manifest emission (tasks/t03-tree-manifest-emission.md)
- [x] [6136d5a6] t04 — Launcher manifest verification (tasks/t04-launcher-manifest-verification.md)
- [x] [6136d5a6] t05 — Streamed payload and zstd sidecar default (tasks/t05-streamed-payload-and-zstd-default.md)
- [x] [6136d5a6] t06 — Sidecar bytecode (tasks/t06-sidecar-bytecode.md)
- [x] [6136d5a6] t07 — Build-time entry kind (tasks/t07-build-time-entry-kind.md)
- [x] [6136d5a6] t08 — Native precompression function (tasks/t08-native-precompress.md)
- [x] [6136d5a6] t09 — Precompressed static SPA output (tasks/t09-spa-precompressed-output.md)
- [x] [6136d5a6] t10 — Lighter isolated dev rebuild (tasks/t10-isolated-dev-rebuild.md)
- [x] [6136d5a6] t11 — Docs, knowledge, and measurement record (tasks/t11-docs-knowledge-measurements.md)

Order: t01 first. Then three independent lines: t02 → t03 → t04 → t05, t06 alone, and t08 → t09 → t10. t07 follows t05 and t06. t11 is last.

### Chapter Recovery Checkpoint

Finishes in under 60 seconds once the launcher and bundler are built. `test_tauri_sidecar.py` compiles the launcher and is run per task, not here.

```bash
uv run --no-sync ruff check src/py/vertebra/build src/py/vertebra/cli/build.py tools/scripts/sidecar_startup_bench.py
uv run --no-sync mypy src/py/vertebra/build src/py/vertebra/cli/build.py
(cd src/rs && cargo test -p vertebra-bundler precompress)
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_sidecar_runtime.py -q
```

## 6. Current State & Remaining Plan Snapshot

All eleven tasks are completed in `6136d5a6`. Section 2.12 carries the measured After column from t11, taken on one Apple M1 Max host. The entry-kind decision from t07 stays listed for the user in `planner-notes.md`.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 11.
[^root-spec]: [Root spec](../../spec.md), requirements R10 and R13.
[^launcher]: `src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs` — `extracted_runtime`, `validate_cache`, `transfer_tree`, `verify_parents`, `verify_cache_paths`.
[^standalone]: `src/py/vertebra/build/packaging/standalone.py` — `_stage_python`, `_compile_application`, `_render_bootstrap`, `_SIDECAR_SERVER_ENV`.
[^onefile]: `src/py/vertebra/build/packaging/onefile.py` — `_create_sidecar_payload`, `_compress_payload`, `build_native_sidecar`.
[^assets]: `src/rs/vertebra-http/src/assets.rs::resolve_precompressed_sidecar` — tries `zstd`, `br`, then `gzip` by appending `.zst`, `.br`, `.gz` to the file name.
[^spa]: `src/py/vertebra/build/spa.py` — `export_static_spa`, `_output_ownership`.
[^packaging-knowledge]: [Packaging and PGO](../../../../knowledge/domains/frontend/packaging-and-pgo.md), section "Offline Tauri sidecar".
