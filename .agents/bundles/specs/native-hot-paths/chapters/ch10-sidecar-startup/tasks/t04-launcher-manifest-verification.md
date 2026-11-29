---
type: Task
id: native-hot-paths:ch10:t04
chapter_id: ch10-sidecar-startup
title: Launcher manifest verification
description: Verify the cached tree against the compiled-in VTBTREE1 manifest with one directory walk and parallel file hashing, and prove each extracted file against the manifest on the extraction path.
status: draft
state: completed
priority: high
verification_strategy: launcher-unit-tests-plus-end-to-end-tamper-tests-and-bench
worksheet_format: full
depends_on: ["native-hot-paths:ch10:t02", "native-hot-paths:ch10:t03"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs
  - src/py/vertebra/build/packaging/_tauri_launcher/Cargo.toml
  - src/py/vertebra/build/packaging/onefile.py
  - src/py/tests/unit/build/test_tauri_sidecar.py
files:
  - src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs
tests:
  - src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs
  - src/py/tests/unit/build/test_tauri_sidecar.py
estimated_loc: 330
plan_revision: 1
plan_commit: null
commit: 6136d5a6
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec sections 2.2, 2.3, 2.5, 2.6, and 2.7
tags: [sidecar, integrity, launcher, performance]
---
# Launcher manifest verification

## Objective & Scope Boundary

Fix brief item 1. [^chapter-spec] A warm launch stops reading `PAYLOAD`. It verifies the cache against `TREE`. Extraction keeps its checks and adds a per-member proof. Every tamper case in chapter spec section 2.7 stays rejected with the same message text the tests match today. The cache location code, `private_directory`, `read_regular`, `checked_member`, and `run` are not changed.

## Bounded Read Manifest

Read chapter spec sections 2.2, 2.3, 2.5, 2.6, and 2.7 first. Read `main.rs` in full. Read `_tree_manifest` in `onefile.py` for the writer side. Read the tamper section of `test_native_tauri_binary_executes_without_host_python_and_reuses_private_payload` for the stderr fragments it asserts.

## Symbol & Signature Contracts

All items are private to `main.rs`. No dependency is added.

```rust
const TREE: &[u8] = include_bytes!(env!("VERTEBRA_SIDECAR_TREE"));
const TREE_CHECKSUM: &str = env!("VERTEBRA_SIDECAR_TREE_SHA256");
const TREE_MAGIC: &[u8; 8] = b"VTBTREE1";
const MAX_HASH_WORKERS: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EntryKind {
    Directory,
    File,
}

struct TreeEntry<'a> {
    path: &'a Path,
    kind: EntryKind,
    mode: u32,
    size: u64,
    digest: Option<&'a [u8; 32]>,
}

struct Tree<'a> {
    entries: Vec<TreeEntry<'a>>,
}

impl<'a> Tree<'a> {
    fn parse(bytes: &'a [u8]) -> io::Result<Self>;
    fn position(&self, path: &Path) -> Option<usize>;
}

fn embedded_tree() -> io::Result<Tree<'static>>;
fn hash_workers(files: usize) -> usize;
fn verify_cache(root: &Path, tree: &Tree<'_>) -> io::Result<()>;
fn extract_tree(reader: impl Read, root: &Path, tree: &Tree<'_>) -> io::Result<()>;
```

- `Tree::parse` borrows paths and digests from the input. Paths come from `OsStr::from_bytes`.
- `Tree::position` is a binary search on path bytes. The manifest is sorted by path bytes, so compare `as_os_str().as_bytes()`, not `Path` ordering.
- `embedded_tree` checks `hex(&digest(TREE)?) == TREE_CHECKSUM`, then parses `TREE`.
- `hash_workers` returns `min(available_parallelism, MAX_HASH_WORKERS, files)` and at least 1.
- `verify_cache` implements chapter spec section 2.5 steps 4 to 7.
- `extract_tree` replaces `transfer_tree(.., true)` and implements chapter spec section 2.6.
- `materialize(root)` loses its `extract` flag and always extracts. `validate_cache` calls `verify_cache` and never touches `PAYLOAD`.
- `extracted_runtime` hashes `PAYLOAD` only inside the `NotFound` branch, before `materialize`.
- Remove `transfer_tree`, `verify_parents`, and `verify_cache_paths`. Reuse `private_directory`, `read_regular`, `checked_member`, `digest`, and `hex`.

`verify_cache` structure:

1. Walk with a directory stack and `fs::read_dir`. For each entry, strip the root, then look it up with `position`. `COMPLETE` at the top level is expected and skipped.
2. `entry.file_type()` does not follow links. A directory must be a `Directory` entry and pass `private_directory`. A regular file must be a `File` entry. Anything else is an error.
3. Count matched entries. A count below `tree.entries.len()` is an error.
4. Collect file indexes in manifest order. Spawn workers in `std::thread::scope`. Each worker takes the next index from an `AtomicUsize`, runs the file check, and stores a failure as `(index, io::Error)` when its index is lower than the stored one.
5. A worker stops taking work once a failure is stored. Return the stored error, if any.

The file check is: `read_regular(path)`, then `metadata.len() == entry.size`, then `metadata.mode() & 0o777 == entry.mode`, then `digest(file)? == *entry.digest`. Each worker owns its 64 KiB read buffer through `digest`.

## Edge Cases & Error Semantics

Messages keep their current text where a test or a user may match on it. `validate_cache` keeps wrapping errors as `cache integrity check failed: {error}`.

| Case | Error text |
| --- | --- |
| `TREE` digest differs from `TREE_CHECKSUM` | `linked tree manifest integrity check failed` |
| Bad magic, short input, trailing bytes, unsorted or duplicate path, unknown kind, bad mode | `invalid linked tree manifest` |
| Manifest path fails `checked_member` | `unsafe archive path: {path}` |
| Entry whose parent is not a `Directory` entry | `invalid linked tree manifest` |
| `runtime/bin/python3`, `__main__.py`, or `bin/vertebra-server` missing from the manifest or not a file | `missing required archive file: {name}` |
| Cache path absent from the manifest | `unexpected cache path: {relative}` |
| Cache entry is a symlink, socket, FIFO, or device | `unexpected cache path: {relative}` when unlisted; `unsafe cache file type: {relative}` when listed |
| Listed directory is a file on disk, or the reverse | `unsafe cache file type: {relative}` |
| Directory not owned by the user, or group or world accessible | `cache directory is not private: {path}` from `private_directory` |
| Fewer paths on disk than in the manifest | `missing expected cache path` |
| File hard-linked, re-owned, or loosened | `cache file is not private: {path}` from `read_regular` |
| File size, mode, or digest differs | `cache integrity check failed: {relative}` |
| Archive member absent from the manifest, or kind, mode class, or size differs | `archive path is not in the tree manifest: {relative}` |
| Extracted file digest differs | `archive integrity check failed: {relative}` |
| Manifest entry never produced by the archive | `missing expected archive path` |
| Payload digest differs on extraction | `linked payload integrity check failed` |
| One CPU or one file | One worker; same result |

A manifest directory entry that the archive carries only as an implicit parent is satisfied when a visited member has it as an ancestor.

Extraction writes each file through a loop that feeds one buffer to both the hasher and the output. It still fails with `truncated archive file` when the byte count is short.

## Public-Seam Test Blueprint

Rust unit tests in `main.rs::tests`. They build manifests and archives in memory and never depend on the compiled `PAYLOAD` or `TREE`. Add a test helper `tree_bytes(entries: &[(&str, EntryKind, u32, &[u8])]) -> Vec<u8>` that writes the format.

| Test | Expectation |
| --- | --- |
| `parses_sorted_manifest_and_finds_paths` | Round-trips three entries; `position` finds each and misses an absent path |
| `rejects_malformed_manifests` | Bad magic, truncated entry, trailing byte, unsorted pair, duplicate, `..` component, file without parent directory: each is `Err` |
| `rejects_paths_and_links_without_writing_outside_stage` (existing, ported to `extract_tree`) | Same assertions as today |
| `extracts_and_verifies_matching_archive` | `extract_tree` then `verify_cache` succeed for an archive with implicit parents |
| `rejects_archive_member_that_differs_from_manifest` | Changed content gives `archive integrity check failed`; an unlisted member gives `archive path is not in the tree manifest`; the stage holds no file from the failed member |
| `verify_cache_rejects_each_tamper_case` | After a good extraction: changed byte, changed size, mode `0o644`, extra file, extra directory, extra symlink, removed file, file replaced by symlink, hard link elsewhere. Each returns the text in the table above |
| `verify_cache_reports_lowest_failing_entry` | Two changed files; the error names the one earlier in manifest order, on 1 and on 8 workers |
| `digest_matches_known_vector` (from t02) | Unchanged |

Python end-to-end, in `test_tauri_sidecar.py`:

| Test | Expectation |
| --- | --- |
| `test_native_tauri_binary_executes_without_host_python_and_reuses_private_payload` | Passes with no assertion weakened. `unexpected cache path`, `cache file is not private`, and `integrity` still appear for their cases |
| Same test, new block after the tamper checks | Flip one byte inside the embedded payload region of a copy of the executable while the cache is valid. On macOS re-sign the copy ad hoc. The copy still starts and returns 17, because a warm launch does not read the payload |
| Same test, new block | Delete the cache, run the payload-corrupted copy: exit code non-zero and `linked payload integrity check failed` in stderr |
| Same test, new block | Change the mode of a cached file to `0o644`: non-zero exit and `cache file is not private` in stderr |

Find the payload region by searching the executable for the first 64 bytes of `payload.bin`; capture those bytes by reading the workspace in a monkeypatched `subprocess.run` wrapper that delegates to the real one.

## Verification

No PyO3 extension changes, so `make dev` is not needed.

```bash
L=src/py/vertebra/build/packaging/_tauri_launcher
T="$(mktemp -d)"; printf 'ZLIB' > "$T/payload.bin"; printf 'VTBTREE1\0\0\0\0' > "$T/tree.bin"
export VERTEBRA_SIDECAR_PAYLOAD="$T/payload.bin" VERTEBRA_SIDECAR_TREE="$T/tree.bin"
export VERTEBRA_SIDECAR_SHA256="$(shasum -a 256 "$T/payload.bin" | cut -d' ' -f1)"
export VERTEBRA_SIDECAR_TREE_SHA256="$(shasum -a 256 "$T/tree.bin" | cut -d' ' -f1)"
cargo fmt --manifest-path "$L/Cargo.toml" --check
cargo clippy --offline --locked --features zstd --manifest-path "$L/Cargo.toml" --target-dir "$T/target" -- -D warnings
cargo test --offline --locked --features zstd --manifest-path "$L/Cargo.toml" --target-dir "$T/target"
uv run --no-sync ruff check --fix src/py/tests/unit/build/test_tauri_sidecar.py
uv run --no-sync pytest src/py/tests/unit/build/test_tauri_sidecar.py -q
```

Each command finishes in under 60 seconds with a warm Cargo cache. Measurement, not a gate:

```bash
uv run --no-sync python -m tools.scripts.sidecar_startup_bench --compression zlib
```

## Acceptance Criteria

- Every row of chapter spec section 2.7 has a passing test named in this worksheet.
- `main.rs` contains no call that reads `PAYLOAD` outside the `NotFound` extraction branch. Check with `grep -n 'PAYLOAD' src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs`.
- The bench `warm_seconds_median` for 78 MB and 3,500 files is at or below 0.10 s on an 8-core host, or at or below one fifth of the t01 baseline on a smaller host.
- `cold_seconds` is not more than 10 percent above the t02 value.

| Measure | Reviewer | Before (t02 result) | After |
| --- | --- | --- | --- |
| `warm_seconds_median`, zlib | 0.90 s | 0.3996 s | 0.0495 s |
| `cold_seconds`, zlib | not reported | 2.2108 s | 1.3250 s |

Planner reference on an Apple M1 Max: hashing 3,500 files totalling 78 MB took 0.115 s on one hardware-SHA thread and 0.045 s on eight.

## Notes & Discoveries

- The marker file keeps holding `CHECKSUM`. It stays a completion flag; the manifest check is what proves content.
- The walk checks each directory once. That replaces one `symlink_metadata` per ancestor per file.
- `materialize(root, tree)` takes the parsed tree as a second argument, because extraction checks each member against it. It has no `extract` flag.
- `Tree::require_runtime` holds the required-file check, called from `embedded_tree`. Keeping it out of `Tree::parse` lets the parser tests use small manifests.
- `Tree::parse` also rejects a path whose `checked_member` form differs from its bytes, such as `a//b`. Such a path would otherwise never match the path the walk produces.
- The duplicate-member check runs after the manifest lookup, so a duplicate of an unlisted path reports `archive path is not in the tree manifest`.
- `verify_files(root, tree, files, workers)` holds the worker pool, so the lowest-index test drives 1 and 8 workers directly. The calling thread is one of the workers. A failed `spawn_scoped` stops spawning and the remaining workers drain the queue.
- `copy_hashed` feeds one 64 KiB heap buffer to the hasher and the writer. `digest` is `copy_hashed` into `io::sink()`. `write_member` removes a file whose size or digest does not match, so a failed member leaves no file in the stage.
- The Rust tamper test covers twelve cases, adding a file mode change that stays private (`0o700`, caught by the mode comparison), a loosened directory, and a listed directory replaced by a file.
- Measured on Apple M1 Max (10 cores), load average 9.4: `warm_seconds_median` 0.0495 s, `warm_seconds_min` 0.0477 s, `cold_seconds` 1.325 s, `launcher_bytes` 40,768,576. The warm target (at or below 0.10 s) is met, and cold is below the t02 value.
- Residual limits are listed in chapter spec section 2.7 and are unchanged by this task.

[^chapter-spec]: [Chapter spec](../spec.md) — manifest format, launcher inputs, both verification paths, and the threat table.
