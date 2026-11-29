---
type: Task
id: native-hot-paths:ch10:t08
chapter_id: ch10-sidecar-startup
title: Native precompression function
description: Add precompress_assets to the vertebra-bundler crate and the _bundler Python module to write .zst, .br, and .gz files for a list of assets on parallel threads with the GIL released.
status: draft
state: completed
priority: medium
verification_strategy: rust-unit-tests-plus-python-seam-test-and-stubtest
worksheet_format: full
depends_on: ["native-hot-paths:ch10:t01"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
  - src/rs/vertebra-bundler/Cargo.toml
  - src/rs/vertebra-bundler/src/lib.rs
  - src/rs/vertebra-bundler/src/bundler.rs
  - src/rs/vertebra-bundler/src/css.rs
  - src/rs/vertebra-bundler/src/errors.rs
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/Cargo.toml
  - src/py/vertebra/_bundler.pyi
files:
  - src/rs/vertebra-bundler/src/precompress.rs
  - src/rs/vertebra-bundler/src/lib.rs
  - src/rs/vertebra-bundler/Cargo.toml
  - src/rs/Cargo.lock
  - src/py/vertebra/_bundler.pyi
tests:
  - src/rs/vertebra-bundler/src/precompress.rs
  - src/py/tests/unit/build/test_spa_export.py
estimated_loc: 260
plan_revision: 1
plan_commit: null
commit: 6136d5a6
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec section 2.11
  - id: assets
    resource: src/rs/vertebra-http/src/assets.rs::resolve_precompressed_sidecar
    title: Precompressed sidecar lookup
tags: [bundler, compression, pyo3, static-assets]
---
# Native precompression function

## Objective & Scope Boundary

Add the Rust half of brief item 5. [^chapter-spec] The function compresses files that already exist under a root and writes sibling files. It does not walk directories, decide policy for the export, or touch the ownership manifest; t09 does that. `assets.rs` is read for its naming rule and is not edited. [^assets]

## Bounded Read Manifest

Read chapter spec section 2.11. Read `lib.rs`, `css.rs`, and `errors.rs` in full, and `Bundler::build` in `bundler.rs` for the `py.detach` pattern. In `assets.rs`, read `resolve_precompressed_sidecar` and `accepts_encoding`. In `vertebra-http/Cargo.toml`, read the `zstd`, `brotli`, and `flate2` lines so the versions match.

## Symbol & Signature Contracts

`src/rs/vertebra-bundler/Cargo.toml` dependencies gain:

```toml
brotli = "7.0"
flate2 = { workspace = true }
zstd = { workspace = true }
```

All three resolve to versions already in `src/rs/Cargo.lock`, so the lockfile gains only dependency edges and builds offline.

`src/rs/vertebra-bundler/src/precompress.rs`:

```rust
//! Parallel zstd, brotli, and gzip precompression for static assets.

pub const MIN_SIZE: u64 = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encoding {
    Zstd,
    Brotli,
    Gzip,
}

impl Encoding {
    pub const ALL: [Encoding; 3] = [Encoding::Zstd, Encoding::Brotli, Encoding::Gzip];
    pub const fn suffix(self) -> &'static str;
    pub fn encode(self, data: &[u8]) -> std::io::Result<Vec<u8>>;
}

pub fn is_compressible(path: &std::path::Path) -> bool;

pub fn precompress_tree(
    root: &std::path::Path,
    paths: &[String],
    min_size: u64,
    threads: usize,
) -> crate::errors::Result<Vec<String>>;

#[pyfunction]
#[pyo3(signature = (root, paths, *, min_size=1024, threads=None))]
pub fn precompress_assets(
    py: Python<'_>,
    root: &str,
    paths: Vec<String>,
    min_size: u64,
    threads: Option<usize>,
) -> PyResult<Vec<String>>;
```

- `suffix` returns `.zst`, `.br`, and `.gz`.
- `encode` uses `zstd::bulk::compress(data, 19)`, `brotli::CompressorWriter::new(out, 4096, 11, 22)`, and `flate2::GzBuilder::new().mtime(0).write(out, flate2::Compression::best())`.
- `is_compressible` matches the lowercase extension against the list in chapter spec section 2.11.
- `precompress_assets` resolves `threads` to `available_parallelism` when `None`, clamps it to at least 1, and calls `py.detach(|| precompress_tree(..))`.
- `precompress_tree` builds one job per eligible file and encoding, sorts jobs by source size descending then path, and runs them on `std::thread::scope` workers that pull from one `AtomicUsize`.
- A worker reads the source once per job, encodes, and writes with `OpenOptions::new().write(true).create_new(true)`.
- The result is the relative output paths with `/` separators, sorted.
- Errors use `BundlerError::Io`. `errors.rs` is not edited.

`src/rs/vertebra-bundler/src/lib.rs`: add `pub mod precompress;`, `pub use precompress::precompress_assets;`, and `m.add_function(wrap_pyfunction!(precompress_assets, m)?)?;`.

`src/py/vertebra/_bundler.pyi`: add `"precompress_assets"` to `__all__` in sorted position, and:

```python
def precompress_assets(
    root: str,
    paths: list[str],
    *,
    min_size: int = 1024,
    threads: int | None = None,
) -> list[str]: ...
```

Python callers use it as `vertebra._bundler.precompress_assets(str(stage), relative_paths)`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Path is absolute, empty, or has a `.` or `..` component | `RuntimeError` with `IO error: unsafe asset path: <path>`; nothing is written |
| Path does not exist | `RuntimeError` naming the path |
| Path is a directory or a symlink (`symlink_metadata` is not a regular file) | Skipped |
| Extension not compressible | Skipped |
| Source smaller than `min_size` | Skipped |
| Output path already exists | That encoding is skipped for that file; the existing file is not read or changed |
| Encoded length is not smaller than the source | Not written |
| Same path listed twice | Deduplicated before jobs are built |
| `threads=0` | Treated as 1 |
| Write fails mid-run | The lowest-index error is returned; files already written stay, and the caller's staging directory is discarded |
| Free-threaded Python | No Python object is touched inside `py.detach`; the module keeps `gil_used = false` |

Path validation runs for every path before any job starts, so an unsafe path writes nothing.

## Public-Seam Test Blueprint

Rust unit tests in `precompress.rs`, using `tempfile`:

| Test | Expectation |
| --- | --- |
| `writes_three_encodings_that_round_trip` | A 64 KiB repetitive `app.js` yields `app.js.zst`, `app.js.br`, `app.js.gz`; each decodes to the source with `zstd::stream::decode_all`, `brotli::Decompressor`, and `flate2::read::GzDecoder` |
| `output_names_match_asset_server_lookup` | For each `Encoding`, the output path equals the source `OsString` with the suffix pushed, which is how `resolve_precompressed_sidecar` builds its candidate |
| `skips_small_incompressible_and_unlisted_types` | A 100-byte `tiny.js`, a 64 KiB random `noise.wasm`, and a `photo.png` produce no outputs |
| `keeps_existing_outputs` | A pre-existing `app.js.gz` is byte-identical afterwards; `.zst` and `.br` are still written |
| `rejects_unsafe_paths_before_writing` | `../x.js` returns `Err` and the directory is unchanged |
| `is_deterministic_across_thread_counts` | Outputs for `threads=1` and `threads=4` are byte-identical |
| `gzip_header_has_zero_mtime_and_no_name` | Bytes 4 to 8 are zero and the `FNAME` flag is clear |

Python seam test in `src/py/tests/unit/build/test_spa_export.py`:

| Test | Expectation |
| --- | --- |
| `test_native_precompress_writes_decodable_siblings` | `precompress_assets(str(tmp_path), ["app.js", "tiny.js"])` returns `["app.js.br", "app.js.gz", "app.js.zst"]`; `gzip.decompress` of `app.js.gz` equals the source; `tiny.js` has no siblings |

The Python test skips with `pytest.importorskip("vertebra._bundler")`.

## Verification

This task changes a PyO3 extension. Rebuild it before any Python command.

```bash
(cd src/rs && cargo fmt -p vertebra-bundler --check)
(cd src/rs && cargo clippy -p vertebra-bundler --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-bundler precompress)
uv run maturin develop --uv -m src/rs/vertebra-bundler/Cargo.toml
uv run --no-sync python -m mypy.stubtest vertebra._bundler
uv run --no-sync ruff check --fix src/py/tests/unit/build/test_spa_export.py
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py -q -k native_precompress
```

`make dev` rebuilds every extension and also works; the `maturin develop` line is the single-extension form the `Makefile` uses. If the direct `stubtest` call differs from the repository wrapper, run `make stubtest`. Each command finishes in under 60 seconds once the crate is compiled.

## Acceptance Criteria

- The Rust and Python tests pass, and `stubtest` reports no difference for `vertebra._bundler`.
- `cargo tree -p vertebra-bundler -d` shows no second version of `zstd`, `brotli`, or `flate2`.
- Measurement: compress a directory holding one 2 MiB JavaScript file, one 1 MiB CSS file, and one 4 MiB wasm file with `threads=1` and with the default. Record both wall times with the snippet below. The default is at least twice as fast on a host with four or more cores.

```bash
uv run --no-sync python -c "
import sys, time
from vertebra import _bundler
root, names = sys.argv[1], sys.argv[2:]
for threads in (1, None):
    start = time.perf_counter(); out = _bundler.precompress_assets(root, names, threads=threads)
    print(threads, round(time.perf_counter() - start, 2), len(out))
    import os; [os.remove(os.path.join(root, name)) for name in out]
" "$ASSET_DIR" app.js app.css app.wasm
```

| Measure | Before | After |
| --- | --- | --- |
| Precompressed outputs from the static export | none | `.zst`, `.br`, `.gz` per eligible file |
| Wall time, `threads=1` | not applicable | 78.87 s (debug extension) |
| Wall time, default threads | not applicable | 35.19 s (debug extension) |

## Notes & Discoveries

- The PyO3 signature uses the literal `min_size=1024`. With `min_size=MIN_SIZE` the generated text signature shows `...` as the default and `stubtest` reports a mismatch against the stub's `1024`.
- Path validation also rejects a `.` component anywhere (`a/./b`), which `Path::components` would otherwise drop silently. A missing path fails with an I/O error whose message starts with the path.
- The calling thread is one of the workers, and the worker count is clamped to the job count. Written paths are collected under a mutex and sorted at the end.
- `cargo tree -p vertebra-bundler -d` lists no second `zstd`, `brotli`, or `flate2`. `src/rs/Cargo.lock` gained only the three dependency edges on `vertebra-bundler`.
- The extension was rebuilt with `make dev-ext EXT=bundler` (debug profile). `stubtest vertebra._bundler` passes.
- Measurement on Apple M1 Max (10 cores), load average 5.8, debug extension: 2 MiB JS, 1 MiB CSS, 4 MiB wasm (half random). `threads=1` took 78.87 s and the default took 35.19 s, 2.24 times faster. The absolute times reflect the unoptimized debug build of brotli quality 11 and zstd 19; a release build is far faster.

- The asset server picks zstd, then brotli, then gzip, from `Accept-Encoding`, and serves whatever sibling exists. That is why an output that is not smaller is never written.
- The asset server does not use siblings for `Range` requests, and its `ETag` comes from the source file. Neither needs a change.
- `rayon` is in the lockfile only as a transitive dependency. Scoped threads avoid making it a direct one.

[^chapter-spec]: [Chapter spec](../spec.md) — function contract and policy.
[^assets]: `src/rs/vertebra-http/src/assets.rs::resolve_precompressed_sidecar` — appends `.zst`, `.br`, or `.gz` to the full file name.
