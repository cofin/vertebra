---
type: Task
id: native-hot-paths:ch10:t05
chapter_id: ch10-sidecar-startup
title: Streamed payload and zstd sidecar default
description: Stream the tar into the compressor with incremental SHA-256 and threaded zstd for both onefile builders, and make zstd the default compression for Tauri sidecars.
status: draft
state: completed
priority: high
verification_strategy: existing-packaging-tests-plus-determinism-and-memory-tests
worksheet_format: compact
depends_on: ["native-hot-paths:ch10:t03", "native-hot-paths:ch10:t04"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - src/py/vertebra/build/packaging/onefile.py
  - src/py/vertebra/build/packaging/_onefile_extract.py
  - src/py/vertebra/cli/build.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/build/test_tauri_sidecar.py
  - tools/scripts/sidecar_startup_bench.py
files:
  - src/py/vertebra/build/packaging/onefile.py
  - src/py/vertebra/cli/build.py
  - tools/scripts/sidecar_startup_bench.py
tests:
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/build/test_tauri_sidecar.py
estimated_loc: 170
plan_revision: 1
plan_commit: null
commit: 6136d5a6
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec sections 2.10 and 2.12
tags: [packaging, compression, zstd, performance]
---
# Streamed payload and zstd sidecar default

## Objective & Scope Boundary

Fix brief items 6 and 4. [^chapter-spec] Both builders write the payload through one streaming method. Tauri sidecars default to zstd. The on-disk payload format, the `VTB1FILE` trailer, the shell stub, and `_onefile_extract.py` are not changed. Use `_SCOPE_TARGETS` in `cli/build.py`, the name ch01 gives the build-scope set.

## Bounded Read Manifest

Read chapter spec section 2.10. Read `onefile.py` in full. In `cli/build.py`, read the `--compression` option and both `OnefileBuilder(...)` call sites. In `test_packaging_and_pgo.py`, read `test_onefile_builder_compression_defaults_zstd_and_backtick_escaping` and its fake `zstandard` module, which this task must keep working.

## Contracts & Edge Cases

New and changed members of `OnefileBuilder`:

```python
def _write_payload(self, sink: BinaryIO, *, dereference: bool) -> tuple[bytes, int]:
    """Stream the tagged, compressed tar of ``dist_dir`` into ``sink`` and return its SHA-256 digest and length."""
```

- A private `_DigestWriter` wraps `sink`. Its `write` forwards the bytes, updates a `hashlib.sha256`, adds to a length counter, and returns the count. It also exposes `flush`.
- `_write_payload` writes the 4-byte tag (`b"ZLIB"` or `b"ZSTD"`) through the digest writer, then opens the compressor on it, then opens `tarfile.open(fileobj=compressor, mode="w|")`.
- Members are added as today: `sorted(self.dist_dir.iterdir())`, `arcname=item.name`, `filter=self._normalize_tar_member`.
- zlib: a small writer around `zlib.compressobj(9)` that writes each compressed chunk and flushes on close.
- zstd: `zstd.ZstdCompressor(level=19, threads=_zstd_threads()).stream_writer(writer, size=<tar length>, closefd=False)`, closed before the digest is read. The tar length comes from a first pass of the same tar stream into a byte counter (`_ByteCounter`), because the unchanged `_onefile_extract.decompress_payload` calls `ZstdDecompressor().decompress`, which needs the content size in the frame header.
- `_zstd_threads()` returns `min(8, os.cpu_count() or 1)`. It never returns 0, because zstd output for 0 differs from output for 1 or more.
- `build_native_sidecar` opens `payload.bin` and calls `_write_payload(stream, dereference=True)`. It uses the returned digest for `VERTEBRA_SIDECAR_SHA256`.
- `build` streams into a `NamedTemporaryFile` in the output's parent directory, then writes the stub, copies the payload with `shutil.copyfileobj`, and writes the trailer from the returned digest and length.
- Remove `_create_sidecar_payload`, `_create_compressed_archive`, and `_compress_payload`. No caller keeps a full tar or payload in memory.
- `inspect_trailer` and `extract_to` are unchanged.
- The fake `zstandard` in the existing test has only `compress`. Extend the fake with a `stream_writer` that buffers and compresses on close, and accept the `threads` keyword.

CLI:

- `--compression` becomes `type=click.Choice(["zlib", "zstd"]), default=None, show_default=False`. Help: `Compression for --onefile payloads (default: zstd with --tauri-sidecar, zlib otherwise)`.
- The parameter type is `Literal["zlib", "zstd"] | None`. Resolve once: `compression or ("zstd" if tauri_sidecar else "zlib")`.
- `OnefileBuilder.__init__` keeps `compression="zlib"` as its default.
- Regenerate `docs/reference/cli.md` in t11, not here.

Bench script: call `_write_payload` for the payload measurement in place of the removed methods.

Edge cases:

| Case | Behavior |
| --- | --- |
| `zstandard` missing, sidecar build, no `--compression` | `click.ClickException` carrying the `ensure_module` message that names the `zstandard` extra |
| Write failure mid-stream in `build` | The temporary payload file is removed; no partial output is left at the destination |
| One CPU | One zstd worker; payload bytes equal the multi-core result |
| `SOURCE_DATE_EPOCH` set | Honored through `_normalize_tar_member`, as today |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types.

## Test Matrix

| Behavior | Test file and name | Expectation |
| --- | --- | --- |
| zlib default for ordinary onefile, zstd by flag | `test_packaging_and_pgo.py::test_onefile_builder_compression_defaults_zstd_and_backtick_escaping` | Passes with the extended fake; payload tags `ZLIB` and `ZSTD` as before |
| Round trip through the unchanged extractor | Same test | `extract_to` restores `__main__.py` for both tags |
| Reproducible payload | `test_packaging_and_pgo.py::test_onefile_payload_is_deterministic` (add) | Two `build` calls on one tree give equal SHA-256 |
| Thread-count independence | `test_packaging_and_pgo.py::test_zstd_payload_is_identical_across_worker_counts` (add; skip without `zstandard`) | Monkeypatch `_zstd_threads` to 1 and to 4; payload bytes are equal |
| No full-archive buffer | `test_packaging_and_pgo.py::test_payload_streams_without_holding_the_archive` (add) | For a 24 MiB tree of random bytes with zlib, `tracemalloc` peak during `_write_payload` into a file is below 8 MiB |
| Trailer still valid | `test_packaging_and_pgo.py` existing trailer tests | Pass unchanged |
| Sidecar default | `test_tauri_sidecar.py::test_sidecar_compression_defaults_to_zstd` (add) | Monkeypatch `OnefileBuilder.build_native_sidecar` and `StandaloneBuilder.build_sidecar` to record the builder; `CliRunner` without `--compression` records `zstd`; with `--compression zlib` records `zlib` |
| Ordinary default | Same new test | `--onefile` without `--tauri-sidecar` records `zlib` |
| End to end with zstd | `test_tauri_sidecar.py::test_native_tauri_binary_executes_without_host_python_and_reuses_private_payload` | Passes; the build now links the `zstd` feature. Skip when `zstandard` is not importable |

## Verification

Each command finishes in under 60 seconds. No Rust changes, so `make dev` is not needed.

```bash
uv run --no-sync ruff check --fix src/py/vertebra/build/packaging/onefile.py src/py/vertebra/cli/build.py tools/scripts/sidecar_startup_bench.py src/py/tests/unit/build/test_packaging_and_pgo.py src/py/tests/unit/build/test_tauri_sidecar.py
uv run --no-sync ruff format src/py/vertebra/build/packaging/onefile.py src/py/vertebra/cli/build.py tools/scripts/sidecar_startup_bench.py src/py/tests/unit/build/test_packaging_and_pgo.py src/py/tests/unit/build/test_tauri_sidecar.py
uv run --no-sync mypy src/py/vertebra/build/packaging/onefile.py src/py/vertebra/cli/build.py
uv run --no-sync pytest src/py/tests/unit/build/test_packaging_and_pgo.py -q -k "onefile or payload or trailer"
uv run --no-sync pytest src/py/tests/unit/build/test_tauri_sidecar.py -q
```

Measurement, not a gate:

```bash
uv run --no-sync python -m tools.scripts.sidecar_startup_bench --compression zstd
uv run --no-sync python -m tools.scripts.sidecar_startup_bench --compression zlib
```

## Acceptance Criteria

- The listed tests pass.
- `payload_seconds` for zstd is at or below 0.6 times the t01 zstd baseline on a host with four or more cores.
- `payload_python_peak_bytes` is below 16 MiB for the 78 MB tree. The t01 baseline is above twice the tar size.
- zstd `payload_bytes` is smaller than zlib `payload_bytes`, and zstd `cold_seconds` is not above zlib `cold_seconds`.

| Measure | Before (t01 baseline) | After |
| --- | --- | --- |
| `payload_seconds`, zstd | 41.65 s | 17.35 s |
| `payload_python_peak_bytes`, zstd | 206,525,837 | 4,333,400 |
| `payload_bytes`, zlib and zstd | 39,928,812 and 35,020,623 | 39,928,812 and 35,005,094 |
| `cold_seconds`, zlib and zstd | 1.54 s and 1.35 s | 1.25 s and 2.42 s |

Planner reference: 78 MiB of mixed input took 47.5 s on one zstd worker and 23.5 s on four, with identical output. zlib 9 gave 44.75 MiB and zstd 19 gave 35.93 MiB.

## Notes & Discoveries

- A zstd frame written by `stream_writer` without `size=` has no content size, and `ZstdDecompressor().decompress` rejects it with `could not determine content size in frame header`. The ordinary onefile extractor is out of scope, so `_write_payload` runs a counting pass over the tar first and passes the length as `size`. The pass reads the tree a second time; it costs a fraction of a second against seconds of level-19 compression. `test_zstd_payload_is_identical_across_worker_counts` builds a real zstd onefile and extracts it to pin this.
- `_write_tar` holds the one `tarfile.open(fileobj=..., mode="w|")` loop shared by both passes. `_ZlibWriter` wraps `zlib.compressobj(9)`.
- `MissingDependencyError` is an `ImportError`, not a `ValueError`, so the Tauri branch of `vtb build` now also catches it and raises `click.ClickException` with the `ensure_module` message.
- The fake `zstandard` in `test_onefile_builder_compression_defaults_zstd_and_backtick_escaping` gained a `stream_writer` that asserts `size > 0`, `closefd=False`, and `threads >= 1`.
- The end-to-end sidecar test now builds a zstd payload by default and skips without `zstandard`.
- Measured on Apple M1 Max (10 cores, so 8 zstd workers). Load average was 17 to 42 during the zstd run and 42 at the start of the zlib run. zstd: `payload_seconds` 17.35 s (0.42 times the 41.65 s baseline), `payload_python_peak_bytes` 4,333,400, `payload_bytes` 35,005,094, `cold_seconds` 2.42 s, `warm_seconds_median` 0.0616 s. zlib: `payload_seconds` 4.97 s, peak 2,376,643, `cold_seconds` 1.25 s, `warm_seconds_median` 0.0538 s.
- The zstd `cold_seconds` (2.42 s) was above zlib (1.25 s) in that run, at load average 17 to 42. The t11 runs at load average 4 to 8 gave zstd 1.32 s and 1.31 s against zlib 1.46 s and 1.45 s, so zstd cold is not above zlib once the host is quiet.

[^chapter-spec]: [Chapter spec](../spec.md) — compression rules and probe results.
