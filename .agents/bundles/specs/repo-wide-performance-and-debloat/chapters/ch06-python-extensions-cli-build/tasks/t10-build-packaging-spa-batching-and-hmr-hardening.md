---
type: Task
id: "ch06:t10"
chapter_id: ch06-python-extensions-cli-build
title: "Harden OnefileBuilder, batch SPA Bun builds, and fix HMR router"
description: "Fix OnefileBuilder atomic replace, 48-byte trailer seek with streaming SHA-256, and single-pass zstd tar; batch export_static_spa Bun runs; fix HmrEventRouter._broadcast GC ref and lock; trim build/ duplication (excludes build/_vite.py)."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/build/packaging/onefile.py
  - src/py/vertebra/build/packaging/_onefile_extract.py
  - src/py/vertebra/build/packaging/standalone.py
  - src/py/vertebra/build/spa.py
  - src/py/vertebra/build/_orchestrator.py
  - src/py/vertebra/build/codegen/watch.py
files:
  - src/py/vertebra/build/packaging/onefile.py
  - src/py/vertebra/build/packaging/_onefile_extract.py
  - src/py/vertebra/build/packaging/standalone.py
  - src/py/vertebra/build/spa.py
  - src/py/vertebra/build/_orchestrator.py
  - src/py/vertebra/build/codegen/watch.py
  - src/py/vertebra/build/codegen/_emitter.py
  - src/py/vertebra/build/codegen/asyncapi.py
  - src/py/vertebra/build/codegen/protobuf.py
  - src/py/vertebra/build/codegen/typescript.py
  - src/py/vertebra/build/codegen/metadata.py
  - src/py/vertebra/build/codegen/inertia.py
  - src/py/vertebra/build/codegen/procedures.py
  - src/py/vertebra/build/config.py
  - src/py/vertebra/build/tauri.py
tests:
  - src/py/tests/unit/build/packaging/test_onefile.py
  - src/py/tests/unit/build/packaging/test_standalone.py
  - src/py/tests/unit/build/test_spa_export.py
  - src/py/tests/unit/build/test_orchestrator.py
  - src/py/tests/unit/build/codegen/test_watch.py
  - src/py/tests/unit/build/codegen/test_codegen_watch.py
  - src/py/tests/unit/build/codegen/test_codegen_asyncapi.py
  - src/py/tests/unit/build/codegen/test_codegen_protobuf.py
  - src/py/tests/unit/build/codegen/test_codegen_typescript.py
  - src/py/tests/unit/build/test_tauri_sidecar.py
estimated_loc: 510
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:59:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch06-spec
    resource: ../spec.md
    title: "Chapter 06 specification"
  - id: build-onefile
    resource: repo:src/py/vertebra/build/packaging/onefile.py
    title: "OnefileBuilder full-binary read, zstd double tar pass, and non-atomic write"
  - id: build-extract
    resource: repo:src/py/vertebra/build/packaging/_onefile_extract.py
    title: "Onefile extractor full-file read_bytes verification"
  - id: build-spa
    resource: repo:src/py/vertebra/build/spa.py
    title: "export_static_spa per-worker and per-SW Bun subprocess fan-out"
  - id: build-watch
    resource: repo:src/py/vertebra/build/codegen/watch.py
    title: "HmrEventRouter._broadcast unreferenced create_task and unlocked _loop access"
  - id: build-orch
    resource: repo:src/py/vertebra/build/_orchestrator.py
    title: "BuildOrchestrator metadata export and codegen helpers"
tags:
  - build
  - packaging
  - spa
  - hmr
  - debloat
---

# ch06:t10 — Onefile, SPA Batching & HMR

## Objective & Scope Boundary

Eliminate full-binary reads, zstd double-tarring, and non-atomic output writes in `OnefileBuilder`, batch `export_static_spa` Bun subprocess invocations, fix `HmrEventRouter._broadcast` task GC reference and loop locking, and trim `build/` duplication (combining with `ch06:t09` for `-2,620` to `-3,415` LOC across `cli/` + `build/`)[^ch06-spec]. Do NOT edit `src/py/vertebra/build/_vite.py` (owned by `ch01`).

## Bounded Read Manifest

- `src/py/vertebra/build/packaging/{onefile,_onefile_extract,standalone}.py`
- `src/py/vertebra/build/{spa,_orchestrator,config,tauri}.py`
- `src/py/vertebra/build/codegen/{watch,_emitter,asyncapi,protobuf,typescript,metadata,inertia,procedures}.py`

## Contracts & Edge Cases

1. **Atomic write, 48-byte seek & single-pass zstd tar (`build/packaging/{onefile,_onefile_extract}.py`)**:
   - In `OnefileBuilder.build()`, write stub + compressed payload + 48-byte trailer into a same-directory temp file, `chmod(0o755)`, and atomically `os.replace()` into `output_path` (unlinking the temp file on error)[^build-onefile].
   - Add a new helper `_onefile_extract.inspect_trailer_file(binary_path: Path)` in `src/py/vertebra/build/packaging/_onefile_extract.py` and update `OnefileBuilder.inspect_trailer()` and `extract_payload_archive()` to use it: seek directly to `os.SEEK_END - TRAILER_SIZE` (`48` bytes), unpack `(magic, payload_size, digest)`, validate bounds against `file_size`, and stream-hash `[payload_start, payload_start + payload_size)` in 64 KiB chunks instead of calling `binary_path.read_bytes()`[^build-onefile][^build-extract]. Keep existing `inspect_trailer_bytes(payload: bytes)` backward compatible for callers passing raw bytes.
   - In `OnefileBuilder._write_payload()`, remove the double `self._write_tar()` pass for `compression == "zstd"` by streaming the normalized tar once into a temporary file, obtaining exact `tar_size = tar_tmp.tell()`, seeking to 0, and streaming into `compressor.stream_writer(writer, size=tar_size, closefd=False)`[^build-onefile].
2. **Batched `export_static_spa` Bun runs (`build/spa.py`)**:
   - Consolidate worker entries, primary browser entry, and service-worker entries into a single batched Bun driver invocation (running workers first inside Bun to compute hashes and `worker_urls`, then browser bundle with worker-URL rewrite plugin, then service-worker bundles inside the same Bun process)[^build-spa].
   - Preserve exact output paths, worker output collision `ValueError`, hashed-worker unused warnings, manifest entries, and development/production precompress semantics.
3. **HMR task GC ref & loop lock (`build/codegen/watch.py`)**:
   - Guard `HmrEventRouter.set_event_loop` and `_broadcast` reads of `self._loop` with `self._lock`[^build-watch].
   - Store every broadcast task created via `loop.create_task(self._send_to_clients(payload))` in `self._pending_tasks: set[asyncio.Task[None]]` with `task.add_done_callback(self._pending_tasks.discard)` so Python GC cannot collect in-flight tasks before delivery[^build-watch].
4. **Build & codegen debloat**: Deduplicate shared atomic file publish, manifest emission, and schema emitter helpers across `build/_orchestrator.py`[^build-orch], `build/packaging/standalone.py`, `build/config.py`, `build/tauri.py`, and `build/codegen/{_emitter,asyncapi,protobuf,typescript,metadata,inertia,procedures}.py` while keeping `build/_vite.py` untouched.

## Test Matrix

| Scenario | Assertion |
|---|---|
| `OnefileBuilder.inspect_trailer()` on valid, truncated, and tampered binaries | Seeks last 48 bytes and stream-hashes payload without calling `Path.read_bytes()` |
| `OnefileBuilder(..., compression="zstd").build()` | `_write_tar` executes once per build; output is written atomically via temp file + `os.replace` |
| `export_static_spa()` with browser + 2 workers + 1 service worker | Spawns a single `bun` subprocess instead of 4; produces identical manifest, rewritten worker URLs, and collision errors |
| `HmrEventRouter._broadcast()` from background thread + `gc.collect()` | Task stays strongly referenced in `_pending_tasks` until done and discards cleanly after completion |
| Codegen asyncapi, protobuf, typescript, standalone, and tauri tests | Zero output format regressions across consolidated emitters |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build
uv run --no-sync mypy src/py/vertebra/build/packaging/onefile.py src/py/vertebra/build/packaging/_onefile_extract.py src/py/vertebra/build/spa.py src/py/vertebra/build/codegen/watch.py src/py/vertebra/build/_orchestrator.py
uv run --no-sync pytest src/py/tests/unit/build/packaging/test_onefile.py src/py/tests/unit/build/packaging/test_standalone.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/build/codegen/test_watch.py src/py/tests/unit/build/codegen/test_codegen_watch.py src/py/tests/unit/build/codegen/test_codegen_asyncapi.py src/py/tests/unit/build/codegen/test_codegen_protobuf.py src/py/tests/unit/build/codegen/test_codegen_typescript.py src/py/tests/unit/build/test_tauri_sidecar.py -q --tb=short
```

## Acceptance Criteria

- [ ] `OnefileBuilder` writes atomically, inspects trailers via new helper `_onefile_extract.inspect_trailer_file(binary_path: Path)` using 48-byte seek + streaming SHA-256, and runs zstd tar in a single pass.
- [ ] `export_static_spa` batches worker, browser, and service-worker builds into a single Bun run.
- [ ] `HmrEventRouter._broadcast` guards `_loop` under `self._lock` and tracks tasks in `self._pending_tasks`.
- [ ] `build/_vite.py` is untouched and combined `cli/` + `build/` LOC drops by `2,620-3,415` lines with all build tests green.

[^ch06-spec]: `../spec.md`
[^build-onefile]: `src/py/vertebra/build/packaging/onefile.py`
[^build-extract]: `src/py/vertebra/build/packaging/_onefile_extract.py`
[^build-spa]: `src/py/vertebra/build/spa.py`
[^build-watch]: `src/py/vertebra/build/codegen/watch.py`
[^build-orch]: `src/py/vertebra/build/_orchestrator.py`
