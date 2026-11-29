---
type: Task
id: native-hot-paths:ch10:t03
chapter_id: ch10-sidecar-startup
title: Tree manifest emission
description: Emit the VTBTREE1 per-file manifest for the staged sidecar tree and pass its path and digest to the launcher build.
status: draft
state: completed
priority: high
verification_strategy: byte-level-format-tests-plus-end-to-end-sidecar-test
worksheet_format: full
depends_on: ["native-hot-paths:ch10:t01", "native-hot-paths:ch10:t02"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - src/py/vertebra/build/packaging/onefile.py
  - src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs
  - src/py/tests/unit/build/test_tauri_sidecar.py
files:
  - src/py/vertebra/build/packaging/onefile.py
tests:
  - src/py/tests/unit/build/test_tauri_sidecar.py
estimated_loc: 110
plan_revision: 1
plan_commit: null
commit: 6136d5a6
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec sections 2.2 and 2.3
tags: [sidecar, integrity, manifest, packaging]
---
# Tree manifest emission

## Objective & Scope Boundary

Build the manifest the launcher verifies against in t04. [^chapter-spec] This task writes the manifest and exports two new compile-time variables. The launcher ignores them until t04, so every existing test keeps passing. Payload creation is not changed here; t05 owns it.

## Bounded Read Manifest

Read chapter spec sections 2.2 and 2.3. Read `OnefileBuilder.build_native_sidecar`, `_verify_sidecar_distribution`, `_create_sidecar_payload`, and `_normalize_tar_member`. In `main.rs`, read `transfer_tree` for the mode rule the launcher applies: any execute bit gives `0o700`, otherwise `0o600`.

## Symbol & Signature Contracts

In `src/py/vertebra/build/packaging/onefile.py`:

```python
_TREE_MAGIC: bytes = b"VTBTREE1"
_TREE_COUNT = struct.Struct("<I")
_TREE_ENTRY = struct.Struct("<BHH")
_TREE_FILE = struct.Struct("<Q32s")

def _tree_manifest(directory: Path) -> bytes:
    """Return the VTBTREE1 manifest for every directory and file under ``directory``."""
```

- `_TREE_ENTRY` packs kind, mode, and path length, in that order.
- Kind is `0x64` for a directory and `0x66` for a file.
- Mode is `0o700` for a directory. For a file it is `0o700` when `stat().st_mode & 0o111` is non-zero, else `0o600`.
- The path is `os.fsencode(path.relative_to(directory).as_posix())`.
- File size is `stat().st_size`. The digest is `hashlib.file_digest(stream, "sha256").digest()`.
- Entries are sorted by path bytes.

In `build_native_sidecar`, after the payload is written:

```python
tree = workspace / "tree.bin"
tree.write_bytes(_tree_manifest(self.dist_dir))
env["VERTEBRA_SIDECAR_TREE"] = str(tree)
env["VERTEBRA_SIDECAR_TREE_SHA256"] = hashlib.sha256(tree.read_bytes()).hexdigest()
```

The manifest and the tar are built from the same `self.dist_dir` inside one `build_native_sidecar` call, after `_verify_sidecar_distribution` has run.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Symlink or special file under the stage | `ValueError("Unsafe file in Tauri sidecar distribution: <path>")`, the message `_verify_sidecar_distribution` uses |
| Path longer than 65,535 bytes | `ValueError` naming the path |
| More than 4,294,967,295 entries | `ValueError`; not reachable in practice, so one guard on the count is enough |
| Empty directory | One directory entry |
| File name with non-UTF-8 bytes | Encoded with `os.fsencode`; no error |
| Stage root | No entry |
| Read-only file with mode `0o444` | Mode stored as `0o600` |
| File with mode `0o755` | Mode stored as `0o700` |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types.

## Public-Seam Test Blueprint

Add to `src/py/tests/unit/build/test_tauri_sidecar.py`. These tests need no Cargo and no native runtime.

| Test | Arrange | Assert |
| --- | --- | --- |
| `test_tree_manifest_lists_every_path_with_mode_size_and_digest` | A stage with `a/b/run` mode `0o755`, `a/data.txt` mode `0o644`, and empty `empty/` | Parse the bytes with `struct`: magic, count 5, order `a`, `a/b`, `a/b/run`, `a/data.txt`, `empty`; kinds, modes `0o700`/`0o600`, sizes, and digests match `hashlib` |
| `test_tree_manifest_is_deterministic_and_content_sensitive` | Build twice, then change one byte in `a/data.txt` | First two results equal; third differs only in that entry's digest |
| `test_tree_manifest_rejects_links` | Add a symlink under the stage | `ValueError` matching `Unsafe file` |
| `test_native_builder_passes_tree_inputs_to_cargo` | Monkeypatch `subprocess.run` in `onefile` to capture `env`, then raise `ValueError` through a non-zero result | Captured `VERTEBRA_SIDECAR_TREE` exists at capture time and its SHA-256 equals `VERTEBRA_SIDECAR_TREE_SHA256` |

The last test uses a stage that passes `_verify_sidecar_distribution`; reuse the stub-stage helper from `tools.scripts.sidecar_startup_bench` and skip when `cc` is absent.

## Verification

Each command finishes in under 60 seconds. No Rust changes, so `make dev` is not needed.

```bash
uv run --no-sync ruff check --fix src/py/vertebra/build/packaging/onefile.py src/py/tests/unit/build/test_tauri_sidecar.py
uv run --no-sync ruff format src/py/vertebra/build/packaging/onefile.py src/py/tests/unit/build/test_tauri_sidecar.py
uv run --no-sync mypy src/py/vertebra/build/packaging/onefile.py
uv run --no-sync pytest src/py/tests/unit/build/test_tauri_sidecar.py -q
```

## Acceptance Criteria

- `_tree_manifest` output matches chapter spec section 2.2 byte for byte in the first test.
- The existing end-to-end sidecar test passes unchanged.
- Measurement: record the manifest size and build cost for the bench stage with the snippet below. Target: under 0.5 s and under 500 kB for 3,500 files.

```bash
uv run --no-sync python -c "
import time, tempfile
from pathlib import Path
from vertebra.build.packaging import BuildTarget
from vertebra.build.packaging.onefile import _tree_manifest
from tools.scripts.sidecar_startup_bench import synthetic_stage
with tempfile.TemporaryDirectory() as tmp:
    stage = synthetic_stage(Path(tmp), BuildTarget.detect_host(), files=3500, size_bytes=78 * 1024 * 1024)
    start = time.perf_counter(); data = _tree_manifest(stage)
    print(len(data), round(time.perf_counter() - start, 3))
"
```

| Measure | Before | After |
| --- | --- | --- |
| Manifest bytes, 3,500 files | none emitted | 299,200 |
| Manifest build seconds | none | 0.357 s (load average 13.8) |

## Notes & Discoveries

- The launcher keeps the cache directory keyed by the payload checksum. The tree digest is a second compiled-in value, not the key.
- `build_native_sidecar` computes the digest from the manifest bytes it holds, not by rereading `tree.bin`; the value is the same.
- `test_native_builder_passes_tree_inputs_to_cargo` monkeypatches `subprocess.run` on the `subprocess` module itself, because mypy rejects `onefile.subprocess` as an implicit re-export. It also asserts the captured manifest equals `_tree_manifest(stage)`.
- Measured on Apple M1 Max, load average 13.8: 299,200 bytes and 0.357 s for the 3,500-file bench stage. Both are under the targets.
- The sidecar tar is written by `_write_payload(stream, dereference=True)` (t05); `_verify_sidecar_distribution` has already rejected links, so the manifest walk and the tar see the same regular files.

[^chapter-spec]: [Chapter spec](../spec.md) — manifest format and launcher inputs.
