---
type: Task
id: native-hot-paths:ch10:t09
chapter_id: ch10-sidecar-startup
title: Precompressed static SPA output
description: Run the native precompression pass in the static SPA export before the ownership manifest is written, behind a BuildConfig.precompress setting that defaults to on.
status: draft
state: completed
priority: medium
verification_strategy: export-tests-with-real-bun-and-native-bundler
worksheet_format: compact
depends_on: ["native-hot-paths:ch10:t08"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - src/py/vertebra/build/spa.py
  - src/py/vertebra/build/_config.py
  - src/py/vertebra/_bundler.pyi
  - src/rs/vertebra-http/src/assets.rs
  - src/py/tests/unit/build/test_spa_export.py
  - src/py/tests/unit/framework/test_orchestrator.py
files:
  - src/py/vertebra/build/spa.py
  - src/py/vertebra/build/_config.py
tests:
  - src/py/tests/unit/build/test_spa_export.py
  - src/py/tests/unit/framework/test_orchestrator.py
estimated_loc: 80
plan_revision: 1
plan_commit: null
commit: 6136d5a6
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec section 2.11
tags: [static-assets, compression, build, spa]
---
# Precompressed static SPA output

## Objective & Scope Boundary

Wire the function from t08 into `export_static_spa`. [^chapter-spec] The ownership manifest format `vertebra-static-spa-v1` does not change: the new files appear in `paths` because `_output_ownership` walks the stage. Development exports skip the pass here; t10 owns the rest of the dev path. `assets.rs` is not edited.

## Bounded Read Manifest

Read chapter spec section 2.11. Read `spa.py` in full. In `_config.py`, read `BuildConfig` and `BuildConfig.load`. In `assets.rs`, read `is_protected_build_metadata` for the files the server never serves.

## Contracts & Edge Cases

- `BuildConfig` gains `precompress: bool = True`. `load` reads `precompress` from `[tool.vertebra]` and requires a boolean, raising `ValueError("precompress must be true or false")` otherwise.
- `spa.py` gains:

  ```python
  def _precompress(stage: Path) -> list[str]:
      """Write zstd, brotli, and gzip siblings for compressible staged files and return their relative paths."""
  ```

- `_precompress` lists every regular file under the stage as a relative POSIX path, sorted, leaving out `manifest.json` and `_OWNERSHIP_FILE`.
- It loads the module with `ensure_module("vertebra._bundler", package="vertebra-core[bundler]", extra="bundler")` and returns `precompress_assets(str(stage), paths)`.
- `export_static_spa` calls it after `_copy_public` and before the ownership file is written, only when `config.precompress and not development`.
- The extension filter and size floor live in Rust. Python passes every candidate path.
- A public file that already ends in `.zst`, `.br`, or `.gz` is kept as copied; the native function does not overwrite it.
- `_GENERATED_FILES`, `_RESERVED`, `_publish`, and `_validate_output_ownership` are unchanged.
- Subresource integrity values in `manifest.json` stay computed over the uncompressed files.

Edge cases:

| Case | Behavior |
| --- | --- |
| `vertebra._bundler` not installed, `precompress` true | The `ensure_module` error propagates; the previous output directory is left in place |
| `precompress = false` | No sibling files; output is identical to today's |
| `development=True` | No sibling files |
| Rebuild over a previous precompressed output | `_validate_output_ownership` accepts the old tree because its siblings are in the old `paths` |
| A sibling is deleted from a published output by hand | The next build refuses the directory, as for any other owned file |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`, `BuildConfig` stays a `msgspec.Struct(frozen=True, gc=False)`.

## Test Matrix

| Behavior | Test file and name | Expectation |
| --- | --- | --- |
| Siblings written and owned | `test_spa_export.py::test_static_export_writes_precompressed_siblings_in_ownership_manifest` (add) | For an entry large enough to pass the size floor, `<entry>.js.zst`, `.br`, and `.gz` exist, and all three are in `.vertebra/spa/manifest.json` `paths` |
| Names match the server lookup | Same test | Each sibling path equals the source path string plus the suffix |
| Content decodes | Same test | `gzip.decompress` of the `.gz` equals the source bytes |
| Protected metadata skipped | Same test | No `manifest.json.gz`, `.br`, or `.zst` |
| Setting off | `test_spa_export.py::test_static_export_honors_precompress_setting` (add) | With `precompress = false` in `pyproject.toml`, no sibling exists |
| Development export | Same test | `export_static_spa(..., development=True)` writes no sibling |
| Rebuild accepted | Same test | A second production export over the first succeeds |
| Public sibling preserved | Same test | `public/vendor.js.gz` content is unchanged in the output |
| Config load | `test_orchestrator.py::test_build_config_load_from_directory_and_vtb_section` (extend) | `precompress` defaults to true, loads false, and rejects a string |
| Existing export behavior | Existing `test_spa_export.py` tests | Pass; update exact-path-set assertions to include the siblings where an asset passes the size floor |

Make the fixture entry large enough by importing a generated module holding a 4 KiB string literal.

## Verification

Each command finishes in under 60 seconds. The `_bundler` extension from t08 must be built; run `make dev` or `uv run maturin develop --uv -m src/rs/vertebra-bundler/Cargo.toml` first if it is not.

```bash
uv run --no-sync ruff check --fix src/py/vertebra/build/spa.py src/py/vertebra/build/_config.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/framework/test_orchestrator.py
uv run --no-sync ruff format src/py/vertebra/build/spa.py src/py/vertebra/build/_config.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/framework/test_orchestrator.py
uv run --no-sync mypy src/py/vertebra/build/spa.py src/py/vertebra/build/_config.py
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py -q -k "not firefox"
uv run --no-sync pytest src/py/tests/unit/framework/test_orchestrator.py -q -k build_config
```

## Acceptance Criteria

- The listed tests pass.
- Measurement: export the fixture from the dev-rebuild probe with production settings and record the transfer size of the entry module per encoding, and the added export time.

```bash
uv run --no-sync python -c "
import sys, time
from pathlib import Path
from vertebra.build._config import BuildConfig
from vertebra.build.spa import export_static_spa
project = Path(sys.argv[1]); config = BuildConfig.load(project)
start = time.perf_counter(); out = export_static_spa(project, config)
print(round(time.perf_counter() - start, 3))
for path in sorted(out.rglob('*.js*')): print(path.name, path.stat().st_size)
" "$PROJECT"
```

| Measure | Before | After |
| --- | --- | --- |
| Entry module bytes served to a zstd, brotli, or gzip client | identity 30,901 | zstd 9,875; brotli 9,087; gzip 10,156 |
| Production export wall time | 60.0 ms (`precompress = false`) | 278.5 ms (debug extension) |

## Notes & Discoveries

- `test_static_export_honors_precompress_setting` covers the setting, the development export, the rebuild over a precompressed output, and the public `vendor.js.gz` that is kept while `.zst` and `.br` are still written for `vendor.js`.
- `test_wasm_static_assets.py` calls `export_static_spa` with the default config, so it now runs the native pass; it passes with the built `_bundler`.
- `export_static_spa` resolves the SDK client before `_bundle` (t10), so `_bundle` takes the alias map and a `minify` flag instead of the scratch directory.
- Measurement on Apple M1 Max, load average 5.9, debug `_bundler` build: the dev-rebuild fixture with an `@vertebra/client` import added, so the entry passes the 1 KiB floor. Median of five production exports: 60.0 ms with `precompress = false` and 278.5 ms with it on. The entry module is 30,901 bytes; its siblings are 9,875 (zstd), 9,087 (brotli), and 10,156 (gzip) bytes.

[^chapter-spec]: [Chapter spec](../spec.md) — export integration and policy.
