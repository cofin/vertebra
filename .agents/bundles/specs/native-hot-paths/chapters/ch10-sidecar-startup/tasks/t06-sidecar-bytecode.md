---
type: Task
id: native-hot-paths:ch10:t06
chapter_id: ch10-sidecar-startup
title: Sidecar bytecode
description: Compile the staged standard library, site-packages, and application to unchecked-hash bytecode in __pycache__ layout so the sidecar imports without compiling and never writes bytecode.
status: draft
state: completed
priority: high
verification_strategy: staged-runtime-tests-plus-import-timing
worksheet_format: compact
depends_on: ["native-hot-paths:ch10:t01"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - src/py/vertebra/build/packaging/standalone.py
  - src/py/vertebra/build/packaging/_tauri_launcher/src/main.rs
  - src/py/tests/unit/build/test_sidecar_runtime.py
files:
  - src/py/vertebra/build/packaging/standalone.py
tests:
  - src/py/tests/unit/build/test_sidecar_runtime.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
estimated_loc: 110
plan_revision: 1
plan_commit: null
commit: 6136d5a6
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec sections 1.3 and 2.8
tags: [sidecar, bytecode, startup, packaging]
---
# Sidecar bytecode

## Objective & Scope Boundary

Fix the bytecode half of brief item 3. [^chapter-spec] The sidecar path changes in `build_sidecar`, `_validate_python`, and `_compile_application`. The ordinary `StandaloneBuilder._build` keeps its checked-hash bytecode but writes it to `__pycache__/<name>.<tag>.pyc` for the building interpreter's cache tag, in place of the dead sibling `.pyc`. The ordinary standalone bootstrap and `_EMBEDDED_SERVER_ENV` are not touched. The bootstrap text is t07's.

## Bounded Read Manifest

Read chapter spec sections 1.3 and 2.8. In `standalone.py`, read `build_sidecar`, `_PYTHON_METADATA`, `_validate_python`, `_stage_python`, `_install_wheels`, `_compile_application`, `_staged_paths`, and `_SIDECAR_SERVER_ENV`. In `main.rs`, read `run` for the `-I -S -B` flags.

## Contracts & Edge Cases

- `_PYTHON_METADATA` also prints `"stdlib": sysconfig.get_path("stdlib")`. `_validate_python` requires it to be a directory inside `stage / "runtime"`, else raises the existing ABI `ValueError`.
- Replace `_compile_application(stage)` with:

  ```python
  def _compile_bytecode(stage: Path, stdlib: Path) -> int:
      """Compile unchecked-hash bytecode for the staged application, site-packages, and standard library."""
  ```

- All three passes run `[python, "-I", "-S", "-B", "-m", "compileall", "-q", "-j", "0", "--invalidation-mode", "unchecked-hash", ...]` with `env=_clean_env()`. None passes `-b`.
- Application pass: `-s <stage/app> <stage/app>`. A non-zero exit raises `ValueError("Unable to compile the application with the staged Python ABI: ...")` through `_run_checked`, as today.
- Site-packages pass: `-s <stage> -p .. <stage/site-packages>`.
- Standard library pass: `-s <stage> -p .. -x <pattern> <stdlib>`, where the pattern is `re.escape(str(stdlib)) + "/test/"`. Anchor it on the staged path so a project that lives under a directory named `test` is not excluded.
- The last two passes add `-qq` and run through `subprocess.run(check=False)`. A non-zero exit is accepted, because third-party trees ship files that are not valid for this Python. An `OSError` still raises `ValueError`.
- The return value is the count of `*.pyc` files under `stage/app`, which feeds `compiled_modules`.
- `_stage_python` keeps ignoring `__pycache__` from the archive. The staged bytecode is only what this function writes.
- `_staged_paths` already lists every new file, so `staged_paths` in `manifest.json` covers the bytecode.
- `_SIDECAR_SERVER_ENV` keeps `PYTHONDONTWRITEBYTECODE=1` and the launcher keeps `-B`. Do not remove either.
- The ordinary `_build` writes `py_file.parent / "__pycache__" / f"{py_file.stem}.{sys.implementation.cache_tag}.pyc"`. It builds the path by hand, not through `importlib.util.cache_from_source`, so `PYTHONPYCACHEPREFIX` on the build host cannot move bytecode outside the stage. Bytecode for a cache tag other than the runtime's is ignored by the import system, as the sibling files were.
- Build output stays reproducible: `unchecked-hash` bytecode holds a source hash, no timestamp, and a build-independent source path.

Edge cases:

| Case | Behavior |
| --- | --- |
| Application file with a syntax error | Build fails with the existing message |
| Site-packages file with a syntax error | No bytecode for that file; build succeeds |
| Free-threaded runtime | Bytecode tag carries the interpreter's own tag; no special case |
| Second build into the same output | `_validate_staged_output` passes, because `staged_paths` matches |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types.

## Test Matrix

All tests go in `test_sidecar_runtime.py` and use the `native_runtime` fixture.

| Behavior | Test | Expectation |
| --- | --- | --- |
| Bytecode exists for all three trees | `test_sidecar_stages_unchecked_hash_bytecode` (add) | `app/__pycache__/app.<tag>.pyc`, `site-packages/__pycache__/fixture.<tag>.pyc`, and `<stdlib>/__pycache__/os.<tag>.pyc` exist |
| Invalidation mode | Same test | Bytes 4 to 8 of each file are `01 00 00 00` |
| No dead sibling bytecode | Same test | No `app/*.pyc` outside `__pycache__` |
| Bytecode is used | Same test | Run the staged interpreter with `-I -S -B -c` importing `fixture` with `site-packages` on `sys.path`; `fixture.__cached__` names the staged file and `fixture.VALUE == 23` |
| Nothing is written at run time | Same test | `_staged_paths(staged)` is equal before and after running `__main__.py` |
| Third-party syntax error tolerated | `test_sidecar_tolerates_uncompilable_dependency_file` (add) | A wheel carrying `fixture_template.py` with invalid syntax builds; that file has no bytecode |
| Application syntax error rejected | Same test | An invalid `app.py` raises `ValueError` matching `compile the application` |
| Existing staging behavior | The four existing tests | Pass unchanged |
| Ordinary standalone layout | `test_packaging_and_pgo.py::test_standalone_and_onefile_builder_roundtrip` | Every staged `.pyc` sits in `__pycache__`; `app/app/__pycache__/main.<tag>.pyc` has flags `0b11` and is identical across rebuilds |
| Manifest count | `test_sidecar_stages_unchecked_hash_bytecode` | `manifest["compiled_modules"]` equals the number of `*.pyc` files under `app/` |

Build the two extra wheels with the existing `_wheel` helper, extended with an optional `files` mapping.

## Verification

Each command finishes in under 60 seconds. No Rust changes, so `make dev` is not needed.

```bash
uv run --no-sync ruff check --fix src/py/vertebra/build/packaging/standalone.py src/py/tests/unit/build/test_sidecar_runtime.py
uv run --no-sync ruff format src/py/vertebra/build/packaging/standalone.py src/py/tests/unit/build/test_sidecar_runtime.py
uv run --no-sync mypy src/py/vertebra/build/packaging/standalone.py
uv run --no-sync pytest src/py/tests/unit/build/test_sidecar_runtime.py -q
```

Each `build_sidecar` call now compiles the standard library. If the test file passes 60 seconds, share one staged build across the read-only assertions with a module-scoped fixture.

## Acceptance Criteria

- The listed tests pass.
- Measurement: stage a sidecar whose wheelhouse holds the built `vertebra-core` wheel and its pinned dependencies, then time the framework import with the staged interpreter, median of ten.

```bash
for i in 1 2 3 4 5 6 7 8 9 10; do
  /usr/bin/time -p "$STAGED/runtime/bin/python3" -I -S -B -c "import sys; sys.path.insert(0, '$STAGED/site-packages'); import vertebra" 2>&1 | grep real
done
```

- The median is at or below 0.08 s, or at or below 0.4 times the before value on the same host.
- Record the staged tree size before and after, so the bytecode cost in bytes is on record.

| Measure | Reviewer | Before | After |
| --- | --- | --- | --- |
| `import vertebra`, staged interpreter | 0.23 s against 0.06 s with bytecode | 0.0678 s | 0.0234 s |
| Staged tree bytes | not reported | runtime 42,467,014; framework site 785,192,043 | runtime 54,823,421; framework site 804,135,862 |
| Staged tree file count | not reported | runtime 1,422; framework site 1,447 | runtime 2,108; framework site 2,676 |

## Notes & Discoveries

- `_PYTHON_METADATA` reports `sysconfig.get_path("stdlib")`. `_validate_python` resolves it, requires a directory inside the resolved `runtime/`, and rewrites `values["stdlib"]` as a stage-relative POSIX path such as `runtime/lib/python3.12`. `build_sidecar` joins that with the unresolved stage path, so the `-s <stage>` strip prefix always matches the directory passed to `compileall`, including on macOS where `/var` resolves to `/private/var`.
- The two dependency passes run with `capture_output=True` so `compileall` noise does not reach the build output.
- The "bytecode is used" test rewrites `site-packages/fixture.py` to `VALUE = 99` before importing and expects `23`, which proves the unchecked-hash bytecode is loaded without reading the source. The "nothing written" check runs `__main__.py` without `-B`, a stricter check than the launcher's flags.
- The import measurement used the vertebra-core wheel in `src/rs/target/wheels`, which turned out to be an editable `.pth` build. The framework tree was therefore copied from `src/py/vertebra` without `__pycache__` (608 modules plus the debug extension modules, which explain the 785 MB size) into a target directory beside its pinned dependencies (installed with `uv pip install --target`), and the host CPython 3.12.13 runtime was copied without `__pycache__` or `site-packages`. Before: no bytecode anywhere. After: `compileall --invalidation-mode unchecked-hash -j 0` over the dependencies, the framework, and the standard library minus `test/`. Medians of ten `-I -S -B -c "import vertebra"` runs on Apple M1 Max, load average 11.7: 0.0678 s before, 0.0234 s after (0.35 times). `import vertebra` is lazy, so the absolute numbers are below the reviewer's.
- Standard-library bytecode adds 686 files and 12.4 MB to the runtime tree.
- `test_sidecar_runtime.py` runs in about 28 to 48 s under load, so no module-scoped fixture is needed.

[^chapter-spec]: [Chapter spec](../spec.md) — verified bytecode facts and the bytecode contract.
