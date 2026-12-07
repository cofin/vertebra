---
okf_version: "0.2"
kind: task
flow_id: ecosystem-parity-and-toolchain
task_id: t09
title: Unified CLI Wiring (vtb js, vtb convert litestar, vtb doctor, vtb ai a2a)
state: completed
commit: 0e16cefb
---

# t09: Unified CLI Wiring (`vtb js`, `vtb convert litestar`, `vtb doctor`, `vtb ai a2a`)

## Read List

- `src/py/vertebra/cli/{__init__.py,js.py,ai.py}`
- `tools/docs/generate_cli_docs.py`

## Scope

1. **`src/py/vertebra/cli/js.py`**: Unify `[tool.vertebra.js]` / `[tool.vtb.js]` reading/writing; wire `vtb js install --frozen/--offline/--registry/--no-dev/--lockfile` (preserving zero-dep fast path); add `--target tauri` on `vtb js build`; add `vtb js typecheck` (`#258`); add `vtb js test` (`#257`); delegate `vtb js exec` to `build/_executor.py` (fixing `deno -> npx` fallthrough).
2. **`src/py/vertebra/cli/convert.py`**: Add `vtb convert litestar <PATH>` (`--dry-run`, `--in-place/-i`, `--output/-o`, `--diff`, `--json`, `--exclude`, `--strict`).
3. **`src/py/vertebra/cli/doctor.py`**: Add `FrontendDoctor` and `vtb doctor` (`--json`, non-zero exit on errors).
4. **`src/py/vertebra/cli/ai.py`**: Add `vtb ai a2a card` and `vtb ai a2a send`, plus fix `vtb ai mcp list-skills` awaiting async `litestar_mcp 0.22.0` `SkillCatalog.list_skills()`.
5. **`src/py/vertebra/cli/__init__.py`** & **`tools/docs/generate_cli_docs.py`**: Register `convert` and `doctor` commands and classify `convert litestar`, `doctor`, `js typecheck`, `js test`, and `ai a2a` in CLI doc generator.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/cli/test_cli_js.py src/py/tests/unit/cli/test_convert_cli.py src/py/tests/unit/cli/test_doctor_cli.py src/py/tests/unit/cli/test_ai_cli.py src/py/tests/unit/cli/test_mcp_cli.py -q`
