---
type: Task
id: native-hot-paths:ch10:t11
chapter_id: ch10-sidecar-startup
title: Docs, knowledge, and measurement record
description: Update the user docs, regenerate the CLI reference, rewrite the sidecar and bundler knowledge sections in present tense, and record the final before and after numbers for the chapter.
status: draft
state: pending
priority: medium
verification_strategy: docs-generator-check-plus-final-bench-run
worksheet_format: compact
depends_on: ["native-hot-paths:ch10:t04", "native-hot-paths:ch10:t05", "native-hot-paths:ch10:t07", "native-hot-paths:ch10:t10"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - docs/usage/native-webview.md
  - docs/usage/frontend-and-ssr.md
  - docs/reference/cli.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
  - tools/docs/generate_cli_docs.py
files:
  - docs/usage/native-webview.md
  - docs/usage/frontend-and-ssr.md
  - docs/reference/cli.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - .agents/bundles/knowledge/architecture/frontend/bundler-hmr-and-ssr.md
tests:
  - src/py/tests/unit/tools/test_cli_docs.py
estimated_loc: 120
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec sections 2.7, 2.12, and 3
tags: [docs, knowledge, sidecar, measurement]
---
# Docs, knowledge, and measurement record

## Objective & Scope Boundary

Bring the docs and knowledge chapters in line with the code this chapter ships, and put the final numbers on record. [^chapter-spec] No production code changes. Write present tense, current state only, with no history notes and no standalone `---` rules. ch01 also edits these docs for naming; apply this task on top of its wording.

## Bounded Read Manifest

Read chapter spec sections 2.7 to 2.12 and 3. Read `docs/usage/native-webview.md` from "Prepare the release inputs" through "Verify a packaged launch". Read the static-export part of `docs/usage/frontend-and-ssr.md`. Read the "Offline Tauri sidecar" section of the packaging knowledge chapter and the build sections of the bundler knowledge chapter.

## Contracts & Edge Cases

`docs/usage/native-webview.md`:

- State that Tauri sidecars compress with zstd by default, that the build host needs the `zstandard` extra and a C compiler for the launcher's zstd decoder, and that `--compression zlib` avoids both.
- Keep "a private extraction directory keyed by the payload checksum".
- Replace "It verifies the cached payload on reuse" and "The launcher verifies the cache matches the embedded archive before each start" with one accurate sentence each: the launcher checks every cached file's content, size, mode, ownership, and link count, and the exact path set, against a per-file manifest compiled into the executable, before each start.
- State that extraction verifies the embedded archive's checksum and each extracted file.
- State that the bundle ships bytecode for the standard library, dependencies, and the application, and that nothing is written into the extraction directory at run time.
- Document `--entry-kind`: the default imports the entry once on the build host to classify it; `server` and `command` skip that import.
- The `cargo fetch --locked` instruction stays valid; say that it must be rerun after upgrading Vertebra, because the launcher lockfile changed.

`docs/usage/frontend-and-ssr.md`: state that the static export writes `.zst`, `.br`, and `.gz` siblings for compressible files of 1 KiB or more when smaller than the source, that the Vertebra asset server picks one by `Accept-Encoding`, and that `precompress = false` under `[tool.vertebra]` turns it off.

`docs/reference/cli.md`: regenerate with `PYTHONPATH="src/py:." uv run --no-sync python -m tools.docs.generate_cli_docs`. Do not edit by hand.

`knowledge/domains/frontend/packaging-and-pgo.md`, section "Offline Tauri sidecar": rewrite to describe the tree manifest, the warm and extraction checks, the unchanged cache key, the bytecode layout and invalidation mode, the entry kind, the zstd default, streamed payload creation, and the bench script. Keep the test-file citations and add the new test names by file. Keep its `sources` and footnotes matched one to one.

`knowledge/architecture/frontend/bundler-hmr-and-ssr.md`: add `precompress_assets` to the `_bundler` surface, the sibling naming rule shared with the asset server, and the isolated dev path (no minification, no precompression, one SDK copy per session).

Final measurement:

- Run the bench for zlib and zstd on the finished chapter.
- Fill the table below.
- Copy the same numbers into chapter spec section 2.12 as an "After" column through `/flow:sync`, not by hand-editing the spec outside the Flow lifecycle.

## Test Matrix

| Behavior | Check | Expectation |
| --- | --- | --- |
| CLI reference matches the CLI | `tools.docs.generate_cli_docs --check` and `test_cli_docs.py` | Pass; `--compression` shows no static default and `--entry-kind` is listed |
| No stale wording | `git grep` below | Prints nothing |
| Knowledge chapters valid | `/flow:validate` | No OKF errors for the two chapters |

## Verification

Each command finishes in under 60 seconds.

```bash
PYTHONPATH="src/py:." uv run --no-sync python -m tools.docs.generate_cli_docs --check
uv run --no-sync pytest src/py/tests/unit/tools/test_cli_docs.py -q
git grep -nE 'verifies the cached payload on reuse|matches the embedded archive before each start|Reuse verifies archived bytes' -- docs .agents/bundles/knowledge
```

The `git grep` prints nothing. Then run `/flow:validate`, which checks frontmatter, footnotes, and body rules for the two knowledge chapters.

Measurement, not a gate:

```bash
uv run --no-sync python -m tools.scripts.sidecar_startup_bench --compression zlib
uv run --no-sync python -m tools.scripts.sidecar_startup_bench --compression zstd
```

## Acceptance Criteria

- The five files state current behavior and nothing else.
- The docs keep the documented integrity guarantee and describe its mechanism accurately.
- The final table is filled from one host, with the host named.

| Measure | Reviewer | Baseline (t01) | Final |
| --- | --- | --- | --- |
| `warm_seconds_median`, zlib | 0.90 s | 1.0119 s | 0.0562 s |
| `warm_seconds_median`, zstd | not reported | 0.9068 s | 0.0545 s |
| `cold_seconds`, zlib and zstd | not reported | 1.5395 s and 1.3514 s | 1.4645 s and 1.3203 s |
| `payload_seconds`, zstd | 23.8 s | 41.65 s | 18.71 s |
| `payload_python_peak_bytes` | not reported | zlib 174,019,253; zstd 206,525,837 | zlib 2,376,811; zstd 4,336,452 |
| `import vertebra`, staged interpreter (from t06) | 0.23 s | 0.0678 s | 0.0234 s |
| Development export median (from t10) | not reported | 58.7 ms | 30.9 ms |

## Notes & Discoveries

- Host for the final table: Apple M1 Max (10 cores), macOS. The baseline column is the t01 run at `dd43135e` (load average 15 to 25); the final column is the first of two runs per compression at load average 4.4 to 7.5. The second runs gave zlib warm 0.0602 s and cold 1.445 s, and zstd warm 0.0566 s, cold 1.3092 s, and payload 20.15 s. The import and development-export rows come from t06 and t10 on the same host.
- Final `launcher_bytes`: 40,768,576 (zlib) and 36,025,040 (zstd), for payloads of 39,928,812 and 35,005,094 bytes.
- `docs/reference/cli.md` was regenerated with `tools.docs.generate_cli_docs`; the only change is the `--compression` row and the new `--entry-kind` row.
- `validate.py --bundle .agents/bundles --flow native-hot-paths --allow-uncommitted` from the Flow plugin passes.
- The chapter spec section 2.12 "After" column is left for `/flow:sync`, as this worksheet requires.

[^chapter-spec]: [Chapter spec](../spec.md) — threat table, measurement plan, and documentation plan.
