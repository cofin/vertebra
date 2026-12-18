# Planner Notes — `backlog-fixes` (Revision Round 1)

## Revision Round 1 Decisions

1. **R-01 — Separate write sets between `ch01` and `ch10` (`src/py/tests/unit/server/test_platform.py`)**:
   - Moved `ch01:t05`'s `vertebra-server` `VERTEBRA_LOG_FORMAT=json` subprocess test out of `src/py/tests/unit/server/test_platform.py` (owned by `ch10:t13`) and into `src/py/tests/unit/cli/test_cli_logging.py` (using `find_server_binary` and `EmbeddedPythonRuntime` from `src/py/vertebra/supervisor/_supervisor.py:280-325`).
   - Added `"ch01:t03"` to `ch01:t05`'s `depends_on` list (`["ch01:t03", "ch01:t04"]`) so `ch01:t01 -> ch01:t02 -> ch01:t03 -> ch01:t05 -> ch01:t08` stays single-writer on `test_cli_logging.py`.
   - Rejected adding `ch01-cli-and-logging` to `ch10-framework-server-security-storage`'s `depends_on_chapters` (which would unnecessarily serialize `ch10` behind `ch01`) and rejected moving the test to `src/rs/vertebra-http/tests/it/server.rs` (owned by `ch10:t12`) or `src/py/tests/unit/cli/test_cli.py` (owned by `ch01:t06`).
2. **R-02 — Compact worksheet heading count in `ch10:t07`**:
   - Removed the trailing `## Notes & Discoveries` section from `chapters/ch10-framework-server-security-storage/tasks/t07-static-fallback-range-requests.md` and folded the `ch12` `plugin-limitations.md` reminder under `## Objective & Scope Boundary`, restoring the exact 6 H2 headings required for `worksheet_format: compact`. `ch10/spec.md` §3 already tracks `ch10:t07` under the `ch12` handoff row.
3. **R-03 — Complete `demo:app` fixture coverage in `ch01:t06`**:
   - Added `src/py/tests/unit/cli/test_cli_commands.py` (lines `165-227` and `1497-1522`) and expanded `src/py/tests/unit/cli/test_run_with_workers.py` (lines `154-168` and `485-506`) in `ch01:t06`'s `read_set:`, `tests:`, and `## Verification` commands.
   - Specified registering a stub `demo` module (`demo:app`) across all 7 `vtb run demo:app` invocations that reach `enter_app_server_lifespan`: `test_run_with_workers.py:163` and `test_cli_commands.py:184,191,214,218,224,1511`. `ch01:t07` already declares `depends_on: ["ch01:t06"]`, keeping `test_cli_commands.py` single-writer inside `ch01`.
   - Updated `chapters/ch01-cli-and-logging/spec.md` (`C1.R4`, `C1.R5`, `Failure Modes`, and `Chapter Verification Checkpoint`) to match.

## Cross-Spec Consistency Verification

- Audited all 12 chapters and all task worksheets across `.agents/bundles/specs/backlog-fixes/`: zero remaining cross-chapter file overlaps on independent chapters, zero intra-chapter task file overlaps on concurrent tasks, and zero `compact`/`full` H2 heading count mismatches.
