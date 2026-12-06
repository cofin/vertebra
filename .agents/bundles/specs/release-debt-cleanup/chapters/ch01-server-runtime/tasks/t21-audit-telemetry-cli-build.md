---
type: Task
id: "ch01-server-runtime:t21"
chapter_id: ch01-server-runtime
title: "Cut R1, R2, R3, and R4 sites in telemetry, CLI, codegen, and serializers"
description: "Apply concrete R1, R2, R3, and R4 cuts across telemetry/{otel,logger}.py, cli/{workers,run}.py, build/codegen/{procedures,protobuf,_watch}.py, and utils/serializers/{_json,_msgpack,_schema}.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/telemetry/otel.py"
  - "src/py/vertebra/telemetry/logger.py"
  - "src/py/vertebra/cli/workers.py"
  - "src/py/vertebra/cli/run.py"
  - "src/py/vertebra/build/codegen/procedures.py"
  - "src/py/vertebra/build/codegen/protobuf.py"
  - "src/py/vertebra/build/codegen/_watch.py"
  - "src/py/vertebra/utils/serializers/_json.py"
  - "src/py/vertebra/utils/serializers/_msgpack.py"
  - "src/py/vertebra/utils/serializers/_schema.py"
files:
  - src/py/vertebra/telemetry/otel.py
  - src/py/vertebra/telemetry/logger.py
  - src/py/vertebra/cli/workers.py
  - src/py/vertebra/cli/run.py
  - src/py/vertebra/build/codegen/procedures.py
  - src/py/vertebra/build/codegen/protobuf.py
  - src/py/vertebra/build/codegen/_watch.py
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/serializers/_msgpack.py
  - src/py/vertebra/utils/serializers/_schema.py
tests:
  - src/py/tests/unit/telemetry
  - src/py/tests/unit/cli
  - src/py/tests/unit/codegen
  - src/py/tests/unit/build
  - src/py/tests/unit/utils
  - src/py/tests/unit/test_utils_json.py
  - src/py/tests/unit/test_utils_misc.py
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 99d4dd5a
last_reviewed_commit: null
verification_evidence: "pytest 1041 passed, ruff/mypy/pyright exit 0 across 10 audited modules"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 99d4dd5a
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout risks section listing unaudited areas"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R1, R2, R3, and R4"
tags:
  - telemetry
  - cli
  - build
  - serializers
  - audit
---

# Cut R1, R2, R3, and R4 sites in telemetry, CLI, codegen, and serializers

## Objective & Scope Boundary

Apply all concrete R1, R2, R3, and R4 cuts identified across telemetry, CLI, build codegen, and serializers [^scout] [^root-spec]. This task consolidates the three concrete sites from the former CLI/build/utils audit (`cli/run.py`, `utils/serializers/{_json,_msgpack,_schema}.py`) with the seven concrete telemetry/CLI/codegen sites; all other audited files in those packages (`telemetry/plugin.py`, `telemetry/db_propagation.py`, `cli/dev.py`, `cli/inspect_cmd.py`, `build/_vite.py`, `build/_import_map.py`, `build/packaging/*`, `build/spa.py`, `typing.py`, `_typing.py`) are clean and stay untouched. Class: `equivalent` or `behavior_change`, internal.

Limits from the chapter keep list:

- `telemetry/otel.py` keeps optional third-party version probes.
- `utils/serializers/__init__.py` public names (`encode_json_bytes`, `encode_json_sorted`, `JSONSerializer`, `MsgPackSerializer`) keep their signatures.
- Do not edit `cli/ai.py` (`ch07` owns its MCP bridge import) or `telemetry/plugin.py` (its `suppress(Exception)` calls guard external OTel SDK and eviction cleanup boundaries).

## Bounded Read Manifest

- `src/py/vertebra/telemetry/otel.py` (lines 70–85).
- `src/py/vertebra/telemetry/logger.py` (lines 245–265).
- `src/py/vertebra/cli/workers.py` (lines 140–160).
- `src/py/vertebra/cli/run.py` (lines 495–520).
- `src/py/vertebra/build/codegen/procedures.py` (lines 125–145).
- `src/py/vertebra/build/codegen/protobuf.py` (lines 585–625).
- `src/py/vertebra/build/codegen/_watch.py` (lines 65–150).
- `src/py/vertebra/utils/serializers/_json.py` (lines 190–230), `_msgpack.py` (lines 115–160), and `_schema.py`.

## Contracts & Edge Cases

Apply every concrete cut below:

| File | Site | Pattern | Cut |
| --- | --- | --- | --- |
| `telemetry/otel.py` | `:76-77` | R1 (redundant `ContextVar` probe) | Return `_ACTIVE_TRACE_CTX.get()` directly |
| `telemetry/logger.py` | `:254` | R1 (always-true check) | Drop always-true `and self._trace_context_getter is not None` |
| `cli/workers.py` | `:148` | R1 (`getattr` on `QueueService.config`) | Read `queue_service.config.on_drain` directly |
| `cli/run.py` | `:507` | R2 (broad `except Exception` around `BuildConfig.load`) | Narrow `except Exception:` to `except (OSError, ValueError):` |
| `build/codegen/procedures.py` | `:132` | R1 (`getattr` on own initialized flag) | Use `if self._initialized:` directly |
| `build/codegen/protobuf.py` | `:591-618` | R1/R4 (dead router probes) | Delete dead `_procedure_routers`/`procedure_routers` probes; dispatch on `ProcedureRouter`/`Vertebra` and read attributes directly |
| `build/codegen/_watch.py` | `:72,132,139` | R1/R2 (broad `except` and `getattr` on `SourceWatcher`) | Narrow `urlopen` to `except (urllib.error.URLError, OSError, http.client.HTTPException):`; access `bundler_mod.SourceWatcher` directly; narrow `.start()` to `except (OSError, RuntimeError):` |
| `utils/serializers/_json.py`, `_msgpack.py`, `_schema.py` | `_json.py:194-223`, `_msgpack.py:118-154` | R3/R1 (duplicated fallback encoder tail) | Deduplicate `_dump_pydantic_model` and the 8-branch fallback encoder tail into `_schema.py`; simplify `os.PathLike`/`pathlib.PurePath` checks |

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Telemetry suite | `src/py/tests/unit/telemetry` | Passes |
| CLI suite | `src/py/tests/unit/cli` | Passes, including `BuildConfig.load` invalid/missing config handling |
| Build and codegen suites | `src/py/tests/unit/build`, `src/py/tests/unit/codegen` | Passes |
| Serializer round trips | `src/py/tests/unit/utils`, `test_utils_json.py`, `test_utils_misc.py` | JSON and MsgPack fallback encoders produce identical output |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/telemetry src/py/tests/unit/cli src/py/tests/unit/codegen src/py/tests/unit/build src/py/tests/unit/utils src/py/tests/unit/test_utils_json.py src/py/tests/unit/test_utils_misc.py -q --tb=short --ignore=src/py/tests/unit/build/test_tauri_sidecar.py --ignore=src/py/tests/unit/build/test_sidecar_runtime.py
uv run --no-sync ruff check src/py/vertebra/telemetry src/py/vertebra/cli src/py/vertebra/build src/py/vertebra/utils/serializers
```

## Acceptance Criteria

- All eight concrete rows in the table above are cut as specified.
- `utils/serializers/_json.py` and `_msgpack.py` share one fallback encoder helper in `_schema.py`.
- The listed tests and Ruff pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout risks section listing unaudited areas.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R1, R2, R3, and R4.
