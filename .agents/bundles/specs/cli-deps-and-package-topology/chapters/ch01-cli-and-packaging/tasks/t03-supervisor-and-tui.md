---
type: Task
id: "t03"
chapter_id: ch01-cli-and-packaging
title: "Decouple worker/supervisor from cli and delete frozen Rich TUI"
description: "Move worker integration into vertebra.supervisor.integration, delete broken cli/tui.py, stop wrapping plain mounts in Vertebra(), and fix cli/workers.py exit 78."
status: stable
state: completed
priority: 1
depends_on: []
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: 495990ae
claimed_by: null
claimed_at: null
estimated_loc: 230
read_set:
  - "src/py/vertebra/supervisor/_worker.py:1-100"
  - "src/py/vertebra/supervisor/_supervisor.py:330-405"
  - "src/py/vertebra/cli/tui.py:1-160"
  - "src/py/vertebra/cli/workers.py:45-100"
  - "src/py/vertebra/cli/plugin_registry.py:1-60"
files:
  - "src/py/vertebra/supervisor/integration.py"
  - "src/py/vertebra/supervisor/_worker.py"
  - "src/py/vertebra/supervisor/_supervisor.py"
  - "src/py/vertebra/server/mounts/runners.py"
  - "src/py/vertebra/cli/plugin_registry.py"
  - "src/py/vertebra/cli/workers.py"
tests:
  - "src/py/tests/unit/cli/test_cli_tui.py"
  - "src/py/tests/unit/server/test_lazy_mounts.py"
  - "src/py/tests/unit/cli/test_plugin_registry.py"
---
# Decouple worker/supervisor from cli and delete frozen Rich TUI

## Objective & Scope Boundary

Move `ensure_vertebra_integration`, `enter_app_server_lifespan`, `_extract_offload_config_json`, and `EXIT_STARTUP_FAILURE` into `vertebra.supervisor.integration`, delete broken `src/py/vertebra/cli/tui.py` and `--no-tui`, replace with clean ANSI streaming stderr, and ensure `execute_worker_cli` exits with code 78 on startup/lifespan failures.

## Bounded Read Manifest

- `src/py/vertebra/supervisor/_worker.py:1-100`
- `src/py/vertebra/supervisor/_supervisor.py:330-405`
- `src/py/vertebra/cli/tui.py:1-160`
- `src/py/vertebra/cli/workers.py:45-100`
- `src/py/vertebra/cli/plugin_registry.py:1-60`

## Contracts & Edge Cases

Workers and supervisor must never import `click` or `vertebra.cli`. Return plain mount tuples directly in `_worker.py:76` without instantiating `Vertebra()`.

## Test Matrix

Verify worker boot in a fresh interpreter imports neither `click` nor `vertebra.cli`, streaming dev output renders cleanly, and `cli/workers.py` exits 78 on startup errors.

## Verification

```sh
uv run --no-sync pytest -q src/py/tests/unit/server/test_lazy_mounts.py src/py/tests/unit/cli/test_plugin_registry.py
```

## Acceptance Criteria

- [ ] Frozen `cli/tui.py` deleted, worker boot never imports `click`, and `cli/workers.py` exits 78 on startup errors.
