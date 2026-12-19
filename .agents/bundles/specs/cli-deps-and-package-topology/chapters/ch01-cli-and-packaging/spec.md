---
type: Spec
parent_flow: cli-deps-and-package-topology
chapter_id: ch01-cli-and-packaging
title: "Remove rich/pyyaml, decouple worker boot, and fix vertebra-server packaging"
description: "Replace rich/rich-click with zero-dep ANSI helpers, make pyyaml optional, move worker helpers out of cli/, and make vertebra-server the headline install."
status: stable
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: "3c6ace58"
created_at: 2026-12-19T05:00:00Z
tags: [cli, packaging, dependencies]
sources:
  - id: cli-theme
    resource: "repo:src/py/vertebra/cli/theme.py::Console"
    title: "Central CLI console wrapper"
  - id: supervisor-worker
    resource: "repo:src/py/vertebra/supervisor/_worker.py"
    title: "Worker startup imports"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Root vertebra-core manifest"
---
# Remove rich/pyyaml, decouple worker boot, and fix vertebra-server packaging

## 1. Specification, Context & Provenance

<!-- truth: start -->
Replacing `rich`, `rich-click`, and `pyyaml` with plain `click>=8.1` and zero-dependency ANSI helpers reduces `vertebra-server` to 2 external packages (`msgspec` + `click`).[^cli-theme][^pyproject]

Moving logging into `telemetry.logging_setup` and worker integration into `supervisor.integration` removes eager `click` imports from worker boot and deletes the frozen Rich TUI.[^supervisor-worker]
<!-- truth: end -->

## 2. Requirements, Concrete Contracts & Architecture

Execute Waves 1–3 (`t01..t05` parallel -> `t06..t07` parallel -> `t08`).

## 3. Documentation & OKF Knowledge Plan

Regenerate `docs/reference/cli.md` and update install guides in `t08`.

## 4. Requirement-to-Task Traceability Matrix

| Scope | Tasks | Observable result |
| --- | --- | --- |
| Zero-dep ANSI CLI, logging, worker boot, lazy YAML & bench tools | t01-t05 | Zero runtime `rich`/`rich_click`/eager `yaml` imports; workers never import `click`. |
| CLI cleanup, packaging manifests & docs | t06-t08 | `gmake core-wheel-check server-wheel-check` and `gmake docs` pass. |

## 5. Implementation Plan

- [x] [495990ae] [t01 Build zero-dep ANSI console, aligned table helper, and banner](tasks/t01-ansi-theme.md)
- [x] [495990ae] [t02 Move logging to telemetry.logging_setup and drop RichHandler](tasks/t02-telemetry-logging.md)
- [x] [495990ae] [t03 Decouple worker/supervisor from cli and delete frozen Rich TUI](tasks/t03-supervisor-and-tui.md)
- [x] [495990ae] [t04 Convert testing fixtures to lazy pyyaml](tasks/t04-lazy-yaml.md)
- [x] [495990ae] [t05 Remove rich and rich-click from benchmark tools](tasks/t05-bench-tools.md)
- [x] [495990ae] [t06 Delete cli/config.py, migrate CLI table callers, vtb init, and root __getattr__ hint](tasks/t06-cli-cleanup.md)
- [x] [495990ae] [t07 Update packaging manifests, mirrored vertebra-server extras, and wheel verifiers](tasks/t07-packaging-and-deps.md)
- [x] [495990ae] [t08 Regenerate CLI reference and update install docs](tasks/t08-docs-and-cli-ref.md)

## 6. Current State & Remaining Plan Snapshot

All tasks are completed and reviewed at `3c6ace58`.
