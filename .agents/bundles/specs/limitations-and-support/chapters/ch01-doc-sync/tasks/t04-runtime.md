---
type: Task
id: "t04"
chapter_id: ch01-doc-sync
title: "Separate runtime constraints from dispatch and logging behavior"
description: "Separate runtime constraints from dispatch and logging behavior against the current implementation."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/server/server-runtime-limitations.md:165-173"
  - ".agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md:67-77"
  - ".agents/bundles/knowledge/domains/telemetry/logging-limitations.md:57-68"
  - "src/py/vertebra/cli/launch.py:295-308"
  - "src/py/vertebra/cli/launch.py:405-417"
  - "src/py/vertebra/server/dispatch/exceptions.py:726-755"
  - "src/py/vertebra/cli/run.py::resolve_logging_options"
files:
  - ".agents/bundles/knowledge/domains/server/server-runtime-limitations.md"
  - ".agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md"
  - ".agents/bundles/knowledge/domains/telemetry/logging-limitations.md"
tests: []
estimated_loc: 31
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: runtime
    resource: "repo:src/py/vertebra/cli/run.py::resolve_logging_options"
    title: "Separate runtime constraints from dispatch and logging behavior"
tags: [documentation, compatibility]
---
# Separate runtime constraints from dispatch and logging behavior

## Objective & Scope Boundary

Separate runtime constraints from dispatch and logging behavior. Edit only the listed documentation. Use existing suites without changing tests.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md:165-173`
- `.agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md:67-77`
- `.agents/bundles/knowledge/domains/telemetry/logging-limitations.md:57-68`
- `src/py/vertebra/cli/launch.py:295-308`
- `src/py/vertebra/cli/launch.py:405-417`
- `src/py/vertebra/server/dispatch/exceptions.py:726-755`
- `src/py/vertebra/cli/run.py::resolve_logging_options`

## Contracts & Edge Cases

Keep the shared-library and OS restrictions. Document per-stream backpressure, disconnect cleanup, and why a response cannot change status after headers flush. Narrow the signature inspection claim to non-Response results with a custom coercer. Document level and format precedence: flag, project logging table, inherited environment, then info and auto. Unspecified access logging inherits its environment. Keep correct entries unchanged. [^runtime]

## Test Matrix

Check depth zero rejection, positive depth propagation, and generator cleanup. A ready Response skips callback inspection. An explicit false access-log choice differs from omission. Do not claim callback caching.

## Verification

Run the focused checks and compare the edited passages with the cases above.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/server/test_stream_backpressure.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/cli/test_cli_logging.py
git diff --check -- .agents/bundles/knowledge/domains/server/server-runtime-limitations.md .agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md .agents/bundles/knowledge/domains/telemetry/logging-limitations.md
```

## Acceptance Criteria

- [ ] The text matches each case above. Each changed knowledge claim cites its implementation.
- [ ] The focused checks pass. Report skipped cases separately from verified behavior.
