---
title: "#627 immediate CI failures"
description: "Implement and verify #627 immediate CI failures"
status: stable
type: Spec
parent_flow: stacked-pr-ci-and-performance-recovery
chapter_id: ch03-canary
state: in_progress
planning_status: complete
depends_on_chapters: []
current_task: "ch03:t01"
---

# #627 immediate CI failures

- Correct all ten native stub overload docstrings.
- Stabilize the credential HTTP test fixture while preserving redirect and oversized-response protection.
- Run documentation, canary and downstream integration checks.
- Resolve additional failures exposed after the canary succeeds.

## Open issues at handoff

The macOS MSSQL test reproduces zero ATTENTION packets for two concurrent requests before `797af891a`. The fix passes 56 local tests. The storage test typing correction at `dd643ffa9` passes targeted Mypy and pytest. Verify both on the new GitHub head, including Windows, macOS, Linux, every configured Python version and database. Nine checks pass at `01507dece`, with native builds and platform jobs still running at handoff.

## Tasks

- [x] [4cc8cbf] [ch03:t02](tasks/t02-implementation.md) Repair native documentation, credential fixtures and Windows engine setup
- [~] [ch03:t01](tasks/t01-verify.md) Verify chapter acceptance and resolve open findings
