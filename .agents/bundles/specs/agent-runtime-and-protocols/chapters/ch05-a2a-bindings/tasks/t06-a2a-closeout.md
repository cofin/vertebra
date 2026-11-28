---
type: Task
id: agent-runtime-and-protocols:ch05-a2a-bindings:t06
chapter_id: ch05-a2a-bindings
title: Document and verify the three A2A interfaces
description: Document and verify the three A2A interfaces with public-interface verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch05-a2a-bindings:t03, agent-runtime-and-protocols:ch05-a2a-bindings:t04, agent-runtime-and-protocols:ch05-a2a-bindings:t05]
read_set: [src/py/vertebra/agent/a2a/service.py, docs/usage/a2a-and-workflows.md]
files: [docs/usage/a2a-and-workflows.md, docs/reference/agent.md, .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md]
tests: []
estimated_loc: 170
plan_revision: 2
plan_commit: f515491d
claimed_by: null
claimed_at: null
commit: b826815c
last_verified_commit: b826815c
last_verified_at: "2026-11-28T23:58:12.066942+00:00"
verification_evidence: "Upstream TCK 5e6f37c passed 198 tests with 31 skipped across three native bindings and fresh fixtures for reused state. Signed-card and tenant propagation tests passed separately. Deployment TLS is outside the loopback fixture"
sources:
  - id: official-a2a
    resource: https://a2a-protocol.org/v1.0.1/specification/
    title: A2A 1.0.1 specification
tags: [agent, a2a, tests]
---
# Document and verify the three A2A interfaces

## Objective & Scope Boundary

Implement the task's A2A scope through one service and the published SDK contracts. [^official-a2a]

## Bounded Read Manifest

Read the chapter and paths in the frontmatter together with the versioned protocol specification. [^official-a2a]

## Contracts & Edge Cases

Use the package test dependency to install the SDK. The following read-only resolver verified the SDK and its supporting dependencies for this workspace. It did not modify the virtual environment. The command ran with network escalation because the standard sandbox cannot resolve PyPI.

```sh
uv pip install --dry-run --no-cache --python .venv/bin/python --default-index https://pypi.org/simple 'a2a-sdk[grpc,signing]==1.3.1'
uv lock --default-index https://pypi.org/simple
uv sync --locked --extra a2a --group test
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_sdk.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_grpc_binding.py src/py/tests/unit/agent/test_a2a_bridge_wire.py
.venv/bin/ruff check src/py/vertebra/agent/a2a src/py/vertebra/agent/plugin.py src/py/vertebra/agent/core/sse.py src/py/vertebra/agent/bridges/mcp.py src/py/tests/unit/agent/test_a2a_*.py
env NODE_OPTIONS="--localstorage-file=/tmp/vertebra-ch05-vitest-localstorage" bun --cwd src/ts/vertebra-client run test tests/agent.test.ts
```

In a linked worktree, use shared `.venv` for commands without `make install`. If the shared environment cannot be changed, put the resolved wheels under a task-specific writable `/tmp` target and prepend it to `PYTHONPATH` during tests, then run repository lock validation. Keep the tests fail-loud when the chapter's extra is expected. Confirm project extra metadata and unaffected downstream lock entries in the final verification.

At closeout, start the integration fixture with a real native HTTP listener and real grpc.aio listener. Pin the TCK revision in the closeout evidence. Run all MUST checks and record automated gaps plus manual obligations. Verify signed-card interoperability and tenant propagation separately.

```sh
./run_tck.py --sut-host http://localhost:9999 --transport jsonrpc,http_json,grpc --level must
```

## Test Matrix

Verify the positive contract, failure paths, and compatibility through the public tests in frontmatter and the conformance requirements above.

## Verification

Use the integration fixture and official TCK command above.

## Acceptance Criteria

The documented operation passes the public interface verification and preserves existing explicit compatibility entry points.

[^official-a2a]: [A2A 1.0.1 specification](https://a2a-protocol.org/v1.0.1/specification/).
