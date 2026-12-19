---
type: Task
id: "t10"
chapter_id: ch06-grpc-transport
title: "Exercise mounted services across transports"
description: "Exercise mounted services across transports."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on: ["t02", "t03", "t08", "t09"]
read_set: ["src/py/vertebra/extensions/grpc/plugin.py::GrpcPlugin","src/py/vertebra/extensions/grpc/plugin.py:83-108","src/py/vertebra/extensions/grpc/registry.py:160-194"]
files: ["src/py/vertebra/extensions/grpc/plugin.py"]
tests: ["src/py/tests/integration/server/test_a2a_grpc_ingress.py"]
estimated_loc: 155
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 2
claimed_by: null
claimed_at: null
commit: "616c5600"
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/grpc/plugin.py::GrpcPlugin"
    title: "GrpcPlugin"
tags: [grpc, compatibility]
---
# Exercise mounted services across transports

## Objective & Scope Boundary

Exercise mounted services across transports. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/grpc/plugin.py::GrpcPlugin`
- `src/py/vertebra/extensions/grpc/plugin.py:83-108`
- `src/py/vertebra/extensions/grpc/registry.py:160-194`

## Contracts & Edge Cases

Use launch_vertebra_server with GrpcPlugin mount_prefix. Strip the mount prefix exactly once at a segment boundary before registry lookup, respecting ASGI root_path and preserving an already relative path. Keep scope immutable. Route Web calls through the mounted dispatcher rather than the procedure HTTP adapter. Preserve native application/grpc+proto on the existing native path.

## Test Matrix

For split text JSON, binary Protobuf and native HTTP/2, compare the decoded result with the expected handler payload and require OK (0). Exercise prefixed and already relative paths. Authenticated calls to unknown methods and unsupported Web stream modes return UNIMPLEMENTED (12). Without authentication, both known and unknown methods return UNAUTHENTICATED (16) with identical details. Require exactly one final Web trailer frame, no following bytes, native HTTP/2 trailers and clean shutdown.

## Verification

Run the focused checks from the repository root.

```sh
gmake dev-ext EXT=core && cargo build --manifest-path src/rs/Cargo.toml -p vertebra-http
uv run --no-sync pytest -q --tb=short src/py/tests/integration/server/test_a2a_grpc_ingress.py
uv run --no-sync ruff check src/py/vertebra/extensions/grpc/plugin.py src/py/tests/integration/server/test_a2a_grpc_ingress.py
```

## Acceptance Criteria

- [x] Send split text JSON, binary proto, unknown mounted method, unsupported Web stream and unauthenticated requests.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
