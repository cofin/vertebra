---
type: Task
id: agent-runtime-and-protocols:ch05-a2a-bindings:t02
chapter_id: ch05-a2a-bindings
title: Official A2A protobuf adapter and card signatures
description: Official A2A protobuf adapter and card signatures with public-interface verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/a2a/service.py, src/py/vertebra/agent/a2a/sdk.py]
files: [src/py/vertebra/agent/a2a/sdk.py, src/py/vertebra/agent/a2a/signing.py, pyproject.toml, uv.lock]
tests: [src/py/tests/unit/agent/test_a2a_sdk.py]
estimated_loc: 550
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
# Official A2A protobuf adapter and card signatures

## Objective & Scope Boundary

Implement the task's A2A scope through one service and the published SDK contracts. [^official-a2a]

## Bounded Read Manifest

Read the chapter and paths in the frontmatter together with the versioned protocol specification. [^official-a2a]

## Contracts & Edge Cases

Use the agreed typed service interface to develop alongside t01 and run the integration test with the completed service. Read the published SDK sources and the adapter's provider-facing types from t01. Maintain an optional `a2a` project extra and include it when installing the test dependency group. Prefer the extras `a2a-sdk[grpc,signing]>=1.3.1` with `uv.lock` resolving 1.3.1. Installed `litestar-mcp` 0.20.2 already permits this SDK through its `a2a-sdk>=1.1.4` extra. Keep normal import of `vertebra.agent` and legacy direct service access usable without the SDK. Missing optional SDK support at a modern mount should report the extra that installs it.

```python
from a2a.server.context import ServerCallContext
from a2a.server.request_handlers.request_handler import RequestHandler
from a2a.types import a2a_pb2
from a2a.utils.proto_utils import to_stream_response, validate_proto_required_fields
from a2a.utils.signing import create_agent_card_signer, create_signature_verifier
from google.protobuf.json_format import MessageToDict, ParseDict
```

- Define a concrete `RequestHandler` with all eleven operations `on_message_send`, `on_message_send_stream`, `on_get_task`, `on_list_tasks`, `on_cancel_task`, `on_subscribe_to_task`, `on_create_task_push_notification_config`, `on_get_task_push_notification_config`, `on_list_task_push_notification_configs`, `on_delete_task_push_notification_config`, and `on_get_extended_agent_card`. The generated wire classes come from `a2a.types.a2a_pb2`. The streaming handler yields official Task, Message, TaskStatusUpdateEvent or TaskArtifactUpdateEvent objects for SDK transport conversion. These methods match the versioned ABC. The SDK also exposes `validate_request_params` in that module for validation and async-generator cleanup.
- Keep the verified `AgentContext` in the server context's `state` under `vertebra.agent_context`, and keep SDK `tenant` and `requested_extensions` available in the same adapter. Authentication is resolved once on the transport request. A request-selected tenant is accepted only through a policy that authorizes the authenticated caller for that tenant. Do not use the raw `Authorization` string as a principal or trust user identity from request JSON. Build extended-card authorization from verified context.
- Assign A2A validation, domain and capability failures to the official exceptions from `a2a.utils.errors`, including `InvalidParamsError`, `TaskNotFoundError`, `TaskNotCancelableError`, `PushNotificationNotSupportedError`, `UnsupportedOperationError`, `VersionNotSupportedError` and `ExtensionSupportRequiredError`. Negotiate configured required extensions using the stable URI values in the card. Reject a request before beginning execution if it lacks a required extension. Only include capabilities the effective binding implements.
- Build official proto values using enum constants, flat Part oneofs `text`, `raw`, `url`, `data`, final `Task.id`, wrapped send `task`/ `message`, and wrapped events `statusUpdate`/ `artifactUpdate`. Keep timestamps well-known protobuf types and preserve both text and binary/media metadata. Use official serialization for REST and RPC. Do not change legacy msgspec wire encoding for existing direct service consumers.
- Resolve the full final AgentCard including security, capabilities and mount addresses before signing. Generate detached JWS using the SDK signing utility with a configured key and `kid`. Verify the served ProtoJSON against the SDK verifier using a pinned key provider. Keep the compatibility signing/verification API for existing callers; it currently uses key sorting instead of JCS and reconstructs fields manually, so standard wire signing must use the official SDK. Assert tampering with a signed skill, tenant binding or declared medium fails verification. Verify omitted/default properties and supplementary Unicode canonicalize as the spec expects.

## Test Matrix

Verify the positive contract, failure paths, and compatibility through the public tests in frontmatter and the conformance requirements above.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_a2a_sdk.py
.venv/bin/ruff check src/py/vertebra/agent/a2a/sdk.py src/py/vertebra/agent/a2a/signing.py src/py/tests/unit/agent/test_a2a_sdk.py
```

## Acceptance Criteria

The documented operation passes the public interface verification and preserves existing explicit compatibility entry points.

[^official-a2a]: [A2A 1.0.1 specification](https://a2a-protocol.org/v1.0.1/specification/).
