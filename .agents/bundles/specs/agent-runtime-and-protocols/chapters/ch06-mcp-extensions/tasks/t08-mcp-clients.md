---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t08
chapter_id: ch06-mcp-extensions
title: Python and TypeScript MCP client negotiation
description: Python and TypeScript MCP client negotiation with native verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch06-mcp-extensions:t01, agent-runtime-and-protocols:ch06-mcp-extensions:t02]
read_set: [src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/service.py]
files: [src/py/vertebra/agent/mcp/client.py, src/py/vertebra/agent/mcp/bridge.py, src/ts/vertebra-client/src/agent/index.ts, src/ts/vertebra-client/src/webmcp.ts]
tests: [src/py/tests/unit/agent/test_mcp_client_wire.py, src/ts/vertebra-client/tests/agent.test.ts]
estimated_loc: 550
plan_revision: 2
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 238ee6e3
last_verified_commit: 238ee6e3
last_verified_at: "2026-11-29T00:48:29.505154+00:00"
verification_evidence: "156 MCP and CLI Python tests, 19 TypeScript tests, Ruff, Biome, mypy, tsc"
sources:
  - id: published-mcp
    resource: https://modelcontextprotocol.io/specification/2026-07-28
    title: MCP 2026-07-28 specification
tags: [agent, mcp, tests]
---
# Python and TypeScript MCP client negotiation

## Objective & Scope Boundary

Implement the task's native MCP surface with explicit protocol and feature admission. [^published-mcp]

## Bounded Read Manifest

Read the chapter's pinned source table and the existing source and tests in the worksheet. [^published-mcp]

## Contracts & Edge Cases

Python owner `mcp/client.py`, `mcp/bridge.py` and new `test_mcp_client_wire.py`; TypeScript owner `src/ts/vertebra-client/src/agent/index.ts` and `src/ts/vertebra-client/tests/agent.test.ts`. Both read t01 protocol fixture and implement the same modern request/response headers/envelope, per-request capabilities and identity, RFC-independent sentinel, and errors. Use typed error envelope even on 4xx, strict dispatch of discovery, valid fallback to 2025-11-25/2025-06-18/2025-03-26 where configured, legacy `initialize`, `notifications/initialized`, session ID propagation and termination, and no modern session headers. Support bounded MRTR and Tasks poll/update/cancel with typed outcomes and callbacks; validate retry on affected streaming transport, allow raw capability and extension RPC access, apply auth metadata through t07 provided client policy. Reuse shared JSON/SSE parsing where appropriate instead of private network libraries. Test with deterministic HTTP fixtures, incremental SSE and cancellation, both negotiation paths, no legacy downgrade on a recognized modern error, extension fallback and cross-language header parity.

Use MCP 2026-07-28 by default in Python, TypeScript, and the browser tool bridge. Preserve explicit legacy Streamable HTTP. The server worksheet owns ingress, session dispatch, request-state verification and extension implementations. Client work owns outbound serialization, parsing, retry, capabilities and public adapter tests.

## File ownership and boundaries

| Change | Code | Public regression |
| --- | --- | --- |
| Python client, transport and header codec | `src/py/vertebra/agent/mcp/client.py`; introduce `src/py/vertebra/agent/mcp/_wire.py` only if separating the existing shared inbound/outbound header helpers matters to concurrent server work | New `src/py/tests/unit/agent/test_mcp_client_wire.py` |
| Stdio/HTTP proxy | `src/py/vertebra/agent/mcp/bridge.py`; `src/py/vertebra/cli/ai.py` only if exposing a mode option or preserving the CLI header alias | `src/py/tests/unit/cli/test_mcp_cli.py` |
| TypeScript client | `src/ts/vertebra-client/src/agent/index.ts` MCP section only; type exports through `src/ts/vertebra-client/src/index.ts` and agent subpath | `src/ts/vertebra-client/tests/agent.test.ts` |
| Browser MCP | `src/ts/vertebra-client/src/webmcp.ts` reuses the TS MCP request builder/reader and complete descriptor schemas | Existing WebMCP cases in `src/ts/vertebra-client/tests/agent.test.ts` |

Preserve `MCPStreamableHttpClient.call` and its request-ID override, sync or async injected transport returning bytes or `(status, headers, bytes)`, and existing convenience methods. Keep `McpClient.sendJsonRpc<T>`, config/transport callbacks and typed list helpers. Keep Python `mcp_request_headers`, `encode_mcp_header_value`, `decode_mcp_header_value` and CLI exports available. The server currently imports `MCP_NAME_FIELDS` and the decoder from client.py both in routes.py and service.py. Agree on one canonical map and two decoder policies with the server owner before changing the import seam. Keep modern canonical Base64 decode strict and compatibility RFC 2047 decode scoped to legacy or the old public helper.

## Modern request builder and receive path

- Build a fresh JSON-RPC object per call. Ensure `params._meta` is an object containing `io.modelcontextprotocol/protocolVersion: "2026-07-28"` and `io.modelcontextprotocol/clientCapabilities` even when empty. Include configurable `io.modelcontextprotocol/clientInfo` ordinarily, with a real client name/version and a deliberate opt-out. Preserve non-reserved caller metadata and progress token. Treat version and supported capabilities as client configuration so an arbitrary `_meta` override cannot make the body disagree with header/version selection. A per-request capabilities override should remain an explicit input if kept for existing TS discover callers. Use the same W3C traceparent in the request header and request metadata when propagating a trace. Never send stale modern fields in a legacy request. [Base metadata and JSON-RPC objects](https://modelcontextprotocol.io/specification/2026-07-28/basic/index)
- Always send `Content-Type: application/json` and `Accept: application/json, text/event-stream` for request POSTs. Mirror the body version as `MCP-Protocol-Version` and method as `Mcp-Method`. Set `Mcp-Name` exactly from `tools/call.params.name`, `prompts/get.params.name`, `resources/read.params.uri`, and `tasks/get|update|cancel.params.taskId` for the negotiated Tasks extension. Avoid broad `tasks/*` routing. Scope old resource subscribe/unsubscribe name hints to compatibility. The pinned Skills draft does not require a `Mcp-Name` for `skills/get`; avoid treating its current local hint as a core requirement. For routing header values send raw safe ASCII, otherwise the exact lowercase `=?base64?{UTF8_BASE64}?=` envelope. Encode non-ASCII, CR/LF, unsafe controls, leading/trailing whitespace and strings already matching the sentinel. Never stringify a missing or non-string target into an acceptable-looking name. [Streamable HTTP routing and encoding](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#request-metadata) [Tasks routing](https://tasks.extensions.modelcontextprotocol.io/specification/2026-07-28/tasks#streamable-http-routing-headers)
- Modern requests have no `Mcp-Session-Id`. Ignore an unexpected response session ID and do not put it in another request. Modern `initialize()` should be the existing TS-style alias for `server/discover` in Python as well. Ordinary tools/resources/prompts calls need no discovery round-trip. Discovery exposes `supportedVersions`, `capabilities`, optional instructions, serverInfo in result metadata, and cache hints. Preserve those fields and use advertised extensions only after observing them when an extension requires discovery. [Discovery](https://modelcontextprotocol.io/specification/2026-07-28/server/discover)
- Parse JSON and complete SSE events in both languages. The current Python client discards HTTP status and uses JSON only. The current TS unary parser reads the full stream and accepts the last object with result/error regardless of ID. Parse only one request-correlated JSON-RPC result or error. Join multiline SSE data, handle UTF-8 and CRLF across chunk boundaries, ignore comments, wire notifications through an optional hook, and reject modern independent server requests. A transport-level JSON-RPC error can omit the ID only when the server could not recover it. Preserve structured code, message, data and HTTP status for version/header handling even on 400/404. Treat resultType absent as complete for old payload compatibility without using its absence to repeat application requests. Return the recognized terminal extension result such as Tasks `task` only when the supported extension is enabled. An unknown resultType is a protocol error. Close/cancel at terminal response and preserve existing abort propagation. Current TS A2A event reader in the same file has a incremental CRLF and comment reader; reuse framing if it preserves each protocol's envelope behavior. Use cancellable async HTTP for incremental Python streaming and retain the stdlib buffered fallback or existing caller transport instead of making a new runtime package mandatory. [Receiving messages](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#receiving-messages) [ResultType and errors](https://modelcontextprotocol.io/specification/2026-07-28/basic/index#resulttype)

## Tool parameter headers and browser routing

Compile parameter-header descriptors from a cached tool's published `inputSchema`. An annotation is valid only on a string, integer or boolean property reachable through a chain of `properties` keys. Validate all annotated schema locations, RFC 9110 field-name tokens, and case-insensitive uniqueness. Reject only the invalid tool from `tools/list`. Do not mistake a key inside example or default instance data for a schema annotation. The client reads each exact argument property path, omits missing/null values, decimal-encodes safe integers and lowercases booleans, then applies the same sentinel codec as `Mcp-Name`. Separate tool schema records by server/transport/authentication scope. Let a caller use an already-known descriptor or lazily load the list when the tool schema is unknown. If the server returns a tool parameter `HeaderMismatch` from a previously valid version/method/body, refresh tools/list and retry the original request at most once. A header rejection occurs before side effects. Do not retry on network errors, authorization failures, arbitrary invalid params or tool-execution errors. Ensure a schema refresh in an MRTR retry preserves that call's opaque state and responses.

Replace `registerWebMCPTools` inline JSON-RPC generation with the same modern metadata and header builder. Manifest descriptors already contain `inputSchema` and endpoint. Keep tool-specific endpoints, caller custom authentication headers, existing confirmation callback, signal and disposal. Apply protocol headers after caller headers so they cannot be accidentally overridden. Do not turn ordinary WebMCP confirmation into MCP elicitation capability unless a handler for the actual MCP elicitation protocol is configured. Preserve bytes and body name for UTF-8 resource URIs and tool names.

[Custom headers and client behavior](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#custom-headers-from-tool-parameters) [Tool definitions](https://modelcontextprotocol.io/specification/2026-07-28/server/tools#tool)

## MRTR continuation

Add a shared per-client driver beneath `callTool/call_tool`, `getPrompt/get_prompt`, and `readResource/read_resource` so direct JSON-RPC calls to the same methods see the same semantics. Register explicit injectable sampling, form/URL elicitation and roots handlers. Declare only capabilities the registered handlers can fulfill. Keep deliberate low-level access to raw `input_required` for hosts driving interaction themselves, or surface a typed error carrying the pending request. No silent successful tool completion on incomplete results.

- Accept `result.resultType === "input_required"` only on `tools/call`, `prompts/get`, and `resources/read`. Validate that at least one of `inputRequests` and `requestState` exists. The former is an object keyed by server-assigned IDs. Supported entry methods are `elicitation/create`, `sampling/createMessage`, and `roots/list`. Entries are embedded request objects without JSON-RPC envelopes/IDs. Return typed results keyed by those entry IDs. Do not send a freestanding client JSON-RPC response under the modern binding.
- Retry the same original method and base parameters with a fresh JSON-RPC ID and top-level `params.inputResponses` plus the exact optional opaque `params.requestState`. Omit requestState when the most recent result omits it. Do not leak the token or input contents through traces or logs. Constrain continuation state to that invocation, with no mutable per-client current state. Parse the next result afresh. With state alone, a retry is allowed and must count toward the limit. Propagate denial/cancellation per typed elicitation result or host cancellation rather than fabricating answers. Use a configurable round limit with a default of 10, consistent with SDK behavior, and carry the original deadline/signal across rounds.
- Before a retry, await all required typed results. Missing handler, unknown method or malformed entry must not produce a fabricated response or trigger an unsolicited retry. Exercise concurrent invocations with different state tokens and coincident input IDs. [MRTR types and client requirements](https://modelcontextprotocol.io/specification/2026-07-28/basic/patterns/mrtr#client-requirements-basic-workflow) [Concrete tool retry exchange](https://modelcontextprotocol.io/specification/2026-07-28/server/tools#input-required-tool-results) [Python SDK MRTR](https://py.sdk.modelcontextprotocol.io/handlers/multi-round-trip/)

## Explicit legacy and the CLI proxy

- Use explicit modern/legacy settings, or infer legacy when an existing Python caller supplies a supported older `protocol_version` or a TS caller passes the old session option. Preserve existing explicit named session usage. Legacy `initialize` sends `protocolVersion`, capabilities and clientInfo. Accept only a supported negotiated version, persist the optional session from that response, then send `notifications/initialized` with no ID. Use the negotiated header and optional session only in legacy mode. Preserve stable legacy list changes, HTTP GET relay/Last-Event-ID and DELETE teardown in the stdin/HTTP bridge. A client whose legacy transport does not implement a server-request back-channel should not advertise sampling, elicitation or roots capabilities it cannot service.
- The bridge currently picks the modern header for an uninitialized request and blindly captures any session header; it forwards stdin JSON bytes unchanged, buffers POST SSE before emitting lines, and only negotiates state after legacy initialize. Classify inbound stdin legacy by its `initialize` handshake and validate/forward modern per-request metadata as modern. Mirror the actual version from body. Enrich only missing fields for old raw proxy callers with no declared era if keeping that compatibility, preserving the active trace and explicitly supplied metadata. Ignore server session IDs in modern mode. Transparently relay modern MRTR and request-scoped notifications to the originating stdin client. Avoid fabricating input on behalf of the caller. Support modern request-scoped/long-lived SSE without blocking subsequent stdin frames, correlate cancellation to the active POST, close each stream on EOF, and leave the existing separate legacy GET relay scoped to its negotiated session. Reuse the existing async byte-stream seam of `BridgeTransport`.
- If adding opt-in `auto`, probe using `server/discover` before a side-effecting call. Parse HTTP status and the JSON-RPC body first. At minimum `-32020`, `-32021`, and `-32022` identify modern handling. A 404 with a JSON-RPC `-32601` is a modern unknown method signal, not grounds to fall back to the removed transport. On an unrecognized/empty 400 for the harmless probe, try legacy initialize, then cache the era. On unsupported-version, retry only a mutually implemented revision; any fallback to legacy first completes the legacy handshake. Never downgrade on authorization or transport failure. Existing `2024-11-05 HTTP+SSE` behavior remains opt-in where supported; it is separate from the 2025-03-26 through 2025-11-25 Streamable HTTP era. [Modern compatibility rules](https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning#backward-compatibility-with-initialization-based-versions) [Modern HTTP fallback](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#backward-compatibility) [Legacy lifecycle](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle) [Legacy transport](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports)

## Client seams for extensions

- Support per-request extension settings through the selected capabilities bag. Neither Apps UI settings nor either stable authorization extension should be advertised merely because a client can pass generic metadata. Existing bearer-token and custom transport hooks are the seam for audience-bound OAuth client credentials and enterprise ID-JAG providers. The auth implementation belongs to the auth worksheet, including token acquisition, scope, expiry and 401 handling. Coordinate it without putting credentials into the browser bundle. [Extension capability negotiation](https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning#extension-negotiation) [OAuth Client Credentials](https://modelcontextprotocol.io/extensions/auth/oauth-client-credentials) [Enterprise-Managed Authorization](https://modelcontextprotocol.io/extensions/auth/enterprise-managed-authorization)
- Modern Skills methods should send a paginated `skills/list` and `skills/get` with only `params.uri` for the skill's `SKILL.md`. Preserve existing name lookup in explicit legacy mode or resolve a name via a unique advertised manifest entry before sending a modern request. Gate Skills and directory reads on observed `capabilities.extensions["io.modelcontextprotocol/skills"]` and `directoryRead: true` respectively. File reads use `resources/read`; the skill host, not generic JSON-RPC, owns digest and size checks, origin-bound approval and loading. Use the extension owner's pinned revision and use its own JSON Schema. [Skills beta spec and example](https://github.com/modelcontextprotocol/ext-skills/blob/main/specification/beta/skills.mdx)
- Modern change subscriptions use POST `subscriptions/listen` with a `notifications` filter and correlate `io.modelcontextprotocol/subscriptionId` to the original RPC ID. First notification is `notifications/subscriptions/acknowledged`. A graceful terminal result differs from truncated EOF. Cancellation closes the stream, and reconnect reissues a new POST instead of Last-Event-ID. Implement subscriber plumbing in the client only if it is part of the coordinated subscriptions/Events worksheet. [Subscriptions](https://modelcontextprotocol.io/specification/2026-07-28/basic/patterns/subscriptions)

## Fixtures and fast gate

1. Use the official weather-style tool POST and discovery metadata examples. Capture HTTP requests with a Python public client transport or httpx MockTransport and the TS Request/Response transport. Assert method/version/metadata equality, bearer and trace propagation, and exact received payloads. Add modern unsolicited-session regression, caller _meta override, wrong ID/error and invalid resultType. [Routing fixture](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#standard-request-headers) [Discovery fixture](https://modelcontextprotocol.io/specification/2026-07-28/server/discover)
2. Use fixture variants for nested `x-mcp-header` with the official UTF-8, whitespace and sentinel encodings, boolean, safe integer, explicit null and another valid tool when one annotated schema is invalid. Guard against arrays, combinators, refs, duplicate case-insensitive names and caller header overwrite. Verify a single schema refresh and a single retry on header mismatch and never retry an actual tool error. [Parameter examples](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#value-encoding)
3. Encode a progress notification, partial/chunk-boundary UTF-8, multiline SSE data, final result and unsolicited callback as generated protocol fixtures. Exercise cleanup through a real byte stream, not only `Response.text()` and whole buffered bytes. Use MRTR tools, prompts or resources with opaque state, two rounds including absent-state transition, distinct IDs, concurrent requests, invalid/missing handlers, deadline/cancellation and round limit. [SSE message flow](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http#message-flow) [MRTR fixtures](https://modelcontextprotocol.io/specification/2026-07-28/basic/patterns/mrtr)
4. Fixture legacy initialize, notification without ID, session forwarding and cleanup. Preserve the existing stdio CLI auth retry/reconnect tests. Validate compatibility against an actual official peer. Use pinned official Python SDK `mcp==2.3.0` or `mcp-types==2.3.0` to generate/check dated wire types. Keep the peer a fixture dependency and the TS runtime package dependency-free. For closeout, use the official MCP conformance runner with the dated suite and split client/server runs. [Published SDK version](https://pypi.org/project/mcp/2.3.0/) [2026 schema](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/main/schema/2026-07-28/schema.json) [Official conformance harness](https://github.com/modelcontextprotocol/conformance)
5. Wire the WebMCP public registration/execute path through the same fixture helpers. Test manifest schema argument routing, override-safe headers, cancellation and preserved user approval. Exercise Skills using the official manifest and directory fixture once the extension lands. [Skills message flow](https://github.com/modelcontextprotocol/ext-skills/blob/main/specification/beta/skills.mdx#example-message-flow)

Fast chapter commands run in the repository root and SDK cwd respectively.

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_client_wire.py src/py/tests/unit/cli/test_mcp_cli.py
.venv/bin/ruff check src/py/vertebra/agent/mcp/client.py src/py/vertebra/agent/mcp/bridge.py src/py/tests/unit/agent/test_mcp_client_wire.py
cd src/ts/vertebra-client
bun run test tests/agent.test.ts
bun run typecheck
./node_modules/.bin/biome check src/agent/index.ts src/index.ts src/webmcp.ts tests/agent.test.ts
```

## Test Matrix

Cover the task's real API, negotiated or disabled behavior, and negative cases specified above.

## Verification

```sh
.venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_client_wire.py
(cd src/ts/vertebra-client && bun run test tests/agent.test.ts)
```

## Acceptance Criteria

The bounded public contract passes the chapter gate. Advertised capabilities match implemented and enabled operations.

[^published-mcp]: [MCP 2026-07-28 specification](https://modelcontextprotocol.io/specification/2026-07-28).
