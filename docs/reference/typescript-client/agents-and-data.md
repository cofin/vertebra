# TypeScript client: agents, ORDS, and binary streams

Exports for MCP, WebMCP, A2A, ACP, A2UI v1.0, Oracle ORDS collections and APEX islands, Apache Arrow IPC streams, WebAssembly modules, and W3C Trace Context. See [Core, HTTP, and realtime](index.md) for package distribution and the full subpath table.

## Agent protocols: MCP, WebMCP, and A2A

| Export | Kind | Description |
| --- | --- | --- |
| `MCPClient` | Class | Streamable HTTP client for invoking MCP tools, reading resources, and fetching prompts. |
| `MCPClientOptions` | Type | Endpoint, protocol mode, per-request capabilities, bearer supplier, and input handlers. |
| `MCPCallOptions` | Type | Per-call cancellation (`signal`), interactive continuation (`driveInputs`), schema (`inputSchema`), and `meta` (`_meta` JSON object forwarded on MCP JSON-RPC `params`). |
| `MCPClientError` | Class | MCP transport or JSON-RPC error retaining status and protocol error data. |
| `MCPInputHandler` | Type | Host callback that supplies a typed response for a continuation request. |
| `MCPInputPending` | Class | Carries an incomplete result that requires application input. |
| `MCPTask` | Type | Polled task state and any outstanding input or terminal result. |
| `MCP_PROTOCOL_VERSION` | Const | Supported Model Context Protocol version constant. |
| `encodeMcpHeaderValue` | Function | Encodes values requiring the MCP UTF-8 Base64 routing header envelope. |
| `A2AClient` | Class | Agent-to-Agent client supporting `JSONRPC` and `HTTP+JSON` bindings, same-origin `AgentCard` discovery, and remote task management. |
| `A2AClientError` | Class | Typed A2A error carrying optional HTTP `status`, JSON-RPC `code`, and `data`. |
| `A2AClientOptions` | Type | Endpoint, base URL, `headers`, `signal`, `tokenProvider`, and custom `transport` options for `A2AClient`. |
| `AgentStreamClient`, `AgentStreamClientOptions`, `SseEventMeta`, `isAgentStreamFrame`, `AgentChatRequest`, `GenerationOptions`, `ServiceTier`, `AgentUsage`, `WorkflowResumeResult` | Class / Fn / Type | Streams `AgentRuntime` SSE frames via `streamChat(request, onFrame, { signal })`, resumes workflows (`resumeWorkflow()`), and types chat options, service tiers, and usage. |
| `AgentStreamEventType`, `AgentStreamFrameBase`, `AgentStreamFrame`, `AgentDeltaFrame`, `AgentThoughtFrame`, `AgentToolCallFrame`, `AgentToolResultFrame`, `AgentTransferFrame`, `AgentConfirmationRequiredFrame`, `AgentWorkflowProgressFrame`, `AgentRequestInputFrame`, `AgentScreeningFlushFrame`, `AgentScreeningReplacedFrame`, `AgentDoneFrame`, `AgentErrorFrame` | Type | Discriminated SSE frame types emitted by `AgentRuntime` and hooks. |
| `WorkflowLiveSubscriber`, `WorkflowLiveStatePayload`, `PendingInterruptPayload`, `WORKFLOW_LIVE_STATE_NAME` | Class / Const / Type | Subscribes to `WorkflowEngine` steps, routes, and `RequestInput` interrupts bound to `roomName`. |
| `createLiveContextUpdateFrame`, `isGeminiLiveGoAwayEvent`, `isGeminiLiveSessionResumptionUpdateEvent`, `GeminiLiveContextUpdateEvent`, `GeminiLiveBridgeGoAwayEvent`, `GeminiLiveRawGoAwayEvent`, `GeminiLiveGoAwayEvent`, `GeminiLiveSessionResumptionUpdateEvent`, `GeminiLiveServerEvent` | Fn / Type | Gemini Live context updates, `goAway` and `sessionResumptionUpdate` guards, and server event types. |
| `registerWebMCPTools` | Function | Fetches and validates `/.well-known/webmcp.json` (or an inline `WebMCPManifest`) and registers advertised tools with `document.modelContext` or `navigator.modelContext`. |
| `RegisterWebMCPOptions` | Type | Options (`manifestUrl`, `modelContext`, `fetchImpl`, `headers`, `trustedOrigins`, `signal`, `onConfirm`, `confirmationEndpoint`, `confirmationMode`, `csrf`, `approveConfirmation`, `mode`, `tokenProvider`, `credentials`, `clientCapabilities`, `inputHandlers`). |
| `WebMCPConfirmationMode` | Type | Confirmation strategy (`"auto" | "client" | "server"`, default `"auto"`). |
| `WebMCPConfirmationRequest` | Type | Payload (`tool`, `args`, `signal`, optional `confirmationToken`, `reason`, and `requestUserInteraction`) supplied to `WebMCPConfirmationHandler`. |
| `WebMCPConfirmationDeclinedError` | Class | Error thrown when a tool call confirmation is declined, carrying `tool` and optional `confirmationToken`. |
| `WebMCPConfirmationHandler` | Type | Confirmation callback `(request: WebMCPConfirmationRequest) => boolean | Promise<boolean>` passed as `onConfirm`. |
| `WebMCPConfirmationDecisionContext` | Type | Context (`token`, `decision`, `tool`, `args`, `endpoint`, optional `signal`, and `reason`) passed to `WebMCPConfirmationApprover`. |
| `WebMCPConfirmationApprover` | Type | Custom decision submitter overriding the default `POST` to `confirmationEndpoint`. |
| `WebMCPRegistrationHandle` | Type | Handle returned by `registerWebMCPTools` containing `tools`, per-tool `errors`, and `dispose()`. |
| `WebMCPManifest` | Type | Discovery payload schema served at `/.well-known/webmcp.json`: `protocolVersion`, `mcpEndpoint`, optional `confirmationEndpoint`, and `tools`. |
| `WebMCPToolDescriptor` | Type | Tool descriptor schema with `name`, `title`, `description`, `inputSchema`, `outputSchema`, `endpoint`, and `requiresConfirmation`. |
| `BrowserModelContext` | Type | W3C WebMCP `document.modelContext` / `navigator.modelContext` browser interface (`registerTool`, `unregisterTool`). |
| `BrowserModelContextTool` | Type | Tool registration object passed to `modelContext.registerTool(tool, { signal })`. |

## Agent Client Protocol (ACP)

Import ACP primitives from `@vertebra/client` or `@vertebra/client/agent/acp`:

| Export | Kind | Description |
| --- | --- | --- |
| `ACPClient`, `ACPClientError` | Class | WebSocket and Streamable HTTP ACP client (`protocolVersion: 1`) and protocol error preserving `code` and `data`. |
| `ACP_PROTOCOL_VERSION`, `ACP_DEFAULT_CONNECT_TOKEN_PARAM` | Const | Wire version (`1`) and single-use connect-token query parameter (`"connect_token"`). |
| `ACP_AUTH_REQUIRED`, `ACP_RESOURCE_NOT_FOUND`, `ACP_REQUEST_CANCELLED`, `ACP_UNSUPPORTED_PROTOCOL_VERSION` | Const | JSON-RPC error codes (`-32000`, `-32002`, `-32800`, `-32022`). |
| `ACPClientOptions`, `ACPTransportMode`, `ACPWebSocketLike`, `ACPProtocolErrorHandler` | Type | Endpoint, transport mode, connect token, custom WebSocket, and malformed-frame handler options. |
| `ACPFilesystemHandler`, `ACPTerminalHandler` | Type | Reverse RPC handlers for client filesystem and terminal tool callbacks. |
| `ACPInitializeOptions`, `ACPInitializeResult`, `ACPImplementationInfo`, `ACPAuthMethod`, `ACPAuthenticateResult`, `ACPAuthStatusResult` | Type | Handshake, peer identity, and authentication contracts. |
| `ACPClientCapabilities`, `ACPAgentCapabilities`, `ACPFilesystemCapabilities`, `ACPMCPCapabilities`, `ACPPromptCapabilities`, `ACPSessionCapabilities`, `ACPMCPServerConfig` | Type | Client and agent capability flags and session MCP server configuration. |
| `ACPNewSessionOptions`, `ACPLoadSessionOptions`, `ACPListSessionsOptions`, `ACPSessionResult`, `ACPSessionListResult`, `ACPSessionInfo` | Type | Session creation, replay, and listing contracts. |
| `ACPSessionModesState`, `ACPSessionMode`, `ACPConfigOption`, `ACPConfigOptionValue`, `ACPSetConfigOptionResult`, `ACPAvailableCommand` | Type | Session modes, config options, and slash commands. |
| `ACPPromptOptions`, `ACPPromptResult`, `ACPStopReason`, `ACPUsage`, `ACPContentBlock`, `ACPDiffContent`, `ACPToolCallContent`, `ACPToolCallLocation` | Type | Prompt execution, content blocks, tool calls, and token usage. |
| `ACPSessionUpdate`, `ACPSessionUpdateKind`, `ACPUpdateHandler`, `ACPPlanEntry` | Type | Ordered `session/update` notifications and plan step entries. |
| `ACPPermissionRequest`, `ACPPermissionOption`, `ACPPermissionOptionKind`, `ACPPermissionOutcome`, `ACPPermissionHandler` | Type | Mid-turn `session/request_permission` prompt and decision contracts. |

## A2UI v1.0 surface processor

Import A2UI v1.0 surface helpers from `@vertebra/client`, `@vertebra/client/agent`, or `@vertebra/client/agent/a2ui`:

| Export | Kind | Description |
| --- | --- | --- |
| `A2UISurfaceStore` | Class | Stateful A2UI v1.0 processor (`createSurface`, `updateComponents`, `updateDataModel`, `deleteSurface`) with catalog validation and reactive subscriptions. |
| `A2UI_PROTOCOL_VERSION`, `A2UI_MCP_EXTENSION`, `A2UI_MIME_TYPE`, `A2UI_A2A_EXTENSION`, `A2UI_BASIC_CATALOG_ID`, `A2UI_STANDARD_CATALOG_IDS` | Const | A2UI v1.0 protocol, MCP/A2A extension, MIME, and standard catalog constants. |
| `resolveA2UIBinding`, `resolveA2UIPointer`, `isA2UIPathBinding`, `createA2UIActionPayload` | Function | RFC 6901 `{"@path": ...}` data-model resolvers and user-action payload builder. |
| `escapeA2UIText`, `projectA2UISurface`, `renderA2UISurfaceToHtml` | Function | HTML escaping, cycle-safe tree projection, and XSS-safe HTML rendering. |
| `A2UISurfaceStoreOptions`, `A2UISurfaceState`, `A2UISurfaceStoreEvent`, `A2UISurfaceStoreListener`, `A2UIProcessResult` | Type | Store options, immutable surface snapshots, change events, and processing results. |
| `A2UIMessage`, `A2UICreateSurfacePayload`, `A2UIUpdateComponentsPayload`, `A2UIUpdateDataModelPayload`, `A2UIDeleteSurfacePayload` | Type | Discriminated wire envelope types for A2UI v1.0 updates. |
| `A2UIComponent`, `A2UIRenderNode`, `A2UIPathBinding`, `A2UIActionInput`, `A2UIActionPayload`, `A2UIError`, `A2UIErrorCode` | Type | Component nodes, render trees, path bindings, action inputs and payloads, and structured error codes. |

### Streaming, cancellation, and WebMCP confirmation

`AgentStreamClient.streamChat` parses WHATWG SSE (`LF`, `CR`, and `CRLF`) and joins consecutive `data:` lines with `\n`. Each event, including an unterminated trailing event, must be valid JSON; non-JSON or empty `data:` frames throw `Error("Invalid chat stream payload")`. Aborting `signal` rejects with `signal.reason` and releases the reader.

`registerWebMCPTools` keeps one `MCPClient` per resolved endpoint, resolving relative `mcpEndpoint` and tool paths against `manifestUrl`. Request `headers` are sent only to the manifest origin or origins listed in `trustedOrigins`.

In `"auto"` or `"server"` `confirmationMode`, a JSON-RPC `-32003` challenge with `data.confirmationToken` runs one confirmation check (`onConfirm` or `globalThis.confirm`, failing closed with `WebMCPConfirmationDeclinedError`). It then posts `{ decision: "approve" | "reject" }` through `approveConfirmation` or `csrfFetch` (unless `csrf: false`) to the first available source: `confirmationEndpoint` option (only source allowed cross-origin), same-origin manifest `confirmationEndpoint`, or same-origin default `"/agent/confirmations/{token}"`. After approval, it retries `MCPClient.callTool` once with `meta: { "vertebra/confirmationToken": token }`. Cross-origin confirmation endpoints require `csrf: { trustedOrigins: [...] }`.

## Oracle ORDS client and APEX island bridge

Import ORDS helpers from `@vertebra/client` or `@vertebra/client/ords`:

| Export | Kind | Description |
| --- | --- | --- |
| `ORDSClient` | Class | Typed Oracle ORDS REST and 26ai Duality View client supporting `list`, `listArrow`, `get`, `create`, `update` (`If-Match`), and `remove` (`If-Match`). |
| `ORDSError` | Class | Structured HTTP error carrying `status`, `method`, `url`, decoded `payload`, `headers`, and optional `errorCode`. |
| `encodeOrdsQbe` | Function | Serializes ORDS QBE filter objects or passes through pre-encoded JSON strings for `?q=`. |
| `ORDSClientOptions`, `ORDSQueryOptions`, `ORDSRequestOptions`, `ORDSCollectionResponse`, `ORDSArrowResponse`, `ORDSLink` | Type | Client configuration, query parameters, ETag request options, JSON envelope, Arrow response metadata, and hypermedia link types. |

Import APEX bridge helpers from `@vertebra/client` or `@vertebra/client/ords/apex`:

| Export | Kind | Description |
| --- | --- | --- |
| `ApexRegion` | Class | Bridges an Oracle APEX region to `window.apex` items, dynamic actions, offline row and item mutations (`enqueueRowMutation`, `flush`), and `<vertebra-island>` descriptor parsing. |
| `ApexRegionBridgeOptions` | Type | Region ID, app/page/session IDs, and optional `apexGlobal` reference for `ApexRegion`. |
| `ApexOfflineOutbox` | Class | Bounded in-memory queue (`maxCapacity = 512`) with HLC timestamps and serialized `flush(send)` raising `ApexConflictError` on HTTP `409` or `412`. |
| `ApexConflictError` | Class | Conflict error carrying `mutationId` and HTTP `status` (`409` or `412`) thrown by `ApexOfflineOutbox.flush()`. |
| `ApexOfflineMutationEntry` | Type | Queued mutation record stored inside `ApexOfflineOutbox`. |
| `ApexOfflineOperation` | Type | Allowed mutation operation kinds (`"set_item" | "row_upsert" | "row_delete" | "duality_patch"`). |
| `ApexGlobalNamespace` | Type | TypeScript interface describing the browser `window.apex` global API. |
| `ApexItemHandle` | Type | Typed wrapper around `apex.item(name)` get, set, and change operations. |
| `IslandDescriptor` | Type | Parsed metadata describing a `<vertebra-island>` element inside an APEX page. |

## Apache Arrow, WebAssembly, and telemetry

| Export | Kind | Description |
| --- | --- | --- |
| `ArrowStreamClient` | Class | Fetches binary Apache Arrow IPC streams (`fetchBytes()`, `streamChunks()`) as raw `Uint8Array` chunks with split-prefix header checks. |
| `ArrowStreamOptions` | Type | `endpoint`, `headers`, `fetchImpl`, `timeoutMs`, `retry`, `tokenProvider`, and `csrf` options (`ArrowStreamRetryOptions` is exported from `@vertebra/client/arrow` only). |
| `ARROW_STREAM_MIME`, `ARROW_FILE_MIME` | Const | MIME constants (`application/vnd.apache.arrow.stream`, `application/vnd.apache.arrow.file`). |
| `ARROW_FILE_MAGIC` | Const | 6-byte `ARROW1` magic header (`hasIpcHeader` checks all 6 magic bytes plus 2 zero padding bytes or `0xFFFFFFFF`). |
| `ARROW_CONTINUATION_MARKER` | Const | `0xFFFFFFFF` continuation marker for Arrow IPC message framing. |
| `WASMClient` | Class | Fetches, validates, compiles, instantiates, and calls WebAssembly modules in the browser with detached-buffer-safe copies. |
| `WASMClientOptions` | Type | Import object, `maxMemoryPages`, and `memoryAbi` (`"borrowed" | "owned-v1"`) options for `WASMClient`. |
| `WasmMemoryAbi` | Type | Linear-memory ownership contract (`"borrowed"` default or `"owned-v1"` freeing guest allocations via `free(ptr, size)`). |
| `WASM_MAGIC_BYTES` | Const | 8-byte `\0asm\x01\0\0\0` binary magic and version header verified before compilation. |
| `TraceContext` | Class | W3C Trace Context (`traceparent` and `tracestate`) parser, CSPRNG generator, and case-insensitive header injector preserving `tracestate`. |
