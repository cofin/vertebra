export const ACP_PROTOCOL_VERSION = 1 as const;
export const ACP_AUTH_REQUIRED = -32000 as const;
export const ACP_RESOURCE_NOT_FOUND = -32002 as const;
export const ACP_UNSUPPORTED_PROTOCOL_VERSION = -32022 as const;
export const ACP_REQUEST_CANCELLED = -32800 as const;
export const ACP_DEFAULT_CONNECT_TOKEN_PARAM = "connect_token" as const;

export const JSONRPC_PARSE_ERROR = -32700;
export const JSONRPC_INVALID_REQUEST = -32600;
export const JSONRPC_METHOD_NOT_FOUND = -32601;
export const JSONRPC_INVALID_PARAMS = -32602;
export const JSONRPC_INTERNAL_ERROR = -32603;

export const DEFAULT_REQUEST_TIMEOUT_MS = 300_000;
export const DEFAULT_CONNECT_TIMEOUT_MS = 30_000;
export const WS_OPEN = 1;
export const WS_CLOSED = 3;

export type ACPStopReason = "end_turn" | "max_tokens" | "max_turn_requests" | "refusal" | "cancelled";

export interface ACPImplementationInfo {
  name: string;
  version?: string;
  title?: string | null;
}

export interface ACPFilesystemCapabilities {
  readTextFile?: boolean;
  writeTextFile?: boolean;
}

export interface ACPClientCapabilities {
  fs?: ACPFilesystemCapabilities;
  terminal?: boolean;
  _meta?: Record<string, unknown> | null;
}

export interface ACPMCPCapabilities {
  http?: boolean;
  sse?: boolean;
  stdio?: boolean;
}

export interface ACPSessionCapabilities {
  list?: Record<string, unknown> | null;
  fork?: Record<string, unknown> | null;
  resume?: Record<string, unknown> | null;
  close?: Record<string, unknown> | null;
}

export interface ACPPromptCapabilities {
  image?: boolean;
  audio?: boolean;
  embeddedContext?: boolean;
}

export interface ACPAgentCapabilities {
  loadSession?: boolean;
  promptCapabilities?: ACPPromptCapabilities;
  mcpCapabilities?: ACPMCPCapabilities;
  sessionCapabilities?: ACPSessionCapabilities;
}

export interface ACPAuthMethod {
  id: string;
  name: string;
  description?: string | null;
}

export interface ACPContentBlock {
  type: "text" | "image" | "audio" | "resource_link" | "resource";
  text?: string | null;
  data?: string | null;
  mimeType?: string | null;
  uri?: string | null;
  name?: string | null;
  title?: string | null;
  description?: string | null;
  resource?: Record<string, unknown> | null;
}

export interface ACPToolCallLocation {
  path: string;
  line?: number | null;
}

export interface ACPDiffContent {
  type: "diff";
  path: string;
  newText: string;
  oldText?: string | null;
}

export interface ACPToolCallContent {
  type: "content" | "diff" | "terminal";
  content?: ACPContentBlock | null;
  path?: string | null;
  oldText?: string | null;
  newText?: string | null;
  terminalId?: string | null;
}

export type ACPPermissionOptionKind = "allow_once" | "allow_always" | "reject_once" | "reject_always";

export interface ACPPermissionOption {
  optionId: string;
  name: string;
  kind: ACPPermissionOptionKind;
}

export interface ACPPermissionRequest {
  sessionId: string;
  toolCall: Record<string, unknown>;
  options: ACPPermissionOption[];
}

export interface ACPPermissionOutcome {
  outcome: "selected" | "cancelled";
  optionId?: string | null;
}

export interface ACPSessionMode {
  id: string;
  name: string;
  description?: string | null;
}

export interface ACPSessionModesState {
  currentModeId: string;
  availableModes: ACPSessionMode[];
}

export interface ACPConfigOptionValue {
  value: string;
  name: string;
  description?: string | null;
}

export interface ACPConfigOption {
  id: string;
  name: string;
  type: "select";
  currentValue: string;
  category?: string | null;
  description?: string | null;
  options?: ACPConfigOptionValue[];
}

export interface ACPPlanEntry {
  content: string;
  status?: "pending" | "in_progress" | "completed";
  priority?: "high" | "medium" | "low";
}

export interface ACPAvailableCommand {
  name: string;
  description: string;
  input_hint?: string | null;
}

export interface ACPMCPServerConfig {
  name: string;
  type?: "stdio" | "http" | "sse";
  url?: string | null;
  command?: string | null;
  args?: string[];
  headers?: Record<string, string>[];
  env?: Record<string, string>[];
}

export interface ACPUsage {
  inputTokens: number;
  outputTokens: number;
  thoughtTokens: number;
  cachedReadTokens: number;
  cachedWriteTokens: number;
  totalTokens: number;
}

export type ACPSessionUpdateKind =
  | "agent_message_chunk"
  | "user_message_chunk"
  | "agent_thought_chunk"
  | "tool_call"
  | "tool_call_update"
  | "plan"
  | "available_commands_update"
  | "current_mode_update"
  | "config_option_update"
  | "session_info_update";

export interface ACPSessionUpdate {
  sessionUpdate: ACPSessionUpdateKind;
  content?: ACPContentBlock | ACPToolCallContent[] | null;
  toolCallId?: string | null;
  title?: string | null;
  kind?: string | null;
  status?: "pending" | "in_progress" | "completed" | "failed" | null;
  rawInput?: Record<string, unknown> | null;
  rawOutput?: unknown;
  locations?: ACPToolCallLocation[] | null;
  entries?: ACPPlanEntry[] | null;
  availableCommands?: ACPAvailableCommand[] | null;
  currentModeId?: string | null;
  configOptions?: ACPConfigOption[] | null;
  updatedAt?: string | null;
}

export interface ACPInitializeResult {
  protocolVersion: number;
  agentCapabilities: ACPAgentCapabilities;
  agentInfo?: ACPImplementationInfo;
  authMethods?: ACPAuthMethod[];
}

export interface ACPSessionResult {
  sessionId: string;
  modes?: ACPSessionModesState;
  configOptions?: ACPConfigOption[];
}

export interface ACPSessionInfo {
  sessionId: string;
  cwd: string;
  title?: string | null;
  updatedAt?: string;
}

export interface ACPSessionListResult {
  sessions: ACPSessionInfo[];
  nextCursor?: string;
}

export interface ACPPromptResult {
  stopReason: ACPStopReason;
  usage?: ACPUsage;
}

export interface ACPSetConfigOptionResult {
  configOptions: ACPConfigOption[];
}

export interface ACPAuthenticateResult {
  authenticated: boolean;
}

export interface ACPAuthStatusResult {
  authenticated: boolean;
  userId?: string | null;
}

export interface ACPInitializeOptions {
  protocolVersion?: number;
  clientCapabilities?: ACPClientCapabilities;
  clientInfo?: ACPImplementationInfo;
  signal?: AbortSignal;
}

export interface ACPNewSessionOptions {
  cwd: string;
  mcpServers?: ACPMCPServerConfig[];
  signal?: AbortSignal;
}

export interface ACPLoadSessionOptions {
  mcpServers?: ACPMCPServerConfig[];
  onUpdate?: ACPUpdateHandler;
  signal?: AbortSignal;
}

export interface ACPListSessionsOptions {
  cwd?: string;
  cursor?: string;
  limit?: number;
  signal?: AbortSignal;
}

export interface ACPPromptOptions {
  onUpdate?: ACPUpdateHandler;
  signal?: AbortSignal;
}

export type ACPWebSocketLike = Pick<
  WebSocket,
  "readyState" | "onopen" | "onclose" | "onerror" | "onmessage" | "send" | "close"
> & {
  binaryType?: BinaryType;
};

export interface ACPReadTextFileParams {
  sessionId: string;
  path: string;
  line?: number;
  limit?: number;
}

export interface ACPWriteTextFileParams {
  sessionId: string;
  path: string;
  content: string;
}

export interface ACPFilesystemHandler {
  readTextFile?: (
    params: ACPReadTextFileParams,
  ) => string | { content: string } | Promise<string | { content: string }>;
  writeTextFile?: (params: ACPWriteTextFileParams) => void | Promise<void>;
}

export interface ACPTerminalCreateParams {
  sessionId: string;
  command: string;
  args?: string[];
  cwd?: string;
  env?: Array<{ name: string; value: string }>;
  outputByteLimit?: number;
}

export interface ACPTerminalIdParams {
  sessionId: string;
  terminalId: string;
}

export interface ACPTerminalExitStatus {
  exitCode?: number | null;
  signal?: string | null;
}

export interface ACPTerminalOutputResult {
  output: string;
  truncated?: boolean;
  exitStatus?: ACPTerminalExitStatus | null;
}

export interface ACPTerminalHandler {
  create: (
    params: ACPTerminalCreateParams,
  ) => string | { terminalId: string } | Promise<string | { terminalId: string }>;
  output: (params: ACPTerminalIdParams) => ACPTerminalOutputResult | Promise<ACPTerminalOutputResult>;
  waitForExit: (params: ACPTerminalIdParams) => ACPTerminalExitStatus | Promise<ACPTerminalExitStatus>;
  kill: (params: ACPTerminalIdParams) => void | Promise<void>;
  release: (params: ACPTerminalIdParams) => void | Promise<void>;
}

export type ACPUpdateHandler = (update: ACPSessionUpdate, sessionId: string) => void | Promise<void>;

export type ACPPermissionHandler = (
  request: ACPPermissionRequest,
) => ACPPermissionOutcome | Promise<ACPPermissionOutcome>;

export type ACPProtocolErrorHandler = (error: ACPClientError) => void;

export type ACPTransportMode = "websocket" | "http" | "auto";

export interface ACPClientOptions {
  /** WebSocket or HTTP endpoint URL (e.g., `wss://example.com/acp`, `https://example.com/acp`, or `/acp`). */
  url: string;
  /** Transport mode: `"websocket"` (default), `"http"` (Streamable HTTP + SSE), or `"auto"` (WS with HTTP fallback). */
  transport?: ACPTransportMode;
  /** Optional explicit HTTP endpoint URL when using `"http"` or `"auto"` fallback. */
  httpUrl?: string;
  /** Additional HTTP headers sent on Streamable HTTP `POST`, `GET`, and `DELETE` requests. */
  headers?: Record<string, string>;
  /** Custom Fetch implementation for Streamable HTTP requests. */
  fetch?: typeof fetch;
  /** Automatically reconnect unexpected WebSocket or HTTP GET SSE closures. */
  autoReconnect?: boolean;
  /** Maximum reconnect attempts when `autoReconnect` is enabled. Defaults to 20. */
  maxReconnectAttempts?: number;
  /** Optional callback invoked after a connection re-establishes on reconnect. */
  onReconnect?: () => void;
  /** Optional single-use WebSocket connect token or async token factory appended as a query parameter. */
  connectToken?: string | (() => string | Promise<string>);
  /** Query parameter name for single-use connect tokens. Defaults to `"connect_token"`. */
  connectTokenParam?: string;
  /** Allowed HTTP origins (`https://...` or `http://...`) when `connectToken` is set. Defaults to same-origin when `globalThis.location` exists. */
  allowedOrigins?: readonly string[];
  /** Allow plaintext `ws://` with `connectToken` on loopback hosts (`localhost`, `127.0.0.1`, `[::1]`). */
  allowInsecureLoopback?: boolean;
  /** Optional WebSocket subprotocols. */
  protocols?: string | string[];
  /** Client metadata advertised during `initialize`. */
  clientInfo?: ACPImplementationInfo;
  /** Client capabilities advertised during `initialize` (defaults to fail-closed). */
  clientCapabilities?: ACPClientCapabilities;
  /** Default outbound JSON-RPC request timeout in milliseconds. Defaults to 300_000. */
  requestTimeoutMs?: number;
  /** WebSocket connection open timeout in milliseconds. Defaults to 30_000. */
  connectTimeoutMs?: number;
  /** Global callback invoked in FIFO order for incoming `session/update` notifications. */
  onUpdate?: ACPUpdateHandler;
  /** Handler for server-initiated `session/request_permission` requests. Defaults to cancelled when omitted or on error. */
  onPermissionRequest?: ACPPermissionHandler;
  /** Handler for server-initiated `fs/read_text_file` and `fs/write_text_file` RPC requests. */
  filesystemHandler?: ACPFilesystemHandler;
  /** Handler for server-initiated `terminal/*` RPC requests. */
  terminalHandler?: ACPTerminalHandler;
  /** Optional callback invoked when the peer sends an invalid or unsupported JSON-RPC frame. */
  onProtocolError?: ACPProtocolErrorHandler;
  /** Optional callback invoked when the underlying WebSocket or HTTP session closes. */
  onClose?: (event: { code: number; reason: string }) => void;
  /** Optional custom WebSocket factory for testing or non-browser runtimes. */
  webSocketFactory?: (url: string, protocols?: string | string[]) => ACPWebSocketLike;
}

export class ACPClientError extends Error {
  readonly code?: number;
  readonly data?: unknown;

  constructor(message: string, options: { code?: number; data?: unknown } = {}) {
    super(message);
    this.name = "ACPClientError";
    this.code = options.code;
    this.data = options.data;
  }
}

export interface PendingRequest {
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
  timer?: ReturnType<typeof setTimeout>;
  cleanupAbort?: () => void;
  abort?: () => void;
}

export type RequestId = string | number;
