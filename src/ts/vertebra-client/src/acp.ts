import { name as sdkName, version as sdkVersion } from "../package.json";
import { rpcObject } from "./agent/json";

export const ACP_PROTOCOL_VERSION = 1 as const;
export const ACP_AUTH_REQUIRED = -32000 as const;
export const ACP_RESOURCE_NOT_FOUND = -32002 as const;
export const ACP_UNSUPPORTED_PROTOCOL_VERSION = -32022 as const;
export const ACP_REQUEST_CANCELLED = -32800 as const;
export const ACP_DEFAULT_CONNECT_TOKEN_PARAM = "connect_token" as const;

const JSONRPC_PARSE_ERROR = -32700;
const JSONRPC_INVALID_REQUEST = -32600;
const JSONRPC_METHOD_NOT_FOUND = -32601;
const JSONRPC_INVALID_PARAMS = -32602;
const JSONRPC_INTERNAL_ERROR = -32603;

const DEFAULT_REQUEST_TIMEOUT_MS = 300_000;
const DEFAULT_CONNECT_TIMEOUT_MS = 30_000;
const WS_OPEN = 1;
const WS_CLOSED = 3;

const RESERVED_CONNECT_TOKEN_PARAMS: ReadonlySet<string> = new Set([
  "access_token",
  "authorization",
  "bearer",
  "jwt",
  "token",
]);

const VALID_STOP_REASONS: ReadonlySet<string> = new Set([
  "end_turn",
  "max_tokens",
  "max_turn_requests",
  "refusal",
  "cancelled",
]);

const VALID_SESSION_UPDATE_KINDS: ReadonlySet<string> = new Set([
  "agent_message_chunk",
  "user_message_chunk",
  "agent_thought_chunk",
  "tool_call",
  "tool_call_update",
  "plan",
  "available_commands_update",
  "current_mode_update",
  "config_option_update",
  "session_info_update",
]);

const VALID_PERMISSION_OPTION_KINDS: ReadonlySet<string> = new Set([
  "allow_once",
  "allow_always",
  "reject_once",
  "reject_always",
]);

const VALID_TOOL_CALL_STATUSES: ReadonlySet<string> = new Set(["pending", "in_progress", "completed", "failed"]);
const VALID_PLAN_STATUSES: ReadonlySet<string> = new Set(["pending", "in_progress", "completed"]);
const VALID_PLAN_PRIORITIES: ReadonlySet<string> = new Set(["high", "medium", "low"]);
const VALID_CONTENT_TYPES: ReadonlySet<string> = new Set(["text", "image", "audio", "resource_link", "resource"]);
const VALID_TOOL_CONTENT_TYPES: ReadonlySet<string> = new Set(["content", "diff", "terminal"]);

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
>;

export type ACPUpdateHandler = (update: ACPSessionUpdate, sessionId: string) => void | Promise<void>;

export type ACPPermissionHandler = (
  request: ACPPermissionRequest,
) => ACPPermissionOutcome | Promise<ACPPermissionOutcome>;

export type ACPProtocolErrorHandler = (error: ACPClientError) => void;

export interface ACPClientOptions {
  /** WebSocket endpoint URL (e.g., `wss://example.com/acp` or `/acp`). */
  url: string;
  /** Optional single-use WebSocket connect token or async token factory appended as a query parameter. */
  connectToken?: string | (() => string | Promise<string>);
  /** Query parameter name for single-use connect tokens. Defaults to `"connect_token"`. */
  connectTokenParam?: string;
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
  /** Optional callback invoked when the peer sends an invalid or unsupported JSON-RPC frame. */
  onProtocolError?: ACPProtocolErrorHandler;
  /** Optional callback invoked when the underlying WebSocket closes. */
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

interface PendingRequest {
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout> | null;
  cleanupAbort?: () => void;
}

type RequestId = string | number;

function requestKey(id: RequestId): string {
  return `${typeof id}:${String(id)}`;
}

function isValidRequestId(value: unknown): value is RequestId {
  return typeof value === "string" || (typeof value === "number" && Number.isInteger(value));
}

function isStopReason(value: unknown): value is ACPStopReason {
  return typeof value === "string" && VALID_STOP_REASONS.has(value);
}

function isSessionUpdateKind(value: unknown): value is ACPSessionUpdateKind {
  return typeof value === "string" && VALID_SESSION_UPDATE_KINDS.has(value);
}

function isPermissionOptionKind(value: unknown): value is ACPPermissionOptionKind {
  return typeof value === "string" && VALID_PERMISSION_OPTION_KINDS.has(value);
}

function isToolCallStatus(value: unknown): value is NonNullable<ACPSessionUpdate["status"]> {
  return typeof value === "string" && VALID_TOOL_CALL_STATUSES.has(value);
}

function isPlanStatus(value: unknown): value is NonNullable<ACPPlanEntry["status"]> {
  return typeof value === "string" && VALID_PLAN_STATUSES.has(value);
}

function isPlanPriority(value: unknown): value is NonNullable<ACPPlanEntry["priority"]> {
  return typeof value === "string" && VALID_PLAN_PRIORITIES.has(value);
}

function isContentBlockType(value: unknown): value is ACPContentBlock["type"] {
  return typeof value === "string" && VALID_CONTENT_TYPES.has(value);
}

function isToolCallContentType(value: unknown): value is ACPToolCallContent["type"] {
  return typeof value === "string" && VALID_TOOL_CONTENT_TYPES.has(value);
}

function optionalString(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function optionalNullableString(value: unknown): string | null | undefined {
  if (typeof value === "string" || value === null) {
    return value;
  }
  return undefined;
}

function optionalBool(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

function optionalInt(value: unknown): number | undefined {
  return typeof value === "number" && Number.isInteger(value) ? value : undefined;
}

function validatePositiveFinite(value: number, name: string): number {
  if (!Number.isFinite(value) || value <= 0) {
    throw new TypeError(`${name} must be a finite positive number`);
  }
  return value;
}

function validateConnectTokenParam(param: string): string {
  if (!param || param !== param.trim() || !/^[\x21-\x7E]+$/.test(param) || /[&#=;]/.test(param)) {
    throw new TypeError("connectTokenParam must be a non-empty safe ASCII query parameter name");
  }
  if (RESERVED_CONNECT_TOKEN_PARAMS.has(param.toLowerCase())) {
    throw new TypeError(`connectTokenParam cannot use reserved credential name: ${param}`);
  }
  return param;
}

function appendQueryParameter(rawUrl: string, param: string, value: string): string {
  try {
    const base = globalThis.location?.href;
    const parsed = base ? new URL(rawUrl, base) : new URL(rawUrl);
    if (parsed.protocol === "http:") {
      parsed.protocol = "ws:";
    } else if (parsed.protocol === "https:") {
      parsed.protocol = "wss:";
    }
    parsed.searchParams.set(param, value);
    return parsed.toString();
  } catch {
    const hashIndex = rawUrl.indexOf("#");
    const withoutHash = hashIndex === -1 ? rawUrl : rawUrl.slice(0, hashIndex);
    const hash = hashIndex === -1 ? "" : rawUrl.slice(hashIndex);
    const separator = withoutHash.includes("?") ? "&" : "?";
    return `${withoutHash}${separator}${encodeURIComponent(param)}=${encodeURIComponent(value)}${hash}`;
  }
}

function decodeSocketPayload(data: unknown): string | null {
  if (typeof data === "string") {
    return data;
  }
  if (data instanceof ArrayBuffer) {
    return new TextDecoder().decode(new Uint8Array(data));
  }
  if (ArrayBuffer.isView(data)) {
    return new TextDecoder().decode(new Uint8Array(data.buffer, data.byteOffset, data.byteLength));
  }
  return null;
}

function parseImplementationInfo(raw: unknown): ACPImplementationInfo | undefined {
  if (!rpcObject(raw) || typeof raw.name !== "string") {
    return undefined;
  }
  return {
    name: raw.name,
    version: optionalString(raw.version),
    title: optionalNullableString(raw.title),
  };
}

function parseAgentCapabilities(raw: unknown): ACPAgentCapabilities {
  if (!rpcObject(raw)) {
    return {};
  }
  const caps: ACPAgentCapabilities = {};
  if (typeof raw.loadSession === "boolean") {
    caps.loadSession = raw.loadSession;
  }
  if (rpcObject(raw.promptCapabilities)) {
    caps.promptCapabilities = {
      image: optionalBool(raw.promptCapabilities.image),
      audio: optionalBool(raw.promptCapabilities.audio),
      embeddedContext: optionalBool(raw.promptCapabilities.embeddedContext),
    };
  }
  if (rpcObject(raw.mcpCapabilities)) {
    caps.mcpCapabilities = {
      http: optionalBool(raw.mcpCapabilities.http),
      sse: optionalBool(raw.mcpCapabilities.sse),
      stdio: optionalBool(raw.mcpCapabilities.stdio),
    };
  }
  if (rpcObject(raw.sessionCapabilities)) {
    caps.sessionCapabilities = {
      list: rpcObject(raw.sessionCapabilities.list) ? raw.sessionCapabilities.list : null,
      fork: rpcObject(raw.sessionCapabilities.fork) ? raw.sessionCapabilities.fork : null,
      resume: rpcObject(raw.sessionCapabilities.resume) ? raw.sessionCapabilities.resume : null,
      close: rpcObject(raw.sessionCapabilities.close) ? raw.sessionCapabilities.close : null,
    };
  }
  return caps;
}

function parseAuthMethods(raw: unknown): ACPAuthMethod[] | undefined {
  if (!Array.isArray(raw)) {
    return undefined;
  }
  const methods: ACPAuthMethod[] = [];
  for (const item of raw) {
    if (rpcObject(item) && typeof item.id === "string" && typeof item.name === "string") {
      methods.push({
        id: item.id,
        name: item.name,
        description: optionalNullableString(item.description),
      });
    }
  }
  return methods;
}

function parseConfigOptions(raw: unknown): ACPConfigOption[] | undefined {
  if (!Array.isArray(raw)) {
    return undefined;
  }
  const options: ACPConfigOption[] = [];
  for (const item of raw) {
    if (
      !rpcObject(item) ||
      typeof item.id !== "string" ||
      typeof item.name !== "string" ||
      item.type !== "select" ||
      typeof item.currentValue !== "string"
    ) {
      continue;
    }
    const values: ACPConfigOptionValue[] = [];
    if (Array.isArray(item.options)) {
      for (const opt of item.options) {
        if (rpcObject(opt) && typeof opt.value === "string" && typeof opt.name === "string") {
          values.push({
            value: opt.value,
            name: opt.name,
            description: optionalNullableString(opt.description),
          });
        }
      }
    }
    options.push({
      id: item.id,
      name: item.name,
      type: "select",
      currentValue: item.currentValue,
      category: optionalNullableString(item.category),
      description: optionalNullableString(item.description),
      options: values,
    });
  }
  return options;
}

function parseSessionModes(raw: unknown): ACPSessionModesState | undefined {
  if (!rpcObject(raw) || typeof raw.currentModeId !== "string" || !Array.isArray(raw.availableModes)) {
    return undefined;
  }
  const availableModes: ACPSessionMode[] = [];
  for (const item of raw.availableModes) {
    if (rpcObject(item) && typeof item.id === "string" && typeof item.name === "string") {
      availableModes.push({
        id: item.id,
        name: item.name,
        description: optionalNullableString(item.description),
      });
    }
  }
  return { currentModeId: raw.currentModeId, availableModes };
}

function parseContentBlock(raw: unknown): ACPContentBlock | null {
  if (!rpcObject(raw) || !isContentBlockType(raw.type)) {
    return null;
  }
  return {
    type: raw.type,
    text: optionalNullableString(raw.text),
    data: optionalNullableString(raw.data),
    mimeType: optionalNullableString(raw.mimeType),
    uri: optionalNullableString(raw.uri),
    name: optionalNullableString(raw.name),
    title: optionalNullableString(raw.title),
    description: optionalNullableString(raw.description),
    resource: rpcObject(raw.resource) ? raw.resource : undefined,
  };
}

function parseToolCallContents(raw: unknown): ACPToolCallContent[] | null {
  if (!Array.isArray(raw)) {
    return null;
  }
  const items: ACPToolCallContent[] = [];
  for (const entry of raw) {
    if (!rpcObject(entry) || !isToolCallContentType(entry.type)) {
      continue;
    }
    items.push({
      type: entry.type,
      content: parseContentBlock(entry.content),
      path: optionalNullableString(entry.path),
      oldText: optionalNullableString(entry.oldText),
      newText: optionalNullableString(entry.newText),
      terminalId: optionalNullableString(entry.terminalId),
    });
  }
  return items;
}

function parsePlanEntries(raw: unknown): ACPPlanEntry[] | undefined {
  if (!Array.isArray(raw)) {
    return undefined;
  }
  const entries: ACPPlanEntry[] = [];
  for (const item of raw) {
    if (!rpcObject(item) || typeof item.content !== "string") {
      continue;
    }
    entries.push({
      content: item.content,
      status: isPlanStatus(item.status) ? item.status : undefined,
      priority: isPlanPriority(item.priority) ? item.priority : undefined,
    });
  }
  return entries;
}

function parseLocations(raw: unknown): ACPToolCallLocation[] | undefined {
  if (!Array.isArray(raw)) {
    return undefined;
  }
  const locations: ACPToolCallLocation[] = [];
  for (const item of raw) {
    if (!rpcObject(item) || typeof item.path !== "string") {
      continue;
    }
    const line = optionalInt(item.line);
    locations.push({ path: item.path, line: line ?? (item.line === null ? null : undefined) });
  }
  return locations;
}

function parseAvailableCommands(raw: unknown): ACPAvailableCommand[] | undefined {
  if (!Array.isArray(raw)) {
    return undefined;
  }
  const commands: ACPAvailableCommand[] = [];
  for (const item of raw) {
    if (!rpcObject(item) || typeof item.name !== "string" || typeof item.description !== "string") {
      continue;
    }
    commands.push({
      name: item.name,
      description: item.description,
      input_hint: optionalNullableString(item.input_hint),
    });
  }
  return commands;
}

function parseSessionUpdate(raw: unknown): ACPSessionUpdate | null {
  if (!rpcObject(raw) || !isSessionUpdateKind(raw.sessionUpdate)) {
    return null;
  }
  const update: ACPSessionUpdate = { sessionUpdate: raw.sessionUpdate };
  if (raw.content !== undefined) {
    update.content = Array.isArray(raw.content) ? parseToolCallContents(raw.content) : parseContentBlock(raw.content);
  }
  if (raw.toolCallId !== undefined) update.toolCallId = optionalNullableString(raw.toolCallId);
  if (raw.title !== undefined) update.title = optionalNullableString(raw.title);
  if (raw.kind !== undefined) update.kind = optionalNullableString(raw.kind);
  if (isToolCallStatus(raw.status) || raw.status === null) update.status = raw.status;
  if (rpcObject(raw.rawInput) || raw.rawInput === null) update.rawInput = raw.rawInput;
  if ("rawOutput" in raw) update.rawOutput = raw.rawOutput;
  if (raw.locations !== undefined) update.locations = parseLocations(raw.locations) ?? null;
  if (raw.entries !== undefined) update.entries = parsePlanEntries(raw.entries) ?? null;
  if (raw.availableCommands !== undefined) {
    update.availableCommands = parseAvailableCommands(raw.availableCommands) ?? null;
  }
  if (raw.currentModeId !== undefined) update.currentModeId = optionalNullableString(raw.currentModeId);
  if (raw.configOptions !== undefined) update.configOptions = parseConfigOptions(raw.configOptions) ?? null;
  if (raw.updatedAt !== undefined) update.updatedAt = optionalNullableString(raw.updatedAt);
  return update;
}

function parseUsage(raw: unknown): ACPUsage | undefined {
  if (!rpcObject(raw)) {
    return undefined;
  }
  return {
    inputTokens: optionalInt(raw.inputTokens) ?? 0,
    outputTokens: optionalInt(raw.outputTokens) ?? 0,
    thoughtTokens: optionalInt(raw.thoughtTokens) ?? 0,
    cachedReadTokens: optionalInt(raw.cachedReadTokens) ?? 0,
    cachedWriteTokens: optionalInt(raw.cachedWriteTokens) ?? 0,
    totalTokens: optionalInt(raw.totalTokens) ?? 0,
  };
}

function parsePermissionRequest(params: Record<string, unknown>): ACPPermissionRequest | null {
  if (typeof params.sessionId !== "string" || !params.sessionId) {
    return null;
  }
  if (!rpcObject(params.toolCall) || !Array.isArray(params.options)) {
    return null;
  }
  const options: ACPPermissionOption[] = [];
  for (const item of params.options) {
    if (
      !rpcObject(item) ||
      typeof item.optionId !== "string" ||
      typeof item.name !== "string" ||
      !isPermissionOptionKind(item.kind)
    ) {
      return null;
    }
    options.push({
      optionId: item.optionId,
      name: item.name,
      kind: item.kind,
    });
  }
  return {
    sessionId: params.sessionId,
    toolCall: params.toolCall,
    options,
  };
}

function normalizePermissionOutcome(raw: unknown): ACPPermissionOutcome {
  if (!rpcObject(raw)) {
    return { outcome: "cancelled" };
  }
  if (raw.outcome === "selected" && typeof raw.optionId === "string" && raw.optionId.length > 0) {
    return { outcome: "selected", optionId: raw.optionId };
  }
  return { outcome: "cancelled" };
}

function buildClientCapabilities(capabilities?: ACPClientCapabilities): Record<string, unknown> {
  const payload: Record<string, unknown> = {
    fs: {
      readTextFile: capabilities?.fs?.readTextFile ?? false,
      writeTextFile: capabilities?.fs?.writeTextFile ?? false,
    },
    terminal: capabilities?.terminal ?? false,
  };
  if (capabilities?._meta !== undefined && capabilities._meta !== null) {
    payload._meta = capabilities._meta;
  }
  return payload;
}

function extractRpcError(rawError: unknown): ACPClientError {
  if (rpcObject(rawError)) {
    const code = optionalInt(rawError.code) ?? JSONRPC_INTERNAL_ERROR;
    const message =
      typeof rawError.message === "string" && rawError.message.length > 0 ? rawError.message : "ACP error";
    return new ACPClientError(message, { code, data: rawError.data });
  }
  return new ACPClientError(String(rawError), { code: JSONRPC_INTERNAL_ERROR });
}

/** Browser-ready bidirectional WebSocket client for Agent Client Protocol (ACP) v1. */
export class ACPClient {
  private readonly url: string;
  private readonly connectToken?: ACPClientOptions["connectToken"];
  private readonly connectTokenParam: string;
  private readonly protocols?: string | string[];
  private readonly clientInfo: ACPImplementationInfo;
  private readonly clientCapabilities?: ACPClientCapabilities;
  private readonly requestTimeoutMs: number;
  private readonly connectTimeoutMs: number;
  private readonly onProtocolError?: ACPProtocolErrorHandler;
  private readonly onCloseCallback?: (event: { code: number; reason: string }) => void;
  private readonly webSocketFactory?: ACPClientOptions["webSocketFactory"];

  private ws: ACPWebSocketLike | null = null;
  private connectPromise: Promise<void> | null = null;
  private state: "idle" | "connecting" | "open" | "closed" = "idle";
  private closeEventEmitted = false;
  private nextId = 0;

  private readonly pending = new Map<string, PendingRequest>();
  private readonly globalUpdateHandlers = new Set<ACPUpdateHandler>();
  private readonly sessionUpdateHandlers = new Map<string, Set<ACPUpdateHandler>>();
  private permissionHandler: ACPPermissionHandler | null;

  private notificationQueue: Promise<void> = Promise.resolve();
  private pendingNotifications = 0;

  private cachedAgentCapabilities?: ACPAgentCapabilities;
  private cachedProtocolVersion?: number;

  constructor(options: ACPClientOptions);
  constructor(url: string, options?: Omit<ACPClientOptions, "url">);
  constructor(urlOrOptions: string | ACPClientOptions, maybeOptions?: Omit<ACPClientOptions, "url">) {
    const resolved: ACPClientOptions =
      typeof urlOrOptions === "string" ? { ...maybeOptions, url: urlOrOptions } : urlOrOptions;

    if (!resolved.url || typeof resolved.url !== "string") {
      throw new TypeError("ACPClient requires a non-empty WebSocket url");
    }

    this.url = resolved.url;
    this.connectToken = resolved.connectToken;
    this.connectTokenParam = validateConnectTokenParam(resolved.connectTokenParam ?? ACP_DEFAULT_CONNECT_TOKEN_PARAM);
    this.protocols = Array.isArray(resolved.protocols) ? [...resolved.protocols] : resolved.protocols;
    this.clientInfo = resolved.clientInfo ?? { name: sdkName, version: sdkVersion };
    this.clientCapabilities = resolved.clientCapabilities;
    this.requestTimeoutMs = validatePositiveFinite(
      resolved.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
      "requestTimeoutMs",
    );
    this.connectTimeoutMs = validatePositiveFinite(
      resolved.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS,
      "connectTimeoutMs",
    );
    this.permissionHandler = resolved.onPermissionRequest ?? null;
    this.onProtocolError = resolved.onProtocolError;
    this.onCloseCallback = resolved.onClose;
    this.webSocketFactory = resolved.webSocketFactory;

    if (resolved.onUpdate) {
      this.globalUpdateHandlers.add(resolved.onUpdate);
    }
  }

  get isConnected(): boolean {
    return this.state === "open" && this.ws !== null && this.ws.readyState === WS_OPEN;
  }

  get isClosed(): boolean {
    return this.state === "closed";
  }

  get agentCapabilities(): ACPAgentCapabilities | undefined {
    return this.cachedAgentCapabilities;
  }

  get negotiatedProtocolVersion(): number | undefined {
    return this.cachedProtocolVersion;
  }

  /** Register a global `session/update` listener and return an unsubscribe closure. */
  onUpdate(handler: ACPUpdateHandler): () => void {
    this.globalUpdateHandlers.add(handler);
    return () => {
      this.globalUpdateHandlers.delete(handler);
    };
  }

  /** Set or clear the handler for server-initiated `session/request_permission` requests. */
  setPermissionHandler(handler: ACPPermissionHandler | null): void {
    this.permissionHandler = handler;
  }

  /** Open the underlying ACP WebSocket connection, appending any single-use connect token query parameter. */
  async connect(): Promise<void> {
    if (this.state === "open") {
      return;
    }
    if (this.state === "closed") {
      throw new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED });
    }
    if (this.connectPromise) {
      return this.connectPromise;
    }

    this.state = "connecting";
    const promise = this.openSocket();
    this.connectPromise = promise;
    try {
      await promise;
    } catch (error) {
      if (this.state === "connecting") {
        this.state = "closed";
      }
      throw error;
    } finally {
      if (this.connectPromise === promise) {
        this.connectPromise = null;
      }
    }
  }

  /** Close the WebSocket connection and reject all pending outbound requests. */
  close(code = 1000, reason = ""): void {
    if (this.state === "closed") {
      return;
    }
    const socket = this.ws;
    this.state = "closed";
    this.ws = null;

    this.failAllPending(new ACPClientError("ACP client closed", { code: ACP_REQUEST_CANCELLED }));

    if (socket) {
      this.detachSocketHandlers(socket);
      if (socket.readyState !== WS_CLOSED) {
        try {
          socket.close(code, reason);
        } catch {
          // Socket already closing or closed.
        }
      }
    }

    this.emitCloseOnce({ code, reason });
  }

  /** Perform the ACP `initialize` handshake with `protocolVersion: 1`. */
  async initialize(options: ACPInitializeOptions = {}): Promise<ACPInitializeResult> {
    if (this.state === "idle") {
      await this.connect();
    }
    const params = {
      protocolVersion: options.protocolVersion ?? ACP_PROTOCOL_VERSION,
      clientCapabilities: buildClientCapabilities(options.clientCapabilities ?? this.clientCapabilities),
      clientInfo: options.clientInfo ?? this.clientInfo,
    };
    const raw = await this.sendRequest("initialize", params, options.signal);
    if (!rpcObject(raw) || !Number.isInteger(raw.protocolVersion) || typeof raw.protocolVersion !== "number") {
      throw new ACPClientError("Invalid ACP initialize response", { code: JSONRPC_INTERNAL_ERROR });
    }
    const result: ACPInitializeResult = {
      protocolVersion: raw.protocolVersion,
      agentCapabilities: parseAgentCapabilities(raw.agentCapabilities),
      agentInfo: parseImplementationInfo(raw.agentInfo),
      authMethods: parseAuthMethods(raw.authMethods),
    };
    this.cachedProtocolVersion = result.protocolVersion;
    this.cachedAgentCapabilities = result.agentCapabilities;
    return result;
  }

  /** Authenticate the ACP connection using an advertised authentication method. */
  async authenticate(
    methodId: string,
    params: Record<string, unknown> = {},
    signal?: AbortSignal,
  ): Promise<ACPAuthenticateResult> {
    const raw = await this.sendRequest("authenticate", { ...params, methodId }, signal);
    if (!rpcObject(raw) || typeof raw.authenticated !== "boolean") {
      throw new ACPClientError("Invalid ACP authenticate response", { code: JSONRPC_INTERNAL_ERROR });
    }
    return { authenticated: raw.authenticated };
  }

  /** Query authentication status for the active ACP connection. */
  async authStatus(signal?: AbortSignal): Promise<ACPAuthStatusResult> {
    const raw = await this.sendRequest("auth/status", {}, signal);
    if (!rpcObject(raw) || typeof raw.authenticated !== "boolean") {
      throw new ACPClientError("Invalid ACP auth/status response", { code: JSONRPC_INTERNAL_ERROR });
    }
    return {
      authenticated: raw.authenticated,
      userId: optionalNullableString(raw.userId),
    };
  }

  /** Create a new ACP session rooted at `cwd`. */
  async newSession(cwdOrOptions: string | ACPNewSessionOptions): Promise<ACPSessionResult> {
    const opts: ACPNewSessionOptions = typeof cwdOrOptions === "string" ? { cwd: cwdOrOptions } : cwdOrOptions;
    const raw = await this.sendRequest(
      "session/new",
      {
        cwd: opts.cwd,
        mcpServers: opts.mcpServers ?? [],
      },
      opts.signal,
    );
    return this.parseSessionResult(raw, "session/new");
  }

  /** Load an existing ACP session and replay history updates to `options.onUpdate` in FIFO order. */
  async loadSession(sessionId: string, cwd: string, options: ACPLoadSessionOptions = {}): Promise<ACPSessionResult> {
    const unsubscribe = options.onUpdate ? this.addSessionUpdateHandler(sessionId, options.onUpdate) : null;
    try {
      const raw = await this.sendRequest(
        "session/load",
        {
          sessionId,
          cwd,
          mcpServers: options.mcpServers ?? [],
        },
        options.signal,
      );
      return this.parseSessionResult(raw, "session/load");
    } finally {
      unsubscribe?.();
    }
  }

  /** Reattach to an existing ACP session without history replay. */
  async resumeSession(sessionId: string, cwd: string, signal?: AbortSignal): Promise<ACPSessionResult> {
    const raw = await this.sendRequest("session/resume", { sessionId, cwd }, signal);
    return this.parseSessionResult(raw, "session/resume");
  }

  /** List stored sessions visible to the caller. */
  async listSessions(options: ACPListSessionsOptions = {}): Promise<ACPSessionListResult> {
    const params: Record<string, unknown> = { limit: options.limit ?? 50 };
    if (options.cwd !== undefined) {
      params.cwd = options.cwd;
    }
    if (options.cursor !== undefined) {
      params.cursor = options.cursor;
    }
    const raw = await this.sendRequest("session/list", params, options.signal);
    if (!rpcObject(raw) || !Array.isArray(raw.sessions)) {
      throw new ACPClientError("Invalid ACP session/list response", { code: JSONRPC_INTERNAL_ERROR });
    }
    const sessions: ACPSessionInfo[] = [];
    for (const item of raw.sessions) {
      if (rpcObject(item) && typeof item.sessionId === "string" && typeof item.cwd === "string") {
        const entry: ACPSessionInfo = { sessionId: item.sessionId, cwd: item.cwd };
        if (item.title !== undefined) {
          entry.title = optionalNullableString(item.title);
        }
        if (typeof item.updatedAt === "string") {
          entry.updatedAt = item.updatedAt;
        }
        sessions.push(entry);
      }
    }
    const result: ACPSessionListResult = { sessions };
    if (typeof raw.nextCursor === "string") {
      result.nextCursor = raw.nextCursor;
    }
    return result;
  }

  /** Fork an existing session into a new session ID. */
  async forkSession(
    sessionId: string,
    options: { cwd?: string; signal?: AbortSignal } = {},
  ): Promise<ACPSessionResult> {
    const params: Record<string, unknown> = { sessionId };
    if (options.cwd !== undefined) {
      params.cwd = options.cwd;
    }
    const raw = await this.sendRequest("session/fork", params, options.signal);
    return this.parseSessionResult(raw, "session/fork");
  }

  /** Close and delete a session on the ACP server. */
  async closeSession(sessionId: string, signal?: AbortSignal): Promise<Record<string, unknown>> {
    const raw = await this.sendRequest("session/close", { sessionId }, signal);
    return rpcObject(raw) ? raw : {};
  }

  /** Send a user prompt turn and stream `session/update` notifications until completion. */
  async prompt(
    sessionId: string,
    content: string | ACPContentBlock[],
    options: ACPPromptOptions = {},
  ): Promise<ACPPromptResult> {
    const blocks: ACPContentBlock[] = typeof content === "string" ? [{ type: "text", text: content }] : [...content];
    const unsubscribe = options.onUpdate ? this.addSessionUpdateHandler(sessionId, options.onUpdate) : null;
    try {
      const raw = await this.sendRequest(
        "session/prompt",
        {
          sessionId,
          prompt: blocks,
        },
        options.signal,
      );
      if (!rpcObject(raw) || !isStopReason(raw.stopReason)) {
        throw new ACPClientError("Invalid ACP session/prompt response", { code: JSONRPC_INTERNAL_ERROR });
      }
      const result: ACPPromptResult = { stopReason: raw.stopReason };
      const usage = parseUsage(raw.usage);
      if (usage !== undefined) {
        result.usage = usage;
      }
      return result;
    } finally {
      unsubscribe?.();
    }
  }

  /** Send a `session/cancel` JSON-RPC notification to abort an active turn. */
  async cancel(sessionId: string): Promise<void> {
    this.sendNotification("session/cancel", { sessionId });
  }

  /** Switch the active mode for a session. */
  async setMode(sessionId: string, modeId: string, signal?: AbortSignal): Promise<Record<string, unknown>> {
    const raw = await this.sendRequest("session/set_mode", { sessionId, modeId }, signal);
    return rpcObject(raw) ? raw : {};
  }

  /** Update a session configuration option. */
  async setConfigOption(
    sessionId: string,
    configId: string,
    value: string,
    signal?: AbortSignal,
  ): Promise<ACPSetConfigOptionResult> {
    const raw = await this.sendRequest("session/set_config_option", { sessionId, configId, value }, signal);
    if (!rpcObject(raw) || !Array.isArray(raw.configOptions)) {
      throw new ACPClientError("Invalid ACP session/set_config_option response", { code: JSONRPC_INTERNAL_ERROR });
    }
    return { configOptions: parseConfigOptions(raw.configOptions) ?? [] };
  }

  private async openSocket(): Promise<void> {
    let targetUrl = this.url;
    if (this.connectToken !== undefined) {
      const token = typeof this.connectToken === "function" ? await this.connectToken() : this.connectToken;
      if (this.state === "closed") {
        throw new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED });
      }
      if (token) {
        targetUrl = appendQueryParameter(targetUrl, this.connectTokenParam, token);
      }
    }

    const socket = this.createSocket(targetUrl);
    this.ws = socket;

    await new Promise<void>((resolve, reject) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (settled) {
          return;
        }
        settled = true;
        this.state = "closed";
        this.ws = null;
        this.detachSocketHandlers(socket);
        try {
          socket.close(1000, "Connection timeout");
        } catch {
          // Ignore close errors after connect timeout.
        }
        reject(new ACPClientError("ACP WebSocket connection timed out", { code: ACP_REQUEST_CANCELLED }));
      }, this.connectTimeoutMs);

      const finish = (err?: ACPClientError) => {
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(timer);
        if (err) {
          reject(err);
        } else {
          resolve();
        }
      };

      socket.onopen = () => {
        if (this.state === "closed" || this.ws !== socket) {
          finish(new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED }));
          return;
        }
        this.state = "open";
        finish();
      };

      socket.onmessage = (event) => {
        this.handleRawMessage(event.data);
      };

      socket.onerror = () => {
        const error = new ACPClientError("ACP WebSocket error", { code: ACP_REQUEST_CANCELLED });
        this.handleSocketFailure(socket, error);
        finish(error);
      };

      socket.onclose = (event) => {
        const closeCode = typeof event.code === "number" ? event.code : 1006;
        const closeReason = typeof event.reason === "string" ? event.reason : "";
        const suffix = closeReason ? `: ${closeReason}` : "";
        const error = new ACPClientError(`ACP WebSocket closed (code ${closeCode}${suffix})`, {
          code: ACP_REQUEST_CANCELLED,
        });
        this.handleSocketClose(socket, closeCode, closeReason, error);
        finish(error);
      };

      if (socket.readyState === WS_OPEN) {
        this.state = "open";
        finish();
      }
    });
  }

  private createSocket(targetUrl: string): ACPWebSocketLike {
    if (this.webSocketFactory) {
      return this.webSocketFactory(targetUrl, this.protocols);
    }
    if (typeof globalThis.WebSocket !== "function") {
      throw new ACPClientError("Global WebSocket constructor is unavailable", { code: JSONRPC_INTERNAL_ERROR });
    }
    return this.protocols !== undefined
      ? new globalThis.WebSocket(targetUrl, this.protocols)
      : new globalThis.WebSocket(targetUrl);
  }

  private handleSocketFailure(socket: ACPWebSocketLike, error: ACPClientError): void {
    if (this.ws !== socket && this.state === "closed") {
      return;
    }
    this.state = "closed";
    this.failAllPending(error);
  }

  private handleSocketClose(socket: ACPWebSocketLike, code: number, reason: string, error: ACPClientError): void {
    if (this.ws === socket) {
      this.ws = null;
    }
    this.detachSocketHandlers(socket);
    this.state = "closed";
    this.failAllPending(error);
    this.emitCloseOnce({ code, reason });
  }

  private detachSocketHandlers(socket: ACPWebSocketLike): void {
    socket.onopen = null;
    socket.onmessage = null;
    socket.onerror = null;
    socket.onclose = null;
  }

  private emitCloseOnce(event: { code: number; reason: string }): void {
    if (this.closeEventEmitted) {
      return;
    }
    this.closeEventEmitted = true;
    this.onCloseCallback?.(event);
  }

  private failAllPending(error: ACPClientError): void {
    for (const entry of this.pending.values()) {
      if (entry.timer !== null) {
        clearTimeout(entry.timer);
      }
      entry.cleanupAbort?.();
      entry.reject(error);
    }
    this.pending.clear();
  }

  private sendNotification(method: string, params: Record<string, unknown>): void {
    this.assertOpenForSend();
    this.sendFrame({ jsonrpc: "2.0", method, params });
  }

  private sendRequest(method: string, params: Record<string, unknown>, signal?: AbortSignal): Promise<unknown> {
    if (signal?.aborted) {
      return Promise.reject(new ACPClientError(`ACP request "${method}" aborted`, { code: ACP_REQUEST_CANCELLED }));
    }
    try {
      this.assertOpenForSend();
    } catch (error) {
      return Promise.reject(error);
    }

    this.nextId += 1;
    const id = this.nextId;
    const key = requestKey(id);

    return new Promise<unknown>((resolve, reject) => {
      const cleanup = () => {
        const pending = this.pending.get(key);
        if (!pending) {
          return;
        }
        this.pending.delete(key);
        if (pending.timer !== null) {
          clearTimeout(pending.timer);
        }
        pending.cleanupAbort?.();
      };

      const timer = setTimeout(() => {
        cleanup();
        reject(new ACPClientError(`ACP request "${method}" timed out`, { code: ACP_REQUEST_CANCELLED }));
      }, this.requestTimeoutMs);

      let cleanupAbort: (() => void) | undefined;
      if (signal) {
        const onAbort = () => {
          cleanup();
          reject(new ACPClientError(`ACP request "${method}" aborted`, { code: ACP_REQUEST_CANCELLED }));
        };
        signal.addEventListener("abort", onAbort, { once: true });
        cleanupAbort = () => {
          signal.removeEventListener("abort", onAbort);
        };
      }

      this.pending.set(key, { resolve, reject, timer, cleanupAbort });

      try {
        this.sendFrame({ jsonrpc: "2.0", id, method, params });
      } catch (error) {
        cleanup();
        reject(
          error instanceof ACPClientError
            ? error
            : new ACPClientError(error instanceof Error ? error.message : String(error), {
                code: ACP_REQUEST_CANCELLED,
              }),
        );
      }
    });
  }

  private assertOpenForSend(): void {
    if (this.state === "closed") {
      throw new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED });
    }
    if (this.state !== "open" || !this.ws || this.ws.readyState !== WS_OPEN) {
      throw new ACPClientError("ACP client is not connected", { code: ACP_REQUEST_CANCELLED });
    }
  }

  private sendFrame(payload: Record<string, unknown>): void {
    if (!this.ws || this.ws.readyState !== WS_OPEN) {
      throw new ACPClientError("ACP WebSocket is not open", { code: ACP_REQUEST_CANCELLED });
    }
    this.ws.send(JSON.stringify(payload));
  }

  private sendErrorReply(id: RequestId | null, code: number, message: string, data?: unknown): void {
    if (!this.ws || this.ws.readyState !== WS_OPEN || this.state === "closed") {
      return;
    }
    const errorObj: Record<string, unknown> = { code, message };
    if (data !== undefined) {
      errorObj.data = data;
    }
    try {
      this.sendFrame({ jsonrpc: "2.0", id, error: errorObj });
    } catch {
      // Transport closed while attempting to send error reply.
    }
  }

  private reportProtocolError(code: number, message: string, replyId: RequestId | null = null): void {
    this.sendErrorReply(replyId, code, message);
    this.onProtocolError?.(new ACPClientError(message, { code }));
  }

  private handleRawMessage(rawData: unknown): void {
    const text = decodeSocketPayload(rawData);
    if (text === null) {
      this.reportProtocolError(JSONRPC_PARSE_ERROR, "Unsupported non-text ACP frame");
      return;
    }
    const trimmed = text.trim();
    if (!trimmed) {
      return;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      this.reportProtocolError(JSONRPC_PARSE_ERROR, "Parse error");
      return;
    }

    if (Array.isArray(parsed)) {
      this.reportProtocolError(JSONRPC_INVALID_REQUEST, "JSON-RPC batch requests are not supported by ACP");
      return;
    }
    if (!rpcObject(parsed)) {
      this.reportProtocolError(JSONRPC_INVALID_REQUEST, "Invalid Request");
      return;
    }
    if (parsed.jsonrpc !== undefined && parsed.jsonrpc !== "2.0") {
      this.reportProtocolError(JSONRPC_INVALID_REQUEST, "Invalid Request: unsupported jsonrpc version");
      return;
    }

    if (!("method" in parsed) && ("result" in parsed || "error" in parsed)) {
      this.handleInboundResponse(parsed);
      return;
    }

    this.handleInboundCallOrNotification(parsed);
  }

  private handleInboundResponse(frame: Record<string, unknown>): void {
    const rawId = frame.id;
    if (!isValidRequestId(rawId)) {
      if ("error" in frame && frame.error !== undefined) {
        this.onProtocolError?.(extractRpcError(frame.error));
      } else {
        this.onProtocolError?.(
          new ACPClientError("Invalid response: id must be a string or integer", { code: JSONRPC_INVALID_REQUEST }),
        );
      }
      return;
    }

    const key = requestKey(rawId);
    const pending = this.pending.get(key);
    if (!pending) {
      return;
    }
    this.pending.delete(key);
    if (pending.timer !== null) {
      clearTimeout(pending.timer);
    }
    pending.cleanupAbort?.();

    const settle = () => {
      if ("error" in frame && frame.error !== null && frame.error !== undefined) {
        pending.reject(extractRpcError(frame.error));
      } else {
        pending.resolve(frame.result);
      }
    };

    if (this.pendingNotifications === 0) {
      settle();
    } else {
      void this.notificationQueue.then(settle);
    }
  }

  private handleInboundCallOrNotification(frame: Record<string, unknown>): void {
    const method = frame.method;
    const hasId = "id" in frame;
    const rawId = frame.id;

    if (hasId && !isValidRequestId(rawId)) {
      this.reportProtocolError(JSONRPC_INVALID_REQUEST, "Invalid Request: request id must be a string or integer");
      return;
    }

    const replyId: RequestId | null = hasId && isValidRequestId(rawId) ? rawId : null;

    if (typeof method !== "string" || method.length === 0) {
      this.reportProtocolError(JSONRPC_INVALID_REQUEST, "Invalid Request: missing method", replyId);
      return;
    }

    const rawParams = frame.params;
    let params: Record<string, unknown>;
    if (rawParams === undefined || rawParams === null) {
      params = {};
    } else if (rpcObject(rawParams)) {
      params = rawParams;
    } else {
      this.reportProtocolError(JSONRPC_INVALID_PARAMS, "Invalid params: expected JSON object", replyId);
      return;
    }

    if (replyId === null) {
      this.enqueueNotification(method, params);
      return;
    }

    void this.handleServerRequest(replyId, method, params);
  }

  private enqueueNotification(method: string, params: Record<string, unknown>): void {
    if (method !== "session/update") {
      return;
    }
    const sessionId = typeof params.sessionId === "string" ? params.sessionId : "";
    const update = parseSessionUpdate(params.update);
    if (!update) {
      return;
    }

    this.pendingNotifications += 1;
    this.notificationQueue = this.notificationQueue.then(async () => {
      try {
        await this.dispatchSessionUpdate(sessionId, update);
      } finally {
        this.pendingNotifications = Math.max(0, this.pendingNotifications - 1);
      }
    });
  }

  private async dispatchSessionUpdate(sessionId: string, update: ACPSessionUpdate): Promise<void> {
    const handlers: ACPUpdateHandler[] = [
      ...Array.from(this.globalUpdateHandlers),
      ...Array.from(this.sessionUpdateHandlers.get(sessionId) ?? []),
    ];
    for (const handler of handlers) {
      try {
        await handler(update, sessionId);
      } catch (error) {
        this.onProtocolError?.(
          error instanceof ACPClientError
            ? error
            : new ACPClientError(error instanceof Error ? error.message : String(error), {
                code: JSONRPC_INTERNAL_ERROR,
              }),
        );
      }
    }
  }

  private async handleServerRequest(id: RequestId, method: string, params: Record<string, unknown>): Promise<void> {
    if (method !== "session/request_permission") {
      this.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, `Unsupported client RPC method: ${method}`);
      return;
    }

    const request = parsePermissionRequest(params);
    if (!request) {
      this.sendErrorReply(id, JSONRPC_INVALID_PARAMS, "Invalid session/request_permission params");
      return;
    }

    let outcome: ACPPermissionOutcome = { outcome: "cancelled" };
    if (this.permissionHandler) {
      try {
        const result = await this.permissionHandler(request);
        outcome = normalizePermissionOutcome(result);
      } catch {
        outcome = { outcome: "cancelled" };
      }
    }

    if (this.state === "closed" || !this.ws || this.ws.readyState !== WS_OPEN) {
      return;
    }

    const wireOutcome: Record<string, unknown> = { outcome: outcome.outcome };
    if (outcome.outcome === "selected" && outcome.optionId) {
      wireOutcome.optionId = outcome.optionId;
    }

    try {
      this.sendFrame({
        jsonrpc: "2.0",
        id,
        result: { outcome: wireOutcome },
      });
    } catch {
      // Socket closed while sending permission response.
    }
  }

  private addSessionUpdateHandler(sessionId: string, handler: ACPUpdateHandler): () => void {
    let handlers = this.sessionUpdateHandlers.get(sessionId);
    if (!handlers) {
      handlers = new Set();
      this.sessionUpdateHandlers.set(sessionId, handlers);
    }
    handlers.add(handler);
    return () => {
      const current = this.sessionUpdateHandlers.get(sessionId);
      if (!current) {
        return;
      }
      current.delete(handler);
      if (current.size === 0) {
        this.sessionUpdateHandlers.delete(sessionId);
      }
    };
  }

  private parseSessionResult(raw: unknown, method: string): ACPSessionResult {
    if (!rpcObject(raw) || typeof raw.sessionId !== "string" || !raw.sessionId) {
      throw new ACPClientError(`Invalid ACP ${method} response`, { code: JSONRPC_INTERNAL_ERROR });
    }
    const result: ACPSessionResult = { sessionId: raw.sessionId };
    const modes = parseSessionModes(raw.modes);
    if (modes !== undefined) {
      result.modes = modes;
    }
    const configOptions = parseConfigOptions(raw.configOptions);
    if (configOptions !== undefined) {
      result.configOptions = configOptions;
    }
    return result;
  }
}
