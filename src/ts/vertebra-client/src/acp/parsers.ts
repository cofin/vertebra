import { extractJsonRpcErrorObject, rpcObject } from "../agent/json";
import {
  type ACPAgentCapabilities,
  type ACPAuthMethod,
  type ACPAvailableCommand,
  type ACPClientCapabilities,
  ACPClientError,
  type ACPConfigOption,
  type ACPConfigOptionValue,
  type ACPContentBlock,
  type ACPFilesystemHandler,
  type ACPImplementationInfo,
  type ACPPermissionOption,
  type ACPPermissionOptionKind,
  type ACPPermissionOutcome,
  type ACPPermissionRequest,
  type ACPPlanEntry,
  type ACPSessionMode,
  type ACPSessionModesState,
  type ACPSessionUpdate,
  type ACPSessionUpdateKind,
  type ACPStopReason,
  type ACPTerminalHandler,
  type ACPToolCallContent,
  type ACPToolCallLocation,
  type ACPUsage,
  JSONRPC_INTERNAL_ERROR,
  type RequestId,
} from "./types";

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

export function requestKey(id: RequestId): string {
  return `${typeof id}:${String(id)}`;
}

export function isValidRequestId(value: unknown): value is RequestId {
  return typeof value === "string" || (typeof value === "number" && Number.isInteger(value));
}

export function isStopReason(value: unknown): value is ACPStopReason {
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

export function optionalNullableString(value: unknown): string | null | undefined {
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

export function validatePositiveFinite(value: number, name: string): number {
  if (!Number.isFinite(value) || value <= 0) {
    throw new TypeError(`${name} must be a finite positive number`);
  }
  return value;
}

export function validateConnectTokenParam(param: string): string {
  if (!param || param !== param.trim() || !/^[\x21-\x7E]+$/.test(param) || /[&#=;]/.test(param)) {
    throw new TypeError("connectTokenParam must be a non-empty safe ASCII query parameter name");
  }
  if (RESERVED_CONNECT_TOKEN_PARAMS.has(param.toLowerCase())) {
    throw new TypeError(`connectTokenParam cannot use reserved credential name: ${param}`);
  }
  return param;
}

const LOOPBACK_HOSTS: ReadonlySet<string> = new Set(["localhost", "127.0.0.1", "[::1]"]);

function parseTargetSocketUrl(rawUrl: string): URL {
  const base = globalThis.location?.href;
  const parsed = base ? new URL(rawUrl, base) : new URL(rawUrl);
  if (parsed.protocol === "http:") {
    parsed.protocol = "ws:";
  } else if (parsed.protocol === "https:") {
    parsed.protocol = "wss:";
  }
  return parsed;
}

function normalizeHttpOrigin(origin: string): string {
  const parsed = new URL(origin);
  if (parsed.protocol === "ws:") {
    return `http://${parsed.host}`;
  }
  if (parsed.protocol === "wss:") {
    return `https://${parsed.host}`;
  }
  if ((parsed.protocol === "http:" || parsed.protocol === "https:") && parsed.host) {
    return `${parsed.protocol}//${parsed.host}`;
  }
  throw new TypeError(`Invalid origin: ${origin}`);
}

function resolveCurrentLocationOrigin(): string | null {
  const loc = globalThis.location;
  if (!loc) {
    return null;
  }
  if (typeof loc.origin === "string" && loc.origin !== "" && loc.origin !== "null") {
    return normalizeHttpOrigin(loc.origin);
  }
  if (typeof loc.href === "string" && loc.href !== "") {
    return normalizeHttpOrigin(loc.href);
  }
  throw new TypeError("ACP connectToken requires a valid same-origin location or explicit allowedOrigins");
}

export function validateConnectTokenTarget(
  rawUrl: string,
  options: { allowedOrigins?: readonly string[]; allowInsecureLoopback?: boolean } = {},
): string {
  const parsed = parseTargetSocketUrl(rawUrl);
  if (parsed.username || parsed.password) {
    throw new TypeError("ACP connectToken URL must not contain embedded credentials");
  }
  const loopback = LOOPBACK_HOSTS.has(parsed.hostname.toLowerCase());
  const protocolAllowed =
    parsed.protocol === "wss:" || (parsed.protocol === "ws:" && loopback && options.allowInsecureLoopback === true);
  if (!protocolAllowed || !parsed.host) {
    throw new TypeError("ACP connectToken requires wss:// (or ws:// on loopback with allowInsecureLoopback)");
  }

  const targetOrigin = `${parsed.protocol === "wss:" ? "https:" : "http:"}//${parsed.host}`;
  if (options.allowedOrigins !== undefined) {
    const allowed = new Set(options.allowedOrigins.map((entry) => normalizeHttpOrigin(entry)));
    if (!allowed.has(targetOrigin)) {
      throw new TypeError(`ACP connectToken origin "${targetOrigin}" is not allowed`);
    }
  } else {
    const sameOrigin = resolveCurrentLocationOrigin();
    if (sameOrigin !== null && targetOrigin !== sameOrigin) {
      throw new TypeError(`ACP connectToken origin "${targetOrigin}" does not match same-origin "${sameOrigin}"`);
    }
  }

  return parsed.toString();
}

export function appendQueryParameter(rawUrl: string, param: string, value: string): string {
  const parsed = parseTargetSocketUrl(rawUrl);
  parsed.searchParams.set(param, value);
  return parsed.toString();
}

let cachedTextDecoder: TextDecoder | undefined;

export function decodeSocketPayload(data: unknown): string | null {
  if (typeof data === "string") return data;
  if (!(data instanceof ArrayBuffer) && !ArrayBuffer.isView(data)) return null;
  cachedTextDecoder ??= new TextDecoder();
  return cachedTextDecoder.decode(data);
}

export function parseImplementationInfo(raw: unknown): ACPImplementationInfo | undefined {
  if (!rpcObject(raw) || typeof raw.name !== "string") {
    return undefined;
  }
  return {
    name: raw.name,
    version: optionalString(raw.version),
    title: optionalNullableString(raw.title),
  };
}

export function parseAgentCapabilities(raw: unknown): ACPAgentCapabilities {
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

export function parseAuthMethods(raw: unknown): ACPAuthMethod[] | undefined {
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

export function parseConfigOptions(raw: unknown): ACPConfigOption[] | undefined {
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

export function parseSessionModes(raw: unknown): ACPSessionModesState | undefined {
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

export function parseSessionUpdate(raw: unknown): ACPSessionUpdate | null {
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

export function parseUsage(raw: unknown): ACPUsage | undefined {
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

export function parsePermissionRequest(params: Record<string, unknown>): ACPPermissionRequest | null {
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

export function normalizePermissionOutcome(raw: unknown): ACPPermissionOutcome {
  if (!rpcObject(raw)) {
    return { outcome: "cancelled" };
  }
  if (raw.outcome === "selected" && typeof raw.optionId === "string" && raw.optionId.length > 0) {
    return { outcome: "selected", optionId: raw.optionId };
  }
  return { outcome: "cancelled" };
}

export function buildClientCapabilities(
  capabilities?: ACPClientCapabilities,
  handlers?: {
    filesystemHandler?: ACPFilesystemHandler;
    terminalHandler?: ACPTerminalHandler;
  },
): Record<string, unknown> {
  const hasReadTextFile = typeof handlers?.filesystemHandler?.readTextFile === "function";
  const hasWriteTextFile = typeof handlers?.filesystemHandler?.writeTextFile === "function";
  const hasTerminal =
    typeof handlers?.terminalHandler?.create === "function" &&
    typeof handlers?.terminalHandler?.output === "function" &&
    typeof handlers?.terminalHandler?.waitForExit === "function" &&
    typeof handlers?.terminalHandler?.kill === "function" &&
    typeof handlers?.terminalHandler?.release === "function";
  const payload: Record<string, unknown> = {
    fs: {
      readTextFile: hasReadTextFile && capabilities?.fs?.readTextFile !== false,
      writeTextFile: hasWriteTextFile && capabilities?.fs?.writeTextFile !== false,
    },
    terminal: hasTerminal && capabilities?.terminal !== false,
  };
  if (capabilities?._meta !== undefined && capabilities._meta !== null) {
    payload._meta = capabilities._meta;
  }
  return payload;
}

export function extractRpcError(rawError: unknown): ACPClientError {
  const parsed = extractJsonRpcErrorObject(rawError);
  if (parsed) {
    return new ACPClientError(parsed.message || "ACP error", { code: parsed.code, data: parsed.data });
  }
  if (!rpcObject(rawError)) {
    return new ACPClientError(String(rawError), { code: JSONRPC_INTERNAL_ERROR });
  }
  return new ACPClientError(optionalString(rawError.message) || "ACP error", {
    code: optionalInt(rawError.code) ?? JSONRPC_INTERNAL_ERROR,
    data: rawError.data,
  });
}
