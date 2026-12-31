import { forwardAbort, raceWithAbort } from "../internal/abort";
import { isPlainObject } from "../internal/http";
import { extractJsonRpcErrorObject } from "../internal/jsonrpc";
import { UTF8_DECODER } from "../internal/text";
import {
  isHttpProtocol,
  LOOPBACK_HOSTS,
  normalizeOrigin,
  resolveCurrentLocationOrigin,
  toWebSocketProtocol,
} from "../internal/url";
import {
  ACP_REQUEST_CANCELLED,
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
  type PendingRequest,
  type RequestId,
} from "./types";

const setOf = (words: string): ReadonlySet<string> => new Set(words.split(" "));
const isIn =
  <T extends string>(set: ReadonlySet<string>) =>
  (value: unknown): value is T =>
    typeof value === "string" && set.has(value);
const isStr = (value: unknown): value is string => typeof value === "string";

const RESERVED_CONNECT_TOKEN_PARAMS = setOf("access_token authorization bearer jwt token");
const VALID_STOP_REASONS = setOf("end_turn max_tokens max_turn_requests refusal cancelled");
const VALID_SESSION_UPDATE_KINDS = setOf(
  "agent_message_chunk user_message_chunk agent_thought_chunk tool_call tool_call_update plan available_commands_update current_mode_update config_option_update session_info_update",
);
const VALID_PERMISSION_OPTION_KINDS = setOf("allow_once allow_always reject_once reject_always");
const VALID_TOOL_CALL_STATUSES = setOf("pending in_progress completed failed");
const VALID_PLAN_STATUSES = setOf("pending in_progress completed");
const VALID_PLAN_PRIORITIES = setOf("high medium low");
const VALID_CONTENT_TYPES = setOf("text image audio resource_link resource");
const VALID_TOOL_CONTENT_TYPES = setOf("content diff terminal");

export function requestKey(id: RequestId): string {
  return `${typeof id}:${String(id)}`;
}

export function isValidRequestId(value: unknown): value is RequestId {
  return isStr(value) || (typeof value === "number" && Number.isInteger(value));
}

export const isStopReason = isIn<ACPStopReason>(VALID_STOP_REASONS);
const isSessionUpdateKind = isIn<ACPSessionUpdateKind>(VALID_SESSION_UPDATE_KINDS);
const isPermissionOptionKind = isIn<ACPPermissionOptionKind>(VALID_PERMISSION_OPTION_KINDS);
const isToolCallStatus = isIn<NonNullable<ACPSessionUpdate["status"]>>(VALID_TOOL_CALL_STATUSES);
const isPlanStatus = isIn<NonNullable<ACPPlanEntry["status"]>>(VALID_PLAN_STATUSES);
const isPlanPriority = isIn<NonNullable<ACPPlanEntry["priority"]>>(VALID_PLAN_PRIORITIES);
const isContentBlockType = isIn<ACPContentBlock["type"]>(VALID_CONTENT_TYPES);
const isToolCallContentType = isIn<ACPToolCallContent["type"]>(VALID_TOOL_CONTENT_TYPES);

const optionalString = (value: unknown): string | undefined => (isStr(value) ? value : undefined);
export const optionalNullableString = (value: unknown): string | null | undefined =>
  isStr(value) || value === null ? value : undefined;
const optionalBool = (value: unknown): boolean | undefined => (typeof value === "boolean" ? value : undefined);
const optionalInt = (value: unknown): number | undefined =>
  typeof value === "number" && Number.isInteger(value) ? value : undefined;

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

function parseTargetSocketUrl(rawUrl: string): URL {
  const base = globalThis.location?.href;
  const parsed = base ? new URL(rawUrl, base) : new URL(rawUrl);
  parsed.protocol = toWebSocketProtocol(parsed.protocol);
  return parsed;
}

export function isHttpCapableTarget(rawUrl: string): boolean {
  const trimmed = rawUrl.trim();
  if (!trimmed) return false;
  const lower = trimmed.toLowerCase();
  if (lower.startsWith("http://") || lower.startsWith("https://")) return true;
  if (lower.startsWith("ws://") || lower.startsWith("wss://")) return false;
  const base = globalThis.location?.href;
  if (base) {
    try {
      return isHttpProtocol(new URL(trimmed, base).protocol);
    } catch {
      return false;
    }
  }
  return trimmed.startsWith("/");
}

export function raceConnectWithAbort(
  connectPromise: Promise<void>,
  signal: AbortSignal,
  transport: "websocket" | "http",
): Promise<void> {
  const message = transport === "http" ? "ACP HTTP connection aborted" : "ACP WebSocket connection aborted";
  if (signal.aborted) {
    return Promise.reject(new ACPClientError(message, { code: ACP_REQUEST_CANCELLED }));
  }
  return raceWithAbort(connectPromise, signal).catch((error: unknown) => {
    if (signal.aborted) {
      throw new ACPClientError(message, { code: ACP_REQUEST_CANCELLED });
    }
    throw error;
  });
}

export function toAcpError(error: unknown, code: number = JSONRPC_INTERNAL_ERROR): ACPClientError {
  return error instanceof ACPClientError
    ? error
    : new ACPClientError(error instanceof Error ? error.message : String(error), { code });
}

export function startAbortScope(
  timeoutMs: number,
  options?: {
    readonly signal?: AbortSignal;
    readonly onTimeout?: () => void;
    readonly onAbort?: () => void;
  },
): { readonly signal: AbortSignal; readonly abort: () => void; readonly cleanup: () => void } {
  const controller = new AbortController();
  let timedOut = false;
  let cleaned = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const onLocalAbort = (): void => {
    if (!cleaned && !timedOut) {
      options?.onAbort?.();
    }
  };
  if (options?.onAbort) {
    controller.signal.addEventListener("abort", onLocalAbort, { once: true });
  }
  const detachExternal = options?.signal ? forwardAbort(options.signal, controller) : undefined;
  if (!cleaned && !controller.signal.aborted) {
    timer = setTimeout(() => {
      if (cleaned) return;
      timedOut = true;
      controller.abort();
      options?.onTimeout?.();
    }, timeoutMs);
  }
  return {
    signal: controller.signal,
    abort: () => controller.abort(),
    cleanup: () => {
      if (cleaned) return;
      cleaned = true;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      detachExternal?.();
      if (options?.onAbort) {
        controller.signal.removeEventListener("abort", onLocalAbort);
      }
    },
  };
}

export function registerPendingRequest(
  method: string,
  timeoutMs: number,
  setPending: (entry: PendingRequest) => void,
  takePending: () => PendingRequest | undefined,
  dispatch: (signal: AbortSignal) => void,
  options: { readonly signal?: AbortSignal; readonly onAbortNotify?: () => void } = {},
): Promise<unknown> {
  return new Promise<unknown>((resolve, reject) => {
    if (options.signal?.aborted) {
      options.onAbortNotify?.();
      reject(new ACPClientError(`ACP request "${method}" aborted`, { code: ACP_REQUEST_CANCELLED }));
      return;
    }
    const scope = startAbortScope(timeoutMs, {
      signal: options.signal,
      onTimeout: () => {
        takePending();
        reject(new ACPClientError(`ACP request "${method}" timed out`, { code: ACP_REQUEST_CANCELLED }));
      },
      onAbort: () => {
        takePending();
        options.onAbortNotify?.();
        reject(new ACPClientError(`ACP request "${method}" aborted`, { code: ACP_REQUEST_CANCELLED }));
      },
    });

    setPending({
      resolve,
      reject,
      cleanupAbort: scope.cleanup,
      abort: scope.abort,
    });

    try {
      dispatch(scope.signal);
    } catch (error) {
      takePending();
      reject(toAcpError(error, ACP_REQUEST_CANCELLED));
    }
  });
}

export function settlePendingFrame(pending: PendingRequest | undefined, frame: Record<string, unknown>): void {
  if (!pending) return;
  if ("error" in frame && frame.error !== null && frame.error !== undefined) {
    pending.reject(extractRpcError(frame.error));
  } else {
    pending.resolve(frame.result);
  }
}

export { rewriteUrlProtocol } from "../internal/url";

export function normalizeAllowedOrigins(origins: readonly string[]): ReadonlySet<string> {
  return new Set(origins.map((entry) => normalizeHttpOrigin(entry)));
}

function normalizeHttpOrigin(origin: string): string {
  const normalized = normalizeOrigin(origin, { allowPath: true, allowWebSocket: true, allowCredentials: true });
  if (normalized === null) {
    throw new TypeError(`Invalid origin: ${origin}`);
  }
  return normalized;
}

function resolveAcpLocationOrigin(): string | null {
  const loc = typeof globalThis.location === "object" ? globalThis.location : null;
  if (!loc) {
    return null;
  }
  const hasOrigin = typeof loc.origin === "string" && loc.origin !== "" && loc.origin !== "null";
  const hasHref = typeof loc.href === "string" && loc.href !== "";
  if (!hasOrigin && !hasHref) {
    throw new TypeError("ACP connectToken requires a valid same-origin location or explicit allowedOrigins");
  }
  const resolved = resolveCurrentLocationOrigin({ allowPath: true, allowWebSocket: true, allowCredentials: true });
  if (resolved === null) {
    throw new TypeError(`Invalid origin: ${hasOrigin ? loc.origin : loc.href}`);
  }
  return resolved;
}

export function validateConnectTokenTarget(
  rawUrl: string,
  options: {
    allowedOrigins?: readonly string[];
    normalizedAllowedOrigins?: ReadonlySet<string>;
    allowInsecureLoopback?: boolean;
  } = {},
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
  if (options.normalizedAllowedOrigins !== undefined || options.allowedOrigins !== undefined) {
    const allowed = options.normalizedAllowedOrigins ?? normalizeAllowedOrigins(options.allowedOrigins ?? []);
    if (!allowed.has(targetOrigin)) {
      throw new TypeError(`ACP connectToken origin "${targetOrigin}" is not allowed`);
    }
  } else {
    const sameOrigin = resolveAcpLocationOrigin();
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

export function decodeSocketPayload(data: unknown): string | null {
  if (isStr(data)) return data;
  if (!(data instanceof ArrayBuffer) && !ArrayBuffer.isView(data)) return null;
  return UTF8_DECODER.decode(data);
}

function mapObjects<T>(raw: unknown, map: (item: Record<string, unknown>) => T | null): T[] | undefined {
  if (!Array.isArray(raw)) return undefined;
  const out: T[] = [];
  for (const item of raw) {
    if (!isPlainObject(item)) continue;
    const mapped = map(item);
    if (mapped !== null) out.push(mapped);
  }
  return out;
}

const parseIdNameItem = (
  item: Record<string, unknown>,
): { id: string; name: string; description?: string | null } | null =>
  isStr(item.id) && isStr(item.name)
    ? { id: item.id, name: item.name, description: optionalNullableString(item.description) }
    : null;

export function parseImplementationInfo(raw: unknown): ACPImplementationInfo | undefined {
  if (!isPlainObject(raw) || typeof raw.name !== "string") {
    return undefined;
  }
  return {
    name: raw.name,
    version: optionalString(raw.version),
    title: optionalNullableString(raw.title),
  };
}

export function parseAgentCapabilities(raw: unknown): ACPAgentCapabilities {
  if (!isPlainObject(raw)) {
    return {};
  }
  const caps: ACPAgentCapabilities = {};
  if (typeof raw.loadSession === "boolean") {
    caps.loadSession = raw.loadSession;
  }
  if (isPlainObject(raw.promptCapabilities)) {
    caps.promptCapabilities = {
      image: optionalBool(raw.promptCapabilities.image),
      audio: optionalBool(raw.promptCapabilities.audio),
      embeddedContext: optionalBool(raw.promptCapabilities.embeddedContext),
    };
  }
  if (isPlainObject(raw.mcpCapabilities)) {
    caps.mcpCapabilities = {
      http: optionalBool(raw.mcpCapabilities.http),
      sse: optionalBool(raw.mcpCapabilities.sse),
      stdio: optionalBool(raw.mcpCapabilities.stdio),
    };
  }
  if (isPlainObject(raw.sessionCapabilities)) {
    caps.sessionCapabilities = {
      list: isPlainObject(raw.sessionCapabilities.list) ? raw.sessionCapabilities.list : null,
      fork: isPlainObject(raw.sessionCapabilities.fork) ? raw.sessionCapabilities.fork : null,
      resume: isPlainObject(raw.sessionCapabilities.resume) ? raw.sessionCapabilities.resume : null,
      close: isPlainObject(raw.sessionCapabilities.close) ? raw.sessionCapabilities.close : null,
    };
  }
  return caps;
}

export function parseAuthMethods(raw: unknown): ACPAuthMethod[] | undefined {
  return mapObjects(raw, parseIdNameItem);
}

export function parseConfigOptions(raw: unknown): ACPConfigOption[] | undefined {
  return mapObjects(raw, (item) => {
    if (!isStr(item.id) || !isStr(item.name) || item.type !== "select" || !isStr(item.currentValue)) return null;
    const values =
      mapObjects<ACPConfigOptionValue>(item.options, (opt) =>
        isStr(opt.value) && isStr(opt.name)
          ? { value: opt.value, name: opt.name, description: optionalNullableString(opt.description) }
          : null,
      ) ?? [];
    return {
      id: item.id,
      name: item.name,
      type: "select",
      currentValue: item.currentValue,
      category: optionalNullableString(item.category),
      description: optionalNullableString(item.description),
      options: values,
    };
  });
}

export function parseSessionModes(raw: unknown): ACPSessionModesState | undefined {
  if (!isPlainObject(raw) || !isStr(raw.currentModeId) || !Array.isArray(raw.availableModes)) return undefined;
  return {
    currentModeId: raw.currentModeId,
    availableModes: mapObjects<ACPSessionMode>(raw.availableModes, parseIdNameItem) ?? [],
  };
}

function parseContentBlock(raw: unknown): ACPContentBlock | null {
  if (!isPlainObject(raw) || !isContentBlockType(raw.type)) {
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
    resource: isPlainObject(raw.resource) ? raw.resource : undefined,
  };
}

const parseToolCallContents = (raw: unknown): ACPToolCallContent[] | null =>
  mapObjects(raw, (entry) =>
    isToolCallContentType(entry.type)
      ? {
          type: entry.type,
          content: parseContentBlock(entry.content),
          path: optionalNullableString(entry.path),
          oldText: optionalNullableString(entry.oldText),
          newText: optionalNullableString(entry.newText),
          terminalId: optionalNullableString(entry.terminalId),
        }
      : null,
  ) ?? null;

const parsePlanEntries = (raw: unknown): ACPPlanEntry[] | undefined =>
  mapObjects(raw, (item) =>
    isStr(item.content)
      ? {
          content: item.content,
          status: isPlanStatus(item.status) ? item.status : undefined,
          priority: isPlanPriority(item.priority) ? item.priority : undefined,
        }
      : null,
  );

const parseLocations = (raw: unknown): ACPToolCallLocation[] | undefined =>
  mapObjects(raw, (item) =>
    isStr(item.path)
      ? { path: item.path, line: optionalInt(item.line) ?? (item.line === null ? null : undefined) }
      : null,
  );

const parseAvailableCommands = (raw: unknown): ACPAvailableCommand[] | undefined =>
  mapObjects(raw, (item) =>
    isStr(item.name) && isStr(item.description)
      ? { name: item.name, description: item.description, input_hint: optionalNullableString(item.input_hint) }
      : null,
  );

export function parseSessionUpdate(raw: unknown): ACPSessionUpdate | null {
  if (!isPlainObject(raw) || !isSessionUpdateKind(raw.sessionUpdate)) {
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
  if (isPlainObject(raw.rawInput) || raw.rawInput === null) update.rawInput = raw.rawInput;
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
  if (!isPlainObject(raw)) {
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
  if (!isPlainObject(params.toolCall) || !Array.isArray(params.options)) {
    return null;
  }
  const options: ACPPermissionOption[] = [];
  for (const item of params.options) {
    if (
      !isPlainObject(item) ||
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
  if (!isPlainObject(raw)) {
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
  if (!isPlainObject(rawError)) {
    return new ACPClientError(String(rawError), { code: JSONRPC_INTERNAL_ERROR });
  }
  return new ACPClientError(optionalString(rawError.message) || "ACP error", {
    code: optionalInt(rawError.code) ?? JSONRPC_INTERNAL_ERROR,
    data: rawError.data,
  });
}
