import { name as sdkName, version as sdkVersion } from "../../package.json";
import { readSseEvents } from "../internal/sse_events";
import { LiveStateClient, type StateDeltaMessage } from "../live/index";
import { TraceContext } from "../telemetry";

export const MCP_PROTOCOL_VERSION = "2026-07-28";
const MCP_SESSION_VERSIONS = ["2025-11-25", "2025-06-18", "2025-03-26"];
const MCP_ACCEPT = "application/json, text/event-stream";
const MCP_VERSION_META = "io.modelcontextprotocol/protocolVersion";
const MCP_CAPABILITIES_META = "io.modelcontextprotocol/clientCapabilities";
const MCP_CLIENT_META = "io.modelcontextprotocol/clientInfo";
const MCP_TASKS = "io.modelcontextprotocol/tasks";
const MCP_SKILLS = "io.modelcontextprotocol/skills";
const MCP_STATELESS_ERRORS = new Set([-32020, -32021, -32022]);
const MCP_INPUT_METHODS = new Set(["tools/call", "prompts/get", "resources/read"]);
const MCP_RESERVED_HEADERS = new Set(["mcp-session-id", "mcp-protocol-version", "mcp-method", "mcp-name"]);
const MCP_INPUT_CAPABILITIES = {
  "roots/list": "roots",
  "sampling/createMessage": "sampling",
  "elicitation/create": "elicitation",
} as const;
const MCP_NAMES = new Map([
  ["tools/call", "name"],
  ["prompts/get", "name"],
  ["resources/read", "uri"],
  ["tasks/get", "taskId"],
  ["tasks/update", "taskId"],
  ["tasks/cancel", "taskId"],
]);
const MCP_SESSION_NAMES = new Map([
  ...MCP_NAMES,
  ["skills/get", "name"],
  ["resources/subscribe", "uri"],
  ["resources/unsubscribe", "uri"],
]);
const MCP_CLIENT_INFO = { name: sdkName, version: sdkVersion };

type JsonObject = Record<string, unknown>;
type McpMode = "stateless" | "session" | "auto";
type McpInputMethod = keyof typeof MCP_INPUT_CAPABILITIES;
type McpCallback = (value: JsonObject) => void | Promise<void>;
export type McpInputHandler = (params: JsonObject, signal?: AbortSignal) => JsonObject | Promise<JsonObject>;

export class McpClientError extends Error {
  readonly code?: number;
  readonly status?: number;
  readonly data?: unknown;

  constructor(message: string, options: { code?: number; status?: number; data?: unknown } = {}) {
    super(message);
    this.name = "McpClientError";
    this.code = options.code;
    this.status = options.status;
    this.data = options.data;
  }
}

export class McpInputPending extends McpClientError {
  readonly result: JsonObject;

  constructor(result: JsonObject) {
    super("MCP operation requires client input");
    this.result = result;
  }
}

/** Encode a routing header using the MCP 2026-07-28 UTF-8 Base64 sentinel when needed. */
export function encodeMcpHeaderValue(value: string): string {
  if (/^[\x20-\x7E\t]*$/.test(value) && value === value.trim() && !value.startsWith("=?base64?")) {
    return value;
  }
  const bytes = new TextEncoder().encode(value);
  const binary = Array.from(bytes, (byte) => String.fromCodePoint(byte)).join("");
  const encoded = typeof btoa === "function" ? btoa(binary) : Buffer.from(bytes).toString("base64");
  return `=?base64?${encoded}?=`;
}

type ParameterHeader = { name: string; path: string[]; type: "boolean" | "integer" | "string" };

const MCP_SCHEMA_CHILDREN = [
  "items",
  "prefixItems",
  "contains",
  "additionalProperties",
  "unevaluatedProperties",
  "unevaluatedItems",
  "propertyNames",
  "patternProperties",
  "$defs",
  "definitions",
  "dependentSchemas",
  "allOf",
  "anyOf",
  "oneOf",
  "not",
  "if",
  "then",
  "else",
];

const MCP_SCHEMA_MAP_CHILDREN = new Set(["patternProperties", "$defs", "definitions", "dependentSchemas"]);
const MCP_HEADER_NAME_PATTERN = /^[!#$%&'*+\-.^_~0-9A-Za-z\x60|]+$/;

function parseMcpHeaderAnnotation(
  node: JsonObject,
  path: string[],
  reachable: boolean,
  seen: Set<string>,
): ParameterHeader | undefined {
  if (!("x-mcp-header" in node)) return undefined;
  const name = node["x-mcp-header"];
  const type = node.type;
  const validType = type === "boolean" || type === "integer" || type === "string";
  if (
    !reachable ||
    !path.length ||
    "$ref" in node ||
    typeof name !== "string" ||
    !MCP_HEADER_NAME_PATTERN.test(name) ||
    seen.has(name.toLowerCase()) ||
    !validType
  ) {
    throw new McpClientError("Invalid x-mcp-header annotation");
  }
  seen.add(name.toLowerCase());
  return { name: `Mcp-Param-${name}`, path, type };
}

function mcpSchemaChildDefinitions(node: JsonObject, key: string): unknown[] {
  const child = node[key];
  if (Array.isArray(child)) return child;
  if (rpcObject(child) && MCP_SCHEMA_MAP_CHILDREN.has(key)) return Object.values(child);
  return [child];
}

function mcpParameterHeaders(schema: JsonObject): ParameterHeader[] {
  const result: ParameterHeader[] = [];
  const seen = new Set<string>();
  function visit(node: JsonObject, path: string[], reachable: boolean): void {
    const header = parseMcpHeaderAnnotation(node, path, reachable, seen);
    if (header) result.push(header);
    if (rpcObject(node.properties)) {
      const childReachable = reachable && !("$ref" in node);
      for (const [key, child] of Object.entries(node.properties)) {
        if (rpcObject(child)) visit(child, [...path, key], childReachable);
      }
    }
    for (const key of MCP_SCHEMA_CHILDREN) {
      for (const definition of mcpSchemaChildDefinitions(node, key)) {
        if (rpcObject(definition)) visit(definition, path, false);
      }
    }
  }
  visit(schema, [], true);
  return result;
}

function setMcpParameterHeaders(headers: Headers, declarations: ParameterHeader[], args: unknown): void {
  for (const { name, path, type } of declarations) {
    let value = args;
    for (const part of path) value = rpcObject(value) && Object.hasOwn(value, part) ? value[part] : undefined;
    if (value === undefined || value === null) continue;
    if (type === "integer" ? !Number.isSafeInteger(value) : typeof value !== type) {
      throw new McpClientError(`Invalid body parameter for ${name}`);
    }
    headers.set(name, encodeMcpHeaderValue(String(value)));
  }
}

function mcpEnvelope(frame: unknown, status: number, id?: string | number): JsonObject {
  if (!rpcObject(frame) || frame.jsonrpc !== "2.0") {
    throw new McpClientError("Invalid MCP JSON-RPC envelope", { status });
  }
  if ("error" in frame) {
    const error = frame.error;
    if (
      !rpcObject(error) ||
      typeof error.code !== "number" ||
      !Number.isInteger(error.code) ||
      typeof error.message !== "string" ||
      (id !== undefined && frame.id != null && frame.id !== id) ||
      "result" in frame
    ) {
      throw new McpClientError("Invalid MCP JSON-RPC error", { status });
    }
    throw new McpClientError(error.message, { code: error.code, status, data: error.data });
  }
  if (status < 200 || status >= 300) throw new McpClientError(`MCP HTTP error ${status}`, { status });
  if ((id !== undefined && frame.id !== id) || !rpcObject(frame.result)) {
    throw new McpClientError("Invalid MCP JSON-RPC response", { status });
  }
  return frame.result;
}

/** Read one JSON-RPC response and close its request-scoped SSE stream. */
export async function parseMcpJsonRpcResponse(
  response: Response,
  options: { id?: string | number; sessionMode?: boolean; onNotification?: McpCallback; signal?: AbortSignal } = {},
): Promise<JsonObject> {
  try {
    if (response.headers.get("content-type")?.toLowerCase().includes("text/event-stream")) {
      let result: JsonObject | undefined;
      await consumeRpcSse(
        response,
        async (frame) => {
          if (rpcObject(frame) && "method" in frame) {
            if (
              frame.jsonrpc !== "2.0" ||
              typeof frame.method !== "string" ||
              ("id" in frame && !options.sessionMode)
            ) {
              throw new McpClientError("Unexpected MCP server request", { status: response.status });
            }
            await options.onNotification?.(frame);
            return false;
          }
          result = mcpEnvelope(frame, response.status, options.id);
          return true;
        },
        options.signal,
      );
      if (result) return result;
      throw new McpClientError("MCP event stream ended without a response", { status: response.status });
    }
    return mcpEnvelope(await response.json(), response.status, options.id);
  } catch (error) {
    if (error instanceof SyntaxError) {
      throw new McpClientError("Invalid MCP response body", { status: response.status });
    }
    throw error;
  }
}

export interface McpClientOptions {
  baseUrl?: string;
  endpoint?: string;
  transport?: (req: Request) => Promise<Response>;
  mode?: McpMode;
  protocolVersion?: string;
  sessionId?: string;
  traceContext?: TraceContext;
  headers?: HeadersInit;
  clientInfo?: JsonObject | null;
  clientCapabilities?: JsonObject;
  tokenProvider?: () => string | undefined | Promise<string | undefined>;
  inputHandlers?: Partial<Record<McpInputMethod, McpInputHandler>>;
  maxInputRounds?: number;
  onNotification?: McpCallback;
}

export interface McpCallOptions {
  signal?: AbortSignal;
  driveInputs?: boolean;
  inputSchema?: JsonObject;
}

export interface McpTask extends JsonObject {
  taskId: string;
  status: "working" | "input_required" | "completed" | "failed" | "cancelled";
  pollIntervalMs?: number;
}

function mcpTask(result: JsonObject): McpTask {
  const task = rpcObject(result.task) ? result.task : result;
  if (
    typeof task.taskId !== "string" ||
    !["working", "input_required", "completed", "failed", "cancelled"].some((status) => status === task.status)
  ) {
    throw new McpClientError("Invalid MCP task result");
  }
  return task as McpTask;
}

function mcpTaskDelay(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    signal.throwIfAborted();
    const abort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal.addEventListener("abort", abort, { once: true });
  });
}

export class McpClient {
  readonly baseUrl: string;
  private readonly endpoint: string;
  private readonly transport: (req: Request) => Promise<Response>;
  private readonly traceContext?: TraceContext;
  private readonly configuredHeaders: Headers;
  private readonly clientInfo: JsonObject | null;
  private readonly capabilities: JsonObject;
  private readonly tokenProvider?: McpClientOptions["tokenProvider"];
  private readonly handlers: NonNullable<McpClientOptions["inputHandlers"]>;
  private readonly maxInputRounds: number;
  private readonly onNotification?: McpCallback;
  private version: string;
  private sessionMode: boolean;
  private sessionId?: string;
  private connected: boolean;
  private initialResult?: JsonObject;
  private connecting?: Promise<JsonObject>;
  private serverCapabilities?: JsonObject;
  private readonly toolHeaders = new Map<string, ParameterHeader[]>();
  private readonly toolSchemas = new Map<string, JsonObject>();
  private readonly invalidTools = new Set<string>();

  constructor(options: McpClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\/+$/, "");
    this.endpoint = options.endpoint
      ? new URL(options.endpoint, this.baseUrl ? `${this.baseUrl}/` : globalThis.location?.href).href
      : `${this.baseUrl}/mcp`;
    this.transport = options.transport ?? ((req) => fetch(req));
    this.traceContext = options.traceContext;
    this.configuredHeaders = this.sanitizeConfiguredHeaders(options.headers);
    this.clientInfo = options.clientInfo === undefined ? MCP_CLIENT_INFO : options.clientInfo;
    this.tokenProvider = options.tokenProvider;
    this.handlers = options.inputHandlers ?? {};
    this.capabilities = this.resolveCapabilities(options.clientCapabilities, this.handlers);
    this.maxInputRounds = options.maxInputRounds ?? 10;
    if (!Number.isInteger(this.maxInputRounds) || this.maxInputRounds < 0)
      throw new TypeError("Invalid MCP input round limit");
    this.onNotification = options.onNotification;
    const protocol = this.resolveProtocolConfig(options);
    this.sessionMode = protocol.sessionMode;
    this.version = protocol.version;
    this.sessionId = protocol.sessionId;
    this.connected = protocol.connected;
  }

  private sanitizeConfiguredHeaders(headersInit?: HeadersInit): Headers {
    const headers = new Headers(headersInit);
    for (const name of Array.from(headers.keys())) {
      if (MCP_RESERVED_HEADERS.has(name) || name.startsWith("mcp-param-")) headers.delete(name);
    }
    return headers;
  }

  private resolveCapabilities(
    baseCapabilities: JsonObject | undefined,
    handlers: NonNullable<McpClientOptions["inputHandlers"]>,
  ): JsonObject {
    const capabilities: JsonObject = { ...baseCapabilities };
    for (const method of Object.keys(MCP_INPUT_CAPABILITIES) as McpInputMethod[]) {
      const capability = MCP_INPUT_CAPABILITIES[method];
      if (handlers[method]) capabilities[capability] ??= capability === "elicitation" ? { form: {} } : {};
    }
    return capabilities;
  }

  private resolveProtocolConfig(options: McpClientOptions): {
    sessionMode: boolean;
    version: string;
    sessionId?: string;
    connected: boolean;
  } {
    const inferredMode: McpMode =
      options.sessionId || MCP_SESSION_VERSIONS.includes(options.protocolVersion ?? "") ? "session" : "stateless";
    const mode = options.mode ?? inferredMode;
    if (!["stateless", "session", "auto"].includes(mode)) throw new TypeError("Unknown MCP client mode");
    const sessionMode = mode === "session";
    const version = options.protocolVersion ?? (sessionMode ? "2025-11-25" : MCP_PROTOCOL_VERSION);
    const validVersion = sessionMode ? MCP_SESSION_VERSIONS.includes(version) : version === MCP_PROTOCOL_VERSION;
    if (!validVersion) {
      throw new TypeError("Unsupported MCP client protocol version");
    }
    const sessionId = sessionMode ? options.sessionId : undefined;
    return {
      sessionMode,
      version,
      sessionId,
      connected: mode === "stateless" || sessionId !== undefined,
    };
  }

  getSessionId(): string | undefined {
    return this.sessionMode ? this.sessionId : undefined;
  }

  setSessionId(id: string | undefined): void {
    if (id && !this.sessionMode) {
      this.sessionMode = true;
      this.version = "2025-11-25";
    }
    this.sessionId = id;
    if (this.sessionMode) this.connected = id !== undefined;
  }

  private async requestHeaders(): Promise<Headers> {
    const headers = new Headers(this.configuredHeaders);
    const token = await this.tokenProvider?.();
    if (token) headers.set("authorization", `Bearer ${token}`);
    const { traceparent } = TraceContext.injectHeader({}, this.traceContext);
    if (traceparent) headers.set("traceparent", traceparent);
    return headers;
  }

  private async post(
    method: string,
    original: JsonObject,
    signal: AbortSignal | undefined,
    notification = false,
    capabilities = this.capabilities,
  ): Promise<{ result: JsonObject; sessionId?: string }> {
    signal?.throwIfAborted();
    const headers = await this.requestHeaders();
    headers.set("content-type", "application/json");
    headers.set("accept", MCP_ACCEPT);
    headers.set("mcp-method", method);
    const handshake = this.sessionMode && method === "initialize";
    if (!handshake) headers.set("mcp-protocol-version", this.version);
    if (this.sessionMode && this.sessionId && !handshake) headers.set("mcp-session-id", this.sessionId);
    const nameKey = (this.sessionMode ? MCP_SESSION_NAMES : MCP_NAMES).get(method);
    const name = nameKey ? original[nameKey] : undefined;
    if (typeof name === "string" && name) headers.set("mcp-name", encodeMcpHeaderValue(name));

    let params = original;
    if (!this.sessionMode) {
      if (original._meta !== undefined && !rpcObject(original._meta))
        throw new TypeError("MCP metadata must be an object");
      params = {
        ...original,
        _meta: {
          ...original._meta,
          [MCP_VERSION_META]: this.version,
          [MCP_CAPABILITIES_META]: capabilities,
          [MCP_CLIENT_META]: this.clientInfo ?? undefined,
          traceparent: headers.get("traceparent"),
        },
      };
      if (method === "tools/call" && typeof name === "string") {
        if (this.invalidTools.has(name))
          throw new McpClientError("Cannot call a tool with invalid MCP tool header annotations");
        setMcpParameterHeaders(headers, this.toolHeaders.get(name) ?? [], params.arguments);
      }
    }
    const id = notification ? undefined : rpcIdentifier();
    const response = await this.transport(
      new Request(this.endpoint, {
        method: "POST",
        redirect: "manual",
        headers,
        signal,
        body: JSON.stringify({ jsonrpc: "2.0", id, method, params }),
      }),
    );
    const result =
      notification && response.ok
        ? {}
        : await parseMcpJsonRpcResponse(response, {
            id,
            sessionMode: this.sessionMode,
            onNotification: this.onNotification,
            signal,
          });
    return { result, sessionId: this.sessionMode ? (response.headers.get("mcp-session-id") ?? undefined) : undefined };
  }

  private async negotiate(signal: AbortSignal | undefined): Promise<JsonObject> {
    if (!this.sessionMode) {
      try {
        const { result } = await this.post("server/discover", {}, signal);
        this.rememberCapabilities(result, true);
        this.connected = true;
        return result;
      } catch (error) {
        if (!(error instanceof McpClientError)) throw error;
        const supported = rpcObject(error.data) && Array.isArray(error.data.supported) ? error.data.supported : [];
        const version = MCP_SESSION_VERSIONS.find((candidate) => supported.includes(candidate));
        if (error.code === -32022 && version) this.version = version;
        else if (error.status === 400 && !MCP_STATELESS_ERRORS.has(error.code ?? 0)) this.version = "2025-11-25";
        else throw error;
        this.sessionMode = true;
      }
    }
    const { result, sessionId } = await this.post(
      "initialize",
      {
        protocolVersion: this.version,
        capabilities: Object.fromEntries(
          Object.entries(this.capabilities).filter(
            ([capability]) => !Object.values(MCP_INPUT_CAPABILITIES).some((input) => input === capability),
          ),
        ),
        clientInfo: this.clientInfo ?? MCP_CLIENT_INFO,
      },
      signal,
    );
    if (typeof result.protocolVersion !== "string" || !MCP_SESSION_VERSIONS.includes(result.protocolVersion)) {
      throw new McpClientError("Unsupported session MCP revision selected by server");
    }
    this.version = result.protocolVersion;
    this.sessionId = sessionId;
    await this.post("notifications/initialized", {}, signal, true);
    this.rememberCapabilities(result);
    this.initialResult = result;
    this.connected = true;
    return result;
  }

  private async prepare(signal: AbortSignal | undefined): Promise<JsonObject | undefined> {
    if (this.connected) return undefined;
    this.connecting ??= this.negotiate(signal).finally(() => {
      this.connecting = undefined;
    });
    return this.connecting;
  }

  async sendJsonRpc<T = unknown>(method: string, params: JsonObject = {}, options: McpCallOptions = {}): Promise<T> {
    const prepared = await this.prepare(options.signal);
    if (method === "server/discover" && (this.sessionMode || prepared))
      return (prepared ?? this.initialResult ?? {}) as T;
    if (
      !this.sessionMode &&
      method === "tools/call" &&
      options.inputSchema &&
      typeof params.name === "string" &&
      this.toolSchemas.get(params.name) !== options.inputSchema
    ) {
      this.toolHeaders.set(params.name, mcpParameterHeaders(options.inputSchema));
      this.toolSchemas.set(params.name, options.inputSchema);
    }
    const result = await this.callReady(method, params, options);
    return result as T;
  }

  private async callReady(method: string, original: JsonObject, options: McpCallOptions): Promise<JsonObject> {
    let params = original;
    let refreshed = false;
    for (let round = 0; round <= this.maxInputRounds; round++) {
      const attempt = await this.postWithToolRefresh(method, original, params, refreshed, options.signal);
      refreshed = attempt.refreshed;
      const terminal = this.finalizeCallResult(method, attempt.result, options);
      if (terminal !== undefined) return terminal;
      if (round === this.maxInputRounds) throw new McpClientError("MCP input round limit exceeded");
      params = await this.buildInputContinuation(original, attempt.result, options.signal);
    }
    throw new McpClientError("MCP input round limit exceeded");
  }

  private async postWithToolRefresh(
    method: string,
    original: JsonObject,
    params: JsonObject,
    refreshed: boolean,
    signal?: AbortSignal,
  ): Promise<{ result: JsonObject; refreshed: boolean }> {
    try {
      const { result } = await this.post(method, params, signal);
      return { result, refreshed };
    } catch (error) {
      if (
        this.sessionMode ||
        refreshed ||
        method !== "tools/call" ||
        !(error instanceof McpClientError) ||
        error.code !== -32020
      ) {
        throw error;
      }
      await this.refreshTool(original.name, signal);
      const { result } = await this.post(method, params, signal);
      return { result, refreshed: true };
    }
  }

  private finalizeCallResult(method: string, result: JsonObject, options: McpCallOptions): JsonObject | undefined {
    const kind = result.resultType ?? "complete";
    if (kind === "complete") {
      if (method === "tools/list") this.rememberTools(result);
      if (method === "server/discover") this.rememberCapabilities(result, true);
      return result;
    }
    if (
      kind === "task" &&
      rpcObject(this.capabilities.extensions) &&
      rpcObject(this.capabilities.extensions[MCP_TASKS])
    ) {
      mcpTask(result);
      return result;
    }
    if (kind !== "input_required" || this.sessionMode || !MCP_INPUT_METHODS.has(method)) {
      throw new McpClientError("Unexpected MCP result type");
    }
    return options.driveInputs === false ? result : undefined;
  }

  private async buildInputContinuation(
    original: JsonObject,
    result: JsonObject,
    signal?: AbortSignal,
  ): Promise<JsonObject> {
    if ("requestState" in result && typeof result.requestState !== "string")
      throw new McpClientError("Invalid MCP requestState");
    if (!("requestState" in result) && !("inputRequests" in result))
      throw new McpClientError("MCP input result is missing continuation data");
    const { requestState: _, inputResponses: __, ...base } = original;
    const params: JsonObject = { ...base };
    if ("inputRequests" in result)
      params.inputResponses = await this.resolveInputs(result.inputRequests, result, signal);
    if ("requestState" in result) params.requestState = result.requestState;
    return params;
  }

  private async resolveInputs(raw: unknown, result: JsonObject, signal?: AbortSignal): Promise<JsonObject> {
    if (!rpcObject(raw)) throw new McpClientError("Invalid MCP inputRequests");
    const requests = Object.entries(raw).map(([id, request]) => {
      if (
        !rpcObject(request) ||
        typeof request.method !== "string" ||
        !Object.hasOwn(MCP_INPUT_CAPABILITIES, request.method) ||
        ("params" in request && !rpcObject(request.params)) ||
        "id" in request ||
        "jsonrpc" in request
      ) {
        throw new McpClientError("Invalid MCP input request");
      }
      const method = request.method as McpInputMethod;
      const handler = this.handlers[method];
      if (!handler) throw new McpInputPending(result);
      const params = rpcObject(request.params) ? request.params : {};
      this.checkInput(method, params);
      return { id, method, params, handler };
    });
    const responses: Array<[string, JsonObject]> = [];
    for (const { id, method, params, handler } of requests) {
      signal?.throwIfAborted();
      const value = await handler(params, signal);
      signal?.throwIfAborted();
      if (
        !rpcObject(value) ||
        (method === "roots/list" && !Array.isArray(value.roots)) ||
        (method === "elicitation/create" &&
          !["accept", "decline", "cancel"].some((action) => action === value.action)) ||
        (method === "sampling/createMessage" &&
          (typeof value.model !== "string" || value.role !== "assistant" || !value.content))
      ) {
        throw new McpClientError("Invalid MCP input response");
      }
      responses.push([id, value]);
    }
    return Object.fromEntries(responses);
  }

  private checkInput(method: McpInputMethod, params: JsonObject): void {
    const capability = this.capabilities[MCP_INPUT_CAPABILITIES[method]];
    if (!rpcObject(capability)) throw new McpClientError("MCP input capability was not declared");
    if (
      method === "sampling/createMessage" &&
      (!Array.isArray(params.messages) ||
        !params.messages.length ||
        typeof params.maxTokens !== "number" ||
        !Number.isInteger(params.maxTokens) ||
        params.maxTokens < 1 ||
        (("tools" in params || "toolChoice" in params) && !("tools" in capability)))
    ) {
      throw new McpClientError("Invalid or unsupported MCP sampling request");
    }
    if (method === "elicitation/create") {
      const mode = params.mode ?? "form";
      const supported =
        mode === "form"
          ? "form" in capability || !Object.keys(capability).length
          : mode === "url" && "url" in capability;
      const valid =
        mode === "form"
          ? rpcObject(params.requestedSchema) && params.requestedSchema.type === "object"
          : typeof params.url === "string" &&
            URL.canParse(params.url) &&
            ["http:", "https:"].includes(new URL(params.url).protocol);
      if (!supported || !valid || typeof params.message !== "string") {
        throw new McpClientError("Invalid or unsupported MCP elicitation request");
      }
    }
  }

  private rememberTools(result: JsonObject): void {
    if (!Array.isArray(result.tools)) throw new McpClientError("MCP tools/list did not return a tool array");
    result.tools = result.tools.filter((tool) => {
      if (!rpcObject(tool) || typeof tool.name !== "string" || !rpcObject(tool.inputSchema)) return false;
      this.toolSchemas.delete(tool.name);
      try {
        this.toolHeaders.set(tool.name, this.sessionMode ? [] : mcpParameterHeaders(tool.inputSchema));
        this.invalidTools.delete(tool.name);
        return true;
      } catch {
        this.toolHeaders.delete(tool.name);
        this.invalidTools.add(tool.name);
        return false;
      }
    });
  }

  private async refreshTool(name: unknown, signal?: AbortSignal): Promise<void> {
    if (typeof name === "string") {
      this.toolHeaders.delete(name);
      this.toolSchemas.delete(name);
    }
    let cursor: string | undefined;
    const seen = new Set<string>();
    do {
      const { result } = await this.post("tools/list", { cursor }, signal);
      this.rememberTools(result);
      if (typeof name === "string" && this.toolHeaders.has(name)) return;
      cursor = typeof result.nextCursor === "string" && !seen.has(result.nextCursor) ? result.nextCursor : undefined;
      if (cursor) seen.add(cursor);
    } while (cursor);
  }

  private rememberCapabilities(result: JsonObject, discovery = false): void {
    if (
      discovery &&
      ((result.resultType ?? "complete") !== "complete" ||
        !Array.isArray(result.supportedVersions) ||
        !result.supportedVersions.includes(this.version) ||
        !rpcObject(result.capabilities))
    ) {
      throw new McpClientError("Invalid MCP server/discover result");
    }
    this.serverCapabilities = rpcObject(result.capabilities) ? result.capabilities : undefined;
  }

  async discover(capabilities?: JsonObject): Promise<unknown> {
    if (capabilities && this.connected && !this.sessionMode) {
      const { result } = await this.post("server/discover", {}, undefined, false, {
        ...this.capabilities,
        ...capabilities,
      });
      this.rememberCapabilities(result, true);
      return result;
    }
    if (capabilities && !this.connected) Object.assign(this.capabilities, capabilities);
    return this.sendJsonRpc("server/discover");
  }

  async initialize(capabilities?: JsonObject): Promise<unknown> {
    return this.discover(capabilities);
  }

  async close(): Promise<void> {
    if (!this.sessionMode || !this.sessionId) return;
    const headers = await this.requestHeaders();
    headers.set("mcp-protocol-version", this.version);
    headers.set("mcp-session-id", this.sessionId);
    const response = await this.transport(
      new Request(this.endpoint, { method: "DELETE", redirect: "manual", headers }),
    );
    if (!response.ok && response.status !== 404 && response.status !== 405) {
      throw new McpClientError("MCP session termination failed", { status: response.status });
    }
    this.sessionId = undefined;
    this.connected = false;
    this.initialResult = undefined;
  }

  async listTools(cursor?: string): Promise<{ tools: unknown[]; nextCursor?: string }> {
    return this.sendJsonRpc("tools/list", { cursor });
  }

  async callTool<T = unknown>(name: string, args: JsonObject = {}, options: McpCallOptions = {}): Promise<T> {
    return this.sendJsonRpc("tools/call", { name, arguments: args }, options);
  }

  async listResources(cursor?: string): Promise<{ resources: unknown[]; nextCursor?: string }> {
    return this.sendJsonRpc("resources/list", { cursor });
  }

  async readResource(uri: string): Promise<unknown> {
    return this.sendJsonRpc("resources/read", { uri });
  }

  async listPrompts(cursor?: string): Promise<{ prompts: unknown[]; nextCursor?: string }> {
    return this.sendJsonRpc("prompts/list", { cursor });
  }

  async getPrompt(name: string, args: JsonObject = {}): Promise<unknown> {
    return this.sendJsonRpc("prompts/get", { name, arguments: args });
  }

  private async requireSkills(): Promise<void> {
    await this.prepare(undefined);
    if (this.sessionMode) return;
    if (!this.serverCapabilities) await this.discover();
    const extensions = this.serverCapabilities?.extensions;
    if (!rpcObject(extensions) || !rpcObject(extensions[MCP_SKILLS])) {
      throw new McpClientError("The MCP peer did not advertise the Skills extension");
    }
  }

  async listSkills(cursor?: string): Promise<{ skills: unknown[]; nextCursor?: string }> {
    await this.requireSkills();
    return this.sendJsonRpc("skills/list", { cursor });
  }

  async getSkill(nameOrUri: string): Promise<unknown> {
    await this.requireSkills();
    return this.sendJsonRpc("skills/get", this.sessionMode ? { name: nameOrUri } : { uri: nameOrUri });
  }

  async getTask(taskId: string, options: McpCallOptions = {}): Promise<McpTask> {
    return mcpTask(await this.sendJsonRpc<JsonObject>("tasks/get", { taskId }, options));
  }

  async updateTask(taskId: string, inputResponses: JsonObject, options: McpCallOptions = {}): Promise<JsonObject> {
    await this.prepare(options.signal);
    return this.sendJsonRpc(
      "tasks/update",
      { taskId, [this.sessionMode ? "inputs" : "inputResponses"]: inputResponses },
      options,
    );
  }

  async cancelTask(taskId: string, options: McpCallOptions = {}): Promise<JsonObject> {
    return this.sendJsonRpc("tasks/cancel", { taskId }, options);
  }

  async pollTask(
    taskId: string,
    options: { signal?: AbortSignal; timeoutMs?: number; onTask?: (task: McpTask) => void | Promise<void> } = {},
  ): Promise<McpTask> {
    const deadline = AbortSignal.timeout(options.timeoutMs ?? 30_000);
    const signal = options.signal ? AbortSignal.any([deadline, options.signal]) : deadline;
    const submitted = new Set<string>();
    for (;;) {
      const task = await this.getTask(taskId, { signal });
      await options.onTask?.(task);
      if (task.status === "completed" || task.status === "failed" || task.status === "cancelled") return task;
      if (task.status === "input_required" && rpcObject(task.inputRequests)) {
        const pending = Object.fromEntries(Object.entries(task.inputRequests).filter(([key]) => !submitted.has(key)));
        if (Object.keys(pending).length) {
          await this.updateTask(taskId, await this.resolveInputs(pending, task, signal), { signal });
          for (const key of Object.keys(pending)) submitted.add(key);
        }
      }
      const interval = task.pollIntervalMs;
      await mcpTaskDelay(
        typeof interval === "number" && Number.isFinite(interval) ? Math.max(1, interval) : 250,
        signal,
      );
    }
  }
}

async function consumeSseStream(
  resp: Response,
  onEvent: (event: unknown) => void,
  signal?: AbortSignal,
): Promise<void> {
  if (!resp.body) return;
  await readSseEvents(
    resp,
    (data) => {
      let frame: unknown;
      try {
        frame = JSON.parse(data);
      } catch {
        frame = data;
      }
      onEvent(frame);
      return undefined;
    },
    { signal, flushAtEnd: true },
  );
}

export interface A2aClientOptions {
  baseUrl?: string;
  endpoint?: string;
  dialect?: "1.0" | "0.3";
  tenant?: string;
  transport?: (req: Request) => Promise<Response>;
  traceContext?: TraceContext;
}

export interface A2aMessageInput {
  role: string;
  content?: string;
  parts?: unknown[];
  messageId?: string;
  contextId?: string;
  taskId?: string;
  metadata?: Record<string, unknown>;
  extensions?: string[];
  referenceTaskIds?: string[];
}

const A2A_V03_METHODS = {
  SendMessage: "message/send",
  SendStreamingMessage: "message/stream",
  GetTask: "tasks/get",
  CancelTask: "tasks/cancel",
  SubscribeToTask: "tasks/resubscribe",
} as const;

type A2aMethod = keyof typeof A2A_V03_METHODS;

function rpcObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function rpcIdentifier(): string {
  return globalThis.crypto?.randomUUID?.() ?? `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`;
}

function a2aHttpEndpoint(value: string, base: string | undefined): string {
  const url = new URL(value, base);
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new TypeError("A2A endpoint must use HTTP or HTTPS");
  }
  return url.href;
}

function a2aOfficialPart(part: unknown): Record<string, unknown> {
  if (!rpcObject(part)) throw new TypeError("A2A message parts must be objects");
  const { kind, file, ...fields } = part;
  if (kind === "file" && rpcObject(file)) {
    return {
      raw: file.data ?? file.bytes,
      url: file.uri,
      mediaType: file.mimeType,
      filename: file.filename ?? file.name,
      ...fields,
    };
  }
  return fields;
}

function a2aOfficialMessage(input: A2aMessageInput): Record<string, unknown> {
  const { role, content, parts, messageId, ...fields } = input;
  const value = role.toUpperCase();
  const wireRole =
    value === "USER" || value === "ROLE_USER"
      ? "ROLE_USER"
      : value === "AGENT" || value === "ASSISTANT" || value === "ROLE_AGENT"
        ? "ROLE_AGENT"
        : undefined;
  if (!wireRole) throw new TypeError("A2A message role must be user or agent");
  const wireParts = parts?.map(a2aOfficialPart) ?? (content === undefined ? [] : [{ text: content }]);
  if (!wireParts.length) throw new TypeError("A2A messages require at least one part");
  return { ...fields, role: wireRole, messageId: messageId ?? rpcIdentifier(), parts: wireParts };
}

function a2aRpcResult(envelope: unknown, id: string, v03: boolean): unknown {
  if (!rpcObject(envelope) || (!v03 && (envelope.jsonrpc !== "2.0" || envelope.id !== id))) {
    throw new Error("Invalid A2A JSON-RPC response");
  }
  if (rpcObject(envelope.error) && typeof envelope.error.message === "string") {
    throw new Error(envelope.error.message);
  }
  if ("error" in envelope || !("result" in envelope)) throw new Error("Invalid A2A JSON-RPC response");
  return envelope.result;
}

function a2aVariant(value: unknown, fields: readonly string[]): Record<string, unknown> {
  if (!rpcObject(value)) throw new Error("Invalid A2A response result");
  const variants = fields.filter((field) => field in value);
  const variant = variants.length === 1 && variants[0] !== undefined ? value[variants[0]] : undefined;
  if (!rpcObject(variant)) throw new Error("Invalid A2A response result");
  return variant;
}

async function consumeRpcSse(
  response: Response,
  onFrame: (event: unknown, eventName: string) => boolean | Promise<boolean>,
  signal?: AbortSignal,
): Promise<void> {
  const dispatched = await readSseEvents(
    response,
    (data, eventName) => onFrame(JSON.parse(data) as unknown, eventName),
    { signal },
  );
  if (dispatched === 0) throw new Error("JSON-RPC stream contains no complete response events");
}

export class A2aClient {
  readonly baseUrl: string;
  private readonly transport: (req: Request) => Promise<Response>;
  private readonly traceContext?: TraceContext;
  private readonly endpoint?: string;
  private readonly v03: boolean;
  private readonly tenant?: string;
  private discoveredEndpoint?: string;
  private discoveredTenant?: string;
  private cachedCard?: unknown;
  private cachedEtag?: string;

  constructor(options: A2aClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\/+$/, "");
    this.transport = options.transport ?? ((req: Request) => fetch(req));
    this.traceContext = options.traceContext;
    this.v03 = options.dialect === "0.3";
    this.tenant = options.tenant;
    this.endpoint = options.endpoint
      ? a2aHttpEndpoint(options.endpoint, this.baseUrl ? `${this.baseUrl}/` : globalThis.location?.href)
      : undefined;
  }

  async getAgentCard(): Promise<unknown> {
    const url = `${this.baseUrl || (this.endpoint ? new URL(this.endpoint).origin : "")}/.well-known/agent-card.json`;
    const headers: Record<string, string> = {
      accept: "application/json",
    };
    if (this.cachedEtag) {
      headers["if-none-match"] = this.cachedEtag;
    }

    const req = new Request(url, { method: "GET", headers });
    const resp = await this.transport(req);

    if (resp.status === 304 && this.cachedCard) {
      return this.cachedCard;
    }

    if (!resp.ok) {
      throw new Error(`Failed to fetch AgentCard: ${resp.status}`);
    }

    const card: unknown = await resp.json();
    this.discoveredEndpoint = undefined;
    this.discoveredTenant = undefined;
    if (!this.endpoint && rpcObject(card)) {
      if (this.v03 && typeof card.url === "string") {
        this.discoveredEndpoint = a2aHttpEndpoint(card.url, req.url);
      } else if (Array.isArray(card.supportedInterfaces)) {
        const version = this.v03 ? /^0\.3(?:\.\d+)?$/ : /^1\.0(?:\.\d+)?$/;
        const binding = card.supportedInterfaces.find(
          (iface: unknown): iface is Record<string, unknown> =>
            rpcObject(iface) &&
            iface.protocolBinding === "JSONRPC" &&
            typeof iface.protocolVersion === "string" &&
            version.test(iface.protocolVersion) &&
            (!this.tenant || !iface.tenant || iface.tenant === this.tenant) &&
            typeof iface.url === "string" &&
            iface.url !== "",
        );
        if (typeof binding?.url === "string") {
          this.discoveredEndpoint = a2aHttpEndpoint(binding.url, req.url);
          if (typeof binding.tenant === "string") this.discoveredTenant = binding.tenant;
        }
      }
    }
    this.cachedEtag = resp.headers.get("etag") ?? undefined;
    this.cachedCard = card;
    return card;
  }

  private async postJsonRpc(
    method: A2aMethod,
    params: Record<string, unknown>,
    requestHeaders: Record<string, string> = {},
  ): Promise<{ response: Response; id: string }> {
    const headers = TraceContext.injectHeader(
      {
        "content-type": "application/json",
        accept: "application/json",
        ...requestHeaders,
      },
      this.traceContext,
    );
    if (!this.v03) headers["A2A-Version"] = "1.0";
    const id = rpcIdentifier();
    const tenant = this.tenant ?? this.discoveredTenant;
    const req = new Request(this.endpoint ?? this.discoveredEndpoint ?? `${this.baseUrl}/a2a`, {
      method: "POST",
      headers,
      body: JSON.stringify({
        jsonrpc: "2.0",
        id,
        method: this.v03 ? A2A_V03_METHODS[method] : method,
        params: !this.v03 && tenant ? { ...params, tenant } : params,
      }),
    });
    return { response: await this.transport(req), id };
  }

  private async responseResult(response: Response, id: string): Promise<unknown> {
    if (!response.ok && !response.headers.get("content-type")?.includes("application/json")) {
      throw new Error(`A2A HTTP error ${response.status}`);
    }
    const result = a2aRpcResult(await response.json(), id, this.v03);
    if (!response.ok) throw new Error(`A2A HTTP error ${response.status}`);
    return result;
  }

  private async stream(
    method: "SendStreamingMessage" | "SubscribeToTask",
    params: Record<string, unknown>,
    onEvent: (event: unknown) => void,
    lastEventId?: string,
  ): Promise<void> {
    const headers: Record<string, string> = { accept: "text/event-stream" };
    if (lastEventId) headers["last-event-id"] = lastEventId;
    const { response, id } = await this.postJsonRpc(method, params, headers);
    if (!response.ok || !response.headers.get("content-type")?.includes("text/event-stream")) {
      await this.responseResult(response, id);
      throw new Error("A2A streaming response requires text/event-stream");
    }
    await consumeRpcSse(response, (envelope, eventName) => {
      const result = a2aRpcResult(envelope, id, this.v03);
      if (eventName === "error") throw new Error("A2A stream reported an error");
      if (!this.v03) a2aVariant(result, ["task", "message", "statusUpdate", "artifactUpdate"]);
      onEvent(this.v03 ? envelope : result);
      return false;
    });
  }

  async sendMessage(message: A2aMessageInput, configuration: Record<string, unknown> = {}): Promise<unknown> {
    const { response, id } = await this.postJsonRpc("SendMessage", {
      message: this.v03 ? message : a2aOfficialMessage(message),
      configuration,
    });
    const result = await this.responseResult(response, id);
    return this.v03 ? result : a2aVariant(result, ["task", "message"]);
  }

  async streamMessage(message: A2aMessageInput, onEvent: (event: unknown) => void): Promise<void> {
    await this.stream("SendStreamingMessage", { message: this.v03 ? message : a2aOfficialMessage(message) }, onEvent);
  }

  async getTask(taskId: string): Promise<unknown> {
    const { response, id } = await this.postJsonRpc("GetTask", this.taskParams(taskId));
    return this.responseResult(response, id);
  }

  async cancelTask(taskId: string): Promise<unknown> {
    const { response, id } = await this.postJsonRpc("CancelTask", this.taskParams(taskId));
    return this.responseResult(response, id);
  }

  async resubscribeTask(
    taskId: string,
    lastEventId: string | undefined,
    onEvent: (event: unknown) => void,
  ): Promise<void> {
    await this.stream("SubscribeToTask", this.taskParams(taskId), onEvent, lastEventId);
  }

  private taskParams(taskId: string): Record<string, unknown> {
    return this.v03 ? { taskId, id: taskId } : { id: taskId };
  }
}

export interface AgentStreamClientOptions {
  baseUrl?: string;
  transport?: (req: Request) => Promise<Response>;
}

export class AgentStreamClient {
  readonly baseUrl: string;
  private readonly transport: (req: Request) => Promise<Response>;

  constructor(options: AgentStreamClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\/+$/, "");
    this.transport = options.transport ?? ((req: Request) => fetch(req));
  }

  private async requestJson(path: string, method: "GET" | "POST", body?: unknown): Promise<unknown> {
    const init: RequestInit =
      method === "POST"
        ? { method, headers: { "content-type": "application/json" }, body: JSON.stringify(body) }
        : { method };
    const resp = await this.transport(new Request(`${this.baseUrl}${path}`, init));
    return resp.json();
  }

  async streamChat(
    request: {
      message: string;
      sessionId?: string;
      agentName?: string;
      confirmationToken?: string;
    },
    onFrame: (frame: unknown) => void,
    options?: { signal?: AbortSignal },
  ): Promise<void> {
    const signal = options?.signal;
    const req = new Request(`${this.baseUrl}/agent/chat`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: "text/event-stream",
      },
      body: JSON.stringify(request),
      signal,
    });

    const resp = await this.transport(req);
    if (!resp.ok) {
      await resp.body?.cancel().catch(() => undefined);
      throw new Error(`Chat stream failed: ${resp.status}`);
    }
    await consumeSseStream(resp, onFrame, signal);
  }

  async runTurn(request: {
    message: string;
    sessionId?: string;
    agentName?: string;
    confirmationToken?: string;
  }): Promise<unknown> {
    return this.requestJson("/agent/turns", "POST", request);
  }

  async approveConfirmation(token: string): Promise<unknown> {
    return this.requestJson(`/agent/confirmations/${token}`, "POST", { decision: "approve" });
  }

  async rejectConfirmation(token: string, reason?: string): Promise<unknown> {
    return this.requestJson(`/agent/confirmations/${token}`, "POST", { decision: "reject", reason });
  }

  async getSessionHistory(sessionId: string): Promise<unknown> {
    return this.requestJson(`/agent/sessions/${sessionId}`, "GET");
  }
}

export interface WorkflowLiveStatePayload {
  [key: string]: unknown;
  runId: string;
  workflowName: string;
  status: string;
  activeNodes: string[];
  completedNodes: string[];
  nodeOutputs: Record<string, unknown>;
}

export class WorkflowLiveSubscriber {
  readonly roomName: string;
  private readonly liveClient: LiveStateClient<WorkflowLiveStatePayload>;
  private readonly listeners = new Set<(state: WorkflowLiveStatePayload) => void>();
  private unsubscribe?: () => void;

  constructor(roomName: string, client?: LiveStateClient<WorkflowLiveStatePayload>) {
    this.roomName = roomName;
    const initial: WorkflowLiveStatePayload = {
      runId: "",
      workflowName: "",
      status: "pending",
      activeNodes: [],
      completedNodes: [],
      nodeOutputs: {},
    };
    this.liveClient = client ?? new LiveStateClient<WorkflowLiveStatePayload>("WorkflowLiveState", initial);

    this.unsubscribe = this.liveClient.subscribe((state) => {
      for (const listener of this.listeners) {
        listener(state);
      }
    });
  }

  /** Release the `LiveStateClient` subscription and drop every listener. */
  dispose(): void {
    this.unsubscribe?.();
    this.unsubscribe = undefined;
    this.listeners.clear();
  }

  subscribe(listener: (state: WorkflowLiveStatePayload) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  applyDelta(delta: StateDeltaMessage): boolean {
    return this.liveClient.applyServerDelta(delta);
  }

  getState(): Readonly<WorkflowLiveStatePayload> {
    return this.liveClient.getSnapshot();
  }
}
