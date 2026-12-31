import {
  abortableDelay,
  assertNotAborted,
  combineSignals,
  isRequestCompatibleSignal,
  raceWithAbort,
} from "../internal/abort";
import { cancelUnusedBody, dispatchWithSignal, isPlainObject, setBearerHeader } from "../internal/http";
import { parseHttpUrl } from "../internal/url";
import { TraceContext } from "../telemetry";
import { type JsonObject, rpcIdentifier } from "./json";
import {
  encodeMcpHeaderValue,
  MCP_ACCEPT,
  MCP_CAPABILITIES_META,
  MCP_CLIENT_INFO,
  MCP_CLIENT_META,
  MCP_INPUT_CAPABILITIES,
  MCP_INPUT_METHODS,
  MCP_NAMES,
  MCP_PROTOCOL_VERSION,
  MCP_RESERVED_HEADERS,
  MCP_SESSION_NAMES,
  MCP_SESSION_VERSIONS,
  MCP_SKILLS,
  MCP_STATELESS_ERRORS,
  MCP_TASKS,
  MCP_VERSION_META,
  type MCPCallback,
  type MCPCallOptions,
  MCPClientError,
  type MCPClientOptions,
  type MCPInputMethod,
  MCPInputPending,
  type MCPMode,
  type MCPTask,
  mcpParameterHeaders,
  mcpTask,
  type ParameterHeader,
  parseMcpJsonRpcResponse,
  setMcpParameterHeaders,
} from "./mcp_protocol";

export {
  encodeMcpHeaderValue,
  MCP_PROTOCOL_VERSION,
  MCP_SESSION_VERSIONS,
  type MCPCallOptions,
  MCPClientError,
  type MCPClientOptions,
  type MCPInputHandler,
  MCPInputPending,
  type MCPTask,
  parseMcpJsonRpcResponse,
} from "./mcp_protocol";

const MCP_MODES = new Set<string>(["stateless", "session", "auto"]);
const MCP_INPUT_CAPABILITY_VALUES = new Set<string>(Object.values(MCP_INPUT_CAPABILITIES));
const MCP_ELICITATION_ACTIONS = new Set<unknown>(["accept", "decline", "cancel"]);
const MCP_TERMINAL_TASK_STATUSES = new Set<string>(["completed", "failed", "cancelled"]);

export class MCPClient {
  readonly baseUrl: string;
  private readonly endpoint: string;
  private readonly transport: (req: Request, signal?: AbortSignal) => Promise<Response>;
  private readonly traceContext?: TraceContext;
  private readonly configuredHeaders: Headers;
  private readonly clientInfo: JsonObject | null;
  private readonly capabilities: JsonObject;
  private readonly tokenProvider?: MCPClientOptions["tokenProvider"];
  private readonly handlers: NonNullable<MCPClientOptions["inputHandlers"]>;
  private readonly maxInputRounds: number;
  private readonly onNotification?: MCPCallback;
  private readonly credentials: RequestCredentials;
  private readonly configuredMode: MCPMode;
  private version: string;
  private sessionMode: boolean;
  private sessionId?: string;
  private sessionOwned = false;
  private connected: boolean;
  private initialResult?: JsonObject;
  private connecting?: Promise<JsonObject>;
  private negotiationController?: AbortController;
  private generation = 0;
  private serverCapabilities?: JsonObject;
  private readonly toolHeaders = new Map<string, ParameterHeader[]>();
  private readonly toolSchemas = new Map<string, JsonObject>();
  private readonly invalidTools = new Set<string>();

  constructor(options: MCPClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\/+$/, "");
    this.endpoint = options.endpoint
      ? new URL(options.endpoint, this.baseUrl ? `${this.baseUrl}/` : globalThis.location?.href).href
      : `${this.baseUrl}/mcp`;
    this.transport =
      options.transport ??
      ((req, signal) =>
        signal !== undefined && isRequestCompatibleSignal(signal) ? fetch(req, { signal }) : fetch(req));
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
    this.credentials = options.credentials ?? "same-origin";
    const protocol = this.resolveProtocolConfig(options);
    this.configuredMode = protocol.mode;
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
    handlers: NonNullable<MCPClientOptions["inputHandlers"]>,
  ): JsonObject {
    const capabilities: JsonObject = { ...baseCapabilities };
    for (const method of Object.keys(MCP_INPUT_CAPABILITIES) as MCPInputMethod[]) {
      const capability = MCP_INPUT_CAPABILITIES[method];
      if (handlers[method]) capabilities[capability] ??= capability === "elicitation" ? { form: {} } : {};
    }
    return capabilities;
  }

  private resolveProtocolConfig(options: MCPClientOptions): {
    mode: MCPMode;
    sessionMode: boolean;
    version: string;
    sessionId?: string;
    connected: boolean;
  } {
    const inferredMode: MCPMode =
      options.sessionId || MCP_SESSION_VERSIONS.includes(options.protocolVersion ?? "") ? "session" : "stateless";
    const mode = options.mode ?? inferredMode;
    if (!MCP_MODES.has(mode)) throw new TypeError("Unknown MCP client mode");
    const sessionMode = mode === "session";
    const version = options.protocolVersion ?? (sessionMode ? "2025-11-25" : MCP_PROTOCOL_VERSION);
    const validVersion = sessionMode ? MCP_SESSION_VERSIONS.includes(version) : version === MCP_PROTOCOL_VERSION;
    if (!validVersion) {
      throw new TypeError("Unsupported MCP client protocol version");
    }
    const sessionId = sessionMode ? options.sessionId : undefined;
    return {
      mode,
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
    this.sessionOwned = false;
    if (this.sessionMode) this.connected = id !== undefined;
  }

  private async requestHeaders(): Promise<Headers> {
    const headers = new Headers(this.configuredHeaders);
    const token = await this.tokenProvider?.();
    if (token) setBearerHeader(headers, token);
    headers.set("traceparent", TraceContext.formatChild(this.traceContext));
    return headers;
  }

  private dispatchPost(headers: Headers, body: string, signal: AbortSignal | undefined): Promise<Response> {
    return dispatchWithSignal(
      this.endpoint,
      { method: "POST", redirect: "manual", credentials: this.credentials, headers, body },
      {
        signal,
        fetchImpl: (input, reqInit) => this.transport(new Request(input, reqInit), signal),
      },
    );
  }

  private preparePostParams(
    method: string,
    original: JsonObject,
    headers: Headers,
    capabilities: JsonObject,
    sessionMode: boolean,
    version: string,
    name: unknown,
  ): JsonObject {
    if (sessionMode) return original;
    if (original._meta !== undefined && !isPlainObject(original._meta)) {
      throw new TypeError("MCP metadata must be an object");
    }
    const params: JsonObject = {
      ...original,
      _meta: {
        ...original._meta,
        [MCP_VERSION_META]: version,
        [MCP_CAPABILITIES_META]: capabilities,
        [MCP_CLIENT_META]: this.clientInfo ?? undefined,
        traceparent: headers.get("traceparent"),
      },
    };
    if (method === "tools/call" && typeof name === "string") {
      if (this.invalidTools.has(name)) {
        throw new MCPClientError("Cannot call a tool with invalid MCP tool header annotations");
      }
      setMcpParameterHeaders(headers, this.toolHeaders.get(name) ?? [], params.arguments);
    }
    return params;
  }

  private async post(
    method: string,
    original: JsonObject,
    signal: AbortSignal | undefined,
    notification = false,
    capabilities = this.capabilities,
    state?: { readonly sessionMode: boolean; readonly version: string; readonly sessionId?: string },
  ): Promise<{ result: JsonObject; sessionId?: string }> {
    assertNotAborted(signal);
    const sessionMode = state ? state.sessionMode : this.sessionMode;
    const version = state ? state.version : this.version;
    const activeSessionId = state ? state.sessionId : this.sessionId;
    const headers = await this.requestHeaders();
    assertNotAborted(signal);
    headers.set("content-type", "application/json");
    headers.set("accept", MCP_ACCEPT);
    headers.set("mcp-method", method);
    const handshake = sessionMode && method === "initialize";
    if (!handshake) headers.set("mcp-protocol-version", version);
    if (sessionMode && activeSessionId && !handshake) headers.set("mcp-session-id", activeSessionId);
    const nameKey = (sessionMode ? MCP_SESSION_NAMES : MCP_NAMES).get(method);
    const name = nameKey ? original[nameKey] : undefined;
    if (typeof name === "string" && name) headers.set("mcp-name", encodeMcpHeaderValue(name));

    const params = this.preparePostParams(method, original, headers, capabilities, sessionMode, version, name);
    const id = notification ? undefined : rpcIdentifier();
    const response = await this.dispatchPost(headers, JSON.stringify({ jsonrpc: "2.0", id, method, params }), signal);
    let result: JsonObject;
    if (notification && response.ok) {
      cancelUnusedBody(response);
      result = {};
    } else {
      result = await parseMcpJsonRpcResponse(response, {
        id,
        sessionMode,
        onNotification: this.onNotification,
        signal,
      });
    }
    return { result, sessionId: sessionMode ? (response.headers.get("mcp-session-id") ?? undefined) : undefined };
  }

  private resolveFallbackVersion(error: unknown): string {
    if (this.configuredMode !== "auto" || !(error instanceof MCPClientError)) throw error;
    const supported = isPlainObject(error.data) && Array.isArray(error.data.supported) ? error.data.supported : [];
    const version = MCP_SESSION_VERSIONS.find((candidate) => supported.includes(candidate));
    if (error.code === -32022 && version) return version;
    const fallbackStatus = error.status === 400 || error.status === 404 || error.status === 405 || error.status === 501;
    if (fallbackStatus && !MCP_STATELESS_ERRORS.has(error.code ?? 0)) return "2025-11-25";
    throw error;
  }

  private async negotiate(generation: number, signal: AbortSignal): Promise<JsonObject> {
    let nextVersion = this.version;
    if (!this.sessionMode) {
      try {
        const { result } = await this.post("server/discover", {}, signal, false, this.capabilities, {
          sessionMode: false,
          version: nextVersion,
        });
        if (generation !== this.generation) throw new MCPClientError("MCP client closed");
        this.rememberCapabilities(result, true, nextVersion);
        this.connected = true;
        return result;
      } catch (error) {
        if (generation !== this.generation || signal.aborted) throw error;
        nextVersion = this.resolveFallbackVersion(error);
      }
    }
    const { result, sessionId } = await this.post(
      "initialize",
      {
        protocolVersion: nextVersion,
        capabilities: Object.fromEntries(
          Object.entries(this.capabilities).filter(([capability]) => !MCP_INPUT_CAPABILITY_VALUES.has(capability)),
        ),
        clientInfo: this.clientInfo ?? MCP_CLIENT_INFO,
      },
      signal,
      false,
      this.capabilities,
      { sessionMode: true, version: nextVersion },
    );
    if (generation !== this.generation) throw new MCPClientError("MCP client closed");
    if (typeof result.protocolVersion !== "string" || !MCP_SESSION_VERSIONS.includes(result.protocolVersion)) {
      throw new MCPClientError("Unsupported session MCP revision selected by server");
    }
    const negotiatedVersion = result.protocolVersion;
    this.sessionMode = true;
    this.version = negotiatedVersion;
    this.sessionId = sessionId;
    this.sessionOwned = sessionId !== undefined;
    await this.post("notifications/initialized", {}, signal, true, this.capabilities, {
      sessionMode: true,
      version: negotiatedVersion,
      sessionId,
    });
    if (generation !== this.generation) throw new MCPClientError("MCP client closed");
    this.rememberCapabilities(result, false, negotiatedVersion);
    this.initialResult = result;
    this.connected = true;
    return result;
  }

  private async prepare(signal: AbortSignal | undefined): Promise<JsonObject | undefined> {
    assertNotAborted(signal);
    if (this.connected) return undefined;
    if (!this.connecting) {
      const generation = this.generation;
      const controller = new AbortController();
      this.negotiationController = controller;
      const pending = this.negotiate(generation, controller.signal).finally(() => {
        if (this.connecting === pending) this.connecting = undefined;
        if (this.negotiationController === controller) this.negotiationController = undefined;
      });
      void pending.catch(() => undefined);
      this.connecting = pending;
    }
    const result = await raceWithAbort(this.connecting, signal);
    assertNotAborted(signal);
    return result;
  }

  async sendJsonRpc<T = unknown>(method: string, params: JsonObject = {}, options: MCPCallOptions = {}): Promise<T> {
    assertNotAborted(options.signal);
    const existingMeta = params._meta;
    if (existingMeta !== undefined && !isPlainObject(existingMeta)) {
      throw new TypeError("MCP metadata must be an object");
    }
    if (options.meta !== undefined && !isPlainObject(options.meta)) {
      throw new TypeError("MCP metadata must be an object");
    }
    const requestParams: JsonObject =
      options.meta !== undefined ? { ...params, _meta: { ...(existingMeta ?? {}), ...options.meta } } : params;
    const prepared = await this.prepare(options.signal);
    assertNotAborted(options.signal);
    if (method === "server/discover" && (this.sessionMode || prepared))
      return (prepared ?? this.initialResult ?? {}) as T;
    if (
      !this.sessionMode &&
      method === "tools/call" &&
      options.inputSchema &&
      typeof requestParams.name === "string" &&
      this.toolSchemas.get(requestParams.name) !== options.inputSchema
    ) {
      this.toolHeaders.set(requestParams.name, mcpParameterHeaders(options.inputSchema));
      this.toolSchemas.set(requestParams.name, options.inputSchema);
    }
    const result = await this.callReady(method, requestParams, options);
    return result as T;
  }

  private async callReady(method: string, original: JsonObject, options: MCPCallOptions): Promise<JsonObject> {
    let params = original;
    let refreshed = false;
    for (let round = 0; round <= this.maxInputRounds; round++) {
      const attempt = await this.postWithToolRefresh(method, original, params, refreshed, options.signal);
      refreshed = attempt.refreshed;
      const terminal = this.finalizeCallResult(method, attempt.result, options);
      if (terminal !== undefined) return terminal;
      if (round === this.maxInputRounds) throw new MCPClientError("MCP input round limit exceeded");
      params = await this.buildInputContinuation(original, attempt.result, options.signal);
    }
    throw new MCPClientError("MCP input round limit exceeded");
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
        !(error instanceof MCPClientError) ||
        error.code !== -32020
      ) {
        throw error;
      }
      await this.refreshTool(original.name, signal);
      const { result } = await this.post(method, params, signal);
      return { result, refreshed: true };
    }
  }

  private finalizeCallResult(method: string, result: JsonObject, options: MCPCallOptions): JsonObject | undefined {
    const kind = result.resultType ?? "complete";
    if (kind === "complete") {
      if (method === "tools/list") this.rememberTools(result);
      if (method === "server/discover") this.rememberCapabilities(result, true);
      return result;
    }
    if (
      kind === "task" &&
      isPlainObject(this.capabilities.extensions) &&
      isPlainObject(this.capabilities.extensions[MCP_TASKS])
    ) {
      mcpTask(result);
      return result;
    }
    if (kind !== "input_required" || this.sessionMode || !MCP_INPUT_METHODS.has(method)) {
      throw new MCPClientError("Unexpected MCP result type");
    }
    return options.driveInputs === false ? result : undefined;
  }

  private async buildInputContinuation(
    original: JsonObject,
    result: JsonObject,
    signal?: AbortSignal,
  ): Promise<JsonObject> {
    if ("requestState" in result && typeof result.requestState !== "string")
      throw new MCPClientError("Invalid MCP requestState");
    if (!("requestState" in result) && !("inputRequests" in result))
      throw new MCPClientError("MCP input result is missing continuation data");
    const { requestState: _, inputResponses: __, ...base } = original;
    const params: JsonObject = { ...base };
    if ("inputRequests" in result)
      params.inputResponses = await this.resolveInputs(result.inputRequests, result, signal);
    if ("requestState" in result) params.requestState = result.requestState;
    return params;
  }

  private async resolveInputs(raw: unknown, result: JsonObject, signal?: AbortSignal): Promise<JsonObject> {
    if (!isPlainObject(raw)) throw new MCPClientError("Invalid MCP inputRequests");
    const requests = Object.entries(raw).map(([id, request]) => {
      if (
        !isPlainObject(request) ||
        typeof request.method !== "string" ||
        !Object.hasOwn(MCP_INPUT_CAPABILITIES, request.method) ||
        ("params" in request && !isPlainObject(request.params)) ||
        "id" in request ||
        "jsonrpc" in request
      ) {
        throw new MCPClientError("Invalid MCP input request");
      }
      const method = request.method as MCPInputMethod;
      const handler = this.handlers[method];
      if (!handler) throw new MCPInputPending(result);
      const params = isPlainObject(request.params) ? request.params : {};
      this.checkInput(method, params);
      return { id, method, params, handler };
    });
    const responses: Array<[string, JsonObject]> = [];
    for (const { id, method, params, handler } of requests) {
      assertNotAborted(signal);
      const value = await handler(params, signal);
      assertNotAborted(signal);
      if (
        !isPlainObject(value) ||
        (method === "roots/list" && !Array.isArray(value.roots)) ||
        (method === "elicitation/create" && !MCP_ELICITATION_ACTIONS.has(value.action)) ||
        (method === "sampling/createMessage" &&
          (typeof value.model !== "string" || value.role !== "assistant" || !value.content))
      ) {
        throw new MCPClientError("Invalid MCP input response");
      }
      responses.push([id, value]);
    }
    return Object.fromEntries(responses);
  }

  private checkInput(method: MCPInputMethod, params: JsonObject): void {
    const capability = this.capabilities[MCP_INPUT_CAPABILITIES[method]];
    if (!isPlainObject(capability)) throw new MCPClientError("MCP input capability was not declared");
    if (
      method === "sampling/createMessage" &&
      (!Array.isArray(params.messages) ||
        !params.messages.length ||
        typeof params.maxTokens !== "number" ||
        !Number.isInteger(params.maxTokens) ||
        params.maxTokens < 1 ||
        (("tools" in params || "toolChoice" in params) && !("tools" in capability)))
    ) {
      throw new MCPClientError("Invalid or unsupported MCP sampling request");
    }
    if (method === "elicitation/create") {
      const mode = params.mode ?? "form";
      const supported =
        mode === "form"
          ? "form" in capability || !Object.keys(capability).length
          : mode === "url" && "url" in capability;
      const valid =
        mode === "form"
          ? isPlainObject(params.requestedSchema) && params.requestedSchema.type === "object"
          : typeof params.url === "string" && parseHttpUrl(params.url) !== null;
      if (!supported || !valid || typeof params.message !== "string") {
        throw new MCPClientError("Invalid or unsupported MCP elicitation request");
      }
    }
  }

  private rememberTools(result: JsonObject): void {
    if (!Array.isArray(result.tools)) throw new MCPClientError("MCP tools/list did not return a tool array");
    result.tools = result.tools.filter((tool) => {
      if (!isPlainObject(tool) || typeof tool.name !== "string" || !isPlainObject(tool.inputSchema)) return false;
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
      if (typeof name === "string" && (this.toolHeaders.has(name) || this.invalidTools.has(name))) return;
      cursor = typeof result.nextCursor === "string" && !seen.has(result.nextCursor) ? result.nextCursor : undefined;
      if (cursor) seen.add(cursor);
    } while (cursor);
  }

  private rememberCapabilities(result: JsonObject, discovery = false, version = this.version): void {
    if (
      discovery &&
      ((result.resultType ?? "complete") !== "complete" ||
        !Array.isArray(result.supportedVersions) ||
        !result.supportedVersions.includes(version) ||
        !isPlainObject(result.capabilities))
    ) {
      throw new MCPClientError("Invalid MCP server/discover result");
    }
    this.serverCapabilities = isPlainObject(result.capabilities) ? result.capabilities : undefined;
  }

  async discover(capabilities?: JsonObject, options: MCPCallOptions = {}): Promise<unknown> {
    if (capabilities && this.connected && !this.sessionMode) {
      const { result } = await this.post("server/discover", {}, options.signal, false, {
        ...this.capabilities,
        ...capabilities,
      });
      this.rememberCapabilities(result, true);
      return result;
    }
    if (capabilities && !this.connected) Object.assign(this.capabilities, capabilities);
    return this.sendJsonRpc("server/discover", {}, options);
  }

  async initialize(capabilities?: JsonObject, options: MCPCallOptions = {}): Promise<unknown> {
    return this.discover(capabilities, options);
  }

  async close(): Promise<void> {
    this.generation += 1;
    const controller = this.negotiationController;
    this.negotiationController = undefined;
    this.connecting = undefined;
    controller?.abort(new Error("MCP client closed"));

    const ownedSessionId = this.sessionMode && this.sessionOwned ? this.sessionId : undefined;
    const version = this.version;
    this.sessionId = undefined;
    this.sessionOwned = false;
    this.connected = this.configuredMode === "stateless";
    if (this.configuredMode === "auto") {
      this.sessionMode = false;
      this.version = MCP_PROTOCOL_VERSION;
    }
    this.initialResult = undefined;
    this.serverCapabilities = undefined;

    if (!ownedSessionId) return;
    const headers = await this.requestHeaders();
    headers.set("mcp-protocol-version", version);
    headers.set("mcp-session-id", ownedSessionId);
    const response = await dispatchWithSignal(
      this.endpoint,
      {
        method: "DELETE",
        redirect: "manual",
        credentials: this.credentials,
        headers,
      },
      { fetchImpl: (input, reqInit) => this.transport(new Request(input, reqInit)) },
    );
    cancelUnusedBody(response);
    if (!response.ok && response.status !== 404 && response.status !== 405) {
      throw new MCPClientError("MCP session termination failed", { status: response.status });
    }
  }

  async listTools(cursor?: string, options: MCPCallOptions = {}): Promise<{ tools: unknown[]; nextCursor?: string }> {
    return this.sendJsonRpc("tools/list", { cursor }, options);
  }

  async callTool<T = unknown>(name: string, args: JsonObject = {}, options: MCPCallOptions = {}): Promise<T> {
    return this.sendJsonRpc("tools/call", { name, arguments: args }, options);
  }

  async listResources(
    cursor?: string,
    options: MCPCallOptions = {},
  ): Promise<{ resources: unknown[]; nextCursor?: string }> {
    return this.sendJsonRpc("resources/list", { cursor }, options);
  }

  async readResource(uri: string, options: MCPCallOptions = {}): Promise<unknown> {
    return this.sendJsonRpc("resources/read", { uri }, options);
  }

  async listPrompts(
    cursor?: string,
    options: MCPCallOptions = {},
  ): Promise<{ prompts: unknown[]; nextCursor?: string }> {
    return this.sendJsonRpc("prompts/list", { cursor }, options);
  }

  async getPrompt(name: string, args: JsonObject = {}, options: MCPCallOptions = {}): Promise<unknown> {
    return this.sendJsonRpc("prompts/get", { name, arguments: args }, options);
  }

  private async requireSkills(signal?: AbortSignal): Promise<void> {
    await this.prepare(signal);
    if (this.sessionMode) return;
    if (!this.serverCapabilities) await this.discover(undefined, { signal });
    const extensions = this.serverCapabilities?.extensions;
    if (!isPlainObject(extensions) || !isPlainObject(extensions[MCP_SKILLS])) {
      throw new MCPClientError("The MCP peer did not advertise the Skills extension");
    }
  }

  async listSkills(cursor?: string, options: MCPCallOptions = {}): Promise<{ skills: unknown[]; nextCursor?: string }> {
    await this.requireSkills(options.signal);
    return this.sendJsonRpc("skills/list", { cursor }, options);
  }

  async getSkill(nameOrUri: string, options: MCPCallOptions = {}): Promise<unknown> {
    await this.requireSkills(options.signal);
    return this.sendJsonRpc("skills/get", this.sessionMode ? { name: nameOrUri } : { uri: nameOrUri }, options);
  }

  async getTask(taskId: string, options: MCPCallOptions = {}): Promise<MCPTask> {
    return mcpTask(await this.sendJsonRpc<JsonObject>("tasks/get", { taskId }, options));
  }

  async updateTask(taskId: string, inputResponses: JsonObject, options: MCPCallOptions = {}): Promise<JsonObject> {
    await this.prepare(options.signal);
    return this.sendJsonRpc(
      "tasks/update",
      { taskId, [this.sessionMode ? "inputs" : "inputResponses"]: inputResponses },
      options,
    );
  }

  async cancelTask(taskId: string, options: MCPCallOptions = {}): Promise<JsonObject> {
    return this.sendJsonRpc("tasks/cancel", { taskId }, options);
  }

  async pollTask(
    taskId: string,
    options: { signal?: AbortSignal; timeoutMs?: number; onTask?: (task: MCPTask) => void | Promise<void> } = {},
  ): Promise<MCPTask> {
    const timeoutMs = options.timeoutMs ?? 30_000;
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new TypeError("MCP pollTask timeoutMs must be finite and positive");
    }
    const { deadline, clearDeadline } = createPollDeadline(timeoutMs);
    const { signal, cleanup } = combineSignals(deadline, options.signal);
    const submitted = new Set<string>();
    try {
      for (;;) {
        const task = await this.getTask(taskId, { signal });
        await options.onTask?.(task);
        if (MCP_TERMINAL_TASK_STATUSES.has(task.status)) return task;
        if (task.status === "input_required" && isPlainObject(task.inputRequests)) {
          const { pending, pendingKeys } = collectPendingInputs(task.inputRequests, submitted);
          if (pendingKeys.length > 0) {
            await this.updateTask(taskId, await this.resolveInputs(pending, task, signal), { signal });
            for (const key of pendingKeys) submitted.add(key);
          }
        }
        const interval = task.pollIntervalMs;
        await abortableDelay(
          typeof interval === "number" && Number.isFinite(interval) ? Math.max(1, interval) : 250,
          signal,
        );
      }
    } finally {
      clearDeadline?.();
      cleanup?.();
    }
  }
}

function createPollDeadline(timeoutMs: number): { deadline: AbortSignal; clearDeadline?: () => void } {
  if (typeof AbortSignal.timeout === "function") {
    return { deadline: AbortSignal.timeout(timeoutMs) };
  }
  const controller = new AbortController();
  const timer = setTimeout(() => {
    controller.abort(
      typeof DOMException !== "undefined"
        ? new DOMException("The operation timed out", "TimeoutError")
        : new Error("The operation timed out"),
    );
  }, timeoutMs);
  return { deadline: controller.signal, clearDeadline: () => clearTimeout(timer) };
}

function collectPendingInputs(
  requests: JsonObject,
  submitted: Set<string>,
): { pending: JsonObject; pendingKeys: string[] } {
  const pending: JsonObject = {};
  const pendingKeys: string[] = [];
  for (const key in requests) {
    if (Object.hasOwn(requests, key) && !submitted.has(key)) {
      pending[key] = requests[key];
      pendingKeys.push(key);
    }
  }
  return { pending, pendingKeys };
}
