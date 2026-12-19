import { name as sdkName, version as sdkVersion } from "../../package.json";
import { rpcObject } from "../agent/json";
import { ReconnectScheduler } from "../internal/reconnect";
import { ACPHttpTransport } from "./http_transport";
import {
  buildClientCapabilities,
  isStopReason,
  optionalNullableString,
  parseAgentCapabilities,
  parseAuthMethods,
  parseConfigOptions,
  parseImplementationInfo,
  parseSessionModes,
  parseUsage,
  requestKey,
  validateConnectTokenParam,
  validatePositiveFinite,
} from "./parsers";
import { ACPReverseRpcDispatcher } from "./reverse_rpc";
import {
  ACP_DEFAULT_CONNECT_TOKEN_PARAM,
  ACP_PROTOCOL_VERSION,
  ACP_REQUEST_CANCELLED,
  ACP_UNSUPPORTED_PROTOCOL_VERSION,
  type ACPAgentCapabilities,
  type ACPAuthenticateResult,
  type ACPAuthStatusResult,
  type ACPClientCapabilities,
  ACPClientError,
  type ACPClientOptions,
  type ACPContentBlock,
  type ACPFilesystemHandler,
  type ACPImplementationInfo,
  type ACPInitializeOptions,
  type ACPInitializeResult,
  type ACPListSessionsOptions,
  type ACPLoadSessionOptions,
  type ACPNewSessionOptions,
  type ACPPermissionHandler,
  type ACPPromptOptions,
  type ACPPromptResult,
  type ACPSessionInfo,
  type ACPSessionListResult,
  type ACPSessionResult,
  type ACPSetConfigOptionResult,
  type ACPTerminalHandler,
  type ACPTransportMode,
  type ACPUpdateHandler,
  type ACPWebSocketLike,
  DEFAULT_CONNECT_TIMEOUT_MS,
  DEFAULT_REQUEST_TIMEOUT_MS,
  JSONRPC_INTERNAL_ERROR,
  JSONRPC_METHOD_NOT_FOUND,
  type PendingRequest,
  type RequestId,
} from "./types";
import { ACPWebSocketTransport } from "./ws_transport";

const NO_HANDLERS: readonly ACPUpdateHandler[] = [];
const DEFAULT_MAX_RECONNECT_ATTEMPTS = 20;
const DEFAULT_RECONNECT_BASE_DELAY_MS = 500;
const DEFAULT_RECONNECT_MAX_DELAY_MS = 30_000;
const VALID_TRANSPORTS: ReadonlySet<string> = new Set(["websocket", "http", "auto"]);

/** Browser-ready bidirectional WebSocket and Streamable HTTP client for Agent Client Protocol (ACP) v1. */
export class ACPClient {
  private readonly transportMode: ACPTransportMode;
  private readonly autoReconnect: boolean;
  private readonly onReconnect?: () => void;
  private readonly reconnectScheduler: ReconnectScheduler;
  private readonly clientInfo: ACPImplementationInfo;
  private readonly clientCapabilities?: ACPClientCapabilities;
  private readonly requestTimeoutMs: number;
  private readonly onCloseCallback?: (event: { code: number; reason: string }) => void;
  private readonly filesystemHandler?: ACPFilesystemHandler;
  private readonly terminalHandler?: ACPTerminalHandler;

  private readonly wsTransport: ACPWebSocketTransport;
  private readonly httpTransport: ACPHttpTransport;
  private readonly reverseRpc: ACPReverseRpcDispatcher;

  private activeTransport: "websocket" | "http";
  private connectPromise: Promise<void> | null = null;
  private state: "idle" | "connecting" | "open" | "reconnecting" | "closed" = "idle";
  private manuallyClosed = false;
  private hasOpenedOnce = false;
  private isReconnectingAttempt = false;
  private closeEventEmitted = false;
  private nextId = 0;

  private readonly pending = new Map<string, PendingRequest>();
  private readonly globalUpdateHandlers = new Set<ACPUpdateHandler>();
  private readonly sessionUpdateHandlers = new Map<string, Set<ACPUpdateHandler>>();
  private permissionHandler: ACPPermissionHandler | null;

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

    const transportMode = resolved.transport ?? "websocket";
    if (!VALID_TRANSPORTS.has(transportMode)) {
      throw new TypeError(`Unsupported ACP transport mode: ${String(transportMode)}`);
    }
    if (
      resolved.maxReconnectAttempts !== undefined &&
      (!Number.isInteger(resolved.maxReconnectAttempts) || resolved.maxReconnectAttempts < 0)
    ) {
      throw new TypeError("maxReconnectAttempts must be a non-negative integer");
    }

    this.transportMode = transportMode;
    this.activeTransport = transportMode === "http" ? "http" : "websocket";
    this.autoReconnect = resolved.autoReconnect ?? false;
    this.onReconnect = resolved.onReconnect;
    this.reconnectScheduler = new ReconnectScheduler(
      resolved.maxReconnectAttempts ?? DEFAULT_MAX_RECONNECT_ATTEMPTS,
      DEFAULT_RECONNECT_BASE_DELAY_MS,
      DEFAULT_RECONNECT_MAX_DELAY_MS,
    );
    this.clientInfo = resolved.clientInfo ?? { name: sdkName, version: sdkVersion };
    this.clientCapabilities = resolved.clientCapabilities;
    this.requestTimeoutMs = validatePositiveFinite(
      resolved.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
      "requestTimeoutMs",
    );
    const connectTimeoutMs = validatePositiveFinite(
      resolved.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS,
      "connectTimeoutMs",
    );
    this.permissionHandler = resolved.onPermissionRequest ?? null;
    this.filesystemHandler = resolved.filesystemHandler;
    this.terminalHandler = resolved.terminalHandler;
    this.onCloseCallback = resolved.onClose;

    if (resolved.onUpdate) {
      this.globalUpdateHandlers.add(resolved.onUpdate);
    }

    this.reverseRpc = new ACPReverseRpcDispatcher({
      isClosed: () => this.isClosed,
      takePending: (key) => this.takePending(key),
      sendSuccessReply: (id, result) => this.sendSuccessReply(id, result),
      sendErrorReply: (id, code, message, data) => this.sendErrorReply(id, code, message, data),
      getPermissionHandler: () => this.permissionHandler,
      getFilesystemHandler: () => this.filesystemHandler,
      getTerminalHandler: () => this.terminalHandler,
      getUpdateHandlers: (sessionId) => this.collectUpdateHandlers(sessionId),
      onProtocolError: resolved.onProtocolError,
    });

    this.wsTransport = new ACPWebSocketTransport({
      url: resolved.url,
      connectToken: resolved.connectToken,
      connectTokenParam: validateConnectTokenParam(resolved.connectTokenParam ?? ACP_DEFAULT_CONNECT_TOKEN_PARAM),
      allowedOrigins: resolved.allowedOrigins ? [...resolved.allowedOrigins] : undefined,
      allowInsecureLoopback: resolved.allowInsecureLoopback ?? false,
      protocols: Array.isArray(resolved.protocols) ? [...resolved.protocols] : resolved.protocols,
      connectTimeoutMs,
      webSocketFactory: resolved.webSocketFactory,
      isClosed: () => this.state === "closed",
      onSocketOpened: () => {
        this.state = "open";
      },
      onSocketMessage: (rawData) => {
        this.reverseRpc.handleRawMessage(rawData);
      },
      onSocketError: (socket, error) => this.handleSocketFailure(socket, error),
      onSocketClose: (socket, code, reason, error) => this.handleSocketClose(socket, code, reason, error),
      onConnectTimeout: () => {
        const isAutoFallback =
          this.transportMode === "auto" && !this.hasOpenedOnce && this.httpTransport.canFallbackToHttp();
        if (!isAutoFallback && !this.isReconnectingAttempt) {
          this.state = "closed";
        }
      },
      onConnectAbort: () => {
        this.state = "closed";
      },
    });

    this.httpTransport = new ACPHttpTransport({
      url: resolved.url,
      httpUrlOption: resolved.httpUrl,
      customHeaders: resolved.headers ? { ...resolved.headers } : undefined,
      fetchImpl: resolved.fetch,
      requestTimeoutMs: this.requestTimeoutMs,
      isClosedOrManuallyClosed: () => this.manuallyClosed || this.state === "closed",
      nextRequestId: () => {
        this.nextId += 1;
        return this.nextId;
      },
      setPending: (key, entry) => {
        this.pending.set(key, entry);
      },
      takePending: (key) => this.takePending(key),
      processDecodedPayload: (text) => this.reverseRpc.processDecodedPayload(text),
      waitForNotificationQueue: () => this.reverseRpc.waitForNotificationQueue(),
      reportProtocolError: (code, message, replyId) => this.reverseRpc.reportProtocolError(code, message, replyId),
      onSseOpened: (isReconnect) => {
        this.state = "open";
        this.hasOpenedOnce = true;
        this.reconnectScheduler.opened();
        if (isReconnect) {
          this.onReconnect?.();
        }
      },
      onSseExit: (error) => this.handleHttpSseExit(error),
    });
  }

  get isConnected(): boolean {
    if (this.state !== "open") {
      return false;
    }
    if (this.activeTransport === "http") {
      return true;
    }
    return this.wsTransport.isOpen;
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

  /** Open the underlying ACP transport connection, appending any single-use connect token for WebSockets. */
  async connect(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) {
      throw new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED });
    }
    if (this.state === "open") {
      return;
    }
    if (this.state === "closed") {
      throw new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED });
    }
    if (this.connectPromise) {
      return signal ? this.wsTransport.raceConnectWithAbort(this.connectPromise, signal) : this.connectPromise;
    }

    const wasReconnecting = this.state === "reconnecting";
    if (wasReconnecting) {
      this.reconnectScheduler.cancel();
    }
    this.cachedAgentCapabilities = undefined;
    this.cachedProtocolVersion = undefined;
    this.manuallyClosed = false;
    this.state = "connecting";

    if (this.activeTransport === "http") {
      await this.connectHttp(wasReconnecting, signal);
      return;
    }
    await this.connectWebSocket(wasReconnecting, signal);
  }

  /** Close the ACP connection (sending HTTP `DELETE` if active), stop reconnects, and reject pending requests. */
  close(code = 1000, reason = ""): void {
    if (this.state === "closed") {
      return;
    }
    this.manuallyClosed = true;
    this.reconnectScheduler.cancel();

    const activeHttpSessionId = this.activeTransport === "http" ? this.httpTransport.sessionId : undefined;
    this.state = "closed";
    this.cachedAgentCapabilities = undefined;
    this.cachedProtocolVersion = undefined;
    this.httpTransport.clearSession();
    this.httpTransport.stopHttpSseStream();
    this.reverseRpc.reset();

    this.failAllPending(new ACPClientError("ACP client closed", { code: ACP_REQUEST_CANCELLED }));
    this.wsTransport.close(code, reason);

    if (activeHttpSessionId) {
      void this.httpTransport.sendHttpDeleteBestEffort(activeHttpSessionId);
    }

    this.emitCloseOnce({ code, reason });
  }

  /** Perform the ACP `initialize` handshake with `protocolVersion: 1`. */
  async initialize(options: ACPInitializeOptions = {}): Promise<ACPInitializeResult> {
    if (this.state === "idle" || this.state === "reconnecting") {
      await this.connect(options.signal);
    }
    const params = {
      protocolVersion: options.protocolVersion ?? ACP_PROTOCOL_VERSION,
      clientCapabilities: buildClientCapabilities(options.clientCapabilities ?? this.clientCapabilities, {
        filesystemHandler: this.filesystemHandler,
        terminalHandler: this.terminalHandler,
      }),
      clientInfo: options.clientInfo ?? this.clientInfo,
    };
    const raw = await this.sendRequest("initialize", params, options.signal);
    if (!rpcObject(raw) || !Number.isInteger(raw.protocolVersion) || typeof raw.protocolVersion !== "number") {
      throw new ACPClientError("Invalid ACP initialize response", { code: JSONRPC_INTERNAL_ERROR });
    }
    if (raw.protocolVersion !== ACP_PROTOCOL_VERSION) {
      throw new ACPClientError(`Unsupported ACP protocol version: ${raw.protocolVersion}`, {
        code: ACP_UNSUPPORTED_PROTOCOL_VERSION,
      });
    }
    const result: ACPInitializeResult = {
      protocolVersion: raw.protocolVersion,
      agentCapabilities: parseAgentCapabilities(raw.agentCapabilities),
      agentInfo: parseImplementationInfo(raw.agentInfo),
      authMethods: parseAuthMethods(raw.authMethods),
    };
    this.cachedProtocolVersion = result.protocolVersion;
    this.cachedAgentCapabilities = result.agentCapabilities;
    if (this.activeTransport === "http" && this.httpTransport.sessionId && this.state === "open") {
      this.httpTransport.startHttpSseStream();
    }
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

  private assertSessionCapability(
    method: "session/load" | "session/resume" | "session/list" | "session/fork" | "session/close",
  ): void {
    const caps = this.cachedAgentCapabilities;
    if (caps === undefined) {
      return;
    }
    const supported =
      method === "session/load"
        ? caps.loadSession === true
        : method === "session/list"
          ? caps.sessionCapabilities?.list != null
          : method === "session/resume"
            ? caps.sessionCapabilities?.resume != null
            : method === "session/fork"
              ? caps.sessionCapabilities?.fork != null
              : caps.sessionCapabilities?.close != null;
    if (!supported) {
      throw new ACPClientError(`ACP agent does not advertise capability for ${method}`, {
        code: JSONRPC_METHOD_NOT_FOUND,
      });
    }
  }

  /** Load an existing ACP session and replay history updates to `options.onUpdate` in FIFO order. */
  async loadSession(sessionId: string, cwd: string, options: ACPLoadSessionOptions = {}): Promise<ACPSessionResult> {
    this.assertSessionCapability("session/load");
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
        () => this.sendCancelBestEffort(sessionId),
      );
      return this.parseSessionResult(raw, "session/load");
    } finally {
      unsubscribe?.();
    }
  }

  /** Reattach to an existing ACP session without history replay. */
  async resumeSession(sessionId: string, cwd: string, signal?: AbortSignal): Promise<ACPSessionResult> {
    this.assertSessionCapability("session/resume");
    const raw = await this.sendRequest("session/resume", { sessionId, cwd }, signal);
    return this.parseSessionResult(raw, "session/resume");
  }

  /** List stored sessions visible to the caller. */
  async listSessions(options: ACPListSessionsOptions = {}): Promise<ACPSessionListResult> {
    this.assertSessionCapability("session/list");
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
    this.assertSessionCapability("session/fork");
    const params: Record<string, unknown> = { sessionId };
    if (options.cwd !== undefined) {
      params.cwd = options.cwd;
    }
    const raw = await this.sendRequest("session/fork", params, options.signal);
    return this.parseSessionResult(raw, "session/fork");
  }

  /** Close and delete a session on the ACP server. */
  async closeSession(sessionId: string, signal?: AbortSignal): Promise<Record<string, unknown>> {
    this.assertSessionCapability("session/close");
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
        () => this.sendCancelBestEffort(sessionId),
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
    await this.sendNotification("session/cancel", { sessionId });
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

  private async connectHttp(wasReconnecting: boolean, signal?: AbortSignal): Promise<void> {
    const promise = this.httpTransport.openHttpConnection(wasReconnecting, signal);
    this.connectPromise = promise;
    try {
      await promise;
    } catch (error) {
      this.handleConnectFailure(wasReconnecting, error, signal);
      throw error;
    } finally {
      if (this.connectPromise === promise) {
        this.connectPromise = null;
      }
    }
  }

  private async connectWebSocket(wasReconnecting: boolean, signal?: AbortSignal): Promise<void> {
    const promise = this.wsTransport.openSocket(signal);
    this.connectPromise = promise;
    this.isReconnectingAttempt = wasReconnecting;
    try {
      await promise;
      this.hasOpenedOnce = true;
      this.reconnectScheduler.opened();
      if (wasReconnecting) {
        this.onReconnect?.();
      }
    } catch (error) {
      if (this.tryFallbackToHttp(wasReconnecting, error, signal)) {
        return;
      }
      this.handleConnectFailure(wasReconnecting, error, signal);
      throw error;
    } finally {
      this.isReconnectingAttempt = false;
      if (this.connectPromise === promise) {
        this.connectPromise = null;
      }
    }
  }

  private handleConnectFailure(wasReconnecting: boolean, error: unknown, signal?: AbortSignal): void {
    if (this.state !== "connecting") {
      return;
    }
    if (wasReconnecting && this.autoReconnect && !this.manuallyClosed && !signal?.aborted) {
      const reason = error instanceof Error ? error.message : "ACP reconnect failed";
      if (this.scheduleReconnect(1006, reason)) {
        return;
      }
      this.state = "closed";
      this.failAllPending(
        error instanceof ACPClientError
          ? error
          : new ACPClientError("ACP reconnect exhausted", { code: ACP_REQUEST_CANCELLED }),
      );
      this.emitCloseOnce({ code: 1006, reason });
      return;
    }
    this.state = "closed";
  }

  private tryFallbackToHttp(wasReconnecting: boolean, error: unknown, signal?: AbortSignal): boolean {
    if (
      this.transportMode !== "auto" ||
      wasReconnecting ||
      signal?.aborted ||
      this.manuallyClosed ||
      !(error instanceof ACPClientError) ||
      !this.httpTransport.canFallbackToHttp()
    ) {
      return false;
    }
    this.activeTransport = "http";
    this.wsTransport.clearSocket();
    this.httpTransport.resolveFetch();
    this.state = "open";
    this.hasOpenedOnce = true;
    this.reconnectScheduler.opened();
    return true;
  }

  private handleSocketFailure(socket: ACPWebSocketLike, error: ACPClientError): void {
    if (this.wsTransport.socket !== socket && this.state === "closed") {
      return;
    }
    const isInitialAutoFallback =
      this.state === "connecting" &&
      this.transportMode === "auto" &&
      !this.hasOpenedOnce &&
      this.httpTransport.canFallbackToHttp();
    const keepForReconnect =
      !this.manuallyClosed && (this.isReconnectingAttempt || (this.autoReconnect && this.state === "open"));
    if (!isInitialAutoFallback && !keepForReconnect) {
      this.state = "closed";
    }
    this.failAllPending(error);
  }

  private handleSocketClose(socket: ACPWebSocketLike, code: number, reason: string, error: ACPClientError): void {
    this.wsTransport.clearIfMatches(socket);
    this.wsTransport.detachSocketHandlers(socket);
    this.cachedAgentCapabilities = undefined;
    this.cachedProtocolVersion = undefined;
    this.reverseRpc.reset();
    this.failAllPending(error);

    if (this.state === "connecting") {
      const canFallback =
        this.transportMode === "auto" && !this.hasOpenedOnce && this.httpTransport.canFallbackToHttp();
      if (!canFallback && !this.isReconnectingAttempt) {
        this.state = "closed";
        this.emitCloseOnce({ code, reason });
      }
      return;
    }

    if (this.autoReconnect && !this.manuallyClosed && this.state !== "closed") {
      if (this.scheduleReconnect(code, reason)) {
        return;
      }
    }

    this.reconnectScheduler.cancel();
    this.state = "closed";
    this.emitCloseOnce({ code, reason });
  }

  private handleHttpSseExit(error: unknown): void {
    if (this.manuallyClosed || this.state === "closed" || this.isReconnectingAttempt) {
      return;
    }
    if (this.autoReconnect && this.httpTransport.sessionId) {
      const reason = error instanceof Error ? error.message : "ACP HTTP SSE stream closed";
      if (!this.scheduleReconnect(1006, reason)) {
        this.state = "closed";
        this.failAllPending(new ACPClientError("ACP HTTP SSE reconnect exhausted", { code: ACP_REQUEST_CANCELLED }));
        this.emitCloseOnce({ code: 1006, reason });
      }
    }
  }

  private scheduleReconnect(code: number, reason: string): boolean {
    this.reconnectScheduler.closed();
    const scheduled = this.reconnectScheduler.schedule(() => {
      void this.attemptReconnect(code, reason);
    });
    if (scheduled) {
      this.state = "reconnecting";
    }
    return scheduled;
  }

  private async attemptReconnect(lastCode: number, lastReason: string): Promise<void> {
    if (this.manuallyClosed || this.state === "closed" || this.state === "open" || this.connectPromise) {
      return;
    }
    this.state = "connecting";
    this.isReconnectingAttempt = true;
    const promise =
      this.activeTransport === "http"
        ? this.httpTransport.openHttpSseConnection(undefined, true)
        : this.wsTransport.openSocket();
    this.connectPromise = promise;
    try {
      await promise;
      if (this.activeTransport === "websocket") {
        this.reconnectScheduler.opened();
        this.onReconnect?.();
      }
    } catch (error) {
      if (this.manuallyClosed || this.isClosed) {
        return;
      }
      const nextReason = error instanceof Error ? error.message : lastReason;
      if (!this.scheduleReconnect(lastCode, nextReason)) {
        this.state = "closed";
        this.failAllPending(
          error instanceof ACPClientError
            ? error
            : new ACPClientError("ACP reconnect exhausted", { code: ACP_REQUEST_CANCELLED }),
        );
        this.emitCloseOnce({ code: lastCode, reason: nextReason });
      }
    } finally {
      this.isReconnectingAttempt = false;
      if (this.connectPromise === promise) {
        this.connectPromise = null;
      }
    }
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
      clearTimeout(entry.timer);
      entry.cleanupAbort?.();
      entry.abort?.();
      entry.reject(error);
    }
    this.pending.clear();
  }

  private takePending(key: string): PendingRequest | undefined {
    const pending = this.pending.get(key);
    if (pending) {
      this.pending.delete(key);
      clearTimeout(pending.timer);
      pending.cleanupAbort?.();
    }
    return pending;
  }

  private sendCancelBestEffort(sessionId: string): void {
    if (this.state !== "open") {
      return;
    }
    if (this.activeTransport === "http") {
      if (!this.httpTransport.sessionId) {
        return;
      }
      void this.httpTransport.sendHttpNotification("session/cancel", { sessionId }).catch(() => undefined);
      return;
    }
    if (!this.wsTransport.isOpen) {
      return;
    }
    try {
      this.wsTransport.sendFrame({ jsonrpc: "2.0", method: "session/cancel", params: { sessionId } });
    } catch {
      // Best-effort cancel when transport closes concurrently.
    }
  }

  private sendNotification(method: string, params: Record<string, unknown>): void | Promise<void> {
    this.assertOpenForSend();
    if (this.activeTransport === "http") {
      return this.httpTransport.sendHttpNotification(method, params);
    }
    this.wsTransport.sendFrame({ jsonrpc: "2.0", method, params });
  }

  private sendRequest(
    method: string,
    params: Record<string, unknown>,
    signal?: AbortSignal,
    onAbortNotify?: () => void,
  ): Promise<unknown> {
    if (signal?.aborted) {
      return Promise.reject(new ACPClientError(`ACP request "${method}" aborted`, { code: ACP_REQUEST_CANCELLED }));
    }
    try {
      this.assertOpenForSend();
    } catch (error) {
      return Promise.reject(error);
    }

    if (this.activeTransport === "http") {
      return this.httpTransport.sendHttpRequest(method, params, signal, onAbortNotify);
    }

    this.nextId += 1;
    const id = this.nextId;
    const key = requestKey(id);

    return new Promise<unknown>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.takePending(key);
        reject(new ACPClientError(`ACP request "${method}" timed out`, { code: ACP_REQUEST_CANCELLED }));
      }, this.requestTimeoutMs);

      let cleanupAbort: (() => void) | undefined;
      if (signal) {
        const onAbort = () => {
          this.takePending(key);
          onAbortNotify?.();
          reject(new ACPClientError(`ACP request "${method}" aborted`, { code: ACP_REQUEST_CANCELLED }));
        };
        signal.addEventListener("abort", onAbort, { once: true });
        cleanupAbort = () => {
          signal.removeEventListener("abort", onAbort);
        };
      }

      this.pending.set(key, { resolve, reject, timer, cleanupAbort });

      try {
        this.wsTransport.sendFrame({ jsonrpc: "2.0", id, method, params });
      } catch (error) {
        this.takePending(key);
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
    if (this.activeTransport === "http") {
      if (this.state !== "open") {
        throw new ACPClientError("ACP client is not connected", { code: ACP_REQUEST_CANCELLED });
      }
      return;
    }
    if (this.state !== "open" || !this.wsTransport.isOpen) {
      throw new ACPClientError("ACP client is not connected", { code: ACP_REQUEST_CANCELLED });
    }
  }

  private sendSuccessReply(id: RequestId, result: unknown): void {
    if (this.state === "closed") {
      return;
    }
    if (this.activeTransport === "http") {
      if (!this.httpTransport.sessionId) {
        return;
      }
      void this.httpTransport.postHttpReply({ jsonrpc: "2.0", id, result }).catch(() => undefined);
      return;
    }
    if (!this.wsTransport.isOpen) {
      return;
    }
    try {
      this.wsTransport.sendFrame({ jsonrpc: "2.0", id, result });
    } catch {
      // Transport closed while attempting to send reply.
    }
  }

  private sendErrorReply(id: RequestId | null, code: number, message: string, data?: unknown): void {
    if (this.state === "closed") {
      return;
    }
    const errorObj: Record<string, unknown> = { code, message };
    if (data !== undefined) {
      errorObj.data = data;
    }
    if (this.activeTransport === "http") {
      if (id === null || !this.httpTransport.sessionId) {
        return;
      }
      void this.httpTransport.postHttpReply({ jsonrpc: "2.0", id, error: errorObj }).catch(() => undefined);
      return;
    }
    if (!this.wsTransport.isOpen) {
      return;
    }
    try {
      this.wsTransport.sendFrame({ jsonrpc: "2.0", id, error: errorObj });
    } catch {
      // Transport closed while attempting to send error reply.
    }
  }

  private collectUpdateHandlers(sessionId: string): readonly ACPUpdateHandler[] {
    const local = this.sessionUpdateHandlers.get(sessionId);
    if (!local?.size) return this.globalUpdateHandlers.size ? [...this.globalUpdateHandlers] : NO_HANDLERS;
    return this.globalUpdateHandlers.size ? [...this.globalUpdateHandlers, ...local] : [...local];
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
