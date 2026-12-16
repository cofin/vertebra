import { name as sdkName, version as sdkVersion } from "../../package.json";
import { rpcObject } from "../agent/json";
import {
  appendQueryParameter,
  buildClientCapabilities,
  decodeSocketPayload,
  extractRpcError,
  isStopReason,
  isValidRequestId,
  normalizePermissionOutcome,
  optionalNullableString,
  parseAgentCapabilities,
  parseAuthMethods,
  parseConfigOptions,
  parseImplementationInfo,
  parsePermissionRequest,
  parseSessionModes,
  parseSessionUpdate,
  parseUsage,
  requestKey,
  validateConnectTokenParam,
  validateConnectTokenTarget,
  validatePositiveFinite,
} from "./parsers";
import {
  ACP_DEFAULT_CONNECT_TOKEN_PARAM,
  ACP_PROTOCOL_VERSION,
  ACP_REQUEST_CANCELLED,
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
  type ACPPermissionOutcome,
  type ACPPromptOptions,
  type ACPPromptResult,
  type ACPProtocolErrorHandler,
  type ACPReadTextFileParams,
  type ACPSessionInfo,
  type ACPSessionListResult,
  type ACPSessionResult,
  type ACPSessionUpdate,
  type ACPSetConfigOptionResult,
  type ACPTerminalCreateParams,
  type ACPTerminalHandler,
  type ACPUpdateHandler,
  type ACPWebSocketLike,
  DEFAULT_CONNECT_TIMEOUT_MS,
  DEFAULT_REQUEST_TIMEOUT_MS,
  JSONRPC_INTERNAL_ERROR,
  JSONRPC_INVALID_PARAMS,
  JSONRPC_INVALID_REQUEST,
  JSONRPC_METHOD_NOT_FOUND,
  JSONRPC_PARSE_ERROR,
  type PendingRequest,
  type RequestId,
  WS_CLOSED,
  WS_OPEN,
} from "./types";

const NO_HANDLERS: readonly ACPUpdateHandler[] = [];

function isPromiseLike(value: unknown): value is PromiseLike<void> {
  return (
    value !== null &&
    (typeof value === "object" || typeof value === "function") &&
    typeof (value as { then?: unknown }).then === "function"
  );
}

/** Browser-ready bidirectional WebSocket client for Agent Client Protocol (ACP) v1. */
export class ACPClient {
  private readonly url: string;
  private readonly connectToken?: ACPClientOptions["connectToken"];
  private readonly connectTokenParam: string;
  private readonly allowedOrigins?: readonly string[];
  private readonly allowInsecureLoopback: boolean;
  private readonly protocols?: string | string[];
  private readonly clientInfo: ACPImplementationInfo;
  private readonly clientCapabilities?: ACPClientCapabilities;
  private readonly requestTimeoutMs: number;
  private readonly connectTimeoutMs: number;
  private readonly onProtocolError?: ACPProtocolErrorHandler;
  private readonly onCloseCallback?: (event: { code: number; reason: string }) => void;
  private readonly webSocketFactory?: ACPClientOptions["webSocketFactory"];
  private readonly filesystemHandler?: ACPFilesystemHandler;
  private readonly terminalHandler?: ACPTerminalHandler;

  private ws: ACPWebSocketLike | null = null;
  private connectPromise: Promise<void> | null = null;
  private state: "idle" | "connecting" | "open" | "closed" = "idle";
  private closeEventEmitted = false;
  private nextId = 0;

  private readonly pending = new Map<string, PendingRequest>();
  private readonly globalUpdateHandlers = new Set<ACPUpdateHandler>();
  private readonly sessionUpdateHandlers = new Map<string, Set<ACPUpdateHandler>>();
  private permissionHandler: ACPPermissionHandler | null;

  private frameDecodeQueue: Promise<void> = Promise.resolve();
  private pendingFrameDecodes = 0;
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
    this.allowedOrigins = resolved.allowedOrigins ? [...resolved.allowedOrigins] : undefined;
    this.allowInsecureLoopback = resolved.allowInsecureLoopback ?? false;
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
    this.filesystemHandler = resolved.filesystemHandler;
    this.terminalHandler = resolved.terminalHandler;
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
      if (!signal) {
        return this.connectPromise;
      }
      return this.raceConnectWithAbort(this.connectPromise, signal);
    }

    this.state = "connecting";
    const promise = this.openSocket(signal);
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
        () => this.sendCancelBestEffort(sessionId),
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

  private raceConnectWithAbort(connectPromise: Promise<void>, signal: AbortSignal): Promise<void> {
    if (signal.aborted) {
      return Promise.reject(new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED }));
    }
    return new Promise<void>((resolve, reject) => {
      const onAbort = () => {
        reject(new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED }));
      };
      signal.addEventListener("abort", onAbort, { once: true });
      connectPromise.then(
        () => {
          signal.removeEventListener("abort", onAbort);
          resolve();
        },
        (error: unknown) => {
          signal.removeEventListener("abort", onAbort);
          reject(error);
        },
      );
    });
  }

  private async resolveConnectToken(signal?: AbortSignal): Promise<string> {
    if (typeof this.connectToken !== "function") {
      return this.connectToken ?? "";
    }
    const tokenPromise = Promise.resolve(this.connectToken());
    if (!signal) {
      return tokenPromise;
    }
    return new Promise<string>((resolve, reject) => {
      if (signal.aborted) {
        reject(new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED }));
        return;
      }
      const onAbort = () => {
        reject(new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED }));
      };
      signal.addEventListener("abort", onAbort, { once: true });
      tokenPromise.then(
        (token) => {
          signal.removeEventListener("abort", onAbort);
          resolve(token);
        },
        (error: unknown) => {
          signal.removeEventListener("abort", onAbort);
          reject(error);
        },
      );
    });
  }

  private async openSocket(signal?: AbortSignal): Promise<void> {
    let targetUrl = this.url;
    if (this.connectToken !== undefined) {
      targetUrl = validateConnectTokenTarget(targetUrl, {
        allowedOrigins: this.allowedOrigins,
        allowInsecureLoopback: this.allowInsecureLoopback,
      });
      const token = await this.resolveConnectToken(signal);
      if (this.state === "closed") {
        throw new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED });
      }
      if (signal?.aborted) {
        throw new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED });
      }
      if (token) {
        targetUrl = appendQueryParameter(targetUrl, this.connectTokenParam, token);
      }
    }

    if (signal?.aborted) {
      throw new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED });
    }

    const socket = this.createSocket(targetUrl);
    try {
      socket.binaryType = "arraybuffer";
    } catch {
      // Ignore read-only binaryType on custom socket adapters.
    }
    this.ws = socket;

    await new Promise<void>((resolve, reject) => {
      let settled = false;
      let onAbort: (() => void) | undefined;
      const timer = setTimeout(() => {
        if (settled) {
          return;
        }
        settled = true;
        if (onAbort) {
          signal?.removeEventListener("abort", onAbort);
        }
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
        if (onAbort) {
          signal?.removeEventListener("abort", onAbort);
        }
        if (err) {
          reject(err);
        } else {
          resolve();
        }
      };

      if (signal) {
        onAbort = () => {
          if (settled) {
            return;
          }
          this.state = "closed";
          this.ws = null;
          this.detachSocketHandlers(socket);
          try {
            socket.close(1000, "Connection aborted");
          } catch {
            // Ignore close errors after connect abort.
          }
          finish(new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED }));
        };
        if (signal.aborted) {
          onAbort();
          return;
        }
        signal.addEventListener("abort", onAbort, { once: true });
      }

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
      clearTimeout(entry.timer);
      entry.cleanupAbort?.();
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
    if (this.state !== "open" || !this.ws || this.ws.readyState !== WS_OPEN) {
      return;
    }
    try {
      this.sendFrame({ jsonrpc: "2.0", method: "session/cancel", params: { sessionId } });
    } catch {
      // Best-effort cancel when transport closes concurrently.
    }
  }

  private sendNotification(method: string, params: Record<string, unknown>): void {
    this.assertOpenForSend();
    this.sendFrame({ jsonrpc: "2.0", method, params });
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
        this.sendFrame({ jsonrpc: "2.0", id, method, params });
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

  private sendSuccessReply(id: RequestId, result: unknown): void {
    if (this.state === "closed" || !this.ws || this.ws.readyState !== WS_OPEN) {
      return;
    }
    try {
      this.sendFrame({ jsonrpc: "2.0", id, result });
    } catch {
      // Transport closed while attempting to send reply.
    }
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
    const isBlob = typeof Blob !== "undefined" && rawData instanceof Blob;
    if (!isBlob && this.pendingFrameDecodes === 0) {
      this.processDecodedPayload(decodeSocketPayload(rawData));
      return;
    }
    const run = async (): Promise<void> => {
      if (this.isClosed) {
        return;
      }
      if (isBlob) {
        try {
          const buffer = await rawData.arrayBuffer();
          if (this.isClosed) {
            return;
          }
          this.processDecodedPayload(decodeSocketPayload(buffer));
        } catch {
          if (!this.isClosed) {
            this.reportProtocolError(JSONRPC_PARSE_ERROR, "Failed to decode binary Blob frame");
          }
        }
        return;
      }
      this.processDecodedPayload(decodeSocketPayload(rawData));
    };
    const chained = this.pendingFrameDecodes > 0 ? this.frameDecodeQueue.then(run) : run();
    this.pendingFrameDecodes += 1;
    this.frameDecodeQueue = chained.finally(() => {
      this.pendingFrameDecodes -= 1;
    });
  }

  private processDecodedPayload(text: string | null): void {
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

    const pending = this.takePending(requestKey(rawId));
    if (!pending) {
      return;
    }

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

    if (this.pendingNotifications > 0) {
      this.queueNotification(this.notificationQueue.then(() => this.dispatchSessionUpdate(sessionId, update)));
    } else {
      const pending = this.dispatchSessionUpdate(sessionId, update);
      if (pending) this.queueNotification(pending);
    }
  }

  private queueNotification(pending: Promise<void>): void {
    this.pendingNotifications += 1;
    this.notificationQueue = pending.finally(() => {
      this.pendingNotifications -= 1;
    });
  }

  private collectUpdateHandlers(sessionId: string): readonly ACPUpdateHandler[] {
    const local = this.sessionUpdateHandlers.get(sessionId);
    if (!local?.size) return this.globalUpdateHandlers.size ? [...this.globalUpdateHandlers] : NO_HANDLERS;
    return this.globalUpdateHandlers.size ? [...this.globalUpdateHandlers, ...local] : [...local];
  }

  private dispatchSessionUpdate(sessionId: string, update: ACPSessionUpdate): void | Promise<void> {
    const handlers = this.collectUpdateHandlers(sessionId);
    for (let i = 0; i < handlers.length; i++) {
      const handler = handlers[i];
      if (!handler) continue;
      try {
        const outcome = handler(update, sessionId);
        if (isPromiseLike(outcome)) {
          return Promise.resolve(outcome)
            .catch((error: unknown) => this.reportUpdateHandlerError(error))
            .then(() => this.runRemainingHandlersAsync(handlers, i + 1, sessionId, update));
        }
      } catch (error) {
        this.reportUpdateHandlerError(error);
      }
    }
  }

  private async runRemainingHandlersAsync(
    handlers: readonly ACPUpdateHandler[],
    start: number,
    sessionId: string,
    update: ACPSessionUpdate,
  ): Promise<void> {
    for (let i = start; i < handlers.length; i++) {
      try {
        await handlers[i]?.(update, sessionId);
      } catch (error) {
        this.reportUpdateHandlerError(error);
      }
    }
  }

  private reportUpdateHandlerError(error: unknown): void {
    const failure =
      error instanceof ACPClientError
        ? error
        : new ACPClientError(error instanceof Error ? error.message : String(error), { code: JSONRPC_INTERNAL_ERROR });
    this.onProtocolError?.(failure);
  }

  private async handleServerRequest(id: RequestId, method: string, params: Record<string, unknown>): Promise<void> {
    switch (method) {
      case "session/request_permission":
        await this.handlePermissionRequest(id, params);
        return;
      case "fs/read_text_file":
        await this.handleReadTextFile(id, params);
        return;
      case "fs/write_text_file":
        await this.handleWriteTextFile(id, params);
        return;
      case "terminal/create":
        await this.handleTerminalCreate(id, params);
        return;
      case "terminal/output":
      case "terminal/wait_for_exit":
      case "terminal/kill":
      case "terminal/release":
        await this.handleTerminalCommand(id, method, params);
        return;
      default:
        this.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, `Unsupported client RPC method: ${method}`);
    }
  }

  private async handlePermissionRequest(id: RequestId, params: Record<string, unknown>): Promise<void> {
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

    const wireOutcome: Record<string, unknown> = { outcome: outcome.outcome };
    if (outcome.outcome === "selected" && outcome.optionId) {
      wireOutcome.optionId = outcome.optionId;
    }
    this.sendSuccessReply(id, { outcome: wireOutcome });
  }

  private async runClientRpc(id: RequestId, execute: () => Promise<unknown>): Promise<void> {
    try {
      const result = await execute();
      this.sendSuccessReply(id, result);
    } catch (error) {
      const code = error instanceof ACPClientError && error.code !== undefined ? error.code : JSONRPC_INTERNAL_ERROR;
      const message = error instanceof Error ? error.message : String(error);
      this.sendErrorReply(id, code, message, error instanceof ACPClientError ? error.data : undefined);
    }
  }

  private async handleReadTextFile(id: RequestId, params: Record<string, unknown>): Promise<void> {
    const readTextFile = this.filesystemHandler?.readTextFile;
    if (typeof readTextFile !== "function") {
      this.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, "Unsupported client RPC method: fs/read_text_file");
      return;
    }
    if (typeof params.path !== "string" || params.path.length === 0) {
      this.sendErrorReply(
        id,
        JSONRPC_INVALID_PARAMS,
        "Invalid fs/read_text_file params: path must be a non-empty string",
      );
      return;
    }
    if (
      params.line !== undefined &&
      params.line !== null &&
      (typeof params.line !== "number" || !Number.isInteger(params.line))
    ) {
      this.sendErrorReply(id, JSONRPC_INVALID_PARAMS, "Invalid fs/read_text_file params: line must be an integer");
      return;
    }
    if (
      params.limit !== undefined &&
      params.limit !== null &&
      (typeof params.limit !== "number" || !Number.isInteger(params.limit))
    ) {
      this.sendErrorReply(id, JSONRPC_INVALID_PARAMS, "Invalid fs/read_text_file params: limit must be an integer");
      return;
    }
    const readParams: ACPReadTextFileParams = {
      sessionId: typeof params.sessionId === "string" ? params.sessionId : "",
      path: params.path,
    };
    if (typeof params.line === "number") {
      readParams.line = params.line;
    }
    if (typeof params.limit === "number") {
      readParams.limit = params.limit;
    }
    await this.runClientRpc(id, async () => {
      const outcome = await readTextFile(readParams);
      const content = typeof outcome === "string" ? outcome : outcome.content;
      return { content };
    });
  }

  private async handleWriteTextFile(id: RequestId, params: Record<string, unknown>): Promise<void> {
    const writeTextFile = this.filesystemHandler?.writeTextFile;
    if (typeof writeTextFile !== "function") {
      this.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, "Unsupported client RPC method: fs/write_text_file");
      return;
    }
    if (typeof params.path !== "string" || params.path.length === 0 || typeof params.content !== "string") {
      this.sendErrorReply(id, JSONRPC_INVALID_PARAMS, "Invalid fs/write_text_file params");
      return;
    }
    const sessionId = typeof params.sessionId === "string" ? params.sessionId : "";
    const path = params.path;
    const content = params.content;
    await this.runClientRpc(id, async () => {
      await writeTextFile({ sessionId, path, content });
      return {};
    });
  }

  private async handleTerminalCreate(id: RequestId, params: Record<string, unknown>): Promise<void> {
    const create = this.terminalHandler?.create;
    if (typeof create !== "function") {
      this.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, "Unsupported client RPC method: terminal/create");
      return;
    }
    if (typeof params.command !== "string" || params.command.length === 0) {
      this.sendErrorReply(
        id,
        JSONRPC_INVALID_PARAMS,
        "Invalid terminal/create params: command must be a non-empty string",
      );
      return;
    }
    if (params.args !== undefined && params.args !== null && !Array.isArray(params.args)) {
      this.sendErrorReply(id, JSONRPC_INVALID_PARAMS, "Invalid terminal/create params: args must be an array");
      return;
    }
    const createParams: ACPTerminalCreateParams = {
      sessionId: typeof params.sessionId === "string" ? params.sessionId : "",
      command: params.command,
    };
    if (Array.isArray(params.args)) {
      createParams.args = params.args.map((entry) => String(entry));
    }
    if (typeof params.cwd === "string") {
      createParams.cwd = params.cwd;
    }
    if (Array.isArray(params.env)) {
      createParams.env = params.env.filter(
        (entry): entry is { name: string; value: string } =>
          rpcObject(entry) && typeof entry.name === "string" && typeof entry.value === "string",
      );
    }
    if (typeof params.outputByteLimit === "number" && Number.isInteger(params.outputByteLimit)) {
      createParams.outputByteLimit = params.outputByteLimit;
    }
    await this.runClientRpc(id, async () => {
      const created = await create(createParams);
      const terminalId = typeof created === "string" ? created : created.terminalId;
      return { terminalId };
    });
  }

  private async handleTerminalCommand(
    id: RequestId,
    method: "terminal/output" | "terminal/wait_for_exit" | "terminal/kill" | "terminal/release",
    params: Record<string, unknown>,
  ): Promise<void> {
    const handler = this.terminalHandler;
    const fn =
      method === "terminal/output"
        ? handler?.output
        : method === "terminal/wait_for_exit"
          ? handler?.waitForExit
          : method === "terminal/kill"
            ? handler?.kill
            : handler?.release;
    if (typeof fn !== "function") {
      this.sendErrorReply(id, JSONRPC_METHOD_NOT_FOUND, `Unsupported client RPC method: ${method}`);
      return;
    }
    if (typeof params.terminalId !== "string" || params.terminalId.length === 0) {
      this.sendErrorReply(
        id,
        JSONRPC_INVALID_PARAMS,
        `Invalid ${method} params: terminalId must be a non-empty string`,
      );
      return;
    }
    const callParams = {
      sessionId: typeof params.sessionId === "string" ? params.sessionId : "",
      terminalId: params.terminalId,
    };
    await this.runClientRpc(id, async () => {
      const outcome = await fn(callParams);
      return outcome === undefined ? {} : outcome;
    });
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
