import { combineSignals, raceWithAbort } from "../internal/abort";
import { WS_CLOSED, WS_OPEN } from "../internal/socket";
import { rewriteUrlProtocol } from "../internal/url";
import {
  appendQueryParameter,
  normalizeAllowedOrigins,
  startAbortScope,
  toAcpError,
  validateConnectTokenTarget,
} from "./parsers";
import {
  ACP_REQUEST_CANCELLED,
  ACPClientError,
  type ACPClientOptions,
  type ACPWebSocketLike,
  JSONRPC_INTERNAL_ERROR,
} from "./types";

export interface WebSocketTransportHost {
  readonly url: string;
  readonly connectToken?: ACPClientOptions["connectToken"];
  readonly connectTokenParam: string;
  readonly allowedOrigins?: readonly string[];
  readonly allowInsecureLoopback: boolean;
  readonly protocols?: string | string[];
  readonly connectTimeoutMs: number;
  readonly webSocketFactory?: ACPClientOptions["webSocketFactory"];
  readonly isClosed: () => boolean;
  readonly onSocketOpened: () => void;
  readonly onSocketMessage: (rawData: unknown) => void;
  readonly onSocketError: (socket: ACPWebSocketLike, error: ACPClientError) => void;
  readonly onSocketClose: (socket: ACPWebSocketLike, code: number, reason: string, error: ACPClientError) => void;
  readonly onConnectTimeout: () => void;
  readonly onConnectAbort: () => void;
}

export class ACPWebSocketTransport {
  private ws: ACPWebSocketLike | null = null;
  private activeConnectCancel: ((error: ACPClientError) => void) | null = null;
  private tokenAbortController: AbortController | null = null;
  private normalizedAllowedOrigins?: ReadonlySet<string>;

  constructor(private readonly host: WebSocketTransportHost) {}

  get socket(): ACPWebSocketLike | null {
    return this.ws;
  }

  get isOpen(): boolean {
    return this.ws !== null && this.ws.readyState === WS_OPEN;
  }

  clearSocket(): void {
    this.ws = null;
  }

  clearIfMatches(socket: ACPWebSocketLike): void {
    if (this.ws === socket) {
      this.ws = null;
    }
  }

  detachSocketHandlers(socket: ACPWebSocketLike): void {
    socket.onopen = null;
    socket.onmessage = null;
    socket.onerror = null;
    socket.onclose = null;
  }

  sendFrame(payload: Record<string, unknown>): void {
    if (!this.ws || this.ws.readyState !== WS_OPEN) {
      throw new ACPClientError("ACP WebSocket is not open", { code: ACP_REQUEST_CANCELLED });
    }
    this.ws.send(JSON.stringify(payload));
  }

  close(code: number, reason: string): void {
    const tokenController = this.tokenAbortController;
    this.tokenAbortController = null;
    if (tokenController && !tokenController.signal.aborted) {
      tokenController.abort();
    }

    const cancelConnect = this.activeConnectCancel;
    this.activeConnectCancel = null;
    if (cancelConnect) {
      cancelConnect(new ACPClientError("ACP client closed", { code: ACP_REQUEST_CANCELLED }));
    }

    const socket = this.ws;
    this.ws = null;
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
  }

  async openSocket(signal?: AbortSignal): Promise<void> {
    let targetUrl = this.host.url;
    if (this.host.connectToken !== undefined) {
      if (this.host.allowedOrigins !== undefined && this.normalizedAllowedOrigins === undefined) {
        this.normalizedAllowedOrigins = normalizeAllowedOrigins(this.host.allowedOrigins);
      }
      targetUrl = validateConnectTokenTarget(targetUrl, {
        normalizedAllowedOrigins: this.normalizedAllowedOrigins,
        allowInsecureLoopback: this.host.allowInsecureLoopback,
      });
      const token = await this.resolveConnectToken(signal);
      if (this.host.isClosed()) {
        throw new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED });
      }
      if (signal?.aborted) {
        throw new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED });
      }
      if (token) {
        targetUrl = appendQueryParameter(targetUrl, this.host.connectTokenParam, token);
      }
    } else {
      targetUrl = this.resolveSocketUrl(targetUrl);
    }

    if (this.host.isClosed()) {
      throw new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED });
    }
    if (signal?.aborted) {
      throw new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED });
    }

    let socket: ACPWebSocketLike;
    try {
      socket = this.createSocket(targetUrl);
    } catch (error) {
      throw toAcpError(error, ACP_REQUEST_CANCELLED);
    }
    try {
      socket.binaryType = "arraybuffer";
    } catch {
      // Ignore read-only binaryType on custom socket adapters.
    }
    this.ws = socket;

    await new Promise<void>((resolve, reject) => {
      let settled = false;

      const teardownSocket = (closeReason: string, allowClosedSkip = false): void => {
        if (this.ws === socket) {
          this.ws = null;
        }
        this.detachSocketHandlers(socket);
        if (allowClosedSkip && socket.readyState === WS_CLOSED) {
          return;
        }
        try {
          socket.close(1000, closeReason);
        } catch {
          // Ignore close errors during connection teardown.
        }
      };

      let scope: ReturnType<typeof startAbortScope> | undefined;

      const finish = (err?: ACPClientError) => {
        if (settled) {
          return;
        }
        settled = true;
        scope?.cleanup();
        if (this.activeConnectCancel === cancelConnect) {
          this.activeConnectCancel = null;
        }
        if (err) {
          reject(err);
        } else {
          resolve();
        }
      };

      const cancelConnect = (err: ACPClientError) => {
        if (settled) {
          return;
        }
        teardownSocket("Client closed", true);
        finish(err);
      };

      scope = startAbortScope(this.host.connectTimeoutMs, {
        signal,
        onTimeout: () => {
          if (settled) return;
          this.host.onConnectTimeout();
          teardownSocket("Connection timeout");
          finish(new ACPClientError("ACP WebSocket connection timed out", { code: ACP_REQUEST_CANCELLED }));
        },
        onAbort: () => {
          if (settled) return;
          this.host.onConnectAbort();
          teardownSocket("Connection aborted");
          finish(new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED }));
        },
      });
      if (settled) {
        scope.cleanup();
        return;
      }
      this.activeConnectCancel = cancelConnect;

      if (this.host.isClosed()) {
        cancelConnect(new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED }));
        return;
      }

      socket.onopen = () => {
        if (this.host.isClosed() || this.ws !== socket) {
          finish(new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED }));
          return;
        }
        this.host.onSocketOpened();
        finish();
      };

      socket.onmessage = (event) => {
        this.host.onSocketMessage(event.data);
      };

      socket.onerror = () => {
        if (this.ws !== socket) {
          return;
        }
        const error = new ACPClientError("ACP WebSocket error", { code: ACP_REQUEST_CANCELLED });
        this.detachSocketHandlers(socket);
        this.host.onSocketError(socket, error);
        if (this.ws === socket) {
          this.ws = null;
        }
        finish(error);
      };

      socket.onclose = (event) => {
        if (this.ws !== socket) {
          return;
        }
        const closeCode = typeof event.code === "number" ? event.code : 1006;
        const closeReason = typeof event.reason === "string" ? event.reason : "";
        const suffix = closeReason ? `: ${closeReason}` : "";
        const error = new ACPClientError(`ACP WebSocket closed (code ${closeCode}${suffix})`, {
          code: ACP_REQUEST_CANCELLED,
        });
        this.host.onSocketClose(socket, closeCode, closeReason, error);
        finish(error);
      };

      if (socket.readyState === WS_OPEN) {
        this.host.onSocketOpened();
        finish();
      }
    });
  }

  private async resolveConnectToken(signal?: AbortSignal): Promise<string> {
    if (typeof this.host.connectToken !== "function") {
      return this.host.connectToken ?? "";
    }
    const tokenController = new AbortController();
    this.tokenAbortController = tokenController;
    const { signal: combined, cleanup } = combineSignals(tokenController.signal, signal);
    try {
      if (this.host.isClosed() || tokenController.signal.aborted) {
        throw new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED });
      }
      if (signal?.aborted) {
        throw new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED });
      }
      const tokenPromise = Promise.resolve(this.host.connectToken());
      return await raceWithAbort(tokenPromise, combined);
    } catch (error: unknown) {
      if (this.host.isClosed() || tokenController.signal.aborted) {
        throw new ACPClientError("ACP client closed", { code: ACP_REQUEST_CANCELLED });
      }
      if (signal?.aborted) {
        throw new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED });
      }
      throw error;
    } finally {
      cleanup?.();
      if (this.tokenAbortController === tokenController) {
        this.tokenAbortController = null;
      }
    }
  }

  private createSocket(targetUrl: string): ACPWebSocketLike {
    if (this.host.webSocketFactory) {
      return this.host.webSocketFactory(targetUrl, this.host.protocols);
    }
    if (typeof globalThis.WebSocket !== "function") {
      throw new ACPClientError("Global WebSocket constructor is unavailable", { code: JSONRPC_INTERNAL_ERROR });
    }
    return this.host.protocols !== undefined
      ? new globalThis.WebSocket(targetUrl, this.host.protocols)
      : new globalThis.WebSocket(targetUrl);
  }

  private resolveSocketUrl(rawUrl: string): string {
    return rewriteUrlProtocol(rawUrl, "ws", true);
  }
}
