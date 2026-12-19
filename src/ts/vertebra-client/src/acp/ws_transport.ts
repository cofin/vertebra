import { appendQueryParameter, validateConnectTokenTarget } from "./parsers";
import {
  ACP_REQUEST_CANCELLED,
  ACPClientError,
  type ACPClientOptions,
  type ACPWebSocketLike,
  JSONRPC_INTERNAL_ERROR,
  WS_CLOSED,
  WS_OPEN,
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

  raceConnectWithAbort(connectPromise: Promise<void>, signal: AbortSignal): Promise<void> {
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

  async openSocket(signal?: AbortSignal): Promise<void> {
    let targetUrl = this.host.url;
    if (this.host.connectToken !== undefined) {
      targetUrl = validateConnectTokenTarget(targetUrl, {
        allowedOrigins: this.host.allowedOrigins,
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
      if (error instanceof ACPClientError) {
        throw error;
      }
      throw new ACPClientError(error instanceof Error ? error.message : String(error), {
        code: ACP_REQUEST_CANCELLED,
      });
    }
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
        if (this.activeConnectCancel === cancelConnect) {
          this.activeConnectCancel = null;
        }
        if (onAbort) {
          signal?.removeEventListener("abort", onAbort);
        }
        this.host.onConnectTimeout();
        if (this.ws === socket) {
          this.ws = null;
        }
        this.detachSocketHandlers(socket);
        try {
          socket.close(1000, "Connection timeout");
        } catch {
          // Ignore close errors after connect timeout.
        }
        reject(new ACPClientError("ACP WebSocket connection timed out", { code: ACP_REQUEST_CANCELLED }));
      }, this.host.connectTimeoutMs);

      const finish = (err?: ACPClientError) => {
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(timer);
        if (this.activeConnectCancel === cancelConnect) {
          this.activeConnectCancel = null;
        }
        if (onAbort) {
          signal?.removeEventListener("abort", onAbort);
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
        if (this.ws === socket) {
          this.ws = null;
        }
        this.detachSocketHandlers(socket);
        if (socket.readyState !== WS_CLOSED) {
          try {
            socket.close(1000, "Client closed");
          } catch {
            // Ignore close errors during cancellation.
          }
        }
        finish(err);
      };
      this.activeConnectCancel = cancelConnect;

      if (signal) {
        onAbort = () => {
          if (settled) {
            return;
          }
          this.host.onConnectAbort();
          if (this.ws === socket) {
            this.ws = null;
          }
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
        const error = new ACPClientError("ACP WebSocket error", { code: ACP_REQUEST_CANCELLED });
        this.host.onSocketError(socket, error);
        finish(error);
      };

      socket.onclose = (event) => {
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
    const tokenPromise = Promise.resolve(this.host.connectToken());
    return new Promise<string>((resolve, reject) => {
      if (this.host.isClosed() || tokenController.signal.aborted) {
        if (this.tokenAbortController === tokenController) {
          this.tokenAbortController = null;
        }
        reject(new ACPClientError("ACP client is closed", { code: ACP_REQUEST_CANCELLED }));
        return;
      }
      if (signal?.aborted) {
        if (this.tokenAbortController === tokenController) {
          this.tokenAbortController = null;
        }
        reject(new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED }));
        return;
      }
      const onCloseAbort = () => {
        cleanup();
        reject(new ACPClientError("ACP client closed", { code: ACP_REQUEST_CANCELLED }));
      };
      const onExternalAbort = () => {
        cleanup();
        reject(new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED }));
      };
      const cleanup = () => {
        if (this.tokenAbortController === tokenController) {
          this.tokenAbortController = null;
        }
        tokenController.signal.removeEventListener("abort", onCloseAbort);
        signal?.removeEventListener("abort", onExternalAbort);
      };
      tokenController.signal.addEventListener("abort", onCloseAbort, { once: true });
      signal?.addEventListener("abort", onExternalAbort, { once: true });
      tokenPromise.then(
        (token) => {
          cleanup();
          resolve(token);
        },
        (error: unknown) => {
          cleanup();
          reject(error);
        },
      );
    });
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
    const trimmed = rawUrl.trim();
    const lower = trimmed.toLowerCase();
    if (lower.startsWith("http://")) {
      return `ws://${trimmed.slice(7)}`;
    }
    if (lower.startsWith("https://")) {
      return `wss://${trimmed.slice(8)}`;
    }
    const base = globalThis.location?.href;
    if (base && trimmed.startsWith("/")) {
      try {
        const resolved = new URL(trimmed, base);
        if (resolved.protocol === "http:") {
          resolved.protocol = "ws:";
        } else if (resolved.protocol === "https:") {
          resolved.protocol = "wss:";
        }
        return resolved.toString();
      } catch {
        return rawUrl;
      }
    }
    return rawUrl;
  }
}
