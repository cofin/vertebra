import { rpcObject } from "../agent/json";
import { readSseEvents } from "../internal/sse_events";
import { extractRpcError, isValidRequestId, requestKey } from "./parsers";
import {
  ACP_REQUEST_CANCELLED,
  ACP_RESOURCE_NOT_FOUND,
  ACPClientError,
  JSONRPC_INTERNAL_ERROR,
  JSONRPC_INVALID_REQUEST,
  JSONRPC_PARSE_ERROR,
  type PendingRequest,
  type RequestId,
} from "./types";

export interface HttpTransportHost {
  readonly url: string;
  readonly httpUrlOption?: string;
  readonly customHeaders?: Record<string, string>;
  readonly fetchImpl?: typeof fetch;
  readonly requestTimeoutMs: number;
  readonly isClosedOrManuallyClosed: () => boolean;
  readonly nextRequestId: () => RequestId;
  readonly setPending: (key: string, entry: PendingRequest) => void;
  readonly takePending: (key: string) => PendingRequest | undefined;
  readonly processDecodedPayload: (text: string | null) => void;
  readonly waitForNotificationQueue: () => Promise<void>;
  readonly reportProtocolError: (code: number, message: string, replyId?: RequestId | null) => void;
  readonly onSseOpened: (isReconnect: boolean) => void;
  readonly onSseExit: (error: unknown) => void;
}

export class ACPHttpTransport {
  private httpSessionId?: string;
  private lastHttpEventId?: string;
  private httpSseAbortController: AbortController | null = null;
  private httpSseSessionId?: string;

  constructor(private readonly host: HttpTransportHost) {}

  get sessionId(): string | undefined {
    return this.httpSessionId;
  }

  clearSession(): void {
    this.httpSessionId = undefined;
    this.httpSseSessionId = undefined;
  }

  canFallbackToHttp(): boolean {
    if (this.host.httpUrlOption !== undefined && this.host.httpUrlOption.length > 0) {
      return this.isHttpCapableTarget(this.host.httpUrlOption);
    }
    return this.isHttpCapableTarget(this.host.url);
  }

  resolveFetch(): typeof fetch {
    const impl = this.host.fetchImpl ?? globalThis.fetch;
    if (typeof impl !== "function") {
      throw new ACPClientError("Fetch API is unavailable for ACP HTTP transport", { code: JSONRPC_INTERNAL_ERROR });
    }
    return impl;
  }

  resolveHttpUrl(): string {
    const raw = this.host.httpUrlOption && this.host.httpUrlOption.length > 0 ? this.host.httpUrlOption : this.host.url;
    const base = globalThis.location?.href;
    const lower = raw.toLowerCase();
    let normalized = raw;
    if (lower.startsWith("ws://")) {
      normalized = `http://${raw.slice(5)}`;
    } else if (lower.startsWith("wss://")) {
      normalized = `https://${raw.slice(6)}`;
    }
    if (base) {
      try {
        return new URL(normalized, base).toString();
      } catch {
        return normalized;
      }
    }
    return normalized;
  }

  async openHttpConnection(wasReconnecting: boolean, signal?: AbortSignal): Promise<void> {
    this.resolveFetch();
    this.resolveHttpUrl();
    if (wasReconnecting && this.httpSessionId) {
      await this.openHttpSseConnection(signal, true);
      return;
    }
    this.host.onSseOpened(wasReconnecting);
  }

  startHttpSseStream(): void {
    if (this.host.isClosedOrManuallyClosed() || !this.httpSessionId) {
      return;
    }
    if (this.httpSseAbortController && this.httpSseSessionId === this.httpSessionId) {
      return;
    }
    this.stopHttpSseStream();
    const controller = new AbortController();
    this.httpSseAbortController = controller;
    this.httpSseSessionId = this.httpSessionId;
    const fetchImpl = this.resolveFetch();
    const headers = this.buildHttpHeaders({
      accept: "text/event-stream",
      ...(this.lastHttpEventId !== undefined ? { "last-event-id": this.lastHttpEventId } : {}),
    });
    let fetchPromise: Promise<Response>;
    try {
      fetchPromise = fetchImpl(this.resolveHttpUrl(), {
        method: "GET",
        headers,
        signal: controller.signal,
      });
    } catch (error) {
      if (this.httpSseAbortController === controller) {
        this.httpSseAbortController = null;
      }
      this.host.onSseExit(error);
      return;
    }
    void this.consumeHttpSseFetch(controller, fetchPromise);
  }

  async openHttpSseConnection(signal?: AbortSignal, isReconnect = false): Promise<void> {
    if (!this.httpSessionId) {
      throw new ACPClientError("ACP HTTP session is not initialized", { code: ACP_REQUEST_CANCELLED });
    }
    if (signal?.aborted) {
      throw new ACPClientError("ACP HTTP SSE connection aborted", { code: ACP_REQUEST_CANCELLED });
    }
    this.stopHttpSseStream();
    const controller = new AbortController();
    this.httpSseAbortController = controller;
    this.httpSseSessionId = this.httpSessionId;
    const onExternalAbort = () => controller.abort();
    signal?.addEventListener("abort", onExternalAbort, { once: true });

    let handedOffToPump = false;
    try {
      const fetchImpl = this.resolveFetch();
      const response = await fetchImpl(this.resolveHttpUrl(), {
        method: "GET",
        headers: this.buildHttpHeaders({
          accept: "text/event-stream",
          ...(this.lastHttpEventId !== undefined ? { "last-event-id": this.lastHttpEventId } : {}),
        }),
        signal: controller.signal,
      });

      if (controller.signal.aborted || this.host.isClosedOrManuallyClosed()) {
        this.cancelUnusedBody(response);
        throw new ACPClientError("ACP HTTP SSE connection aborted", { code: ACP_REQUEST_CANCELLED });
      }
      if (!response.ok) {
        throw await this.parseHttpErrorResponse(response);
      }
      if (!response.body) {
        throw new ACPClientError("ACP HTTP SSE stream has no response body", { code: JSONRPC_INTERNAL_ERROR });
      }
      this.host.onSseOpened(isReconnect);
      handedOffToPump = true;
      void this.pumpHttpSseResponse(controller, response);
    } finally {
      signal?.removeEventListener("abort", onExternalAbort);
      if (!handedOffToPump && this.httpSseAbortController === controller) {
        this.httpSseAbortController = null;
      }
    }
  }

  stopHttpSseStream(): void {
    const controller = this.httpSseAbortController;
    this.httpSseAbortController = null;
    if (controller && !controller.signal.aborted) {
      controller.abort();
    }
  }

  async sendHttpNotification(method: string, params: Record<string, unknown>): Promise<void> {
    const fetchImpl = this.resolveFetch();
    const controller = new AbortController();
    const timer = setTimeout(() => {
      controller.abort();
    }, this.host.requestTimeoutMs);
    try {
      const response = await fetchImpl(this.resolveHttpUrl(), {
        method: "POST",
        headers: this.buildHttpHeaders({
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
        }),
        body: JSON.stringify({ jsonrpc: "2.0", method, params }),
        signal: controller.signal,
      });
      this.captureHttpSessionId(response);
      if (!response.ok) {
        throw await this.parseHttpErrorResponse(response);
      }
      this.cancelUnusedBody(response);
    } finally {
      clearTimeout(timer);
    }
  }

  async postHttpReply(payload: Record<string, unknown>): Promise<void> {
    const fetchImpl = this.resolveFetch();
    const controller = new AbortController();
    const timer = setTimeout(() => {
      controller.abort();
    }, this.host.requestTimeoutMs);
    try {
      const response = await fetchImpl(this.resolveHttpUrl(), {
        method: "POST",
        headers: this.buildHttpHeaders({
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
        }),
        body: JSON.stringify(payload),
        signal: controller.signal,
      });
      this.cancelUnusedBody(response);
    } finally {
      clearTimeout(timer);
    }
  }

  async sendHttpDeleteBestEffort(sessionId: string): Promise<void> {
    const controller = new AbortController();
    const timer = setTimeout(() => {
      controller.abort();
    }, this.host.requestTimeoutMs);
    try {
      const fetchImpl = this.resolveFetch();
      const headers = this.buildHttpHeaders({ "acp-session-id": sessionId });
      const response = await fetchImpl(this.resolveHttpUrl(), {
        method: "DELETE",
        headers,
        signal: controller.signal,
      });
      this.cancelUnusedBody(response);
    } catch {
      // Best-effort HTTP session cleanup on close.
    } finally {
      clearTimeout(timer);
    }
  }

  sendHttpRequest(
    method: string,
    params: Record<string, unknown>,
    signal?: AbortSignal,
    onAbortNotify?: () => void,
  ): Promise<unknown> {
    const id = this.host.nextRequestId();
    const key = requestKey(id);
    const requestController = new AbortController();

    return new Promise<unknown>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.host.takePending(key);
        requestController.abort();
        reject(new ACPClientError(`ACP request "${method}" timed out`, { code: ACP_REQUEST_CANCELLED }));
      }, this.host.requestTimeoutMs);

      let cleanupAbort: (() => void) | undefined;
      if (signal) {
        const onAbort = () => {
          this.host.takePending(key);
          requestController.abort();
          onAbortNotify?.();
          reject(new ACPClientError(`ACP request "${method}" aborted`, { code: ACP_REQUEST_CANCELLED }));
        };
        signal.addEventListener("abort", onAbort, { once: true });
        cleanupAbort = () => {
          signal.removeEventListener("abort", onAbort);
        };
      }

      this.host.setPending(key, {
        resolve,
        reject,
        timer,
        cleanupAbort,
        abort: () => requestController.abort(),
      });

      void this.executeHttpPostRequest(id, key, method, params, requestController.signal);
    });
  }

  private isHttpCapableTarget(rawUrl: string): boolean {
    const trimmed = rawUrl.trim();
    if (!trimmed) {
      return false;
    }
    const lower = trimmed.toLowerCase();
    if (lower.startsWith("http://") || lower.startsWith("https://")) {
      return true;
    }
    if (lower.startsWith("ws://") || lower.startsWith("wss://")) {
      return false;
    }
    const base = globalThis.location?.href;
    if (base) {
      try {
        const resolved = new URL(trimmed, base);
        return resolved.protocol === "http:" || resolved.protocol === "https:";
      } catch {
        return false;
      }
    }
    return trimmed.startsWith("/");
  }

  private buildHttpHeaders(extra: Record<string, string>): Record<string, string> {
    const headers: Record<string, string> = {};
    if (this.host.customHeaders) {
      for (const [key, value] of Object.entries(this.host.customHeaders)) {
        headers[key.toLowerCase()] = value;
      }
    }
    if (this.httpSessionId) {
      headers["acp-session-id"] = this.httpSessionId;
    }
    for (const [key, value] of Object.entries(extra)) {
      headers[key.toLowerCase()] = value;
    }
    return headers;
  }

  private cancelUnusedBody(response: Response): void {
    if (response.body && !response.body.locked) {
      void response.body.cancel().catch(() => undefined);
    }
  }

  private captureHttpSessionId(response: Response): void {
    const header = response.headers.get("acp-session-id")?.trim();
    if (header) {
      this.httpSessionId = header;
    }
  }

  private async consumeHttpSseFetch(controller: AbortController, fetchPromise: Promise<Response>): Promise<void> {
    try {
      const response = await fetchPromise;
      if (
        controller.signal.aborted ||
        this.host.isClosedOrManuallyClosed() ||
        this.httpSseAbortController !== controller
      ) {
        this.cancelUnusedBody(response);
        return;
      }
      if (!response.ok) {
        throw await this.parseHttpErrorResponse(response);
      }
      await this.pumpHttpSseResponse(controller, response);
    } catch (error) {
      if (this.httpSseAbortController === controller) {
        this.httpSseAbortController = null;
      }
      if (controller.signal.aborted || this.host.isClosedOrManuallyClosed()) {
        return;
      }
      this.host.onSseExit(error);
    }
  }

  private async pumpHttpSseResponse(controller: AbortController, response: Response): Promise<void> {
    let exitError: unknown;
    try {
      if (!response.body) {
        throw new ACPClientError("ACP HTTP SSE stream has no response body", { code: JSONRPC_INTERNAL_ERROR });
      }
      await readSseEvents(
        response,
        (data, _eventName, meta) => {
          if (meta.id !== undefined) {
            this.lastHttpEventId = meta.id;
          }
          if (controller.signal.aborted || this.host.isClosedOrManuallyClosed()) {
            return true;
          }
          this.host.processDecodedPayload(data);
          return false;
        },
        {
          signal: controller.signal,
          flushAtEnd: true,
          onLastEventId: (id) => {
            this.lastHttpEventId = id;
          },
        },
      );
    } catch (error) {
      exitError = error;
    } finally {
      if (this.httpSseAbortController === controller) {
        this.httpSseAbortController = null;
      }
    }
    if (controller.signal.aborted || this.host.isClosedOrManuallyClosed()) {
      return;
    }
    this.host.onSseExit(exitError);
  }

  private async executeHttpPostRequest(
    id: RequestId,
    key: string,
    method: string,
    params: Record<string, unknown>,
    signal: AbortSignal,
  ): Promise<void> {
    try {
      const fetchImpl = this.resolveFetch();
      const response = await fetchImpl(this.resolveHttpUrl(), {
        method: "POST",
        headers: this.buildHttpHeaders({
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
        }),
        body: JSON.stringify({ jsonrpc: "2.0", id, method, params }),
        signal,
      });
      this.captureHttpSessionId(response);

      if (!response.ok) {
        throw await this.parseHttpErrorResponse(response);
      }

      const contentType = (response.headers.get("content-type") ?? "").toLowerCase();
      if (contentType.includes("text/event-stream")) {
        const frame = await this.readHttpPostSseResponse(key, method, response, signal);
        await this.host.waitForNotificationQueue();
        this.settlePendingJsonRpcFrame(key, frame);
        return;
      }

      const text = await response.text();
      let parsed: unknown;
      try {
        parsed = JSON.parse(text);
      } catch {
        throw new ACPClientError("Invalid ACP HTTP JSON-RPC response", { code: JSONRPC_PARSE_ERROR });
      }
      if (!rpcObject(parsed) || (!("result" in parsed) && !("error" in parsed))) {
        throw new ACPClientError("Invalid ACP HTTP JSON-RPC response", { code: JSONRPC_INVALID_REQUEST });
      }
      await this.host.waitForNotificationQueue();
      this.settlePendingJsonRpcFrame(key, parsed);
    } catch (error) {
      const entry = this.host.takePending(key);
      if (!entry) {
        return;
      }
      entry.reject(
        error instanceof ACPClientError
          ? error
          : new ACPClientError(error instanceof Error ? error.message : String(error), {
              code: ACP_REQUEST_CANCELLED,
            }),
      );
    }
  }

  private async readHttpPostSseResponse(
    key: string,
    method: string,
    response: Response,
    signal: AbortSignal,
  ): Promise<Record<string, unknown>> {
    let matchedResponse: Record<string, unknown> | undefined;
    await readSseEvents(
      response,
      (data, _eventName, meta) => {
        if (meta.id !== undefined) {
          this.lastHttpEventId = meta.id;
        }
        const trimmed = data.trim();
        if (!trimmed) {
          return false;
        }
        let parsed: unknown;
        try {
          parsed = JSON.parse(trimmed);
        } catch {
          this.host.reportProtocolError(JSONRPC_PARSE_ERROR, "Parse error");
          return false;
        }
        if (
          rpcObject(parsed) &&
          !("method" in parsed) &&
          ("result" in parsed || "error" in parsed) &&
          isValidRequestId(parsed.id) &&
          requestKey(parsed.id) === key
        ) {
          matchedResponse = parsed;
          return true;
        }
        this.host.processDecodedPayload(data);
        return false;
      },
      {
        signal,
        flushAtEnd: true,
        onLastEventId: (evtId) => {
          this.lastHttpEventId = evtId;
        },
      },
    );
    if (!matchedResponse) {
      throw new ACPClientError(`ACP HTTP stream ended without response for "${method}"`, {
        code: JSONRPC_INTERNAL_ERROR,
      });
    }
    return matchedResponse;
  }

  private async parseHttpErrorResponse(response: Response): Promise<ACPClientError> {
    let text = "";
    try {
      text = await response.text();
    } catch {
      text = "";
    }
    if (text) {
      try {
        const parsed: unknown = JSON.parse(text);
        if (rpcObject(parsed)) {
          if ("error" in parsed && rpcObject(parsed.error)) {
            return extractRpcError(parsed.error);
          }
          const detail = typeof parsed.detail === "string" ? parsed.detail : undefined;
          const errorName = typeof parsed.error === "string" ? parsed.error : undefined;
          const msg = detail ?? errorName ?? `ACP HTTP request failed with status ${response.status}`;
          return new ACPClientError(msg, {
            code: response.status === 404 ? ACP_RESOURCE_NOT_FOUND : JSONRPC_INTERNAL_ERROR,
          });
        }
      } catch {
        // Non-JSON error body; fall through to status message.
      }
    }
    return new ACPClientError(`ACP HTTP request failed with status ${response.status}`, {
      code: response.status === 404 ? ACP_RESOURCE_NOT_FOUND : JSONRPC_INTERNAL_ERROR,
    });
  }

  private settlePendingJsonRpcFrame(key: string, frame: Record<string, unknown>): void {
    const entry = this.host.takePending(key);
    if (!entry) {
      return;
    }
    if ("error" in frame && frame.error !== null && frame.error !== undefined) {
      entry.reject(extractRpcError(frame.error));
    } else {
      entry.resolve(frame.result);
    }
  }
}
