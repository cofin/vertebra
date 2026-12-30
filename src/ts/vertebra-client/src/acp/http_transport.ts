import {
  cancelUnusedBody,
  dispatchWithSignal,
  hasEventStreamMediaType,
  isPlainObject,
  isSafeKey,
} from "../internal/http";
import { readSseEvents } from "../internal/sse_events";
import { rewriteUrlProtocol } from "../internal/url";
import {
  extractRpcError,
  isValidRequestId,
  registerPendingRequest,
  requestKey,
  settlePendingFrame,
  startAbortScope,
  toAcpError,
} from "./parsers";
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

const JSON_SSE_HEADERS: Readonly<Record<string, string>> = {
  "content-type": "application/json",
  accept: "application/json, text/event-stream",
};

export interface HttpTransportHost {
  readonly url: string;
  readonly httpUrlOption?: string;
  readonly customHeaders?: Record<string, string>;
  readonly fetchImpl?: typeof fetch;
  readonly requestTimeoutMs: number;
  readonly connectTimeoutMs: number;
  readonly isClosedOrManuallyClosed: () => boolean;
  readonly nextRequestId: () => RequestId;
  readonly setPending: (key: string, entry: PendingRequest) => void;
  readonly takePending: (key: string) => PendingRequest | undefined;
  readonly processDecodedPayload: (text: string | null) => void;
  readonly processParsedFrame: (frame: unknown) => void;
  readonly waitForNotificationQueue: () => Promise<void>;
  readonly reportProtocolError: (code: number, message: string, replyId?: RequestId | null) => void;
  readonly onSseOpened: (isReconnect: boolean) => void;
  readonly onSseExit: (error: unknown) => void;
}

export class ACPHttpTransport {
  private readonly normalizedCustomHeaders: Record<string, string> | null;
  private httpSessionId?: string;
  private lastHttpEventId?: string;
  private httpSseAbortController: AbortController | null = null;
  private httpSseSessionId?: string;

  constructor(private readonly host: HttpTransportHost) {
    if (host.customHeaders) {
      const normalized: Record<string, string> = Object.create(null);
      let hasAny = false;
      for (const key in host.customHeaders) {
        if (!Object.hasOwn(host.customHeaders, key)) continue;
        const lower = key.toLowerCase();
        if (!isSafeKey(lower)) continue;
        const value = host.customHeaders[key];
        if (value !== undefined) {
          normalized[lower] = value;
          hasAny = true;
        }
      }
      this.normalizedCustomHeaders = hasAny ? normalized : null;
    } else {
      this.normalizedCustomHeaders = null;
    }
  }

  get sessionId(): string | undefined {
    return this.httpSessionId;
  }

  clearSession(): void {
    this.httpSessionId = undefined;
    this.httpSseSessionId = undefined;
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
    return rewriteUrlProtocol(raw, "http");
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
      fetchPromise = dispatchWithSignal(
        this.resolveHttpUrl(),
        { method: "GET", headers },
        { signal: controller.signal, fetchImpl, passForeignSignalToCustomFetch: true },
      );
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
    let timedOut = false;
    const connectScope = startAbortScope(this.host.connectTimeoutMs, {
      signal,
      onTimeout: () => {
        timedOut = true;
        controller.abort();
      },
      onAbort: () => controller.abort(),
    });

    let handedOffToPump = false;
    try {
      const fetchImpl = this.resolveFetch();
      const response = await dispatchWithSignal(
        this.resolveHttpUrl(),
        {
          method: "GET",
          headers: this.buildHttpHeaders({
            accept: "text/event-stream",
            ...(this.lastHttpEventId !== undefined ? { "last-event-id": this.lastHttpEventId } : {}),
          }),
        },
        { signal: controller.signal, fetchImpl, passForeignSignalToCustomFetch: true },
      );

      if (controller.signal.aborted || this.host.isClosedOrManuallyClosed()) {
        cancelUnusedBody(response);
        throw new ACPClientError(timedOut ? "ACP HTTP SSE connection timed out" : "ACP HTTP SSE connection aborted", {
          code: ACP_REQUEST_CANCELLED,
        });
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
    } catch (error) {
      if (timedOut) {
        throw new ACPClientError("ACP HTTP SSE connection timed out", { code: ACP_REQUEST_CANCELLED });
      }
      throw error;
    } finally {
      connectScope.cleanup();
      if (!handedOffToPump && this.httpSseAbortController === controller) {
        this.httpSseAbortController = null;
        this.httpSseSessionId = undefined;
      }
    }
  }

  stopHttpSseStream(): void {
    const controller = this.httpSseAbortController;
    this.httpSseAbortController = null;
    this.httpSseSessionId = undefined;
    if (controller && !controller.signal.aborted) {
      controller.abort();
    }
  }

  private async sendHttpEnvelope(
    method: "POST" | "DELETE",
    extraHeaders: Readonly<Record<string, string>>,
    body: Record<string, unknown> | undefined,
    options: { readonly captureSession?: boolean; readonly checkOk?: boolean } = {},
  ): Promise<void> {
    const scope = startAbortScope(this.host.requestTimeoutMs);
    try {
      const fetchImpl = this.resolveFetch();
      const response = await dispatchWithSignal(
        this.resolveHttpUrl(),
        {
          method,
          headers: this.buildHttpHeaders(extraHeaders),
          ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
        },
        { signal: scope.signal, fetchImpl, passForeignSignalToCustomFetch: true },
      );
      if (options.checkOk && !response.ok) {
        throw await this.parseHttpErrorResponse(response);
      }
      if (options.captureSession && response.ok) {
        this.captureHttpSessionId(response);
      }
      cancelUnusedBody(response);
    } finally {
      scope.cleanup();
    }
  }

  async sendHttpNotification(method: string, params: Record<string, unknown>): Promise<void> {
    await this.sendHttpEnvelope(
      "POST",
      JSON_SSE_HEADERS,
      { jsonrpc: "2.0", method, params },
      { captureSession: true, checkOk: true },
    );
  }

  async postHttpReply(payload: Record<string, unknown>): Promise<void> {
    await this.sendHttpEnvelope("POST", JSON_SSE_HEADERS, payload);
  }

  async sendHttpDeleteBestEffort(sessionId: string): Promise<void> {
    try {
      await this.sendHttpEnvelope("DELETE", { "acp-session-id": sessionId }, undefined);
    } catch {
      // Best-effort HTTP session cleanup on close.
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
    return registerPendingRequest(
      method,
      this.host.requestTimeoutMs,
      (entry) => this.host.setPending(key, entry),
      () => this.host.takePending(key),
      (requestSignal) => {
        void this.executeHttpPostRequest(id, key, method, params, requestSignal);
      },
      { signal, onAbortNotify },
    );
  }

  private buildHttpHeaders(extra: Readonly<Record<string, string>>): Record<string, string> {
    const headers: Record<string, string> = this.normalizedCustomHeaders ? { ...this.normalizedCustomHeaders } : {};
    if (this.httpSessionId) {
      headers["acp-session-id"] = this.httpSessionId;
    }
    for (const key in extra) {
      if (Object.hasOwn(extra, key)) {
        const value = extra[key];
        if (value !== undefined) headers[key] = value;
      }
    }
    return headers;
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
        cancelUnusedBody(response);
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
      const response = await dispatchWithSignal(
        this.resolveHttpUrl(),
        {
          method: "POST",
          headers: this.buildHttpHeaders(JSON_SSE_HEADERS),
          body: JSON.stringify({ jsonrpc: "2.0", id, method, params }),
        },
        { signal, fetchImpl, passForeignSignalToCustomFetch: true },
      );
      if (signal.aborted) {
        cancelUnusedBody(response);
        throw new ACPClientError(`ACP request "${method}" aborted`, { code: ACP_REQUEST_CANCELLED });
      }
      if (!response.ok) {
        throw await this.parseHttpErrorResponse(response);
      }
      this.captureHttpSessionId(response);

      if (hasEventStreamMediaType(response.headers.get("content-type"))) {
        const frame = await this.readHttpPostSseResponse(key, method, response, signal);
        await this.host.waitForNotificationQueue();
        settlePendingFrame(this.host.takePending(key), frame);
        return;
      }

      let text: string;
      try {
        text = await response.text();
      } catch (error) {
        cancelUnusedBody(response);
        throw toAcpError(error, ACP_REQUEST_CANCELLED);
      }
      let parsed: unknown;
      try {
        parsed = JSON.parse(text);
      } catch {
        throw new ACPClientError("Invalid ACP HTTP JSON-RPC response", { code: JSONRPC_PARSE_ERROR });
      }
      if (
        !isPlainObject(parsed) ||
        parsed.jsonrpc !== "2.0" ||
        (!("result" in parsed) && !("error" in parsed)) ||
        ("error" in parsed
          ? parsed.id !== null &&
            parsed.id !== undefined &&
            (!isValidRequestId(parsed.id) || requestKey(parsed.id) !== key)
          : !isValidRequestId(parsed.id) || requestKey(parsed.id) !== key)
      ) {
        throw new ACPClientError("Invalid ACP HTTP JSON-RPC response", { code: JSONRPC_INVALID_REQUEST });
      }
      await this.host.waitForNotificationQueue();
      settlePendingFrame(this.host.takePending(key), parsed);
    } catch (error) {
      const entry = this.host.takePending(key);
      if (!entry) {
        return;
      }
      entry.reject(toAcpError(error, ACP_REQUEST_CANCELLED));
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
      (data) => {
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
          isPlainObject(parsed) &&
          parsed.jsonrpc === "2.0" &&
          !("method" in parsed) &&
          ("result" in parsed || "error" in parsed) &&
          isValidRequestId(parsed.id) &&
          requestKey(parsed.id) === key
        ) {
          matchedResponse = parsed;
          return true;
        }
        this.host.processParsedFrame(parsed);
        return false;
      },
      { signal, flushAtEnd: true },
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
        if (isPlainObject(parsed)) {
          if ("error" in parsed && isPlainObject(parsed.error)) {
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
}
