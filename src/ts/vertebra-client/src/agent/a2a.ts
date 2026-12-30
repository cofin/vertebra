import { assertNotAborted } from "../internal/abort";
import { cancelUnusedBody, dispatchWithSignal, hasEventStreamMediaType, isPlainObject } from "../internal/http";
import { isHttpProtocol } from "../internal/url";
import { TraceContext } from "../telemetry";
import { buildAgentHeaders, consumeRpcSse, rpcIdentifier, unwrapJsonRpcEnvelope } from "./json";

export class A2AClientError extends Error {
  readonly status?: number;
  readonly code?: number;
  readonly data?: unknown;

  constructor(message: string, options: { status?: number; code?: number; data?: unknown } = {}) {
    super(message);
    this.name = "A2AClientError";
    this.status = options.status;
    this.code = options.code;
    this.data = options.data;
  }
}

export interface A2AClientOptions {
  baseUrl?: string;
  endpoint?: string;
  dialect?: "1.0" | "0.3";
  tenant?: string;
  transport?: (req: Request) => Promise<Response>;
  traceContext?: TraceContext;
  headers?: HeadersInit;
  signal?: AbortSignal;
  tokenProvider?: () => string | undefined | Promise<string | undefined>;
}

export interface A2AMessageInput {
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

const A2A_STREAM_VARIANT_FIELDS = ["task", "message", "statusUpdate", "artifactUpdate"] as const;
const A2A_MESSAGE_VARIANT_FIELDS = ["task", "message"] as const;

type A2AMethod = keyof typeof A2A_V03_METHODS;
type A2ABinding = "JSONRPC" | "HTTP+JSON";

function a2aHttpEndpoint(value: string, base: string | undefined): string {
  const url = new URL(value, base);
  if (!isHttpProtocol(url.protocol)) {
    throw new TypeError("A2A endpoint must use HTTP or HTTPS");
  }
  return url.href;
}

function a2aOfficialPart(part: unknown): Record<string, unknown> {
  if (!isPlainObject(part)) throw new TypeError("A2A message parts must be objects");
  const { kind, file, ...fields } = part;
  if (kind === "file" && isPlainObject(file)) {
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

function a2aOfficialMessage(input: A2AMessageInput): Record<string, unknown> {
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

function a2aRpcResult(envelope: unknown, id: string, v03: boolean, status?: number): unknown {
  const parsed = unwrapJsonRpcEnvelope(envelope, { requireVersion2: !v03, expectedId: v03 ? undefined : id });
  if (parsed.kind === "ok") return parsed.result;
  if (parsed.kind === "error") {
    throw new A2AClientError("A2A JSON-RPC error", { status, code: parsed.error.code, data: parsed.error.data });
  }
  if (parsed.reason === "id") {
    throw new A2AClientError("A2A JSON-RPC response ID mismatch", { status });
  }
  if (parsed.reason === "error") {
    throw new A2AClientError("Invalid A2A JSON-RPC error", { status });
  }
  throw new A2AClientError("Invalid A2A JSON-RPC response", { status });
}

function a2aVariant(value: unknown, fields: readonly string[], status?: number): Record<string, unknown> {
  if (!isPlainObject(value)) throw new A2AClientError("Invalid A2A response result", { status });
  let foundKey: string | undefined;
  let count = 0;
  for (const field of fields) {
    if (field in value) {
      count += 1;
      if (count > 1) break;
      foundKey = field;
    }
  }
  const variant = count === 1 && foundKey !== undefined ? value[foundKey] : undefined;
  if (!isPlainObject(variant)) throw new A2AClientError("Invalid A2A response result", { status });
  return variant;
}

function selectCardBinding(
  interfaces: readonly unknown[],
  v03: boolean,
  tenant: string | undefined,
): { url: string; binding: A2ABinding; tenant?: string } | undefined {
  const version = v03 ? /^0\.3(?:\.\d+)?$/ : /^1\.0(?:\.\d+)?$/;
  const match = (protocolBinding: A2ABinding) =>
    interfaces.find(
      (iface: unknown): iface is Record<string, unknown> =>
        isPlainObject(iface) &&
        iface.protocolBinding === protocolBinding &&
        typeof iface.protocolVersion === "string" &&
        version.test(iface.protocolVersion) &&
        (!tenant || !iface.tenant || iface.tenant === tenant) &&
        typeof iface.url === "string" &&
        iface.url !== "",
    );
  const chosen = match("JSONRPC") ?? match("HTTP+JSON");
  if (!chosen || typeof chosen.url !== "string") return undefined;
  return {
    url: chosen.url,
    binding: chosen.protocolBinding as A2ABinding,
    tenant: typeof chosen.tenant === "string" ? chosen.tenant : undefined,
  };
}

export class A2AClient {
  readonly baseUrl: string;
  private readonly transport: (req: Request) => Promise<Response>;
  private readonly traceContext?: TraceContext;
  private readonly configuredHeaders?: HeadersInit;
  private readonly signal?: AbortSignal;
  private readonly tokenProvider?: A2AClientOptions["tokenProvider"];
  private readonly endpoint?: string;
  private readonly v03: boolean;
  private readonly tenant?: string;
  private discoveredEndpoint?: string;
  private discoveredBinding: A2ABinding = "JSONRPC";
  private discoveredTenant?: string;
  private cachedCard?: unknown;
  private cachedEtag?: string;

  constructor(options: A2AClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\/+$/, "");
    this.transport = options.transport ?? ((req: Request) => fetch(req));
    this.traceContext = options.traceContext;
    this.configuredHeaders = options.headers;
    this.signal = options.signal;
    this.tokenProvider = options.tokenProvider;
    this.v03 = options.dialect === "0.3";
    this.tenant = options.tenant;
    this.endpoint = options.endpoint
      ? a2aHttpEndpoint(options.endpoint, this.baseUrl ? `${this.baseUrl}/` : globalThis.location?.href)
      : undefined;
  }

  private async buildHeaders(extra: Record<string, string>, includeTrace = true): Promise<Record<string, string>> {
    assertNotAborted(this.signal);
    let traceparent: string | undefined;
    let tracestate: string | undefined;
    if (includeTrace) {
      traceparent = TraceContext.formatChild(this.traceContext);
      if (this.traceContext?.traceState && traceparent.slice(3, 35) === this.traceContext.traceId) {
        tracestate = this.traceContext.traceState;
      }
    }
    const headers = await buildAgentHeaders({
      baseHeaders: this.configuredHeaders,
      extraHeaders: extra,
      tokenProvider: this.tokenProvider,
      traceparent,
      tracestate,
    });
    assertNotAborted(this.signal);
    return headers;
  }

  private dispatch(url: string, init: Omit<RequestInit, "redirect" | "signal">): Promise<Response> {
    return dispatchWithSignal(
      url,
      { ...init, redirect: "manual" },
      {
        signal: this.signal,
        fetchImpl: (input, reqInit) => this.transport(new Request(input, reqInit)),
      },
    );
  }

  private resolveAnchoredEndpoint(candidate: string, baseUrl: string, anchorOrigin: string): string {
    const resolved = a2aHttpEndpoint(candidate, baseUrl);
    if (new URL(resolved).origin !== anchorOrigin) {
      throw new A2AClientError("A2A AgentCard endpoint origin mismatch");
    }
    return resolved;
  }

  async getAgentCard(): Promise<unknown> {
    const base = this.baseUrl || (this.endpoint ? new URL(this.endpoint).origin : "");
    const cardUrl = a2aHttpEndpoint(`${base}/.well-known/agent-card.json`, globalThis.location?.href);
    const anchorOrigin = new URL(cardUrl).origin;
    const extra: Record<string, string> = { accept: "application/json" };
    if (this.cachedEtag) extra["if-none-match"] = this.cachedEtag;

    const headers = await this.buildHeaders(extra, false);
    const resp = await this.dispatch(cardUrl, { method: "GET", headers });

    if (resp.status === 304 && this.cachedCard) {
      cancelUnusedBody(resp);
      return this.cachedCard;
    }

    if (!resp.ok) {
      cancelUnusedBody(resp);
      throw new A2AClientError(`Failed to fetch AgentCard: ${resp.status}`, { status: resp.status });
    }

    let card: unknown;
    try {
      card = await resp.json();
    } catch {
      throw new A2AClientError("Invalid A2A AgentCard response", { status: resp.status });
    }

    let nextEndpoint: string | undefined;
    let nextBinding: A2ABinding = "JSONRPC";
    let nextTenant: string | undefined;
    if (!this.endpoint && isPlainObject(card)) {
      if (this.v03 && typeof card.url === "string") {
        nextEndpoint = this.resolveAnchoredEndpoint(card.url, cardUrl, anchorOrigin);
      } else if (Array.isArray(card.supportedInterfaces)) {
        const selected = selectCardBinding(card.supportedInterfaces, this.v03, this.tenant);
        if (selected) {
          nextEndpoint = this.resolveAnchoredEndpoint(selected.url, cardUrl, anchorOrigin);
          nextBinding = selected.binding;
          nextTenant = selected.tenant;
        }
      }
    }
    this.discoveredEndpoint = nextEndpoint;
    this.discoveredBinding = nextBinding;
    this.discoveredTenant = nextTenant;
    this.cachedEtag = resp.headers.get("etag") ?? undefined;
    this.cachedCard = card;
    return card;
  }

  private get useHttpJson(): boolean {
    return !this.endpoint && this.discoveredBinding === "HTTP+JSON" && this.discoveredEndpoint !== undefined;
  }

  private async postJsonRpc(
    method: A2AMethod,
    params: Record<string, unknown>,
    requestHeaders: Record<string, string> = {},
  ): Promise<{ response: Response; id: string }> {
    const extra: Record<string, string> = {
      "content-type": "application/json",
      accept: "application/json",
      ...requestHeaders,
    };
    if (!this.v03) extra["A2A-Version"] = "1.0";
    const headers = await this.buildHeaders(extra);
    const id = rpcIdentifier();
    const tenant = this.tenant ?? this.discoveredTenant;
    const url = this.endpoint ?? this.discoveredEndpoint ?? `${this.baseUrl}/a2a`;
    const response = await this.dispatch(url, {
      method: "POST",
      headers,
      body: JSON.stringify({
        jsonrpc: "2.0",
        id,
        method: this.v03 ? A2A_V03_METHODS[method] : method,
        params: !this.v03 && tenant ? { ...params, tenant } : params,
      }),
    });
    return { response, id };
  }

  private async requestRest(
    path: string,
    method: "GET" | "POST",
    body?: Record<string, unknown>,
    requestHeaders: Record<string, string> = {},
  ): Promise<Response> {
    const base = (this.discoveredEndpoint ?? this.baseUrl).replace(/\/+$/, "");
    const extra: Record<string, string> = { accept: "application/json", ...requestHeaders };
    if (method === "POST") extra["content-type"] = "application/json";
    if (!this.v03) extra["A2A-Version"] = "1.0";
    const headers = await this.buildHeaders(extra);
    const tenant = this.tenant ?? this.discoveredTenant;
    const payload = body && !this.v03 && tenant ? { ...body, tenant } : body;
    return this.dispatch(`${base}${path}`, {
      method,
      headers,
      ...(payload !== undefined ? { body: JSON.stringify(payload) } : {}),
    });
  }

  private async parseRestResponse(response: Response): Promise<unknown> {
    const isJson = response.headers.get("content-type")?.toLowerCase().includes("application/json") ?? false;
    if (!response.ok) {
      let code: number | undefined;
      let data: unknown;
      if (isJson) {
        const parsed = await response.json().catch(() => undefined);
        if (isPlainObject(parsed)) {
          if (typeof parsed.code === "number") code = parsed.code;
          if ("data" in parsed) data = parsed.data;
        }
      } else {
        cancelUnusedBody(response);
      }
      throw new A2AClientError(`A2A HTTP error ${response.status}`, { status: response.status, code, data });
    }
    try {
      return await response.json();
    } catch {
      throw new A2AClientError("Invalid A2A JSON response", { status: response.status });
    }
  }

  private async responseResult(response: Response, id: string): Promise<unknown> {
    if (!response.ok && !response.headers.get("content-type")?.toLowerCase().includes("application/json")) {
      cancelUnusedBody(response);
      throw new A2AClientError(`A2A HTTP error ${response.status}`, { status: response.status });
    }
    let body: unknown;
    try {
      body = await response.json();
    } catch {
      throw new A2AClientError("Invalid A2A JSON-RPC response", { status: response.status });
    }
    const result = a2aRpcResult(body, id, this.v03, response.status);
    if (!response.ok) throw new A2AClientError(`A2A HTTP error ${response.status}`, { status: response.status });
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
    let response: Response;
    let id = "";
    if (this.useHttpJson) {
      const path =
        method === "SendStreamingMessage"
          ? "/message:stream"
          : `/tasks/${encodeURIComponent(String(params.id ?? ""))}:subscribe`;
      response = await this.requestRest(path, "POST", method === "SendStreamingMessage" ? params : undefined, headers);
      if (!response.ok || !hasEventStreamMediaType(response.headers.get("content-type"))) {
        await this.parseRestResponse(response);
        throw new A2AClientError("A2A streaming response requires text/event-stream", { status: response.status });
      }
    } else {
      const rpc = await this.postJsonRpc(method, params, headers);
      response = rpc.response;
      id = rpc.id;
      if (!response.ok || !hasEventStreamMediaType(response.headers.get("content-type"))) {
        await this.responseResult(response, id);
        throw new A2AClientError("A2A streaming response requires text/event-stream", { status: response.status });
      }
    }

    const useHttpJson = this.useHttpJson;
    await consumeRpcSse(
      response,
      (payload, eventName) => {
        if (useHttpJson) {
          if (eventName === "error") {
            const code = isPlainObject(payload) && typeof payload.code === "number" ? payload.code : undefined;
            const data = isPlainObject(payload) && "data" in payload ? payload.data : undefined;
            throw new A2AClientError("A2A stream reported an error", { status: response.status, code, data });
          }
          if (!this.v03) a2aVariant(payload, A2A_STREAM_VARIANT_FIELDS, response.status);
          onEvent(payload);
          return false;
        }
        const result = a2aRpcResult(payload, id, this.v03, response.status);
        if (eventName === "error") {
          throw new A2AClientError("A2A stream reported an error", { status: response.status });
        }
        if (!this.v03) a2aVariant(result, A2A_STREAM_VARIANT_FIELDS, response.status);
        onEvent(this.v03 ? payload : result);
        return false;
      },
      {
        signal: this.signal,
        allowEmpty: useHttpJson,
        parseError: () => new A2AClientError("Invalid A2A stream payload", { status: response.status }),
        emptyError: () => new A2AClientError("A2A stream ended without response events", { status: response.status }),
      },
    );
  }

  async sendMessage(message: A2AMessageInput, configuration: Record<string, unknown> = {}): Promise<unknown> {
    const params = {
      message: this.v03 ? message : a2aOfficialMessage(message),
      configuration,
    };
    if (this.useHttpJson) {
      const response = await this.requestRest("/message:send", "POST", params);
      const result = await this.parseRestResponse(response);
      return this.v03 ? result : a2aVariant(result, A2A_MESSAGE_VARIANT_FIELDS, response.status);
    }
    const { response, id } = await this.postJsonRpc("SendMessage", params);
    const result = await this.responseResult(response, id);
    return this.v03 ? result : a2aVariant(result, A2A_MESSAGE_VARIANT_FIELDS, response.status);
  }

  async streamMessage(message: A2AMessageInput, onEvent: (event: unknown) => void): Promise<void> {
    await this.stream("SendStreamingMessage", { message: this.v03 ? message : a2aOfficialMessage(message) }, onEvent);
  }

  async getTask(taskId: string): Promise<unknown> {
    if (this.useHttpJson) {
      const response = await this.requestRest(`/tasks/${encodeURIComponent(taskId)}`, "GET");
      return this.parseRestResponse(response);
    }
    const { response, id } = await this.postJsonRpc("GetTask", this.taskParams(taskId));
    return this.responseResult(response, id);
  }

  async cancelTask(taskId: string): Promise<unknown> {
    if (this.useHttpJson) {
      const response = await this.requestRest(`/tasks/${encodeURIComponent(taskId)}:cancel`, "POST");
      return this.parseRestResponse(response);
    }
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
