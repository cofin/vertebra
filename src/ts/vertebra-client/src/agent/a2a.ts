import { TraceContext } from "../telemetry";
import { consumeRpcSse, rpcIdentifier, rpcObject } from "./json";

export interface A2AClientOptions {
  baseUrl?: string;
  endpoint?: string;
  dialect?: "1.0" | "0.3";
  tenant?: string;
  transport?: (req: Request) => Promise<Response>;
  traceContext?: TraceContext;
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

type A2AMethod = keyof typeof A2A_V03_METHODS;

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

export class A2AClient {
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

  constructor(options: A2AClientOptions = {}) {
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
    method: A2AMethod,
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

  async sendMessage(message: A2AMessageInput, configuration: Record<string, unknown> = {}): Promise<unknown> {
    const { response, id } = await this.postJsonRpc("SendMessage", {
      message: this.v03 ? message : a2aOfficialMessage(message),
      configuration,
    });
    const result = await this.responseResult(response, id);
    return this.v03 ? result : a2aVariant(result, ["task", "message"]);
  }

  async streamMessage(message: A2AMessageInput, onEvent: (event: unknown) => void): Promise<void> {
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
