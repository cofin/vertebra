import { LiveStateClient, type StateDeltaMessage } from "../live/index";
import { TraceContext } from "../telemetry";

export const MCP_PROTOCOL_VERSION = "2026-07-28";

/**
 * Encode an MCP header value, applying MIME RFC 2047 base64 encoding if non-ASCII,
 * control/newline characters are present, or the value begins with the sentinel prefix.
 */
export function encodeMcpHeaderValue(value: string): string {
  if (/^[\x20-\x7E]*$/.test(value) && !value.startsWith("=?base64?")) {
    return value;
  }
  const bytes = new TextEncoder().encode(value);
  let binary = "";
  for (let i = 0; i < bytes.length; i++) {
    const byte = bytes[i];
    if (byte !== undefined) {
      binary += String.fromCharCode(byte);
    }
  }
  const b64 = typeof btoa === "function" ? btoa(binary) : Buffer.from(binary, "binary").toString("base64");
  return `=?base64?${b64}?=`;
}

interface McpJsonRpcEnvelope {
  result?: unknown;
  error?: { code?: number; message: string };
}

/**
 * Parse a JSON or `text/event-stream` SSE MCP JSON-RPC response, returning the
 * terminal `result` or throwing the JSON-RPC `error.message`.
 */
export async function parseMcpJsonRpcResponse(response: Response): Promise<unknown> {
  const contentType = response.headers.get("content-type") ?? "";
  let data: McpJsonRpcEnvelope;
  if (contentType.includes("text/event-stream")) {
    const sseText = await response.text();
    let lastParsed: McpJsonRpcEnvelope | null = null;
    for (const line of sseText.split("\n")) {
      const trimmed = line.trim();
      if (trimmed.startsWith("data:")) {
        const rawJson = trimmed.slice(5).trim();
        if (rawJson) {
          const candidate = JSON.parse(rawJson) as unknown;
          if (candidate !== null && typeof candidate === "object" && ("result" in candidate || "error" in candidate)) {
            lastParsed = candidate as McpJsonRpcEnvelope;
          }
        }
      }
    }
    if (!lastParsed) {
      throw new Error("No JSON-RPC response message found in MCP SSE stream");
    }
    data = lastParsed;
  } else {
    data = (await response.json()) as McpJsonRpcEnvelope;
  }

  if (data.error) {
    throw new Error(data.error.message);
  }
  return data.result;
}

async function consumeSseStream(resp: Response, onEvent: (event: unknown) => void): Promise<void> {
  const reader = resp.body?.getReader();
  if (!reader) return;

  const decoder = new TextDecoder();
  let buffer = "";

  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });

    const lines = buffer.split("\n");
    buffer = lines.pop() ?? "";

    for (const line of lines) {
      if (line.startsWith("data:")) {
        const raw = line.slice(5).trim();
        if (raw) {
          try {
            onEvent(JSON.parse(raw));
          } catch {
            onEvent(raw);
          }
        }
      }
    }
  }
}

export interface McpClientOptions {
  baseUrl?: string;
  transport?: (req: Request) => Promise<Response>;
  sessionId?: string;
  traceContext?: TraceContext;
}

export class McpClient {
  readonly baseUrl: string;
  private readonly transport: (req: Request) => Promise<Response>;
  private sessionId?: string;
  private traceContext?: TraceContext;

  constructor(options: McpClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\/+$/, "");
    this.transport = options.transport ?? ((req: Request) => fetch(req));
    this.sessionId = options.sessionId;
    this.traceContext = options.traceContext;
  }

  getSessionId(): string | undefined {
    return this.sessionId;
  }

  setSessionId(id: string | undefined): void {
    this.sessionId = id;
  }

  async sendJsonRpc<T = unknown>(method: string, params: Record<string, unknown> = {}): Promise<T> {
    const url = `${this.baseUrl}/mcp`;
    const headers: Record<string, string> = {
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
      "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
      "Mcp-Method": method,
    };

    const targetName = this.resolveMcpName(method, params);
    if (targetName) {
      headers["Mcp-Name"] = encodeMcpHeaderValue(targetName);
    }

    if (this.sessionId) {
      headers["Mcp-Session-Id"] = this.sessionId;
    }

    const headersWithTrace = TraceContext.injectHeader(headers, this.traceContext);

    const existingMeta =
      params._meta !== null && typeof params._meta === "object" && !Array.isArray(params._meta)
        ? (params._meta as Record<string, unknown>)
        : {};
    const enrichedParams: Record<string, unknown> = {
      ...params,
      _meta: {
        "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION,
        "io.modelcontextprotocol/clientCapabilities": {},
        ...existingMeta,
      },
    };

    const payload = {
      jsonrpc: "2.0",
      id: Math.floor(Math.random() * 1_000_000),
      method,
      params: enrichedParams,
    };

    const req = new Request(url, {
      method: "POST",
      headers: headersWithTrace,
      body: JSON.stringify(payload),
    });

    const resp = await this.transport(req);

    const incomingSessionId = resp.headers.get("Mcp-Session-Id");
    if (incomingSessionId) {
      this.sessionId = incomingSessionId;
    }

    if (!resp.ok) {
      throw new Error(`MCP error ${resp.status}: ${await resp.text()}`);
    }

    return (await parseMcpJsonRpcResponse(resp)) as T;
  }

  async discover(capabilities: Record<string, unknown> = {}): Promise<unknown> {
    return this.sendJsonRpc("server/discover", {
      _meta: {
        "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION,
        "io.modelcontextprotocol/clientCapabilities": capabilities,
      },
    });
  }

  async initialize(capabilities: Record<string, unknown> = {}): Promise<unknown> {
    return this.discover(capabilities);
  }

  async listTools(cursor?: string): Promise<{ tools: unknown[]; nextCursor?: string }> {
    return this.sendJsonRpc<{ tools: unknown[]; nextCursor?: string }>("tools/list", { cursor });
  }

  async callTool<T = unknown>(name: string, args: Record<string, unknown> = {}): Promise<T> {
    return this.sendJsonRpc<T>("tools/call", { name, arguments: args });
  }

  async listResources(cursor?: string): Promise<{ resources: unknown[]; nextCursor?: string }> {
    return this.sendJsonRpc<{ resources: unknown[]; nextCursor?: string }>("resources/list", { cursor });
  }

  async readResource(uri: string): Promise<unknown> {
    return this.sendJsonRpc("resources/read", { uri });
  }

  async listPrompts(cursor?: string): Promise<{ prompts: unknown[]; nextCursor?: string }> {
    return this.sendJsonRpc<{ prompts: unknown[]; nextCursor?: string }>("prompts/list", { cursor });
  }

  async getPrompt(name: string, args: Record<string, unknown> = {}): Promise<unknown> {
    return this.sendJsonRpc("prompts/get", { name, arguments: args });
  }

  async listSkills(cursor?: string): Promise<{ skills: unknown[]; nextCursor?: string }> {
    return this.sendJsonRpc<{ skills: unknown[]; nextCursor?: string }>("skills/list", { cursor });
  }

  async getSkill(nameOrUri: string): Promise<unknown> {
    return this.sendJsonRpc("skills/get", { name: nameOrUri, uri: nameOrUri });
  }

  async getTask(taskId: string): Promise<unknown> {
    return this.sendJsonRpc("tasks/get", { taskId });
  }

  async cancelTask(taskId: string): Promise<unknown> {
    return this.sendJsonRpc("tasks/cancel", { taskId });
  }

  private resolveMcpName(method: string, params: Record<string, unknown>): string | undefined {
    if (method === "tools/call" && typeof params.name === "string") {
      return params.name;
    }
    if (method === "resources/read" && typeof params.uri === "string") {
      return params.uri;
    }
    if (method === "prompts/get" && typeof params.name === "string") {
      return params.name;
    }
    if ((method.startsWith("tasks/") || method === "tasks/get") && typeof params.taskId === "string") {
      return params.taskId;
    }
    if (method === "skills/get") {
      if (typeof params.name === "string") {
        return params.name;
      }
      if (typeof params.uri === "string") {
        return params.uri;
      }
    }
    return undefined;
  }
}

export interface A2aClientOptions {
  baseUrl?: string;
  endpoint?: string;
  dialect?: "1.0" | "legacy";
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

const A2A_LEGACY_METHODS = {
  SendMessage: "message/send",
  SendStreamingMessage: "message/stream",
  GetTask: "tasks/get",
  CancelTask: "tasks/cancel",
  SubscribeToTask: "tasks/resubscribe",
} as const;

type A2aMethod = keyof typeof A2A_LEGACY_METHODS;

function a2aObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function a2aIdentifier(): string {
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
  if (!a2aObject(part)) throw new TypeError("A2A message parts must be objects");
  const { kind, file, ...fields } = part;
  if (kind === "file" && a2aObject(file)) {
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
  return { ...fields, role: wireRole, messageId: messageId ?? a2aIdentifier(), parts: wireParts };
}

function a2aRpcResult(envelope: unknown, id: string, legacy: boolean): unknown {
  if (!a2aObject(envelope) || (!legacy && (envelope.jsonrpc !== "2.0" || envelope.id !== id))) {
    throw new Error("Invalid A2A JSON-RPC response");
  }
  if (a2aObject(envelope.error) && typeof envelope.error.message === "string") {
    throw new Error(envelope.error.message);
  }
  if ("error" in envelope || !("result" in envelope)) throw new Error("Invalid A2A JSON-RPC response");
  return envelope.result;
}

function a2aVariant(value: unknown, fields: readonly string[]): Record<string, unknown> {
  if (!a2aObject(value)) throw new Error("Invalid A2A response result");
  const variants = fields.filter((field) => field in value);
  const variant = variants.length === 1 && variants[0] !== undefined ? value[variants[0]] : undefined;
  if (!a2aObject(variant)) throw new Error("Invalid A2A response result");
  return variant;
}

async function consumeA2aSse(response: Response, onFrame: (event: unknown, eventName: string) => void): Promise<void> {
  const reader = response.body?.getReader();
  if (!reader) throw new Error("A2A stream has no response body");
  const decoder = new TextDecoder();
  let lineParts: string[] = [];
  let heldCr = false;
  let eventName = "";
  let data: string[] = [];
  let received = false;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      const chunk: string = (heldCr ? "\r" : "") + (done ? decoder.decode() : decoder.decode(value, { stream: true }));
      heldCr = !done && chunk.endsWith("\r");
      const text = heldCr ? chunk.slice(0, -1) : chunk;
      let start = 0;
      for (const delimiter of text.matchAll(/\r\n|\r|\n/g)) {
        lineParts.push(text.slice(start, delimiter.index));
        start = delimiter.index + delimiter[0].length;
        const line = lineParts.join("");
        lineParts = [];
        if (line === "") {
          if (data.length) {
            onFrame(JSON.parse(data.join("\n")) as unknown, eventName);
            received = true;
          }
          data = [];
          eventName = "";
        } else if (line.startsWith("data:")) {
          data.push(line.slice(5).replace(/^ /, ""));
        } else if (line.startsWith("event:")) {
          eventName = line.slice(6).replace(/^ /, "");
        }
      }
      if (done) break;
      if (start < text.length) lineParts.push(text.slice(start));
    }
    if (!received) throw new Error("A2A stream contains no complete response events");
  } finally {
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

export class A2aClient {
  readonly baseUrl: string;
  private readonly transport: (req: Request) => Promise<Response>;
  private readonly traceContext?: TraceContext;
  private readonly endpoint?: string;
  private readonly legacy: boolean;
  private readonly tenant?: string;
  private discoveredEndpoint?: string;
  private discoveredTenant?: string;
  private cachedCard?: unknown;
  private cachedEtag?: string;

  constructor(options: A2aClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\/+$/, "");
    this.transport = options.transport ?? ((req: Request) => fetch(req));
    this.traceContext = options.traceContext;
    this.legacy = options.dialect === "legacy";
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
    if (!this.endpoint && a2aObject(card)) {
      if (this.legacy && typeof card.url === "string") {
        this.discoveredEndpoint = a2aHttpEndpoint(card.url, req.url);
      } else if (Array.isArray(card.supportedInterfaces)) {
        const version = this.legacy ? /^0\.3(?:\.\d+)?$/ : /^1\.0(?:\.\d+)?$/;
        const binding = card.supportedInterfaces.find(
          (iface: unknown): iface is Record<string, unknown> =>
            a2aObject(iface) &&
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
    if (!this.legacy) headers["A2A-Version"] = "1.0";
    const id = a2aIdentifier();
    const tenant = this.tenant ?? this.discoveredTenant;
    const req = new Request(this.endpoint ?? this.discoveredEndpoint ?? `${this.baseUrl}/a2a`, {
      method: "POST",
      headers,
      body: JSON.stringify({
        jsonrpc: "2.0",
        id,
        method: this.legacy ? A2A_LEGACY_METHODS[method] : method,
        params: !this.legacy && tenant ? { ...params, tenant } : params,
      }),
    });
    return { response: await this.transport(req), id };
  }

  private async responseResult(response: Response, id: string): Promise<unknown> {
    if (!response.ok && !response.headers.get("content-type")?.includes("application/json")) {
      throw new Error(`A2A HTTP error ${response.status}`);
    }
    const result = a2aRpcResult(await response.json(), id, this.legacy);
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
    await consumeA2aSse(response, (envelope, eventName) => {
      const result = a2aRpcResult(envelope, id, this.legacy);
      if (eventName === "error") throw new Error("A2A stream reported an error");
      if (!this.legacy) a2aVariant(result, ["task", "message", "statusUpdate", "artifactUpdate"]);
      onEvent(this.legacy ? envelope : result);
    });
  }

  async sendMessage(message: A2aMessageInput, configuration: Record<string, unknown> = {}): Promise<unknown> {
    const { response, id } = await this.postJsonRpc("SendMessage", {
      message: this.legacy ? message : a2aOfficialMessage(message),
      configuration,
    });
    const result = await this.responseResult(response, id);
    return this.legacy ? result : a2aVariant(result, ["task", "message"]);
  }

  async streamMessage(message: A2aMessageInput, onEvent: (event: unknown) => void): Promise<void> {
    await this.stream(
      "SendStreamingMessage",
      { message: this.legacy ? message : a2aOfficialMessage(message) },
      onEvent,
    );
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
    return this.legacy ? { taskId, id: taskId } : { id: taskId };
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
  ): Promise<void> {
    const req = new Request(`${this.baseUrl}/agent/chat`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: "text/event-stream",
      },
      body: JSON.stringify(request),
    });

    const resp = await this.transport(req);
    if (!resp.ok) {
      throw new Error(`Chat stream failed: ${resp.status}`);
    }
    await consumeSseStream(resp, onFrame);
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

    this.liveClient.subscribe((state) => {
      for (const listener of this.listeners) {
        listener(state);
      }
    });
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
