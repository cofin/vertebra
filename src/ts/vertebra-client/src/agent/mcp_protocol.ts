import { name as sdkName, version as sdkVersion } from "../../package.json";
import type { TraceContext } from "../telemetry";
import { consumeRpcSse, type JsonObject, rpcObject } from "./json";

export const MCP_PROTOCOL_VERSION = "2026-07-28";
export const MCP_SESSION_VERSIONS = ["2025-11-25", "2025-06-18", "2025-03-26"];
export const MCP_ACCEPT = "application/json, text/event-stream";
export const MCP_VERSION_META = "io.modelcontextprotocol/protocolVersion";
export const MCP_CAPABILITIES_META = "io.modelcontextprotocol/clientCapabilities";
export const MCP_CLIENT_META = "io.modelcontextprotocol/clientInfo";
export const MCP_TASKS = "io.modelcontextprotocol/tasks";
export const MCP_SKILLS = "io.modelcontextprotocol/skills";
export const MCP_CONFIRMATION_REQUIRED_CODE = -32003;
export const MCP_CONFIRMATION_TOKEN_META_KEY = "vertebra/confirmationToken";
export const MCP_STATELESS_ERRORS = new Set([-32020, -32021, -32022]);
export const MCP_INPUT_METHODS = new Set(["tools/call", "prompts/get", "resources/read"]);
export const MCP_RESERVED_HEADERS = new Set(["mcp-session-id", "mcp-protocol-version", "mcp-method", "mcp-name"]);
export const MCP_INPUT_CAPABILITIES = {
  "roots/list": "roots",
  "sampling/createMessage": "sampling",
  "elicitation/create": "elicitation",
} as const;
export const MCP_NAMES = new Map([
  ["tools/call", "name"],
  ["prompts/get", "name"],
  ["resources/read", "uri"],
  ["tasks/get", "taskId"],
  ["tasks/update", "taskId"],
  ["tasks/cancel", "taskId"],
]);
export const MCP_SESSION_NAMES = new Map([
  ...MCP_NAMES,
  ["skills/get", "name"],
  ["resources/subscribe", "uri"],
  ["resources/unsubscribe", "uri"],
]);
export const MCP_CLIENT_INFO = { name: sdkName, version: sdkVersion };

export type MCPMode = "stateless" | "session" | "auto";
export type MCPInputMethod = keyof typeof MCP_INPUT_CAPABILITIES;
export type MCPCallback = (value: JsonObject) => void | Promise<void>;
export type MCPInputHandler = (params: JsonObject, signal?: AbortSignal) => JsonObject | Promise<JsonObject>;

export class MCPClientError extends Error {
  readonly code?: number;
  readonly status?: number;
  readonly data?: unknown;

  constructor(message: string, options: { code?: number; status?: number; data?: unknown } = {}) {
    super(message);
    this.name = "MCPClientError";
    this.code = options.code;
    this.status = options.status;
    this.data = options.data;
  }
}

export class MCPInputPending extends MCPClientError {
  readonly result: JsonObject;

  constructor(result: JsonObject) {
    super("MCP operation requires client input");
    this.result = result;
  }
}

/** Encode a routing header using the MCP 2026-07-28 UTF-8 Base64 sentinel when needed. */
export function encodeMcpHeaderValue(value: string): string {
  if (/^[\x20-\x7E\t]*$/.test(value) && value === value.trim() && !value.startsWith("=?base64?")) {
    return value;
  }
  const bytes = new TextEncoder().encode(value);
  const binary = Array.from(bytes, (byte) => String.fromCodePoint(byte)).join("");
  const encoded = typeof btoa === "function" ? btoa(binary) : Buffer.from(bytes).toString("base64");
  return `=?base64?${encoded}?=`;
}

export type ParameterHeader = { name: string; path: string[]; type: "boolean" | "integer" | "string" };

const MCP_SCHEMA_CHILDREN = [
  "items",
  "prefixItems",
  "contains",
  "additionalProperties",
  "unevaluatedProperties",
  "unevaluatedItems",
  "propertyNames",
  "patternProperties",
  "$defs",
  "definitions",
  "dependentSchemas",
  "allOf",
  "anyOf",
  "oneOf",
  "not",
  "if",
  "then",
  "else",
];

const MCP_SCHEMA_MAP_CHILDREN = new Set(["patternProperties", "$defs", "definitions", "dependentSchemas"]);
const MCP_HEADER_NAME_PATTERN = /^[!#$%&'*+\-.^_~0-9A-Za-z\x60|]+$/;

function parseMcpHeaderAnnotation(
  node: JsonObject,
  path: string[],
  reachable: boolean,
  seen: Set<string>,
): ParameterHeader | undefined {
  if (!("x-mcp-header" in node)) return undefined;
  const name = node["x-mcp-header"];
  const type = node.type;
  const validType = type === "boolean" || type === "integer" || type === "string";
  if (
    !reachable ||
    !path.length ||
    "$ref" in node ||
    typeof name !== "string" ||
    !MCP_HEADER_NAME_PATTERN.test(name) ||
    seen.has(name.toLowerCase()) ||
    !validType
  ) {
    throw new MCPClientError("Invalid x-mcp-header annotation");
  }
  seen.add(name.toLowerCase());
  return { name: `Mcp-Param-${name}`, path, type };
}

function mcpSchemaChildDefinitions(node: JsonObject, key: string): unknown[] {
  const child = node[key];
  if (Array.isArray(child)) return child;
  if (rpcObject(child) && MCP_SCHEMA_MAP_CHILDREN.has(key)) return Object.values(child);
  return [child];
}

export function mcpParameterHeaders(schema: JsonObject): ParameterHeader[] {
  const result: ParameterHeader[] = [];
  const seen = new Set<string>();
  function visit(node: JsonObject, path: string[], reachable: boolean): void {
    const header = parseMcpHeaderAnnotation(node, path, reachable, seen);
    if (header) result.push(header);
    if (rpcObject(node.properties)) {
      const childReachable = reachable && !("$ref" in node);
      for (const [key, child] of Object.entries(node.properties)) {
        if (rpcObject(child)) visit(child, [...path, key], childReachable);
      }
    }
    for (const key of MCP_SCHEMA_CHILDREN) {
      for (const definition of mcpSchemaChildDefinitions(node, key)) {
        if (rpcObject(definition)) visit(definition, path, false);
      }
    }
  }
  visit(schema, [], true);
  return result;
}

export function setMcpParameterHeaders(headers: Headers, declarations: ParameterHeader[], args: unknown): void {
  for (const { name, path, type } of declarations) {
    let value = args;
    for (const part of path) value = rpcObject(value) && Object.hasOwn(value, part) ? value[part] : undefined;
    if (value === undefined || value === null) continue;
    if (type === "integer" ? !Number.isSafeInteger(value) : typeof value !== type) {
      throw new MCPClientError(`Invalid body parameter for ${name}`);
    }
    headers.set(name, encodeMcpHeaderValue(String(value)));
  }
}

function mcpEnvelope(frame: unknown, status: number, id?: string | number): JsonObject {
  if (!rpcObject(frame) || frame.jsonrpc !== "2.0") {
    throw new MCPClientError("Invalid MCP JSON-RPC envelope", { status });
  }
  if ("error" in frame) {
    const error = frame.error;
    if (
      !rpcObject(error) ||
      typeof error.code !== "number" ||
      !Number.isInteger(error.code) ||
      typeof error.message !== "string" ||
      (id !== undefined && frame.id != null && frame.id !== id) ||
      "result" in frame
    ) {
      throw new MCPClientError("Invalid MCP JSON-RPC error", { status });
    }
    throw new MCPClientError(error.message, { code: error.code, status, data: error.data });
  }
  if (status < 200 || status >= 300) throw new MCPClientError(`MCP HTTP error ${status}`, { status });
  if ((id !== undefined && frame.id !== id) || !rpcObject(frame.result)) {
    throw new MCPClientError("Invalid MCP JSON-RPC response", { status });
  }
  return frame.result;
}

/** Read one JSON-RPC response and close its request-scoped SSE stream. */
export async function parseMcpJsonRpcResponse(
  response: Response,
  options: { id?: string | number; sessionMode?: boolean; onNotification?: MCPCallback; signal?: AbortSignal } = {},
): Promise<JsonObject> {
  try {
    if (response.headers.get("content-type")?.toLowerCase().includes("text/event-stream")) {
      let result: JsonObject | undefined;
      await consumeRpcSse(
        response,
        async (frame) => {
          if (rpcObject(frame) && "method" in frame) {
            if (
              frame.jsonrpc !== "2.0" ||
              typeof frame.method !== "string" ||
              ("id" in frame && !options.sessionMode)
            ) {
              throw new MCPClientError("Unexpected MCP server request", { status: response.status });
            }
            await options.onNotification?.(frame);
            return false;
          }
          result = mcpEnvelope(frame, response.status, options.id);
          return true;
        },
        options.signal,
      );
      if (result) return result;
      throw new MCPClientError("MCP event stream ended without a response", { status: response.status });
    }
    return mcpEnvelope(await response.json(), response.status, options.id);
  } catch (error) {
    if (error instanceof SyntaxError) {
      throw new MCPClientError("Invalid MCP response body", { status: response.status });
    }
    throw error;
  }
}

export interface MCPClientOptions {
  baseUrl?: string;
  endpoint?: string;
  transport?: (req: Request, signal?: AbortSignal) => Promise<Response>;
  mode?: MCPMode;
  protocolVersion?: string;
  sessionId?: string;
  traceContext?: TraceContext;
  headers?: HeadersInit;
  clientInfo?: JsonObject | null;
  clientCapabilities?: JsonObject;
  tokenProvider?: () => string | undefined | Promise<string | undefined>;
  inputHandlers?: Partial<Record<MCPInputMethod, MCPInputHandler>>;
  maxInputRounds?: number;
  onNotification?: MCPCallback;
}

export interface MCPCallOptions {
  signal?: AbortSignal;
  driveInputs?: boolean;
  inputSchema?: JsonObject;
  meta?: JsonObject;
}

type AbortSignalCtor = abstract new (...args: never[]) => unknown;
let cachedRequestSignalCtor: AbortSignalCtor | null | undefined;

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new Error("The operation was aborted");
}

export function assertNotAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw abortReason(signal);
  }
}

export function isRequestCompatibleSignal(signal: AbortSignal): boolean {
  if (typeof Request === "undefined") {
    return true;
  }
  if (cachedRequestSignalCtor === undefined) {
    try {
      const probe = new Request("http://localhost");
      const ctor = probe.signal?.constructor;
      cachedRequestSignalCtor = typeof ctor === "function" ? (ctor as AbortSignalCtor) : null;
    } catch {
      cachedRequestSignalCtor = null;
    }
  }
  return cachedRequestSignalCtor === null ? true : signal instanceof cachedRequestSignalCtor;
}

export async function raceWithAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) {
    return promise;
  }
  if (signal.aborted) {
    void promise.catch(() => undefined);
    throw abortReason(signal);
  }
  let onAbort: (() => void) | undefined;
  const abortPromise = new Promise<never>((_resolve, reject) => {
    onAbort = () => {
      reject(abortReason(signal));
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    return await Promise.race([promise, abortPromise]);
  } finally {
    if (onAbort) {
      signal.removeEventListener("abort", onAbort);
    }
  }
}

export interface MCPTask extends JsonObject {
  taskId: string;
  status: "working" | "input_required" | "completed" | "failed" | "cancelled";
  pollIntervalMs?: number;
}

export function mcpTask(result: JsonObject): MCPTask {
  const task = rpcObject(result.task) ? result.task : result;
  if (
    typeof task.taskId !== "string" ||
    !["working", "input_required", "completed", "failed", "cancelled"].some((status) => status === task.status)
  ) {
    throw new MCPClientError("Invalid MCP task result");
  }
  return task as MCPTask;
}

export function mcpTaskDelay(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    assertNotAborted(signal);
    const abort = () => {
      clearTimeout(timer);
      reject(abortReason(signal));
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal.addEventListener("abort", abort, { once: true });
  });
}
