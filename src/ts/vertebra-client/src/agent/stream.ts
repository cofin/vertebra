import { type CsrfFetchOptions, csrfFetch } from "../csrf";
import { assertNotAborted, combineSignals, isRequestCompatibleSignal, raceWithAbort } from "../internal/abort";
import { readSseEvents, type SseEventMeta } from "../internal/sse_events";

export type { SseEventMeta } from "../internal/sse_events";

export type ServiceTier = "standard" | "flex" | "priority" | "deferred";

export interface GenerationOptions {
  temperature?: number;
  topP?: number;
  topK?: number;
  maxTokens?: number;
  stopSequences?: string[];
  seed?: number;
  outputSchema?: Record<string, unknown>;
  serviceTier?: ServiceTier;
  toolChoice?: "auto" | "none" | "required" | string;
  promptCacheKey?: string;
  extra?: Record<string, unknown>;
}

export interface AgentChatRequest {
  message: string;
  sessionId?: string;
  agentName?: string;
  confirmationToken?: string;
  metadata?: Record<string, unknown>;
  dynamicContext?: Record<string, unknown>;
  generationOptions?: GenerationOptions;
  serviceTier?: ServiceTier;
}

export interface AgentUsage {
  input_tokens?: number;
  output_tokens?: number;
  thought_tokens?: number;
  cached_input_tokens?: number;
  cache_write_input_tokens?: number | null;
}

export type AgentStreamEventType =
  | "delta"
  | "thought"
  | "tool_call"
  | "tool_result"
  | "agent_transfer"
  | "confirmation_required"
  | "workflow_progress"
  | "request_input"
  | "screening_flush"
  | "screening_replaced"
  | "done"
  | "error";

export interface AgentStreamFrameBase {
  turn_id: string;
  agent_name?: string;
  text?: string;
  tool_name?: string | null;
  call_id?: string | null;
  payload?: Record<string, unknown> | null;
  usage?: AgentUsage | null;
}

export interface AgentDeltaFrame extends AgentStreamFrameBase {
  event_type: "delta";
}

export interface AgentThoughtFrame extends AgentStreamFrameBase {
  event_type: "thought";
}

export interface AgentToolCallFrame extends AgentStreamFrameBase {
  event_type: "tool_call";
}

export interface AgentToolResultFrame extends AgentStreamFrameBase {
  event_type: "tool_result";
}

export interface AgentTransferFrame extends AgentStreamFrameBase {
  event_type: "agent_transfer";
}

export interface AgentConfirmationRequiredFrame extends AgentStreamFrameBase {
  event_type: "confirmation_required";
}

export interface AgentWorkflowProgressFrame extends AgentStreamFrameBase {
  event_type: "workflow_progress";
}

export interface AgentRequestInputFrame extends AgentStreamFrameBase {
  event_type: "request_input";
}

export interface AgentScreeningFlushFrame extends AgentStreamFrameBase {
  event_type: "screening_flush";
}

export interface AgentScreeningReplacedFrame extends AgentStreamFrameBase {
  event_type: "screening_replaced";
}

export interface AgentDoneFrame extends AgentStreamFrameBase {
  event_type: "done";
}

export interface AgentErrorFrame extends AgentStreamFrameBase {
  event_type: "error";
}

export type AgentStreamFrame =
  | AgentDeltaFrame
  | AgentThoughtFrame
  | AgentToolCallFrame
  | AgentToolResultFrame
  | AgentTransferFrame
  | AgentConfirmationRequiredFrame
  | AgentWorkflowProgressFrame
  | AgentRequestInputFrame
  | AgentScreeningFlushFrame
  | AgentScreeningReplacedFrame
  | AgentDoneFrame
  | AgentErrorFrame;

export interface WorkflowResumeResult {
  status: string;
  run_id: string;
  interrupt_id: string;
  workflow_status: string;
  output: unknown;
  completed_nodes: string[];
  pending_interrupts: Record<string, unknown>[];
}

export interface GeminiLiveContextUpdateEvent {
  clientContent: {
    turns: Array<{
      role: string;
      parts: Array<{ text: string }>;
    }>;
    turnComplete: false;
  };
}

export interface GeminiLiveBridgeGoAwayEvent {
  type: "live.go_away";
  timeLeft?: string | null;
  resumptionHandle?: string | null;
}

export interface GeminiLiveRawGoAwayEvent {
  goAway: {
    timeLeft?: string;
  };
}

export type GeminiLiveGoAwayEvent = GeminiLiveBridgeGoAwayEvent | GeminiLiveRawGoAwayEvent;

export interface GeminiLiveSessionResumptionUpdateEvent {
  sessionResumptionUpdate: {
    newHandle?: string;
    resumable?: boolean;
    lastConsumedClientMessageIndex?: string;
  };
}

export type GeminiLiveServerEvent = GeminiLiveGoAwayEvent | GeminiLiveSessionResumptionUpdateEvent;

const AGENT_STREAM_EVENT_TYPES = new Set<string>([
  "delta",
  "thought",
  "tool_call",
  "tool_result",
  "agent_transfer",
  "confirmation_required",
  "workflow_progress",
  "request_input",
  "screening_flush",
  "screening_replaced",
  "done",
  "error",
]);

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isOptionalStringOrNull(value: unknown): boolean {
  return value === undefined || value === null || typeof value === "string";
}

export function isAgentStreamFrame(value: unknown): value is AgentStreamFrame {
  if (!isPlainRecord(value)) return false;
  if (typeof value.turn_id !== "string" || typeof value.event_type !== "string") return false;
  if (!AGENT_STREAM_EVENT_TYPES.has(value.event_type)) return false;
  if (value.agent_name !== undefined && typeof value.agent_name !== "string") return false;
  if (value.text !== undefined && typeof value.text !== "string") return false;
  return true;
}

export function createLiveContextUpdateFrame(text: string, role = "user"): GeminiLiveContextUpdateEvent {
  return {
    clientContent: {
      turns: [{ role, parts: [{ text }] }],
      turnComplete: false,
    },
  };
}

export function isGeminiLiveGoAwayEvent(value: unknown): value is GeminiLiveGoAwayEvent {
  if (!isPlainRecord(value)) return false;
  if (value.type === "live.go_away") {
    return isOptionalStringOrNull(value.timeLeft) && isOptionalStringOrNull(value.resumptionHandle);
  }
  if (isPlainRecord(value.goAway)) {
    return value.goAway.timeLeft === undefined || typeof value.goAway.timeLeft === "string";
  }
  return false;
}

export function isGeminiLiveSessionResumptionUpdateEvent(
  value: unknown,
): value is GeminiLiveSessionResumptionUpdateEvent {
  if (!isPlainRecord(value)) return false;
  const update = value.sessionResumptionUpdate;
  if (!isPlainRecord(update)) return false;
  return (
    (update.newHandle === undefined || typeof update.newHandle === "string") &&
    (update.resumable === undefined || typeof update.resumable === "boolean") &&
    (update.lastConsumedClientMessageIndex === undefined || typeof update.lastConsumedClientMessageIndex === "string")
  );
}

const GENERATION_OPTIONS_WIRE_KEYS: ReadonlyArray<[keyof GenerationOptions, string]> = [
  ["temperature", "temperature"],
  ["topP", "top_p"],
  ["topK", "top_k"],
  ["maxTokens", "max_tokens"],
  ["stopSequences", "stop_sequences"],
  ["seed", "seed"],
  ["outputSchema", "output_schema"],
  ["serviceTier", "service_tier"],
  ["toolChoice", "tool_choice"],
  ["promptCacheKey", "prompt_cache_key"],
  ["extra", "extra"],
];

function serializeGenerationOptions(options: GenerationOptions): Record<string, unknown> {
  const serialized: Record<string, unknown> = {};
  for (const [camelKey, wireKey] of GENERATION_OPTIONS_WIRE_KEYS) {
    const val = options[camelKey];
    if (val !== undefined) {
      serialized[wireKey] = val;
    }
  }
  return serialized;
}

function serializeChatRequest(request: AgentChatRequest): Record<string, unknown> {
  const serialized: Record<string, unknown> = { message: request.message };
  if (request.sessionId !== undefined) serialized.session_id = request.sessionId;
  if (request.agentName !== undefined) serialized.agent_name = request.agentName;
  if (request.confirmationToken !== undefined) serialized.confirmation_token = request.confirmationToken;
  if (request.metadata !== undefined) serialized.metadata = request.metadata;
  if (request.dynamicContext !== undefined) serialized.dynamic_context = request.dynamicContext;
  if (request.generationOptions !== undefined) {
    serialized.generation_options = serializeGenerationOptions(request.generationOptions);
  }
  if (request.serviceTier !== undefined) serialized.service_tier = request.serviceTier;
  return serialized;
}

export interface AgentStreamClientOptions {
  baseUrl?: string;
  transport?: (req: Request) => Promise<Response>;
  headers?: HeadersInit;
  credentials?: RequestCredentials;
  csrf?: boolean | CsrfFetchOptions;
  timeoutMs?: number;
}

export class AgentStreamClient {
  readonly baseUrl: string;
  private readonly transport: (req: Request) => Promise<Response>;
  private readonly configuredHeaders?: HeadersInit;
  private readonly credentials?: RequestCredentials;
  private readonly csrf?: boolean | CsrfFetchOptions;
  private readonly timeoutMs?: number;

  constructor(options: AgentStreamClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "").replace(/\/+$/, "");
    this.transport = options.transport ?? ((req: Request) => fetch(req));
    this.configuredHeaders = options.headers;
    this.credentials = options.credentials;
    this.csrf = options.csrf;
    this.timeoutMs =
      options.timeoutMs !== undefined && Number.isFinite(options.timeoutMs) && options.timeoutMs > 0
        ? options.timeoutMs
        : undefined;
  }

  private createRequestScope(callerSignal?: AbortSignal): {
    readonly signal?: AbortSignal;
    readonly cleanup: () => void;
  } {
    if (this.timeoutMs === undefined) {
      return { signal: callerSignal, cleanup: () => undefined };
    }
    const timeoutController = new AbortController();
    const timer = setTimeout(() => {
      timeoutController.abort(new Error(`Agent request timed out after ${this.timeoutMs}ms`));
    }, this.timeoutMs);
    const { signal, cleanup: detachSignals } = combineSignals(timeoutController.signal, callerSignal);
    return {
      signal,
      cleanup: () => {
        clearTimeout(timer);
        detachSignals?.();
      },
    };
  }

  private async dispatch(
    path: string,
    method: "GET" | "POST",
    options: { accept: string; body?: unknown; signal?: AbortSignal },
  ): Promise<Response> {
    assertNotAborted(options.signal);
    const headers = new Headers(this.configuredHeaders);
    headers.set("accept", options.accept);
    if (method === "POST") headers.set("content-type", "application/json");

    const url = `${this.baseUrl}${path}`;
    const isProtected =
      this.configuredHeaders !== undefined ||
      this.credentials !== undefined ||
      (this.csrf !== undefined && this.csrf !== false);
    const attachSignal = options.signal !== undefined && isRequestCompatibleSignal(options.signal);
    const init: RequestInit = {
      method,
      headers,
      ...(this.credentials !== undefined ? { credentials: this.credentials } : {}),
      ...(isProtected ? { redirect: "manual" } : {}),
      ...(method === "POST" ? { body: JSON.stringify(options.body) } : {}),
      ...(attachSignal ? { signal: options.signal } : {}),
    };

    const run = (): Promise<Response> => {
      if (this.csrf !== undefined && this.csrf !== false) {
        const csrfOpts = typeof this.csrf === "object" ? this.csrf : {};
        const fetchAdapter: typeof globalThis.fetch = (input, reqInit) => {
          const req = input instanceof Request && reqInit === undefined ? input : new Request(input, reqInit);
          return this.transport(req);
        };
        return csrfFetch(url, { ...csrfOpts, ...init, fetch: fetchAdapter });
      }
      return this.transport(new Request(url, init));
    };

    const pending = run();
    return !attachSignal && options.signal !== undefined ? raceWithAbort(pending, options.signal) : pending;
  }

  private async requestJson(
    path: string,
    method: "GET" | "POST",
    body?: unknown,
    callerSignal?: AbortSignal,
  ): Promise<unknown> {
    const scope = this.createRequestScope(callerSignal);
    try {
      const resp = await this.dispatch(path, method, { accept: "application/json", body, signal: scope.signal });
      if (!resp.ok) {
        await resp.body?.cancel().catch(() => undefined);
        throw new Error(`Agent request failed: ${resp.status}`);
      }
      try {
        return await raceWithAbort(resp.json(), scope.signal);
      } catch (error) {
        if (scope.signal?.aborted) throw error;
        throw new Error("Invalid agent JSON response");
      }
    } finally {
      scope.cleanup();
    }
  }

  async streamChat<TFrame = AgentStreamFrame>(
    request: AgentChatRequest,
    onFrame: (frame: TFrame, meta: SseEventMeta & { event: string }) => void,
    options?: { signal?: AbortSignal },
  ): Promise<void> {
    const scope = this.createRequestScope(options?.signal);
    try {
      const resp = await this.dispatch("/agent/chat", "POST", {
        accept: "text/event-stream",
        body: serializeChatRequest(request),
        signal: scope.signal,
      });
      if (!resp.ok) {
        await resp.body?.cancel().catch(() => undefined);
        throw new Error(`Chat stream failed: ${resp.status}`);
      }
      if (!resp.body) {
        throw new Error("Chat stream response has no body");
      }
      const contentType = resp.headers.get("content-type")?.toLowerCase() ?? "";
      if (!contentType.includes("text/event-stream")) {
        await resp.body.cancel().catch(() => undefined);
        throw new Error("Chat stream requires text/event-stream content-type");
      }
      await readSseEvents(
        resp,
        (data, eventName, meta) => {
          let parsed: unknown;
          try {
            parsed = JSON.parse(data);
          } catch {
            throw new Error("Invalid chat stream payload");
          }
          onFrame(parsed as TFrame, { ...meta, event: eventName || "message" });
          return undefined;
        },
        { signal: scope.signal, flushAtEnd: true },
      );
    } finally {
      scope.cleanup();
    }
  }

  async runTurn(request: AgentChatRequest, options?: { signal?: AbortSignal }): Promise<unknown> {
    return this.requestJson("/agent/turns", "POST", serializeChatRequest(request), options?.signal);
  }

  async resumeWorkflow(
    runId: string,
    interruptId: string,
    response: unknown,
    options?: { signal?: AbortSignal },
  ): Promise<WorkflowResumeResult> {
    return (await this.requestJson(
      `/agent/workflows/${encodeURIComponent(runId)}/resume`,
      "POST",
      { interrupt_id: interruptId, response },
      options?.signal,
    )) as WorkflowResumeResult;
  }

  async approveConfirmation(token: string, options?: { signal?: AbortSignal }): Promise<unknown> {
    return this.requestJson(
      `/agent/confirmations/${encodeURIComponent(token)}`,
      "POST",
      { decision: "approve" },
      options?.signal,
    );
  }

  async rejectConfirmation(token: string, reason?: string, options?: { signal?: AbortSignal }): Promise<unknown> {
    return this.requestJson(
      `/agent/confirmations/${encodeURIComponent(token)}`,
      "POST",
      { decision: "reject", reason },
      options?.signal,
    );
  }

  async getSessionHistory(sessionId: string, options?: { signal?: AbortSignal }): Promise<unknown> {
    return this.requestJson(`/agent/sessions/${encodeURIComponent(sessionId)}`, "GET", undefined, options?.signal);
  }
}
