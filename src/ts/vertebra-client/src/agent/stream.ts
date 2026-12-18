import { readSseEvents } from "../internal/sse_events";

async function consumeSseStream(
  resp: Response,
  onEvent: (event: unknown) => void,
  signal?: AbortSignal,
): Promise<void> {
  if (!resp.body) return;
  await readSseEvents(
    resp,
    (data) => {
      let frame: unknown;
      try {
        frame = JSON.parse(data);
      } catch {
        frame = data;
      }
      onEvent(frame);
      return undefined;
    },
    { signal, flushAtEnd: true },
  );
}

async function readResponseErrorMessage(resp: Response): Promise<string> {
  const text = (await resp.text().catch(() => "")).trim();
  if (text.length > 0) {
    try {
      const parsed: unknown = JSON.parse(text);
      if (typeof parsed === "object" && parsed !== null) {
        const record = parsed as Record<string, unknown>;
        for (const key of ["detail", "message", "error"] as const) {
          const value = record[key];
          if (typeof value === "string" && value.trim().length > 0) {
            return value.trim();
          }
        }
      } else if (typeof parsed === "string" && parsed.trim().length > 0) {
        return parsed.trim();
      }
    } catch {
      return text;
    }
    return text;
  }
  return resp.statusText;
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

  private async requestJson(
    path: string,
    method: "GET" | "POST",
    body?: unknown,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const init: RequestInit =
      method === "POST"
        ? { method, headers: { "content-type": "application/json" }, body: JSON.stringify(body), signal }
        : { method, signal };
    const resp = await this.transport(new Request(`${this.baseUrl}${path}`, init));
    if (!resp.ok) {
      const detail = await readResponseErrorMessage(resp);
      throw new Error(
        detail ? `Agent request failed (${resp.status}): ${detail}` : `Agent request failed: ${resp.status}`,
      );
    }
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
    options?: { signal?: AbortSignal },
  ): Promise<void> {
    const signal = options?.signal;
    const req = new Request(`${this.baseUrl}/agent/chat`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: "text/event-stream",
      },
      body: JSON.stringify(request),
      signal,
    });

    const resp = await this.transport(req);
    if (!resp.ok) {
      await resp.body?.cancel().catch(() => undefined);
      throw new Error(`Chat stream failed: ${resp.status}`);
    }
    if (resp.body) {
      const contentType = resp.headers.get("content-type")?.toLowerCase() ?? "";
      if (!contentType.includes("text/event-stream")) {
        await resp.body.cancel().catch(() => undefined);
        throw new Error(`Chat stream requires text/event-stream content-type (received ${contentType || "none"})`);
      }
    }
    await consumeSseStream(resp, onFrame, signal);
  }

  async runTurn(
    request: {
      message: string;
      sessionId?: string;
      agentName?: string;
      confirmationToken?: string;
    },
    options?: { signal?: AbortSignal },
  ): Promise<unknown> {
    return this.requestJson("/agent/turns", "POST", request, options?.signal);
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
