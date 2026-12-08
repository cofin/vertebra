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
    await consumeSseStream(resp, onFrame, signal);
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
