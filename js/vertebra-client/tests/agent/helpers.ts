import { vi } from "vitest";

export function utf8(text: string): Uint8Array {
  return new TextEncoder().encode(text);
}

export function eventStreamResponse(
  chunks: Uint8Array[],
  options: { open?: boolean; status?: number } = {},
): { response: Response; cancel: ReturnType<typeof vi.fn> } {
  const cancel = vi.fn();
  let next = 0;
  const body = new ReadableStream<Uint8Array>({
    pull(controller) {
      const chunk = chunks[next++];
      if (chunk) controller.enqueue(chunk);
      else if (!options.open) controller.close();
    },
    cancel,
  });
  const response = new Response(body, {
    status: options.status ?? 200,
    headers: { "content-type": "text/event-stream" },
  });
  return { response, cancel };
}

export interface RecordedRequest {
  readonly url: string;
  readonly method: string;
  readonly headers: Headers;
  readonly body: string;
}

export function toolCallRequests(recorded: readonly RecordedRequest[]): RecordedRequest[] {
  return recorded.filter((request) => request.body.includes('"tools/call"'));
}

export function decisionRequests(recorded: readonly RecordedRequest[]): RecordedRequest[] {
  return recorded.filter((request) => request.body.includes('"decision"'));
}

export type MockFetchStep =
  | Response
  | ((input: string | URL | Request, init?: RequestInit, req?: RecordedRequest) => Response | Promise<Response>);

export function mockFetchSequence(steps: readonly MockFetchStep[]): {
  readonly fetch: typeof fetch;
  readonly recorded: RecordedRequest[];
} {
  const recorded: RecordedRequest[] = [];
  let index = 0;
  const mockFetch: typeof fetch = async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const method = init?.method ?? (input instanceof Request ? input.method : "GET");
    const headers = new Headers(init?.headers ?? (input instanceof Request ? input.headers : undefined));
    const body =
      init?.body !== undefined ? String(init.body) : input instanceof Request ? await input.clone().text() : "";
    const entry: RecordedRequest = { url, method, headers, body };
    recorded.push(entry);
    const step = steps[index++];
    if (!step) throw new Error(`Unexpected fetch #${index}: ${method} ${url}`);
    return typeof step === "function" ? await step(input, init, entry) : step;
  };
  return { fetch: mockFetch, recorded };
}

export function rpcOk(id: unknown, result: unknown, init?: ResponseInit): Response {
  return Response.json({ jsonrpc: "2.0", id, result }, init);
}

export function rpcErr(id: unknown, code: number, message: string, data?: unknown, status = 200): Response {
  return Response.json(
    { jsonrpc: "2.0", id, error: data === undefined ? { code, message } : { code, message, data } },
    { status },
  );
}
