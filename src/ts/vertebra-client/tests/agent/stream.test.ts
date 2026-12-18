import { describe, expect, it, vi } from "vitest";
import { AgentStreamClient } from "../../src/agent/index";
import { eventStreamResponse, utf8 } from "./helpers";

function splitInsideEuro(text: string): Uint8Array[] {
  const bytes = utf8(text);
  const cut = bytes.indexOf(0xe2) + 1;
  return [bytes.slice(0, cut), bytes.slice(cut)];
}

describe("AgentStreamClient", () => {
  it("AgentStreamClient approves and rejects confirmation tickets", async () => {
    let capturedBody: unknown = null;
    let capturedUrl = "";

    const mockTransport = async (req: Request): Promise<Response> => {
      capturedUrl = req.url;
      capturedBody = await req.json();
      return new Response(JSON.stringify({ status: "ok" }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    };

    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: mockTransport,
    });

    await client.approveConfirmation("token-abc");
    expect(capturedUrl).toContain("/agent/confirmations/token-abc");
    expect(capturedBody).toEqual({ decision: "approve" });

    await client.rejectConfirmation("token-abc", "Too risky");
    expect(capturedBody).toEqual({ decision: "reject", reason: "Too risky" });
  });

  it("encodes token and sessionId path segments with /, ?, and #", async () => {
    const requestedUrls: string[] = [];
    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async (req) => {
        requestedUrls.push(req.url);
        return Response.json({ ok: true });
      },
    });

    await client.approveConfirmation("tok/1?a=1#frag");
    await client.rejectConfirmation("tok/2?b=2#end", "no");
    await client.getSessionHistory("sess/3?c=3#top");

    expect(requestedUrls).toEqual([
      "https://agent.example.com/agent/confirmations/tok%2F1%3Fa%3D1%23frag",
      "https://agent.example.com/agent/confirmations/tok%2F2%3Fb%3D2%23end",
      "https://agent.example.com/agent/sessions/sess%2F3%3Fc%3D3%23top",
    ]);
  });

  it.each([
    {
      label: "JSON detail",
      body: JSON.stringify({ detail: "Invalid confirmation token" }),
      status: 404,
      expected: "404",
      detail: "Invalid confirmation token",
    },
    {
      label: "JSON message",
      body: JSON.stringify({ message: "Turn rate limited" }),
      status: 429,
      expected: "429",
      detail: "Turn rate limited",
    },
    {
      label: "JSON error",
      body: JSON.stringify({ error: "Upstream unavailable" }),
      status: 502,
      expected: "502",
      detail: "Upstream unavailable",
    },
    {
      label: "plain-text error body",
      body: "Bad Gateway",
      status: 502,
      expected: "502",
      detail: "Bad Gateway",
    },
  ])("rejects non-OK requestJson responses with $label", async (scenario) => {
    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async () =>
        new Response(scenario.body, {
          status: scenario.status,
          headers: { "content-type": scenario.label.startsWith("JSON") ? "application/json" : "text/plain" },
        }),
    });

    const err = await client.runTurn({ message: "hi" }).catch((caught: unknown) => caught);
    expect(err).toBeInstanceOf(Error);
    expect((err as Error).message).toContain(scenario.expected);
    expect((err as Error).message).toContain(scenario.detail);
  });

  it("forwards AbortSignal on runTurn, approveConfirmation, rejectConfirmation, and getSessionHistory", async () => {
    const signals: Array<{ url: string; aborted: boolean }> = [];
    const controller = new AbortController();
    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async (req) => {
        signals.push({ url: req.url, aborted: req.signal.aborted });
        return Response.json({ ok: true });
      },
    });

    await client.runTurn({ message: "hi" }, { signal: controller.signal });
    await client.approveConfirmation("tok-1", { signal: controller.signal });
    await client.rejectConfirmation("tok-2", "nope", { signal: controller.signal });
    await client.getSessionHistory("sess-1", { signal: controller.signal });

    expect(signals).toHaveLength(4);
    expect(signals.every((entry) => entry.aborted === false)).toBe(true);

    controller.abort(new Error("cancelled"));
    await client.getSessionHistory("sess-2", { signal: controller.signal });
    expect(signals[4]?.aborted).toBe(true);
  });
});

describe("AgentStreamClient.streamChat", () => {
  async function chatFrames(chunks: Uint8Array[]): Promise<unknown[]> {
    const frames: unknown[] = [];
    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async () => eventStreamResponse(chunks).response,
    });
    await client.streamChat({ message: "hi" }, (frame) => {
      frames.push(frame);
    });
    return frames;
  }

  it.each<[string, Uint8Array[], unknown[]]>([
    ["LF line ends", [utf8('data: {"a":1}\n\n')], [{ a: 1 }]],
    ["CRLF line ends", [utf8('data: {"a":1}\r\n\r\n')], [{ a: 1 }]],
    ["CR line ends", [utf8('data: {"a":1}\r\r')], [{ a: 1 }]],
    ["multi-line data", [utf8('data: {\ndata: "a":1}\n\n')], [{ a: 1 }]],
    [
      "CRLF split across chunks",
      [utf8('data: {"a":1}\r'), utf8("\n\r"), utf8('\ndata: {"b":2}\r\n\r\n')],
      [{ a: 1 }, { b: 2 }],
    ],
    ["a three-byte character split across chunks", splitInsideEuro('data: {"a":"\u20ac"}\n\n'), [{ a: "\u20ac" }]],
    ["a comment", [utf8(": keep-alive\n\n")], []],
    ["a named event", [utf8("event: token\ndata: 1\n\n")], [1]],
    ["an unterminated final frame", [utf8('data: {"a":1}\n\ndata: {"done":true}')], [{ a: 1 }, { done: true }]],
    ["a held CR at end of stream", [utf8('data: {"a":1}\r\n\r')], [{ a: 1 }]],
    ["a leading byte order mark", [utf8('\ufeffdata: {"a":1}\n\n')], [{ a: 1 }]],
    ["a payload that is not JSON", [utf8("data:hello\n\n")], ["hello"]],
  ])("delivers frames for %s", async (_name, chunks, expected) => {
    expect(await chatFrames(chunks)).toEqual(expected);
  });

  it("resolves without frames when the response has no body", async () => {
    const onFrame = vi.fn();
    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async () => new Response(null, { status: 200 }),
    });
    await client.streamChat({ message: "hi" }, onFrame);
    expect(onFrame).not.toHaveBeenCalled();
  });

  it("releases the reader when onFrame throws", async () => {
    const { response, cancel } = eventStreamResponse([utf8("data: 1\n\ndata: 2\n\n")], { open: true });
    const onFrame = vi.fn(() => {
      throw new Error("frame failed");
    });
    const client = new AgentStreamClient({ baseUrl: "https://agent.example.com", transport: async () => response });

    await expect(client.streamChat({ message: "hi" }, onFrame)).rejects.toThrow("frame failed");
    expect(onFrame).toHaveBeenCalledTimes(1);
    expect(response.body?.locked).toBe(false);
    expect(cancel).toHaveBeenCalled();
  });

  it("cancels the body and throws when an OK streamChat body has a non-SSE content-type", async () => {
    const cancel = vi.fn();
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(utf8('{"error":"not sse"}'));
      },
      cancel,
    });
    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async () =>
        new Response(body, {
          status: 200,
          headers: { "content-type": "application/json" },
        }),
    });

    await expect(client.streamChat({ message: "hi" }, vi.fn())).rejects.toThrow("text/event-stream");
    expect(cancel).toHaveBeenCalled();
  });

  it("cancels the body of a failed response", async () => {
    const { response, cancel } = eventStreamResponse([], { open: true, status: 503 });
    const client = new AgentStreamClient({ baseUrl: "https://agent.example.com", transport: async () => response });

    await expect(client.streamChat({ message: "hi" }, vi.fn())).rejects.toThrow("Chat stream failed: 503");
    expect(cancel).toHaveBeenCalled();
  });

  it("rejects with the abort reason when the signal is already aborted", async () => {
    const { response, cancel } = eventStreamResponse([utf8("data: 1\n\n")], { open: true });
    const controller = new AbortController();
    const reason = new Error("caller stopped");
    controller.abort(reason);
    const onFrame = vi.fn();
    const client = new AgentStreamClient({ baseUrl: "https://agent.example.com", transport: async () => response });

    const outcome = await client.streamChat({ message: "hi" }, onFrame, { signal: controller.signal }).then(
      () => "resolved",
      (error: unknown) => error,
    );
    expect(outcome).toBe(reason);
    expect(onFrame).not.toHaveBeenCalled();
    expect(cancel).toHaveBeenCalled();
    expect(response.body?.locked).toBe(false);
  });

  it("rejects with the abort reason and cancels the stream when aborted mid-stream", async () => {
    const { response, cancel } = eventStreamResponse([utf8("data: 1\n\n")], { open: true });
    const controller = new AbortController();
    const reason = new Error("caller stopped");
    const frames: unknown[] = [];
    let request: Request | undefined;
    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async (req) => {
        request = req;
        return response;
      },
    });

    const outcome = client
      .streamChat({ message: "hi" }, (frame) => frames.push(frame), { signal: controller.signal })
      .then(
        () => "resolved",
        (error: unknown) => error,
      );
    await vi.waitFor(() => expect(frames).toEqual([1]));
    expect(request?.signal.aborted).toBe(false);
    controller.abort(reason);

    expect(await outcome).toBe(reason);
    expect(cancel).toHaveBeenCalledWith(reason);
    expect(response.body?.locked).toBe(false);
    expect(request?.signal.aborted).toBe(true);
  });
});
