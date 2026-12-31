import { describe, expect, it, vi } from "vitest";
import {
  AgentStreamClient,
  type AgentStreamFrame,
  createLiveContextUpdateFrame,
  isAgentStreamFrame,
  isGeminiLiveGoAwayEvent,
  isGeminiLiveSessionResumptionUpdateEvent,
  type SseEventMeta,
} from "../../src/agent/index";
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
    { label: "JSON detail", body: JSON.stringify({ detail: "Invalid confirmation token" }), status: 404 },
    { label: "JSON message", body: JSON.stringify({ message: "Turn rate limited" }), status: 429 },
    { label: "JSON error", body: JSON.stringify({ error: "Upstream unavailable" }), status: 502 },
    { label: "plain-text error body", body: "Bad Gateway", status: 502 },
  ])("rejects non-OK requestJson responses with fixed status error for $label", async (scenario) => {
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
    expect((err as Error).message).toBe(`Agent request failed: ${scenario.status}`);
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
    await expect(client.getSessionHistory("sess-2", { signal: controller.signal })).rejects.toThrow("cancelled");
    expect(signals).toHaveLength(4);
  });

  it("serializes camelCase AgentChatRequest and GenerationOptions to snake-case for streamChat and runTurn", async () => {
    const capturedBodies: Array<{ url: string; body: unknown }> = [];
    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async (req) => {
        capturedBodies.push({ url: req.url, body: await req.json() });
        if (req.url.endsWith("/agent/chat")) {
          return eventStreamResponse([utf8('data: {"turn_id":"t1","event_type":"done","text":"ok"}\n\n')]).response;
        }
        return Response.json({ status: "completed" });
      },
    });

    const request = {
      message: "Hello",
      sessionId: "sess_1",
      agentName: "planner",
      confirmationToken: "tok_1",
      metadata: { trace: "abc" },
      dynamicContext: { workspace: "main" },
      serviceTier: "priority" as const,
      generationOptions: {
        temperature: 0.2,
        topP: 0.9,
        topK: 40,
        maxTokens: 512,
        stopSequences: ["END"],
        seed: 7,
        outputSchema: { type: "object", properties: { ok: { type: "boolean" } } },
        serviceTier: "flex" as const,
        toolChoice: "required" as const,
        promptCacheKey: "cache_1",
        extra: { custom: true },
      },
    };

    await client.streamChat(request, vi.fn());
    await client.runTurn(request);

    const expectedWire = {
      message: "Hello",
      session_id: "sess_1",
      agent_name: "planner",
      confirmation_token: "tok_1",
      metadata: { trace: "abc" },
      dynamic_context: { workspace: "main" },
      generation_options: {
        temperature: 0.2,
        top_p: 0.9,
        top_k: 40,
        max_tokens: 512,
        stop_sequences: ["END"],
        seed: 7,
        output_schema: { type: "object", properties: { ok: { type: "boolean" } } },
        service_tier: "flex",
        tool_choice: "required",
        prompt_cache_key: "cache_1",
        extra: { custom: true },
      },
      service_tier: "priority",
    };

    expect(capturedBodies).toEqual([
      { url: "https://agent.example.com/agent/chat", body: expectedWire },
      { url: "https://agent.example.com/agent/turns", body: expectedWire },
    ]);
  });

  it("resumes paused workflows with encoded runId, AbortSignal forwarding, and detail error propagation", async () => {
    const requests: Array<{ url: string; method: string; body: unknown; aborted: boolean }> = [];
    const controller = new AbortController();
    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async (req) => {
        requests.push({
          url: req.url,
          method: req.method,
          body: await req.json(),
          aborted: req.signal.aborted,
        });
        return Response.json({
          status: "ok",
          run_id: "run/1",
          interrupt_id: "int_1",
          workflow_status: "completed",
          output: { approved: true },
          completed_nodes: ["approval", "finish"],
          pending_interrupts: [],
        });
      },
    });

    const result = await client.resumeWorkflow("run/1", "int_1", { approved: true }, { signal: controller.signal });
    expect(result.workflow_status).toBe("completed");
    expect(result.completed_nodes).toEqual(["approval", "finish"]);
    expect(requests).toEqual([
      {
        url: "https://agent.example.com/agent/workflows/run%2F1/resume",
        method: "POST",
        body: { interrupt_id: "int_1", response: { approved: true } },
        aborted: false,
      },
    ]);

    controller.abort(new Error("resume cancelled"));
    await expect(
      client.resumeWorkflow("run/1", "int_1", { approved: false }, { signal: controller.signal }),
    ).rejects.toThrow("resume cancelled");
    expect(requests).toHaveLength(1);

    const errorClient = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async () =>
        new Response(JSON.stringify({ detail: "Workflow run not found" }), {
          status: 404,
          headers: { "content-type": "application/json" },
        }),
    });
    await expect(errorClient.resumeWorkflow("missing", "int_1", null)).rejects.toThrow("Agent request failed: 404");
  });

  it("validates and narrows all 12 AgentStreamFrame variants", async () => {
    const ssePayloads: AgentStreamFrame[] = [
      { turn_id: "t1", event_type: "delta", text: "Hi" },
      { turn_id: "t1", event_type: "thought", text: "Thinking" },
      { turn_id: "t1", event_type: "tool_call", tool_name: "search", call_id: "c1", payload: { q: "v" } },
      { turn_id: "t1", event_type: "tool_result", tool_name: "search", call_id: "c1", payload: { ok: true } },
      { turn_id: "t1", event_type: "agent_transfer", agent_name: "specialist" },
      { turn_id: "t1", event_type: "confirmation_required", tool_name: "delete", call_id: "c2" },
      { turn_id: "t1", event_type: "workflow_progress", payload: { node: "step1" } },
      { turn_id: "t1", event_type: "request_input", payload: { interrupt_id: "int_1" } },
      { turn_id: "t1", event_type: "screening_flush", agent_name: "assistant" },
      { turn_id: "t1", event_type: "screening_replaced", text: "Blocked" },
      { turn_id: "t1", event_type: "done", usage: { input_tokens: 10, output_tokens: 5 } },
      { turn_id: "t1", event_type: "error", text: "Failed" },
    ];
    const chunks = ssePayloads.map((frame) => utf8(`data: ${JSON.stringify(frame)}\n\n`));
    const narrowedEvents: string[] = [];

    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async () => eventStreamResponse(chunks).response,
    });

    await client.streamChat({ message: "hi" }, (frame) => {
      expect(isAgentStreamFrame(frame)).toBe(true);
      switch (frame.event_type) {
        case "delta":
        case "thought":
        case "tool_call":
        case "tool_result":
        case "agent_transfer":
        case "confirmation_required":
        case "workflow_progress":
        case "request_input":
        case "screening_flush":
        case "screening_replaced":
        case "done":
        case "error":
          narrowedEvents.push(frame.event_type);
          break;
      }
    });

    expect(narrowedEvents).toEqual(ssePayloads.map((frame) => frame.event_type));
    expect(isAgentStreamFrame({ turn_id: "t1", event_type: "unknown_event" })).toBe(false);
    expect(isAgentStreamFrame({ event_type: "delta" })).toBe(false);
    expect(isAgentStreamFrame(null)).toBe(false);
  });

  it("constructs and guards Gemini Live context update, goAway, and resumption events", () => {
    expect(createLiveContextUpdateFrame("Updated policy")).toEqual({
      clientContent: {
        turns: [{ role: "user", parts: [{ text: "Updated policy" }] }],
        turnComplete: false,
      },
    });
    expect(createLiveContextUpdateFrame("System note", "system")).toEqual({
      clientContent: {
        turns: [{ role: "system", parts: [{ text: "System note" }] }],
        turnComplete: false,
      },
    });

    expect(isGeminiLiveGoAwayEvent({ type: "live.go_away", timeLeft: "30s", resumptionHandle: "h_1" })).toBe(true);
    expect(isGeminiLiveGoAwayEvent({ type: "live.go_away", timeLeft: null, resumptionHandle: null })).toBe(true);
    expect(isGeminiLiveGoAwayEvent({ goAway: { timeLeft: "10s" } })).toBe(true);
    expect(isGeminiLiveGoAwayEvent({ goAway: {} })).toBe(true);
    expect(isGeminiLiveGoAwayEvent({ type: "live.go_away", timeLeft: 123 })).toBe(false);
    expect(isGeminiLiveGoAwayEvent({ goAway: null })).toBe(false);
    expect(isGeminiLiveGoAwayEvent("bad")).toBe(false);

    expect(
      isGeminiLiveSessionResumptionUpdateEvent({
        sessionResumptionUpdate: { newHandle: "h_2", resumable: true, lastConsumedClientMessageIndex: "5" },
      }),
    ).toBe(true);
    expect(isGeminiLiveSessionResumptionUpdateEvent({ sessionResumptionUpdate: {} })).toBe(true);
    expect(
      isGeminiLiveSessionResumptionUpdateEvent({
        sessionResumptionUpdate: { resumable: "yes" },
      }),
    ).toBe(false);
    expect(isGeminiLiveSessionResumptionUpdateEvent({})).toBe(false);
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
  ])("delivers frames for %s", async (_name, chunks, expected) => {
    expect(await chatFrames(chunks)).toEqual(expected);
  });

  it("rejects malformed non-JSON payloads and missing response bodies with fixed errors", async () => {
    const malformedClient = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async () => eventStreamResponse([utf8("data:hello\n\n")]).response,
    });
    await expect(malformedClient.streamChat({ message: "hi" }, vi.fn())).rejects.toThrow("Invalid chat stream payload");

    const onFrame = vi.fn();
    const emptyClient = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      transport: async () => new Response(null, { status: 200, headers: { "content-type": "text/event-stream" } }),
    });
    await expect(emptyClient.streamChat({ message: "hi" }, onFrame)).rejects.toThrow(
      "Chat stream response has no body",
    );
    expect(onFrame).not.toHaveBeenCalled();
  });

  it("delivers SSE event metadata, enforces headers/credentials/CSRF/manual redirects, and times out reads", async () => {
    const received: Array<{ frame: unknown; meta: SseEventMeta & { event: string } }> = [];
    const seenRequests: Request[] = [];
    const client = new AgentStreamClient({
      baseUrl: "https://agent.example.com",
      headers: { "x-custom": "yes", "content-type": "text/plain", accept: "text/plain" },
      credentials: "include",
      csrf: { token: "csrf-123", trustedOrigins: ["https://agent.example.com"] },
      transport: async (req) => {
        seenRequests.push(req);
        return eventStreamResponse([
          utf8('id: evt-1\nretry: 1500\nevent: token\ndata: {"n":1}\n\n'),
          utf8('data: {"n":2}\n\n'),
        ]).response;
      },
    });

    await client.streamChat({ message: "hi" }, (frame, meta) => received.push({ frame, meta }));
    expect(seenRequests).toHaveLength(1);
    expect(seenRequests[0]?.headers.get("content-type")).toBe("application/json");
    expect(seenRequests[0]?.headers.get("accept")).toBe("text/event-stream");
    expect(seenRequests[0]?.headers.get("x-custom")).toBe("yes");
    expect(seenRequests[0]?.headers.get("x-csrf-token")).toBe("csrf-123");
    expect(seenRequests[0]?.credentials).toBe("include");
    expect(seenRequests[0]?.redirect).toBe("manual");
    expect(received).toEqual([
      { frame: { n: 1 }, meta: { id: "evt-1", retry: 1500, event: "token" } },
      { frame: { n: 2 }, meta: { id: "evt-1", retry: 1500, event: "message" } },
    ]);

    vi.useFakeTimers();
    try {
      let dispatches = 0;
      const { response, cancel } = eventStreamResponse([utf8('data: {"n":1}\n\n')], { open: true });
      const timeoutClient = new AgentStreamClient({
        baseUrl: "https://agent.example.com",
        timeoutMs: 50,
        transport: async () => {
          dispatches += 1;
          return response;
        },
      });
      const frames: unknown[] = [];
      const streamPromise = timeoutClient
        .streamChat({ message: "slow" }, (f) => frames.push(f))
        .catch((err: unknown) => err);
      await vi.advanceTimersByTimeAsync(60);
      const err = await streamPromise;
      expect(err).toBeInstanceOf(Error);
      expect((err as Error).message).toContain("timed out");
      expect(cancel).toHaveBeenCalled();
      expect(dispatches).toBe(1);
    } finally {
      vi.useRealTimers();
    }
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
    expect(cancel).not.toHaveBeenCalled();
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
