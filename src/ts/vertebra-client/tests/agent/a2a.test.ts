import { describe, expect, it, vi } from "vitest";
import { A2AClient, A2AClientError } from "../../src/agent/index";
import { A2AClientError as RootA2AClientError } from "../../src/index";
import { eventStreamResponse, utf8 } from "./helpers";

describe("A2AClient", () => {
  it("A2AClient caches AgentCard with ETag and handles 304 Not Modified", async () => {
    let callCount = 0;
    const cardData = { name: "OrderAgent", version: "1.0" };

    const mockTransport = async (req: Request): Promise<Response> => {
      callCount += 1;
      const ifNoneMatch = req.headers.get("if-none-match");
      if (ifNoneMatch === '"etag-card-123"') {
        return new Response(null, { status: 304 });
      }
      return new Response(JSON.stringify(cardData), {
        status: 200,
        headers: {
          "content-type": "application/json",
          etag: '"etag-card-123"',
        },
      });
    };

    const client = new A2AClient({
      baseUrl: "https://agent.example.com",
      transport: mockTransport,
    });

    const card1 = (await client.getAgentCard()) as typeof cardData;
    expect(card1.name).toBe("OrderAgent");
    expect(callCount).toBe(1);

    const card2 = (await client.getAgentCard()) as typeof cardData;
    expect(card2.name).toBe("OrderAgent");
    expect(callCount).toBe(2);
  });

  it("A2AClient sends official messages and task requests to the discovered JSON-RPC endpoint", async () => {
    const methods: string[] = [];
    const task = { id: "task-123", contextId: "ctx", status: { state: "TASK_STATE_COMPLETED" } };
    const client = new A2AClient({
      baseUrl: "https://agent.example.com",
      transport: async (req) => {
        if (req.method === "GET") {
          return Response.json({
            supportedInterfaces: [
              { url: "https://http.example.com/", protocolBinding: "HTTP+JSON", protocolVersion: "1.0" },
              {
                url: "https://agent.example.com/custom/rpc",
                protocolBinding: "JSONRPC",
                protocolVersion: "1.0",
                tenant: "inventory",
              },
            ],
          });
        }
        expect(req.url).toBe("https://agent.example.com/custom/rpc");
        expect(req.headers.get("A2A-Version")).toBe("1.0");
        expect(req.headers.get("traceparent")).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/);
        const body = await req.json();
        methods.push(body.method);
        if (body.method === "SendMessage") {
          expect(body.params).toEqual({
            message: { role: "ROLE_USER", messageId: expect.any(String), parts: [{ text: "Check status" }] },
            configuration: { returnImmediately: false },
            tenant: "inventory",
          });
          return Response.json({ jsonrpc: "2.0", id: body.id, result: { task } });
        }
        expect(body.params).toEqual({ id: "task-123", tenant: "inventory" });
        return Response.json({ jsonrpc: "2.0", id: body.id, result: task });
      },
    });
    await client.getAgentCard();
    expect(await client.sendMessage({ role: "user", content: "Check status" }, { returnImmediately: false })).toEqual(
      task,
    );
    expect(await client.getTask("task-123")).toEqual(task);
    expect(await client.cancelTask("task-123")).toEqual(task);
    expect(methods).toEqual(["SendMessage", "GetTask", "CancelTask"]);
  });

  it("A2AClient decodes message results, official streaming events, and streaming errors", async () => {
    // Fixtures generated with the upstream SendMessageResponse and StreamResponse messages.
    const message = { role: "ROLE_AGENT", messageId: "reply", parts: [{ text: "Done" }] };
    const task = { id: "task-123", contextId: "ctx", status: { state: "TASK_STATE_WORKING" } };
    const statusUpdate = { taskId: "task-123", contextId: "ctx", status: { state: "TASK_STATE_COMPLETED" } };
    const client = new A2AClient({
      endpoint: "https://agent.example.com/custom/rpc",
      transport: async (req) => {
        expect(req.url).toBe("https://agent.example.com/custom/rpc");
        const body = await req.json();
        const envelope = { jsonrpc: "2.0", id: body.id };
        if (body.method === "SendMessage") {
          expect(body.params.message).toEqual({
            role: "ROLE_USER",
            messageId: "caller-id",
            contextId: "ctx",
            parts: [{ data: { count: 2 } }],
          });
          return Response.json({ ...envelope, result: { message } });
        }
        expect(req.headers.get("accept")).toBe("text/event-stream");
        if (body.method === "SendStreamingMessage") {
          const first = JSON.stringify({ ...envelope, result: { task } });
          const last = JSON.stringify({ ...envelope, result: { statusUpdate } });
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              const encoder = new TextEncoder();
              for (const chunk of [
                `data: ${first.slice(0, 1)}\r`,
                "\ndata: ",
                `${first.slice(1)}\r\n\r`,
                `\ndata: ${last}\n\n`,
              ]) {
                controller.enqueue(encoder.encode(chunk));
              }
              controller.close();
            },
          });
          return new Response(stream, {
            headers: { "content-type": "text/event-stream" },
          });
        }
        expect(body.method).toBe("SubscribeToTask");
        expect(body.params).toEqual({ id: "task-123" });
        const error = { code: -32004, message: "Task no longer available" };
        return new Response(`event: error\ndata: ${JSON.stringify({ ...envelope, error })}\n\n`, {
          headers: { "content-type": "text/event-stream" },
        });
      },
    });
    expect(
      await client.sendMessage({
        role: "ROLE_USER",
        messageId: "caller-id",
        contextId: "ctx",
        parts: [{ kind: "data", data: { count: 2 } }],
      }),
    ).toEqual(message);
    const events: unknown[] = [];
    await client.streamMessage({ role: "user", content: "Work" }, (event) => events.push(event));
    expect(events).toEqual([{ task }, { statusUpdate }]);
    const resubErr = await client
      .resubscribeTask("task-123", undefined, (event) => events.push(event))
      .catch((caught: unknown) => caught);
    expect(resubErr).toBeInstanceOf(A2AClientError);
    expect(resubErr).toBeInstanceOf(RootA2AClientError);
    expect((resubErr as A2AClientError).code).toBe(-32004);
    expect((resubErr as A2AClientError).status).toBe(200);
    expect((resubErr as A2AClientError).message).toBe("A2A JSON-RPC error");
    expect((resubErr as A2AClientError).message).not.toContain("Task no longer available");
    expect(events).toEqual([{ task }, { statusUpdate }]);
  });

  it("A2AClient keeps slash methods and payloads under explicit 0.3 selection", async () => {
    const client = new A2AClient({
      endpoint: "https://agent.example.com/v03",
      dialect: "0.3",
      transport: async (req) => {
        expect(req.headers.get("A2A-Version")).toBeNull();
        const body = await req.json();
        expect(body.method).toBe("message/send");
        expect(body.params.message).toEqual({ role: "user", content: "v0.3" });
        return Response.json({ jsonrpc: "2.0", id: body.id, result: { status: { state: "completed" } } });
      },
    });
    expect(await client.sendMessage({ role: "user", content: "v0.3" })).toEqual({ status: { state: "completed" } });
  });

  it("A2AClient receives the event name from a CR-terminated stream", async () => {
    const onEvent = vi.fn();
    const client = new A2AClient({
      baseUrl: "https://agent.example.com",
      dialect: "0.3",
      transport: async () =>
        eventStreamResponse([utf8('data: {"result":{"n":1}}\r\revent: error\rdata: {"result":{"n":2}}\r\r')]).response,
    });

    await expect(client.streamMessage({ role: "user", content: "hi" }, onEvent)).rejects.toThrow(
      "A2A stream reported an error",
    );
    expect(onEvent.mock.calls).toEqual([[{ result: { n: 1 } }]]);
  });

  it("preserves typed A2AClientError on HTTP, wrong ID, 0.3/1.0 RPC errors, and hides raw payloads", async () => {
    const mismatchClient = new A2AClient({
      endpoint: "https://agent.example.com/a2a",
      transport: async () => Response.json({ jsonrpc: "2.0", id: "wrong-id", result: { task: { id: "t1" } } }),
    });
    const mismatchErr = await mismatchClient.getTask("t1").catch((e: unknown) => e);
    expect(mismatchErr).toBeInstanceOf(A2AClientError);
    expect((mismatchErr as A2AClientError).status).toBe(200);
    expect((mismatchErr as A2AClientError).message).toBe("A2A JSON-RPC response ID mismatch");

    const httpClient = new A2AClient({
      endpoint: "https://agent.example.com/a2a",
      transport: async () => new Response("secret internal stack trace", { status: 502 }),
    });
    const httpErr = await httpClient.getTask("t1").catch((e: unknown) => e);
    expect(httpErr).toBeInstanceOf(A2AClientError);
    expect((httpErr as A2AClientError).status).toBe(502);
    expect((httpErr as A2AClientError).message).toBe("A2A HTTP error 502");
    expect((httpErr as A2AClientError).message).not.toContain("secret internal");

    const v03ErrClient = new A2AClient({
      endpoint: "https://agent.example.com/v03",
      dialect: "0.3",
      transport: async () =>
        Response.json(
          { jsonrpc: "2.0", id: "1", error: { code: -32001, message: "sensitive detail", data: { reason: "quota" } } },
          { status: 429 },
        ),
    });
    const v03Err = await v03ErrClient.getTask("t1").catch((e: unknown) => e);
    expect(v03Err).toBeInstanceOf(A2AClientError);
    expect((v03Err as A2AClientError).status).toBe(429);
    expect((v03Err as A2AClientError).code).toBe(-32001);
    expect((v03Err as A2AClientError).data).toEqual({ reason: "quota" });
    expect((v03Err as A2AClientError).message).not.toContain("sensitive detail");

    const malformedStreamClient = new A2AClient({
      endpoint: "https://agent.example.com/a2a",
      transport: async () => eventStreamResponse([utf8("data: {secret-internal-token-leak\n\n")]).response,
    });
    const malformedErr = await malformedStreamClient
      .streamMessage({ role: "user", content: "go" }, vi.fn())
      .catch((e: unknown) => e);
    expect(malformedErr).toBeInstanceOf(A2AClientError);
    expect((malformedErr as A2AClientError).status).toBe(200);
    expect((malformedErr as A2AClientError).message).toBe("Invalid A2A stream payload");
    expect((malformedErr as A2AClientError).message).not.toContain("secret-internal-token-leak");

    const emptyStreamClient = new A2AClient({
      endpoint: "https://agent.example.com/a2a",
      transport: async () => eventStreamResponse([utf8(": keepalive\n\n")]).response,
    });
    const emptyErr = await emptyStreamClient
      .streamMessage({ role: "user", content: "go" }, vi.fn())
      .catch((e: unknown) => e);
    expect(emptyErr).toBeInstanceOf(A2AClientError);
    expect((emptyErr as A2AClientError).status).toBe(200);
    expect((emptyErr as A2AClientError).message).toBe("A2A stream ended without response events");
  });

  it("anchors AgentCard discovery to origin, forwards headers/token/manual redirects, and respects abort", async () => {
    const requestedUrls: string[] = [];
    const seenRedirects: RequestRedirect[] = [];
    const seenAuth: Array<string | null> = [];
    const seenCustom: Array<string | null> = [];

    const foreignClient = new A2AClient({
      baseUrl: "https://agent.example.com",
      headers: { "x-app": "vtb" },
      tokenProvider: async () => "secret-tok",
      transport: async (req) => {
        requestedUrls.push(req.url);
        seenRedirects.push(req.redirect);
        seenAuth.push(req.headers.get("authorization"));
        seenCustom.push(req.headers.get("x-app"));
        return Response.json({
          supportedInterfaces: [
            { url: "https://evil.example.org/rpc", protocolBinding: "JSONRPC", protocolVersion: "1.0" },
          ],
        });
      },
    });
    await expect(foreignClient.getAgentCard()).rejects.toBeInstanceOf(A2AClientError);
    expect(requestedUrls).toEqual(["https://agent.example.com/.well-known/agent-card.json"]);
    expect(seenRedirects).toEqual(["manual"]);
    expect(seenAuth).toEqual(["Bearer secret-tok"]);
    expect(seenCustom).toEqual(["vtb"]);

    const abortCtrl = new AbortController();
    abortCtrl.abort(new Error("card aborted"));
    let cardCalls = 0;
    const abortedClient = new A2AClient({
      baseUrl: "https://agent.example.com",
      signal: abortCtrl.signal,
      transport: async () => {
        cardCalls += 1;
        return Response.json({});
      },
    });
    await expect(abortedClient.getAgentCard()).rejects.toThrow("card aborted");
    expect(cardCalls).toBe(0);

    const streamCtrl = new AbortController();
    const received: unknown[] = [];
    const streamClient = new A2AClient({
      endpoint: "https://agent.example.com/a2a",
      signal: streamCtrl.signal,
      transport: async (req) => {
        const { id } = await req.json();
        return eventStreamResponse([
          utf8(`data: ${JSON.stringify({ jsonrpc: "2.0", id, result: { task: { id: "1" } } })}\n\n`),
          utf8(`data: ${JSON.stringify({ jsonrpc: "2.0", id, result: { task: { id: "2" } } })}\n\n`),
        ]).response;
      },
    });
    await expect(
      streamClient.streamMessage({ role: "user", content: "go" }, (ev) => {
        received.push(ev);
        streamCtrl.abort(new Error("stop stream"));
      }),
    ).rejects.toThrow("stop stream");
    expect(received).toEqual([{ task: { id: "1" } }]);
  });

  it("selects HTTP+JSON REST binding when JSONRPC is absent", async () => {
    const calls: Array<{ method: string; url: string }> = [];
    const task = { id: "task-rest", status: { state: "TASK_STATE_COMPLETED" } };
    const client = new A2AClient({
      baseUrl: "https://agent.example.com",
      transport: async (req) => {
        calls.push({ method: req.method, url: req.url });
        if (req.url.endsWith("/.well-known/agent-card.json")) {
          return Response.json({
            supportedInterfaces: [
              { url: "https://agent.example.com/api", protocolBinding: "HTTP+JSON", protocolVersion: "1.0" },
            ],
          });
        }
        if (req.url.endsWith("/message:send")) return Response.json({ task });
        if (req.url.endsWith("/message:stream")) {
          return eventStreamResponse([utf8(`data: ${JSON.stringify({ task })}\n\n`)]).response;
        }
        return Response.json(task);
      },
    });
    await client.getAgentCard();
    expect(await client.sendMessage({ role: "user", content: "hello" })).toEqual(task);
    expect(await client.getTask("task-rest")).toEqual(task);
    expect(await client.cancelTask("task-rest")).toEqual(task);
    const streamed: unknown[] = [];
    await client.streamMessage({ role: "user", content: "stream" }, (ev) => streamed.push(ev));
    expect(streamed).toEqual([{ task }]);
    expect(calls).toEqual([
      { method: "GET", url: "https://agent.example.com/.well-known/agent-card.json" },
      { method: "POST", url: "https://agent.example.com/api/message:send" },
      { method: "GET", url: "https://agent.example.com/api/tasks/task-rest" },
      { method: "POST", url: "https://agent.example.com/api/tasks/task-rest:cancel" },
      { method: "POST", url: "https://agent.example.com/api/message:stream" },
    ]);
  });
});
