import { describe, expect, it, vi } from "vitest";
import { A2aClient } from "../../src/agent/index";
import { eventStreamResponse, utf8 } from "./helpers";

describe("A2aClient", () => {
  it("A2aClient caches AgentCard with ETag and handles 304 Not Modified", async () => {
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

    const client = new A2aClient({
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

  it("A2aClient sends official messages and task requests to the discovered JSON-RPC endpoint", async () => {
    const methods: string[] = [];
    const task = { id: "task-123", contextId: "ctx", status: { state: "TASK_STATE_COMPLETED" } };
    const client = new A2aClient({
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

  it("A2aClient decodes message results, official streaming events, and streaming errors", async () => {
    // Fixtures generated with the upstream SendMessageResponse and StreamResponse messages.
    const message = { role: "ROLE_AGENT", messageId: "reply", parts: [{ text: "Done" }] };
    const task = { id: "task-123", contextId: "ctx", status: { state: "TASK_STATE_WORKING" } };
    const statusUpdate = { taskId: "task-123", contextId: "ctx", status: { state: "TASK_STATE_COMPLETED" } };
    const client = new A2aClient({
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
    await expect(client.resubscribeTask("task-123", undefined, (event) => events.push(event))).rejects.toThrow(
      "Task no longer available",
    );
    expect(events).toEqual([{ task }, { statusUpdate }]);
  });

  it("A2aClient keeps slash methods and payloads under explicit 0.3 selection", async () => {
    const client = new A2aClient({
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

  it("A2aClient receives the event name from a CR-terminated stream", async () => {
    const onEvent = vi.fn();
    const client = new A2aClient({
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
});
