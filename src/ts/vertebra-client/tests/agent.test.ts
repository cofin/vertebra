import { describe, expect, it, vi } from "vitest";
import {
  A2aClient,
  AgentStreamClient,
  encodeMcpHeaderValue,
  MCP_PROTOCOL_VERSION,
  McpClient,
  McpClientError,
  parseMcpJsonRpcResponse,
  type WorkflowLiveStatePayload,
  WorkflowLiveSubscriber,
} from "../src/agent/index";
import { fnv1aFieldId, fnv1aStateId, LiveStateClient, StateOpcode } from "../src/live/index";
import { interpolateRoutePath, type RouteDefinition, type RouteRegistry, routeUrl, wsUrl } from "../src/router";
import { type BrowserModelContextTool, registerWebMCPTools } from "../src/webmcp";

function countedHeaderSchema(): { schema: Record<string, unknown>; walks: () => number } {
  let walks = 0;
  const properties = new Proxy(
    { q: { type: "string", "x-mcp-header": "Q" } },
    {
      ownKeys(target) {
        walks++;
        return Reflect.ownKeys(target);
      },
    },
  );
  return { schema: { type: "object", properties }, walks: () => walks };
}

function utf8(text: string): Uint8Array {
  return new TextEncoder().encode(text);
}

function eventStreamResponse(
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

function splitInsideEuro(text: string): Uint8Array[] {
  const bytes = utf8(text);
  const cut = bytes.indexOf(0xe2) + 1;
  return [bytes.slice(0, cut), bytes.slice(cut)];
}

describe("@vertebra/client/agent SDK", () => {
  it("encodes MCP headers correctly for ASCII, non-ASCII, and control/newline characters", () => {
    expect(encodeMcpHeaderValue("read_file")).toBe("read_file");
    expect(encodeMcpHeaderValue("tools/execute_query")).toBe("tools/execute_query");

    const nonAscii = "résumé_task";
    const encoded = encodeMcpHeaderValue(nonAscii);
    expect(encoded.startsWith("=?base64?")).toBe(true);
    expect(encoded.endsWith("?=")).toBe(true);

    const crlf = "bad\r\nInjected: 1";
    const encodedCrlf = encodeMcpHeaderValue(crlf);
    expect(encodedCrlf.startsWith("=?base64?")).toBe(true);
    expect(encodedCrlf.includes("\r")).toBe(false);
    expect(encodedCrlf.includes("\n")).toBe(false);

    const spoofed = "=?base64?already?=";
    const encodedSpoof = encodeMcpHeaderValue(spoofed);
    expect(encodedSpoof).not.toBe(spoofed);
    expect(encodedSpoof.startsWith("=?base64?")).toBe(true);
  });

  it("McpClient sets protocol version, accept, _meta, and parses SSE JSON-RPC responses", async () => {
    const captured: {
      request: Request | null;
      body: { id?: unknown; params?: { _meta?: Record<string, unknown> } } | null;
    } = {
      request: null,
      body: null,
    };

    const mockTransport = async (req: Request): Promise<Response> => {
      const body: { id?: unknown; params?: { _meta?: Record<string, unknown> } } = await req.clone().json();
      captured.request = req;
      captured.body = body;
      return new Response(
        `event: message\ndata: {"jsonrpc":"2.0","id":${JSON.stringify(body.id)},"result":{"resultType":"complete","content":[{"type":"text","text":"SSE tool output"}]}}\n\n`,
        {
          status: 200,
          headers: {
            "content-type": "text/event-stream",
            "Mcp-Session-Id": "sess_server_999",
          },
        },
      );
    };

    const client = new McpClient({
      baseUrl: "https://agent.example.com",
      transport: mockTransport,
    });

    const result = await client.callTool<{ content: Array<{ text: string }> }>("lookup_order", { orderId: 45001 });

    expect(result.content[0]?.text).toBe("SSE tool output");
    expect(captured.request).not.toBeNull();
    if (!captured.request) {
      throw new Error("Expected request to be captured");
    }
    const req = captured.request;

    expect(req.headers.get("accept")).toBe("application/json, text/event-stream");
    expect(req.headers.get("MCP-Protocol-Version")).toBe(MCP_PROTOCOL_VERSION);
    expect(req.headers.get("Mcp-Method")).toBe("tools/call");
    expect(req.headers.get("Mcp-Name")).toBe("lookup_order");
    expect(req.headers.get("Mcp-Session-Id")).toBeNull();
    expect(req.headers.get("traceparent")).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/i);

    const meta = captured.body?.params?._meta ?? {};
    expect(meta["io.modelcontextprotocol/protocolVersion"]).toBe(MCP_PROTOCOL_VERSION);
    expect(meta["io.modelcontextprotocol/clientCapabilities"]).toEqual({});

    expect(client.getSessionId()).toBeUndefined();
  });

  it("McpClient drives MRTR with request-local opaque state and mirrored parameters", async () => {
    const ids = new Set<unknown>();
    const client = new McpClient({
      baseUrl: "https://mcp.example",
      inputHandlers: { "roots/list": async () => ({ roots: [{ uri: "file:///root" }] }) },
      transport: async (req) => {
        const body = await req.json();
        expect(ids.has(body.id)).toBe(false);
        ids.add(body.id);
        expect(req.headers.get("mcp-param-query")).toBe("=?base64?IHBhZGRlZCA=?=");
        expect(body.params._meta["io.modelcontextprotocol/clientCapabilities"]).toEqual({ roots: {} });
        const envelope = { jsonrpc: "2.0", id: body.id };
        if (ids.size === 1) {
          return Response.json({
            ...envelope,
            result: {
              resultType: "input_required",
              requestState: "opaque/=",
              inputRequests: { root: { method: "roots/list" } },
            },
          });
        }
        expect(body.params.requestState).toBe("opaque/=");
        expect(body.params.inputResponses).toEqual({ root: { roots: [{ uri: "file:///root" }] } });
        return Response.json({ ...envelope, result: { resultType: "complete", content: [] } });
      },
    });
    expect(
      await client.callTool(
        "lookup",
        { query: " padded " },
        {
          inputSchema: { properties: { query: { type: "string", "x-mcp-header": "Query" } } },
        },
      ),
    ).toEqual({ resultType: "complete", content: [] });
    expect(ids.size).toBe(2);
  });

  it("McpClient rejects a named call to an excluded tool until its header annotation is repaired", async () => {
    let schemaType = "array";
    const called: string[] = [];
    const client = new McpClient({
      baseUrl: "https://mcp.example",
      transport: async (req) => {
        const frame = await req.json();
        if (frame.method === "tools/list") {
          const inputSchema = { properties: { query: { type: schemaType, "x-mcp-header": "Query" } } };
          return Response.json({ jsonrpc: "2.0", id: frame.id, result: { tools: [{ name: "lookup", inputSchema }] } });
        }
        called.push(frame.params.name);
        return Response.json({ jsonrpc: "2.0", id: frame.id, result: { content: [] } });
      },
    });
    expect((await client.listTools()).tools).toEqual([]);
    await expect(client.callTool("lookup", { query: ["value"] })).rejects.toThrow(
      "invalid MCP tool header annotations",
    );
    expect(called).toEqual([]);
    schemaType = "string";
    expect((await client.listTools()).tools).toMatchObject([{ name: "lookup" }]);
    await client.callTool("lookup", { query: "value" });
    expect(called).toEqual(["lookup"]);
  });

  it.each(["session", "auto"] as const)("McpClient initializes and terminates a session in %s mode", async (mode) => {
    const methods: string[] = [];
    const client = new McpClient({
      baseUrl: "https://mcp.example",
      mode,
      transport: async (req) => {
        if (req.method === "DELETE") {
          methods.push("DELETE");
          expect(req.headers.get("mcp-session-id")).toBe("session");
          return new Response(null, { status: 204 });
        }
        const body = await req.json();
        methods.push(body.method);
        if (body.method === "server/discover") {
          expect(mode).toBe("auto");
          return new Response("Missing session", { status: 400 });
        }
        if (body.method === "initialize") {
          expect(body.params.protocolVersion).toBe("2025-11-25");
          expect(body.params._meta).toBeUndefined();
          return Response.json(
            { jsonrpc: "2.0", id: body.id, result: { protocolVersion: "2025-06-18" } },
            { headers: { "Mcp-Session-Id": "session" } },
          );
        }
        expect(req.headers.get("mcp-session-id")).toBe("session");
        expect(req.headers.get("mcp-protocol-version")).toBe("2025-06-18");
        if (body.method === "notifications/initialized") {
          expect(body.id).toBeUndefined();
          return new Response(null, { status: 202 });
        }
        return Response.json({ jsonrpc: "2.0", id: body.id, result: { tools: [] } });
      },
    });
    expect(await client.listTools()).toEqual({ tools: [] });
    await client.close();
    expect(methods).toEqual([
      ...(mode === "auto" ? ["server/discover"] : []),
      "initialize",
      "notifications/initialized",
      "tools/list",
      "DELETE",
    ]);
  });

  it("McpClient rejects an unknown mode", () => {
    expect(() => new McpClient({ baseUrl: "https://mcp.example", mode: "sessionless" as never })).toThrow(
      new TypeError("Unknown MCP client mode"),
    );
  });

  it("McpClient preserves stateless 400 errors during automatic discovery", async () => {
    const methods: string[] = [];
    const client = new McpClient({
      baseUrl: "https://mcp.example",
      mode: "auto",
      transport: async (req) => {
        const body = await req.json();
        methods.push(body.method);
        return Response.json(
          {
            jsonrpc: "2.0",
            id: body.id,
            error: { code: -32020, message: "Header mismatch", data: { header: "Mcp-Method" } },
          },
          { status: 400 },
        );
      },
    });
    await expect(client.callTool("example")).rejects.toMatchObject({
      code: -32020,
      status: 400,
      data: { header: "Mcp-Method" },
    });
    expect(methods).toEqual(["server/discover"]);
  });

  it("McpClient polls flat Tasks results and sends input once across eventual acknowledgements", async () => {
    const methods: string[] = [];
    const statuses: string[] = [];
    const client = new McpClient({
      baseUrl: "https://mcp.example",
      clientCapabilities: { extensions: { "io.modelcontextprotocol/tasks": {} } },
      inputHandlers: { "roots/list": () => ({ roots: [{ uri: "file:///root" }] }) },
      transport: async (req) => {
        const body = await req.json();
        methods.push(body.method);
        const result: Record<string, unknown> = { resultType: "complete" };
        if (body.method === "tools/call")
          Object.assign(result, { resultType: "task", taskId: "task", status: "working" });
        else expect(req.headers.get("mcp-name")).toBe("task");
        if (body.method === "tasks/get") {
          Object.assign(result, { taskId: "task", pollIntervalMs: 0 });
          if (methods.filter((method) => method === "tasks/get").length === 3) result.status = "completed";
          else Object.assign(result, { status: "input_required", inputRequests: { roots: { method: "roots/list" } } });
        }
        if (body.method === "tasks/update")
          expect(body.params.inputResponses).toEqual({
            roots: { roots: [{ uri: "file:///root" }] },
          });
        return Response.json({ jsonrpc: "2.0", id: body.id, result });
      },
    });
    const task = await client.callTool<{ taskId: string }>("start");
    expect(
      await client.pollTask(task.taskId, {
        onTask: (value) => {
          statuses.push(value.status);
        },
      }),
    ).toMatchObject({
      status: "completed",
    });
    expect(await client.cancelTask(task.taskId)).toEqual({ resultType: "complete" });
    expect(methods).toEqual(["tools/call", "tasks/get", "tasks/update", "tasks/get", "tasks/get", "tasks/cancel"]);
    expect(statuses).toEqual(["input_required", "input_required", "completed"]);
  });

  it("McpClient aborts the active SSE response without starting another request", async () => {
    const caller = new AbortController();
    let closed = false;
    let sent = 0;
    const client = new McpClient({
      baseUrl: "https://mcp.example",
      onNotification: () => caller.abort(new Error("caller stopped")),
      transport: async () => {
        sent++;
        return new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(
                new TextEncoder().encode('data: {"jsonrpc":"2.0","method":"notifications/progress"}\n\n'),
              );
            },
            cancel() {
              closed = true;
            },
          }),
          { headers: { "Content-Type": "text/event-stream" } },
        );
      },
    });
    await expect(client.callTool("pending", {}, { signal: caller.signal })).rejects.toThrow("caller stopped");
    expect(closed).toBe(true);
    expect(sent).toBe(1);
  });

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

  it("WorkflowLiveSubscriber updates reactive state on FieldSet deltas", () => {
    const subscriber = new WorkflowLiveSubscriber("workflow:run_123");
    const states: string[] = [];

    const unsubscribe = subscriber.subscribe((state) => {
      states.push(state.status);
    });

    const sid = fnv1aStateId("WorkflowLiveState");
    const statusFid = fnv1aFieldId("status");

    subscriber.applyDelta({
      opcode: StateOpcode.FieldSet,
      stateId: sid,
      fieldId: statusFid,
      timestampNs: 1000n,
      value: "running",
    });

    expect(subscriber.getState().status).toBe("running");
    expect(states).toContain("running");

    subscriber.applyDelta({
      opcode: StateOpcode.FieldSet,
      stateId: sid,
      fieldId: statusFid,
      timestampNs: 2000n,
      value: "completed",
    });

    expect(subscriber.getState().status).toBe("completed");
    expect(states).toContain("completed");

    unsubscribe();
  });

  it("routeUrl and wsUrl interpolate typed path and query parameters cleanly", () => {
    const httpRoutes = {
      "get.users.by_id": { method: "GET", path: "/users/{id}" },
    } as const satisfies RouteRegistry;
    const wsRoutes = {
      chat_room: { method: "WS", path: "/ws/rooms/{room_id}" },
    } as const satisfies RouteRegistry;
    const def: RouteDefinition = httpRoutes["get.users.by_id"];
    expect(def.method).toBe("GET");

    expect(interpolateRoutePath("/items/{id:int}", { id: 42 }, { page: 2, empty: null, skipped: undefined })).toBe(
      "/items/42?page=2",
    );
    expect(
      routeUrl(
        httpRoutes,
        "get.users.by_id",
        { id: 7 },
        { baseUrl: "https://api.example.com/", query: { tab: "profile", omit: undefined, blank: null, page: 1 } },
      ),
    ).toBe("https://api.example.com/users/7?tab=profile&page=1");
    expect(
      wsUrl(
        wsRoutes,
        "chat_room",
        { room_id: "general" },
        { baseUrl: "https://api.example.com", query: { token: "abc", skip: null } },
      ),
    ).toBe("wss://api.example.com/ws/rooms/general?token=abc");
    expect(() => routeUrl(httpRoutes, "missing.route" as keyof typeof httpRoutes)).toThrow(
      "Unknown route: missing.route",
    );
    expect(() => wsUrl(wsRoutes, "missing_ws" as keyof typeof wsRoutes)).toThrow("Unknown WebSocket route: missing_ws");

    const flatHttp = { "get.users.by_id": "/users/{id}" } as const;
    const flatWs = { chat_room: "/ws/rooms/{room_id}" } as const;
    const _rejectFlatHttp = () =>
      // @ts-expect-error flat string map is not a RouteRegistry
      routeUrl(flatHttp, "get.users.by_id");
    const _rejectFlatWs = () =>
      // @ts-expect-error flat string map is not a RouteRegistry
      wsUrl(flatWs, "chat_room");
    expect(typeof _rejectFlatHttp).toBe("function");
    expect(typeof _rejectFlatWs).toBe("function");
  });

  it("registerWebMCPTools prioritizes document.modelContext, forwards signal, isolates errors, and supports HMR disposal", async () => {
    const registered = new Map<string, { tool: BrowserModelContextTool; signal?: AbortSignal }>();
    const unregistered: string[] = [];
    const captured: {
      headers: Headers | null;
      body: { id?: unknown; params?: { name?: string } } | null;
      signal: AbortSignal | null | undefined;
    } = {
      headers: null,
      body: null,
      signal: null,
    };

    const fakeFetch: typeof fetch = async (_input, init) => {
      const body: { id?: unknown; params?: { name?: string } } = JSON.parse(String(init?.body ?? "{}"));
      captured.headers = new Headers(init?.headers);
      captured.body = body;
      captured.signal = init?.signal;
      return new Response(
        JSON.stringify({
          jsonrpc: "2.0",
          id: body.id,
          result: { status: "created", id: 101 },
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    };

    const docContext = {
      registerTool: (tool: BrowserModelContextTool, opts?: { signal?: AbortSignal }) => {
        if (tool.name === "broken_tool") {
          throw new Error("registration rejected");
        }
        registered.set(tool.name, { tool, signal: opts?.signal });
        opts?.signal?.addEventListener("abort", () => {
          registered.delete(tool.name);
        });
      },
      unregisterTool: (name: string) => {
        unregistered.push(name);
        registered.delete(name);
      },
    };
    const navContext = {
      registerTool: () => {
        throw new Error("navigator.modelContext should not be used when document.modelContext is present");
      },
    };

    const g = globalThis as Record<string, unknown>;
    const navObj = globalThis.navigator as unknown as Record<string, unknown>;
    const prevDoc = g.document;
    const prevNavModelContext = navObj.modelContext;
    g.document = { modelContext: docContext };
    navObj.modelContext = navContext;

    try {
      const manifest = {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [
          {
            name: "broken_tool",
            description: "Fails registration",
            inputSchema: { type: "object" },
          },
          {
            name: "create_ticket",
            title: "Create Ticket",
            description: "Create a support ticket",
            inputSchema: { type: "object", properties: { title: { type: "string", "x-mcp-header": "Title" } } },
            outputSchema: { type: "object", properties: { id: { type: "number" } } },
            annotations: { consequentialHint: true },
          },
        ],
      };

      const handle1 = await registerWebMCPTools(manifest, { fetchImpl: fakeFetch });
      expect(handle1.tools).toHaveLength(1);
      expect(handle1.errors).toHaveLength(1);
      expect(handle1.errors[0]?.name).toBe("broken_tool");
      expect(registered.size).toBe(1);

      const firstEntry = registered.get("create_ticket");
      expect(firstEntry?.tool.title).toBe("Create Ticket");
      expect(firstEntry?.tool.outputSchema).toEqual({
        type: "object",
        properties: { id: { type: "number" } },
      });
      expect(firstEntry?.signal?.aborted).toBe(false);

      // HMR re-registration replaces previous tool cleanly without duplicates
      const abortCtrl = new AbortController();
      const handle2 = await registerWebMCPTools(manifest, {
        fetchImpl: fakeFetch,
        signal: abortCtrl.signal,
        headers: { "Mcp-Method": "spoof", "Mcp-Param-Title": "spoof" },
      });
      expect(firstEntry?.signal?.aborted).toBe(true);
      expect(registered.size).toBe(1);

      const execAbort = new AbortController();
      const activeTool = handle2.tools[0];
      const out = await activeTool?.execute({ title: "Broken login" }, { signal: execAbort.signal });
      expect(out).toEqual({ status: "created", id: 101 });
      expect(captured.headers?.get("MCP-Protocol-Version")).toBe(MCP_PROTOCOL_VERSION);
      expect(captured.headers?.get("Mcp-Method")).toBe("tools/call");
      expect(captured.headers?.get("Mcp-Name")).toBe("create_ticket");
      expect(captured.headers?.get("Mcp-Param-Title")).toBe("Broken login");
      expect(captured.signal?.aborted).toBe(false);
      execAbort.abort();
      expect(captured.signal?.aborted).toBe(true);
      expect(captured.body?.params?.name).toBe("create_ticket");

      handle2.dispose();
      expect(registered.size).toBe(0);
      expect(unregistered).toContain("create_ticket");
    } finally {
      g.document = prevDoc;
      if (prevNavModelContext === undefined) {
        delete navObj.modelContext;
      } else {
        navObj.modelContext = prevNavModelContext;
      }
    }
  });

  it("WebMCP execute parses text/event-stream SSE responses with intermediate notifications", async () => {
    const manifest = {
      protocolVersion: MCP_PROTOCOL_VERSION,
      mcpEndpoint: "https://app.example.com/mcp",
      tools: [
        {
          name: "stream_tool",
          description: "Streams SSE result",
          inputSchema: { type: "object" },
        },
      ],
    };

    const sseFetch: typeof fetch = async (_url, init) => {
      const { id } = JSON.parse(String(init?.body));
      return new Response(
        [
          'event: message\ndata: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":50}}\n\n',
          `event: message\ndata: {"jsonrpc":"2.0","id":${JSON.stringify(id)},"result":{"ok":true}}\n\n`,
        ].join(""),
        {
          status: 200,
          headers: { "content-type": "text/event-stream" },
        },
      );
    };

    const handle = await registerWebMCPTools(manifest, {
      fetchImpl: sseFetch,
      modelContext: null,
    });
    const out = await handle.tools[0]?.execute({});
    expect(out).toEqual({ ok: true });
    handle.dispose();
  });

  it("WebMCP enforces requiresConfirmation fail-closed before calling fetchImpl", async () => {
    const manifest = {
      protocolVersion: MCP_PROTOCOL_VERSION,
      mcpEndpoint: "https://app.example.com/mcp",
      tools: [
        {
          name: "delete_record",
          description: "Deletes a record",
          inputSchema: { type: "object" },
          requiresConfirmation: true,
        },
      ],
    };

    let fetchCalls = 0;
    const mockFetch: typeof fetch = async (_url, init) => {
      fetchCalls += 1;
      const { id } = JSON.parse(String(init?.body));
      return new Response(JSON.stringify({ jsonrpc: "2.0", id, result: { deleted: true } }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    };

    const declinedHandle = await registerWebMCPTools(manifest, {
      fetchImpl: mockFetch,
      modelContext: null,
      onConfirm: () => false,
    });
    await expect(declinedHandle.tools[0]?.execute({ id: 7 })).rejects.toThrow(
      "WebMCP tool call 'delete_record' cancelled: user confirmation declined",
    );
    expect(fetchCalls).toBe(0);

    const rejectedHandle = await registerWebMCPTools(manifest, {
      fetchImpl: mockFetch,
      modelContext: null,
      onConfirm: async () => {
        throw new Error("prompt crashed");
      },
    });
    await expect(rejectedHandle.tools[0]?.execute({ id: 7 })).rejects.toThrow("prompt crashed");
    expect(fetchCalls).toBe(0);

    const g = globalThis as Record<string, unknown>;
    const prevConfirm = g.confirm;
    delete g.confirm;
    try {
      const nonInteractiveHandle = await registerWebMCPTools(manifest, {
        fetchImpl: mockFetch,
        modelContext: null,
      });
      await expect(nonInteractiveHandle.tools[0]?.execute({ id: 7 })).rejects.toThrow(
        "WebMCP tool call 'delete_record' cancelled: user confirmation declined",
      );
      expect(fetchCalls).toBe(0);

      g.confirm = () => true;
      let interactionWrapped = false;
      const wrappedConfirmHandle = await registerWebMCPTools(manifest, {
        fetchImpl: mockFetch,
        modelContext: null,
      });
      const wrappedOut = await wrappedConfirmHandle.tools[0]?.execute(
        { id: 8 },
        {
          requestUserInteraction: async (cb) => {
            interactionWrapped = true;
            return await cb();
          },
        },
      );
      expect(interactionWrapped).toBe(true);
      expect(wrappedOut).toEqual({ deleted: true });
      expect(fetchCalls).toBe(1);
    } finally {
      if (prevConfirm === undefined) {
        delete g.confirm;
      } else {
        g.confirm = prevConfirm;
      }
    }

    const acceptedHandle = await registerWebMCPTools(manifest, {
      fetchImpl: mockFetch,
      modelContext: null,
      onConfirm: async ({ tool, args }) => tool.name === "delete_record" && args.id === 9,
    });
    const out = await acceptedHandle.tools[0]?.execute({ id: 9 });
    expect(out).toEqual({ deleted: true });
    expect(fetchCalls).toBe(2);
  });

  it("WebMCP supports browser registerTool(tool, { signal }) without unregisterTool", async () => {
    const signals: AbortSignal[] = [];
    const registeredArgsCount: number[] = [];
    const docContext = {
      registerTool: (...args: [BrowserModelContextTool, { signal?: AbortSignal }?]) => {
        registeredArgsCount.push(args.length);
        const opts = args[1];
        if (opts?.signal) {
          signals.push(opts.signal);
        }
      },
    };

    const g = globalThis as Record<string, unknown>;
    const prevDoc = g.document;
    g.document = { modelContext: docContext };
    try {
      const manifest = {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [
          {
            name: "ping_tool",
            description: "Ping",
            inputSchema: { type: "object" },
          },
        ],
      };

      const handle1 = await registerWebMCPTools(manifest);
      expect(registeredArgsCount).toEqual([2]);
      expect(signals).toHaveLength(1);
      expect(signals[0]?.aborted).toBe(false);

      const handle2 = await registerWebMCPTools(manifest);
      expect(registeredArgsCount).toEqual([2, 2]);
      expect(signals).toHaveLength(2);
      expect(signals[0]?.aborted).toBe(true);
      expect(signals[1]?.aborted).toBe(false);

      handle1.dispose();
      expect(signals[1]?.aborted).toBe(false);

      handle2.dispose();
      expect(signals[1]?.aborted).toBe(true);
    } finally {
      g.document = prevDoc;
    }
  });

  it("McpClient drops reserved configured headers and stamps a fresh trace span on every request", async () => {
    const requests: Request[] = [];
    const client = new McpClient({
      baseUrl: "https://mcp.example",
      headers: { "Mcp-Method": "x", "Mcp-Param-Q": "spoofed", "Mcp-Session-Id": "spoofed", "X-App": "1" },
      transport: async (req) => {
        requests.push(req);
        const { id } = await req.clone().json();
        return Response.json({ jsonrpc: "2.0", id, result: { tools: [] } });
      },
    });
    await client.listTools();
    await client.listTools();

    expect(requests).toHaveLength(2);
    const spans = requests.map((req) => {
      expect(req.headers.get("x-app")).toBe("1");
      expect(req.headers.get("mcp-method")).toBe("tools/list");
      expect(req.headers.get("mcp-param-q")).toBeNull();
      expect(req.headers.get("mcp-session-id")).toBeNull();
      const traceparent = req.headers.get("traceparent") ?? "";
      expect(traceparent).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$/);
      return traceparent.split("-")[2];
    });
    expect(spans[0]).not.toBe(spans[1]);
  });

  it("McpClient walks a tool schema once per schema object", async () => {
    const sent: Array<string | null> = [];
    const client = new McpClient({
      baseUrl: "https://mcp.example",
      transport: async (req) => {
        sent.push(req.headers.get("mcp-param-q"));
        const { id } = await req.json();
        return Response.json({ jsonrpc: "2.0", id, result: { content: [] } });
      },
    });
    const first = countedHeaderSchema();
    for (let call = 0; call < 3; call++) await client.callTool("lookup", { q: "v" }, { inputSchema: first.schema });
    expect(first.walks()).toBe(1);

    const second = countedHeaderSchema();
    await client.callTool("lookup", { q: "v" }, { inputSchema: second.schema });
    expect(second.walks()).toBe(1);
    expect(first.walks()).toBe(1);
    expect(sent).toEqual(["v", "v", "v", "v"]);
  });

  it("McpClient rejects an invalid tool schema on every call", async () => {
    let requests = 0;
    const client = new McpClient({
      baseUrl: "https://mcp.example",
      transport: async () => {
        requests++;
        return Response.json({ jsonrpc: "2.0", id: null, result: {} });
      },
    });
    const inputSchema = { type: "object", properties: { q: { type: "array", "x-mcp-header": "Q" } } };
    for (let call = 0; call < 2; call++) {
      await expect(client.callTool("lookup", { q: ["v"] }, { inputSchema })).rejects.toBeInstanceOf(McpClientError);
    }
    expect(requests).toBe(0);
  });

  it("WebMCP reuses one client and one schema walk across repeated tool calls", async () => {
    const { schema, walks } = countedHeaderSchema();
    const sent: Array<string | null> = [];
    const handle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [{ name: "lookup", description: "Looks up a value", inputSchema: schema }],
      },
      {
        modelContext: null,
        fetchImpl: async (_url, init) => {
          sent.push(new Headers(init?.headers).get("mcp-param-q"));
          const { id } = JSON.parse(String(init?.body));
          return Response.json({ jsonrpc: "2.0", id, result: { ok: true } });
        },
      },
    );
    for (let call = 0; call < 3; call++) {
      expect(await handle.tools[0]?.execute({ q: `v${call}` })).toEqual({ ok: true });
    }
    expect(sent).toEqual(["v0", "v1", "v2"]);
    expect(walks()).toBe(1);
    handle.dispose();
  });

  it("WebMCP gives each concurrent call its own abort signal", async () => {
    const pending: Array<{ signal: AbortSignal; respond: () => void }> = [];
    const handle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [{ name: "slow", description: "Waits for the server", inputSchema: { type: "object" } }],
      },
      {
        modelContext: null,
        fetchImpl: (_url, init) =>
          new Promise<Response>((resolve, reject) => {
            const signal = init?.signal as AbortSignal;
            const { id } = JSON.parse(String(init?.body));
            signal.addEventListener("abort", () => reject(signal.reason), { once: true });
            pending.push({
              signal,
              respond: () => resolve(Response.json({ jsonrpc: "2.0", id, result: { ok: true } })),
            });
          }),
      },
    );
    const tool = handle.tools[0] as BrowserModelContextTool;
    const aborted = new AbortController();
    const kept = new AbortController();
    const abortedCall = tool.execute({ call: "aborted" }, { signal: aborted.signal });
    const keptCall = tool.execute({ call: "kept" }, { signal: kept.signal });
    const abortedOutcome = abortedCall.then(
      () => "resolved",
      () => "rejected",
    );
    await vi.waitFor(() => expect(pending).toHaveLength(2));

    aborted.abort(new Error("stop"));
    expect(await abortedOutcome).toBe("rejected");
    expect(pending.map(({ signal }) => signal.aborted).sort()).toEqual([false, true]);
    for (const { signal, respond } of pending) if (!signal.aborted) respond();
    expect(await keptCall).toEqual({ ok: true });
    handle.dispose();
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

describe("JSON-RPC event streams", () => {
  it("parseMcpJsonRpcResponse reads a CR-terminated stream", async () => {
    const { response } = eventStreamResponse([
      utf8('data: {"jsonrpc":"2.0","method":"notifications/progress"}\r\r'),
      utf8('event: message\rdata: {"jsonrpc":"2.0","id":7,\rdata: "result":{"ok":true}}\r\r'),
    ]);
    const onNotification = vi.fn();

    expect(await parseMcpJsonRpcResponse(response, { id: 7, onNotification })).toEqual({ ok: true });
    expect(onNotification).toHaveBeenCalledTimes(1);
    expect(response.body?.locked).toBe(false);
  });

  it("parseMcpJsonRpcResponse discards an event the stream ends inside", async () => {
    const { response } = eventStreamResponse([
      utf8('data: {"jsonrpc":"2.0","method":"notifications/progress"}\n\n'),
      utf8('data: {"jsonrpc":"2.0","id":7,"result":{"ok":true}}\n'),
    ]);

    await expect(parseMcpJsonRpcResponse(response, { id: 7 })).rejects.toThrow(
      "MCP event stream ended without a response",
    );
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

describe("WorkflowLiveSubscriber.dispose", () => {
  it("stops its listeners and leaves the shared LiveStateClient subscribed", () => {
    const live = new LiveStateClient<WorkflowLiveStatePayload>("WorkflowLiveState", {
      runId: "",
      workflowName: "",
      status: "pending",
      activeNodes: [],
      completedNodes: [],
      nodeOutputs: {},
    });
    const direct = vi.fn();
    live.subscribe(direct);
    const subscriber = new WorkflowLiveSubscriber("workflow:run_123", live);
    const listener = vi.fn();
    subscriber.subscribe(listener);
    const status = (value: string, timestampNs: bigint) => ({
      opcode: StateOpcode.FieldSet,
      stateId: fnv1aStateId("WorkflowLiveState"),
      fieldId: fnv1aFieldId("status"),
      timestampNs,
      value,
    });

    subscriber.applyDelta(status("running", 1000n));
    subscriber.dispose();
    subscriber.dispose();
    subscriber.applyDelta(status("completed", 2000n));

    expect(listener).toHaveBeenCalledTimes(1);
    expect(direct).toHaveBeenCalledTimes(2);
    expect(subscriber.getState().status).toBe("completed");
  });
});
