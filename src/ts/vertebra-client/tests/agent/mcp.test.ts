import { describe, expect, it, vi } from "vitest";
import {
  encodeMcpHeaderValue,
  MCP_PROTOCOL_VERSION,
  MCPClient,
  MCPClientError,
  parseMcpJsonRpcResponse,
} from "../../src/agent/index";
import {
  MCP_CONFIRMATION_REQUIRED_CODE,
  MCP_CONFIRMATION_TOKEN_META_KEY,
  mcpTaskDelay,
} from "../../src/agent/mcp_protocol";
import {
  type WebMCPConfirmationApprover,
  type WebMCPConfirmationDecisionContext,
  WebMCPConfirmationDeclinedError,
  type WebMCPConfirmationHandler,
  type WebMCPConfirmationMode,
  type WebMCPConfirmationRequest,
} from "../../src/index";
import {
  type BrowserModelContextTool,
  type RegisterWebMCPOptions,
  registerWebMCPTools,
  type WebMCPManifest,
} from "../../src/webmcp";
import { decisionRequests, eventStreamResponse, type RecordedRequest, toolCallRequests, utf8 } from "./helpers";

function createSyntheticAbortController(): {
  signal: AbortSignal;
  abort: (reason?: unknown) => void;
  activeListeners: () => number;
} {
  const target = new EventTarget();
  let aborted = false;
  let reason: unknown;
  let listeners = 0;
  const wrapped = new Map<EventListenerOrEventListenerObject, EventListener>();

  const signal = {
    get aborted() {
      return aborted;
    },
    get reason() {
      return reason;
    },
    addEventListener(
      type: string,
      listener: EventListenerOrEventListenerObject | null,
      options?: boolean | AddEventListenerOptions,
    ) {
      if (!listener) return;
      const once = typeof options === "object" && options !== null && options.once === true;
      const fn: EventListener = (event) => {
        if (once && wrapped.delete(listener)) {
          listeners -= 1;
        }
        if (typeof listener === "function") {
          listener(event);
        } else {
          listener.handleEvent(event);
        }
      };
      wrapped.set(listener, fn);
      listeners += 1;
      target.addEventListener(type, fn, options);
    },
    removeEventListener(
      type: string,
      listener: EventListenerOrEventListenerObject | null,
      options?: boolean | EventListenerOptions,
    ) {
      if (!listener) return;
      const fn = wrapped.get(listener);
      if (fn) {
        wrapped.delete(listener);
        listeners -= 1;
        target.removeEventListener(type, fn, options);
      }
    },
    dispatchEvent(event: Event) {
      return target.dispatchEvent(event);
    },
  } as unknown as AbortSignal;

  return {
    signal,
    abort(abortReason?: unknown) {
      if (aborted) return;
      aborted = true;
      reason = abortReason;
      target.dispatchEvent(new Event("abort"));
    },
    activeListeners: () => listeners,
  };
}

function confirmationChallengeFetch(
  token: string,
  recorded: RecordedRequest[],
  options: { readonly manifest?: WebMCPManifest; readonly failDecision?: boolean } = {},
): typeof fetch {
  let toolCalls = 0;
  return async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const body = String(init?.body ?? "");
    recorded.push({ url, method: init?.method ?? "GET", headers: new Headers(init?.headers), body });
    if (options.manifest !== undefined && url.endsWith("/.well-known/webmcp.json")) {
      return Response.json(options.manifest);
    }
    const payload = JSON.parse(body || "{}") as { id?: unknown; method?: string };
    if (payload.method !== "tools/call") {
      if (options.failDecision === true) {
        throw new TypeError("decision endpoint unreachable");
      }
      return Response.json({ status: "ok" });
    }
    toolCalls += 1;
    if (toolCalls === 1) {
      return Response.json({
        jsonrpc: "2.0",
        id: payload.id,
        error: { code: MCP_CONFIRMATION_REQUIRED_CODE, message: "Confirm it", data: { confirmationToken: token } },
      });
    }
    return Response.json({ jsonrpc: "2.0", id: payload.id, result: { ok: true } });
  };
}

async function withPageGlobals<T>(
  globals: { readonly location?: { href: string; origin: string }; readonly csrfToken?: string },
  run: () => Promise<T>,
): Promise<T> {
  const g = globalThis as Record<string, unknown>;
  const prevLocation = g.location;
  const prevCsrf = g.__VERTEBRA_CSRF_TOKEN__;
  if (globals.location === undefined) delete g.location;
  else g.location = globals.location;
  if (globals.csrfToken === undefined) delete g.__VERTEBRA_CSRF_TOKEN__;
  else g.__VERTEBRA_CSRF_TOKEN__ = globals.csrfToken;
  try {
    return await run();
  } finally {
    if (prevLocation === undefined) delete g.location;
    else g.location = prevLocation;
    if (prevCsrf === undefined) delete g.__VERTEBRA_CSRF_TOKEN__;
    else g.__VERTEBRA_CSRF_TOKEN__ = prevCsrf;
  }
}

const APP_PAGE = { href: "https://app.example.com/chat", origin: "https://app.example.com" };
const FILE_PAGE = { href: "file:///app/index.html", origin: "null" };

async function executeWithSplitOriginManifest(
  advertised: string,
): Promise<{ outcome: unknown; recorded: RecordedRequest[] }> {
  const recorded: RecordedRequest[] = [];
  const handle = await registerWebMCPTools({
    manifestUrl: "https://api.example.com/.well-known/webmcp.json",
    modelContext: null,
    onConfirm: () => true,
    fetchImpl: confirmationChallengeFetch("tok-split", recorded, {
      manifest: {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://mcp.example.com/mcp",
        confirmationEndpoint: advertised,
        tools: [{ name: "purge", description: "Purges cache", inputSchema: { type: "object" } }],
      },
    }),
  });
  const outcome = await handle.tools[0]?.execute({}).catch((caught: unknown) => caught);
  handle.dispose();
  return { outcome, recorded };
}

async function executeWithInlineManifest(
  advertised: string,
): Promise<{ outcome: unknown; recorded: RecordedRequest[] }> {
  const recorded: RecordedRequest[] = [];
  const handle = await registerWebMCPTools(
    {
      protocolVersion: MCP_PROTOCOL_VERSION,
      mcpEndpoint: "/mcp",
      confirmationEndpoint: advertised,
      tools: [{ name: "deploy", description: "Deploys", inputSchema: { type: "object" } }],
    },
    { modelContext: null, onConfirm: () => true, fetchImpl: confirmationChallengeFetch("tok-file", recorded) },
  );
  const outcome = await handle.tools[0]?.execute({}).catch((caught: unknown) => caught);
  handle.dispose();
  return { outcome, recorded };
}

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

describe("MCPClient and WebMCP", () => {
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

  it("MCPClient sets protocol version, accept, _meta, and parses SSE JSON-RPC responses", async () => {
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

    const client = new MCPClient({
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

  it("MCPClient drives MRTR with request-local opaque state and mirrored parameters", async () => {
    const ids = new Set<unknown>();
    const client = new MCPClient({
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

  it("MCPClient rejects a named call to an excluded tool until its header annotation is repaired", async () => {
    let schemaType = "array";
    const called: string[] = [];
    const client = new MCPClient({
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

  it.each(["session", "auto"] as const)("MCPClient initializes and terminates a session in %s mode", async (mode) => {
    const methods: string[] = [];
    const client = new MCPClient({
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

  it("MCPClient rejects an unknown mode", () => {
    expect(() => new MCPClient({ baseUrl: "https://mcp.example", mode: "sessionless" as never })).toThrow(
      new TypeError("Unknown MCP client mode"),
    );
  });

  it("MCPClient preserves stateless 400 errors during automatic discovery", async () => {
    const methods: string[] = [];
    const client = new MCPClient({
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
      name: "MCPClientError",
      code: -32020,
      status: 400,
      data: { header: "Mcp-Method" },
    });
    expect(methods).toEqual(["server/discover"]);
  });

  it("MCPClient polls flat Tasks results and sends input once across eventual acknowledgements", async () => {
    const methods: string[] = [];
    const statuses: string[] = [];
    const client = new MCPClient({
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

  it("MCPClient aborts the active SSE response without starting another request", async () => {
    const caller = new AbortController();
    let closed = false;
    let sent = 0;
    const client = new MCPClient({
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

  it("MCPClient drops reserved configured headers and stamps a fresh trace span on every request", async () => {
    const requests: Request[] = [];
    const client = new MCPClient({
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

  it("MCPClient walks a tool schema once per schema object", async () => {
    const sent: Array<string | null> = [];
    const client = new MCPClient({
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

  it("MCPClient rejects an invalid tool schema on every call", async () => {
    let requests = 0;
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      transport: async () => {
        requests++;
        return Response.json({ jsonrpc: "2.0", id: null, result: {} });
      },
    });
    const inputSchema = { type: "object", properties: { q: { type: "array", "x-mcp-header": "Q" } } };
    for (let call = 0; call < 2; call++) {
      const error = await client.callTool("lookup", { q: ["v"] }, { inputSchema }).catch((err: unknown) => err);
      expect(error).toBeInstanceOf(MCPClientError);
      expect((error as MCPClientError).name).toBe("MCPClientError");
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

describe("parseMcpJsonRpcResponse event streams", () => {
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

  it("parseMcpJsonRpcResponse works and aborts cleanly with a synthetic non-instanceof AbortSignal", async () => {
    const okCtrl = createSyntheticAbortController();
    const { response: okResp } = eventStreamResponse([utf8('data: {"jsonrpc":"2.0","id":9,"result":{"ok":true}}\n\n')]);
    expect(await parseMcpJsonRpcResponse(okResp, { id: 9, signal: okCtrl.signal })).toEqual({ ok: true });
    expect(okCtrl.activeListeners()).toBe(0);

    const abortCtrl = createSyntheticAbortController();
    let streamCancelled = false;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(utf8('data: {"jsonrpc":"2.0","method":"notifications/progress"}\n\n'));
      },
      cancel() {
        streamCancelled = true;
      },
    });
    const abortResp = new Response(stream, { headers: { "content-type": "text/event-stream" } });
    await expect(
      parseMcpJsonRpcResponse(abortResp, {
        id: 10,
        signal: abortCtrl.signal,
        onNotification: () => {
          abortCtrl.abort(new Error("synthetic sse abort"));
        },
      }),
    ).rejects.toThrow("synthetic sse abort");
    expect(streamCancelled).toBe(true);
    expect(abortCtrl.activeListeners()).toBe(0);
  });
});

describe("MCPClient _meta forwarding and cross-realm AbortSignal handling", () => {
  it("exports confirmation protocol constants", () => {
    expect(MCP_CONFIRMATION_REQUIRED_CODE).toBe(-32003);
    expect(MCP_CONFIRMATION_TOKEN_META_KEY).toBe("vertebra/confirmationToken");
  });

  it("hands a custom transport the caller's own AbortSignal", async () => {
    const controller = new AbortController();
    const received: Array<AbortSignal | undefined> = [];
    const client = new MCPClient({
      endpoint: "https://app.example.com/mcp",
      transport: async (req, signal) => {
        received.push(signal);
        const { id } = JSON.parse(await req.text()) as { id: unknown };
        return Response.json({ jsonrpc: "2.0", id, result: { ok: true } });
      },
    });

    expect(await client.callTool("ping", {}, { signal: controller.signal })).toEqual({ ok: true });
    expect(received).toHaveLength(1);
    expect(received[0]).toBe(controller.signal);
  });

  it.each([
    { label: "a compatible signal", synthetic: false },
    { label: "a foreign-realm signal", synthetic: true },
  ])("passes $label to the default fetch transport only when Request accepts it", async ({ synthetic }) => {
    const signal = synthetic ? createSyntheticAbortController().signal : new AbortController().signal;
    const inits: Array<RequestInit | undefined> = [];
    vi.stubGlobal("fetch", async (input: Request, init?: RequestInit): Promise<Response> => {
      inits.push(init);
      const { id } = JSON.parse(await input.text()) as { id: unknown };
      return Response.json({ jsonrpc: "2.0", id, result: { ok: true } });
    });
    try {
      const client = new MCPClient({ endpoint: "https://app.example.com/mcp" });

      expect(await client.callTool("ping", {}, { signal })).toEqual({ ok: true });
      expect(inits).toHaveLength(1);
      expect(inits[0]?.signal).toBe(synthetic ? undefined : signal);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it.each(["stateless", "session"] as const)(
    "forwards MCPCallOptions.meta in %s mode while preserving protocol _meta keys",
    async (mode) => {
      const capturedMetas: Array<Record<string, unknown> | undefined> = [];
      const client = new MCPClient({
        baseUrl: "https://mcp.example",
        mode,
        sessionId: mode === "session" ? "sess-1" : undefined,
        transport: async (req) => {
          const body = (await req.json()) as {
            id?: unknown;
            params?: { _meta?: Record<string, unknown> };
          };
          capturedMetas.push(body.params?._meta);
          return Response.json({ jsonrpc: "2.0", id: body.id, result: { ok: true } });
        },
      });

      const result = await client.callTool(
        "delete_item",
        { id: 1 },
        {
          meta: {
            [MCP_CONFIRMATION_TOKEN_META_KEY]: "tok-1",
            "io.modelcontextprotocol/protocolVersion": "spoofed",
          },
        },
      );

      expect(result).toEqual({ ok: true });
      expect(capturedMetas).toHaveLength(1);
      const sentMeta = capturedMetas[0];
      expect(sentMeta?.[MCP_CONFIRMATION_TOKEN_META_KEY]).toBe("tok-1");
      if (mode === "stateless") {
        expect(sentMeta?.["io.modelcontextprotocol/protocolVersion"]).toBe(MCP_PROTOCOL_VERSION);
        expect(sentMeta?.["io.modelcontextprotocol/clientCapabilities"]).toEqual({});
      }
    },
  );

  it.each([
    ["string", "bad-meta"],
    ["null", null],
    ["array", ["tok-1"]],
    ["number", 42],
  ] as const)("rejects non-object options.meta (%s) and malformed params._meta", async (_label, invalidMeta) => {
    let calls = 0;
    const stateless = new MCPClient({
      baseUrl: "https://mcp.example",
      transport: async () => {
        calls += 1;
        return Response.json({ jsonrpc: "2.0", id: "1", result: {} });
      },
    });
    const session = new MCPClient({
      baseUrl: "https://mcp.example",
      mode: "session",
      sessionId: "sess-1",
      transport: async () => {
        calls += 1;
        return Response.json({ jsonrpc: "2.0", id: "1", result: {} });
      },
    });

    for (const client of [stateless, session]) {
      await expect(client.callTool("x", {}, { meta: invalidMeta as never })).rejects.toThrow(
        new TypeError("MCP metadata must be an object"),
      );
      await expect(client.sendJsonRpc("tools/call", { name: "x", _meta: invalidMeta })).rejects.toThrow(
        new TypeError("MCP metadata must be an object"),
      );
      await expect(
        client.sendJsonRpc(
          "tools/call",
          { name: "x", _meta: invalidMeta },
          { meta: { [MCP_CONFIRMATION_TOKEN_META_KEY]: "tok-1" } },
        ),
      ).rejects.toThrow(new TypeError("MCP metadata must be an object"));
    }
    expect(calls).toBe(0);
  });

  it("handles synthetic non-instanceof AbortSignal across callTool, resolveInputs, mcpTaskDelay, and pollTask", async () => {
    const receivedSignals: Array<AbortSignal | undefined> = [];
    const okCtrl = createSyntheticAbortController();
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      clientCapabilities: { extensions: { "io.modelcontextprotocol/tasks": {} } },
      inputHandlers: {
        "roots/list": async (_params, signal) => {
          expect(signal).toBeDefined();
          return { roots: [{ uri: "file:///workspace" }] };
        },
      },
      transport: async (req, signal) => {
        receivedSignals.push(signal);
        const body = (await req.json()) as { id?: unknown; method: string; params?: { requestState?: string } };
        if (body.method === "tools/call" && !body.params?.requestState) {
          return Response.json({
            jsonrpc: "2.0",
            id: body.id,
            result: {
              resultType: "input_required",
              requestState: "state-1",
              inputRequests: { r1: { method: "roots/list" } },
            },
          });
        }
        return Response.json({ jsonrpc: "2.0", id: body.id, result: { resultType: "complete", ok: true } });
      },
    });

    const output = await client.callTool("needs_input", {}, { signal: okCtrl.signal });
    expect(output).toEqual({ resultType: "complete", ok: true });
    expect(receivedSignals).toEqual([okCtrl.signal, okCtrl.signal]);
    expect(okCtrl.activeListeners()).toBe(0);

    const preAborted = createSyntheticAbortController();
    preAborted.abort();
    await expect(client.callTool("needs_input", {}, { signal: preAborted.signal })).rejects.toThrow(
      "The operation was aborted",
    );

    const inFlightCtrl = createSyntheticAbortController();
    const slowClient = new MCPClient({
      baseUrl: "https://mcp.example",
      transport: () => new Promise<Response>(() => undefined),
    });
    const inFlightPromise = slowClient.callTool("slow", {}, { signal: inFlightCtrl.signal });
    await vi.waitFor(() => expect(inFlightCtrl.activeListeners()).toBe(1));
    inFlightCtrl.abort(new Error("cancelled in flight"));
    await expect(inFlightPromise).rejects.toThrow("cancelled in flight");
    expect(inFlightCtrl.activeListeners()).toBe(0);

    const inputAbortCtrl = createSyntheticAbortController();
    const inputAbortClient = new MCPClient({
      baseUrl: "https://mcp.example",
      inputHandlers: {
        "roots/list": async () => {
          inputAbortCtrl.abort(new Error("aborted in handler"));
          return { roots: [] };
        },
      },
      transport: async (req) => {
        const body = (await req.json()) as { id?: unknown };
        return Response.json({
          jsonrpc: "2.0",
          id: body.id,
          result: {
            resultType: "input_required",
            requestState: "state-2",
            inputRequests: { r1: { method: "roots/list" } },
          },
        });
      },
    });
    await expect(inputAbortClient.callTool("abort_input", {}, { signal: inputAbortCtrl.signal })).rejects.toThrow(
      "aborted in handler",
    );
    expect(inputAbortCtrl.activeListeners()).toBe(0);

    const delayAbortCtrl = createSyntheticAbortController();
    const delayPromise = mcpTaskDelay(5_000, delayAbortCtrl.signal);
    expect(delayAbortCtrl.activeListeners()).toBe(1);
    delayAbortCtrl.abort();
    await expect(delayPromise).rejects.toThrow("The operation was aborted");
    expect(delayAbortCtrl.activeListeners()).toBe(0);

    let pollCount = 0;
    const pollClient = new MCPClient({
      baseUrl: "https://mcp.example",
      clientCapabilities: { extensions: { "io.modelcontextprotocol/tasks": {} } },
      transport: async (req) => {
        pollCount += 1;
        const body = (await req.json()) as { id?: unknown };
        return Response.json({
          jsonrpc: "2.0",
          id: body.id,
          result: {
            taskId: "t-1",
            status: pollCount >= 2 ? "completed" : "working",
            pollIntervalMs: 5,
          },
        });
      },
    });

    const pollOkCtrl = createSyntheticAbortController();
    const doneTask = await pollClient.pollTask("t-1", { signal: pollOkCtrl.signal });
    expect(doneTask.status).toBe("completed");
    expect(pollOkCtrl.activeListeners()).toBe(0);

    const pollAbortCtrl = createSyntheticAbortController();
    const slowPollClient = new MCPClient({
      baseUrl: "https://mcp.example",
      clientCapabilities: { extensions: { "io.modelcontextprotocol/tasks": {} } },
      transport: async (req) => {
        const body = (await req.json()) as { id?: unknown };
        return Response.json({
          jsonrpc: "2.0",
          id: body.id,
          result: { taskId: "t-2", status: "working", pollIntervalMs: 5_000 },
        });
      },
    });
    const abortedPoll = slowPollClient.pollTask("t-2", {
      signal: pollAbortCtrl.signal,
      onTask: () => {
        setTimeout(() => pollAbortCtrl.abort(new Error("poll stopped")), 5);
      },
    });
    await expect(abortedPoll).rejects.toThrow("poll stopped");
    expect(pollAbortCtrl.activeListeners()).toBe(0);
  });
});

describe("WebMCP -32003 confirmation loop and cross-realm AbortSignal handling", () => {
  it("handles -32003 challenge in auto mode with relative same-origin endpoint and CSRF token", async () => {
    const g = globalThis as Record<string, unknown>;
    const prevLocation = g.location;
    const prevCsrf = g.__VERTEBRA_CSRF_TOKEN__;
    g.location = { href: "https://app.example.com/chat", origin: "https://app.example.com" };
    g.__VERTEBRA_CSRF_TOKEN__ = "test-token-placeholder";

    try {
      const requests: Array<{ url: string; method: string; headers: Headers; body: string }> = [];
      const prompts: WebMCPConfirmationRequest[] = [];
      let mcpCalls = 0;

      const handle = await registerWebMCPTools(
        {
          protocolVersion: MCP_PROTOCOL_VERSION,
          mcpEndpoint: "/mcp",
          tools: [{ name: "delete_item", description: "Deletes an item", inputSchema: { type: "object" } }],
        },
        {
          modelContext: null,
          onConfirm: (req) => {
            prompts.push(req);
            return true;
          },
          fetchImpl: async (input, init) => {
            const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
            const body = String(init?.body ?? "");
            requests.push({ url, method: init?.method ?? "GET", headers: new Headers(init?.headers), body });

            if (url === "/agent/confirmations/tok-rel-1") {
              return Response.json({ status: "ok", decision: "approve", token: "tok-rel-1" });
            }
            const payload = JSON.parse(body) as { id: unknown; params?: { _meta?: Record<string, unknown> } };
            mcpCalls += 1;
            if (mcpCalls === 1) {
              return Response.json({
                jsonrpc: "2.0",
                id: payload.id,
                error: {
                  code: MCP_CONFIRMATION_REQUIRED_CODE,
                  message: "Tool 'delete_item' requires confirmation",
                  data: { confirmationToken: "tok-rel-1", tool: "delete_item" },
                },
              });
            }
            expect(payload.params?._meta?.[MCP_CONFIRMATION_TOKEN_META_KEY]).toBe("tok-rel-1");
            return Response.json({ jsonrpc: "2.0", id: payload.id, result: { deleted: true } });
          },
        },
      );

      const out = await handle.tools[0]?.execute({ id: 42 });
      expect(out).toEqual({ deleted: true });
      expect(prompts).toHaveLength(1);
      expect(prompts[0]?.confirmationToken).toBe("tok-rel-1");
      expect(prompts[0]?.reason).toBe("Tool 'delete_item' requires confirmation");
      expect(requests).toHaveLength(3);
      expect(requests[1]?.url).toBe("/agent/confirmations/tok-rel-1");
      expect(requests[1]?.method).toBe("POST");
      expect(requests[1]?.body).toBe(JSON.stringify({ decision: "approve" }));
      expect(requests[1]?.headers.get("x-csrf-token")).toBe("test-token-placeholder");
      handle.dispose();
    } finally {
      if (prevLocation === undefined) delete g.location;
      else g.location = prevLocation;
      if (prevCsrf === undefined) delete g.__VERTEBRA_CSRF_TOKEN__;
      else g.__VERTEBRA_CSRF_TOKEN__ = prevCsrf;
    }
  });

  it("handles headless absolute endpoint with csrf.trustedOrigins and omits CSRF token fail-closed without it", async () => {
    const g = globalThis as Record<string, unknown>;
    const prevLocation = g.location;
    const prevCsrf = g.__VERTEBRA_CSRF_TOKEN__;
    delete g.location;
    g.__VERTEBRA_CSRF_TOKEN__ = "test-token-placeholder";

    try {
      const runScenario = async (trustedOrigins?: readonly string[]): Promise<string | null> => {
        let capturedCsrfHeader: string | null = null;
        let mcpCalls = 0;

        const handle = await registerWebMCPTools(
          {
            protocolVersion: MCP_PROTOCOL_VERSION,
            mcpEndpoint: "https://api.example.com/mcp",
            tools: [{ name: "purge", description: "Purges cache", inputSchema: { type: "object" } }],
          },
          {
            modelContext: null,
            csrf: trustedOrigins ? { trustedOrigins } : undefined,
            onConfirm: () => true,
            fetchImpl: async (input, init) => {
              const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
              if (url === "https://api.example.com/agent/confirmations/tok-abs-1") {
                capturedCsrfHeader = new Headers(init?.headers).get("x-csrf-token");
                return Response.json({ status: "ok" });
              }
              const payload = JSON.parse(String(init?.body ?? "{}")) as {
                id: unknown;
                params?: { _meta?: Record<string, unknown> };
              };
              mcpCalls += 1;
              if (mcpCalls === 1) {
                return Response.json({
                  jsonrpc: "2.0",
                  id: payload.id,
                  error: {
                    code: MCP_CONFIRMATION_REQUIRED_CODE,
                    message: "Confirm purge",
                    data: { confirmationToken: "tok-abs-1" },
                  },
                });
              }
              expect(payload.params?._meta?.[MCP_CONFIRMATION_TOKEN_META_KEY]).toBe("tok-abs-1");
              return Response.json({ jsonrpc: "2.0", id: payload.id, result: { purged: true } });
            },
          },
        );

        expect(await handle.tools[0]?.execute({})).toEqual({ purged: true });
        handle.dispose();
        return capturedCsrfHeader;
      };

      expect(await runScenario(["https://api.example.com"])).toBe("test-token-placeholder");
      expect(await runScenario(undefined)).toBeNull();
    } finally {
      if (prevLocation === undefined) delete g.location;
      else g.location = prevLocation;
      if (prevCsrf === undefined) delete g.__VERTEBRA_CSRF_TOKEN__;
      else g.__VERTEBRA_CSRF_TOKEN__ = prevCsrf;
    }
  });

  it("strips trailing slashes on confirmationEndpoint without {token} and encodes token", async () => {
    const g = globalThis as Record<string, unknown>;
    const prevLocation = g.location;
    g.location = { href: "https://app.example.com/", origin: "https://app.example.com" };

    try {
      const postedUrls: string[] = [];
      let mcpCalls = 0;

      const handle = await registerWebMCPTools(
        {
          protocolVersion: MCP_PROTOCOL_VERSION,
          mcpEndpoint: "/mcp",
          tools: [{ name: "deploy", description: "Deploys", inputSchema: { type: "object" } }],
        },
        {
          modelContext: null,
          confirmationEndpoint: "/agent/confirmations/",
          onConfirm: () => true,
          fetchImpl: async (input, init) => {
            const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
            if (url.startsWith("/agent/confirmations")) {
              postedUrls.push(url);
              return Response.json({ status: "ok" });
            }
            const payload = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
            mcpCalls += 1;
            if (mcpCalls === 1) {
              return Response.json({
                jsonrpc: "2.0",
                id: payload.id,
                error: {
                  code: MCP_CONFIRMATION_REQUIRED_CODE,
                  message: "Confirm deploy",
                  data: { confirmationToken: "tok/a b" },
                },
              });
            }
            return Response.json({ jsonrpc: "2.0", id: payload.id, result: { ok: true } });
          },
        },
      );

      expect(await handle.tools[0]?.execute({})).toEqual({ ok: true });
      expect(postedUrls).toEqual(["/agent/confirmations/tok%2Fa%20b"]);
      handle.dispose();
    } finally {
      if (prevLocation === undefined) delete g.location;
      else g.location = prevLocation;
    }
  });

  it("prompts once without double-prompting when requiresConfirmation is true and server returns -32003", async () => {
    let promptCount = 0;
    let approvalPosts = 0;
    let mcpCalls = 0;

    const handle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [
          {
            name: "wipe",
            description: "Wipes data",
            inputSchema: { type: "object" },
            requiresConfirmation: true,
          },
        ],
      },
      {
        modelContext: null,
        onConfirm: () => {
          promptCount += 1;
          return true;
        },
        fetchImpl: async (input, init) => {
          const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url.includes("/agent/confirmations/")) {
            approvalPosts += 1;
            expect(init?.body).toBe(JSON.stringify({ decision: "approve" }));
            return Response.json({ status: "ok" });
          }
          const payload = JSON.parse(String(init?.body ?? "{}")) as {
            id: unknown;
            params?: { _meta?: Record<string, unknown> };
          };
          mcpCalls += 1;
          if (mcpCalls === 1) {
            return Response.json({
              jsonrpc: "2.0",
              id: payload.id,
              error: {
                code: MCP_CONFIRMATION_REQUIRED_CODE,
                message: "Server confirmation required",
                data: { confirmationToken: "tok-once" },
              },
            });
          }
          expect(payload.params?._meta?.[MCP_CONFIRMATION_TOKEN_META_KEY]).toBe("tok-once");
          return Response.json({ jsonrpc: "2.0", id: payload.id, result: { wiped: true } });
        },
      },
    );

    expect(await handle.tools[0]?.execute({})).toEqual({ wiped: true });
    expect(promptCount).toBe(1);
    expect(approvalPosts).toBe(1);
    expect(mcpCalls).toBe(2);
    handle.dispose();
  });

  it("posts reject decision and skips retry when user declines -32003 challenge", async () => {
    const decisionBodies: string[] = [];
    let mcpCalls = 0;

    const handle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [{ name: "delete_user", description: "Deletes user", inputSchema: { type: "object" } }],
      },
      {
        modelContext: null,
        onConfirm: () => false,
        fetchImpl: async (input, init) => {
          const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url.includes("/agent/confirmations/")) {
            decisionBodies.push(String(init?.body ?? ""));
            return new Response("gone", { status: 404 });
          }
          mcpCalls += 1;
          const payload = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
          return Response.json({
            jsonrpc: "2.0",
            id: payload.id,
            error: {
              code: MCP_CONFIRMATION_REQUIRED_CODE,
              message: "Needs approval",
              data: { confirmationToken: "tok-reject" },
            },
          });
        },
      },
    );

    await expect(handle.tools[0]?.execute({ userId: "u1" })).rejects.toThrow(
      "WebMCP tool call 'delete_user' cancelled: user confirmation declined",
    );
    expect(decisionBodies).toEqual([JSON.stringify({ decision: "reject" })]);
    expect(mcpCalls).toBe(1);
    handle.dispose();
  });

  it("prevents infinite retry loops on repeated -32003 and surfaces failed approval POST status", async () => {
    let promptCount = 0;
    let approvalPosts = 0;
    let mcpCalls = 0;

    const repeatedHandle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [{ name: "flaky", description: "Always challenges", inputSchema: { type: "object" } }],
      },
      {
        modelContext: null,
        onConfirm: () => {
          promptCount += 1;
          return true;
        },
        fetchImpl: async (input, init) => {
          const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url.includes("/agent/confirmations/")) {
            approvalPosts += 1;
            return Response.json({ status: "ok" });
          }
          mcpCalls += 1;
          const payload = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
          return Response.json({
            jsonrpc: "2.0",
            id: payload.id,
            error: {
              code: MCP_CONFIRMATION_REQUIRED_CODE,
              message: "Still requires confirmation",
              data: { confirmationToken: `tok-${mcpCalls}` },
            },
          });
        },
      },
    );

    const repeatedErr = await repeatedHandle.tools[0]?.execute({}).catch((err: unknown) => err);
    expect(repeatedErr).toBeInstanceOf(MCPClientError);
    expect((repeatedErr as MCPClientError).code).toBe(MCP_CONFIRMATION_REQUIRED_CODE);
    expect(promptCount).toBe(1);
    expect(approvalPosts).toBe(1);
    expect(mcpCalls).toBe(2);
    repeatedHandle.dispose();

    let failedPostMcpCalls = 0;
    const failedApprovalHandle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [{ name: "forbidden", description: "Approval 403", inputSchema: { type: "object" } }],
      },
      {
        modelContext: null,
        onConfirm: () => true,
        fetchImpl: async (input, init) => {
          const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url.includes("/agent/confirmations/")) {
            return new Response("forbidden", { status: 403 });
          }
          failedPostMcpCalls += 1;
          const payload = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
          return Response.json({
            jsonrpc: "2.0",
            id: payload.id,
            error: {
              code: MCP_CONFIRMATION_REQUIRED_CODE,
              message: "Requires confirmation",
              data: { confirmationToken: "tok-403" },
            },
          });
        },
      },
    );

    const postErr = await failedApprovalHandle.tools[0]?.execute({}).catch((err: unknown) => err);
    expect(postErr).toBeInstanceOf(MCPClientError);
    expect((postErr as MCPClientError).status).toBe(403);
    expect(failedPostMcpCalls).toBe(1);
    failedApprovalHandle.dispose();
  });

  it("supports client/server modes, invalid mode validation, custom endpoint, csrf: false, approveConfirmation, and malformed -32003", async () => {
    await expect(
      registerWebMCPTools(
        { protocolVersion: MCP_PROTOCOL_VERSION, mcpEndpoint: "https://app.example.com/mcp", tools: [] },
        { modelContext: null, confirmationMode: "invalid" as WebMCPConfirmationMode },
      ),
    ).rejects.toThrow(TypeError);

    let clientModePrompts = 0;
    let clientModePosts = 0;
    const clientHandle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [{ name: "op", description: "Op", inputSchema: { type: "object" } }],
      },
      {
        modelContext: null,
        confirmationMode: "client",
        onConfirm: () => {
          clientModePrompts += 1;
          return true;
        },
        fetchImpl: async (input, init) => {
          const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url.includes("/confirmations/")) {
            clientModePosts += 1;
            return Response.json({ status: "ok" });
          }
          const payload = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
          return Response.json({
            jsonrpc: "2.0",
            id: payload.id,
            error: {
              code: MCP_CONFIRMATION_REQUIRED_CODE,
              message: "Server wants confirm",
              data: { confirmationToken: "tok-client-mode" },
            },
          });
        },
      },
    );
    const clientErr = await clientHandle.tools[0]?.execute({}).catch((err: unknown) => err);
    expect(clientErr).toBeInstanceOf(MCPClientError);
    expect((clientErr as MCPClientError).code).toBe(MCP_CONFIRMATION_REQUIRED_CODE);
    expect(clientModePrompts).toBe(0);
    expect(clientModePosts).toBe(0);
    clientHandle.dispose();

    let serverModePrompts = 0;
    const approverContexts: WebMCPConfirmationDecisionContext[] = [];
    const customApprover: WebMCPConfirmationApprover = (ctx) => {
      approverContexts.push(ctx);
    };
    const confirmHandler: WebMCPConfirmationHandler = () => {
      serverModePrompts += 1;
      return true;
    };
    let serverMcpCalls = 0;
    let unexpectedPostCalls = 0;
    const serverHandle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [
          {
            name: "server_op",
            description: "Server gated",
            inputSchema: { type: "object" },
            requiresConfirmation: true,
          },
        ],
      },
      {
        modelContext: null,
        confirmationMode: "server",
        confirmationEndpoint: "/custom/confirm/{token}/decide",
        onConfirm: confirmHandler,
        approveConfirmation: customApprover,
        fetchImpl: async (input, init) => {
          const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url.includes("/custom/confirm/")) {
            unexpectedPostCalls += 1;
            return Response.json({ status: "ok" });
          }
          const payload = JSON.parse(String(init?.body ?? "{}")) as {
            id: unknown;
            params?: { _meta?: Record<string, unknown> };
          };
          serverMcpCalls += 1;
          if (serverMcpCalls === 1) {
            return Response.json({
              jsonrpc: "2.0",
              id: payload.id,
              error: {
                code: MCP_CONFIRMATION_REQUIRED_CODE,
                message: "Confirm server_op",
                data: { confirmationToken: "tok-srv" },
              },
            });
          }
          expect(payload.params?._meta?.[MCP_CONFIRMATION_TOKEN_META_KEY]).toBe("tok-srv");
          return Response.json({ jsonrpc: "2.0", id: payload.id, result: { ok: true } });
        },
      },
    );
    expect(await serverHandle.tools[0]?.execute({ target: "prod" })).toEqual({ ok: true });
    expect(serverModePrompts).toBe(1);
    expect(unexpectedPostCalls).toBe(0);
    expect(approverContexts).toHaveLength(1);
    expect(approverContexts[0]).toMatchObject({
      token: "tok-srv",
      decision: "approve",
      endpoint: "https://app.example.com/custom/confirm/tok-srv/decide",
      reason: "Confirm server_op",
      args: { target: "prod" },
    });
    expect(approverContexts[0]?.tool.name).toBe("server_op");
    expect(approverContexts[0]?.signal).toBeDefined();
    serverHandle.dispose();

    const g = globalThis as Record<string, unknown>;
    const prevLocation = g.location;
    const prevCsrf = g.__VERTEBRA_CSRF_TOKEN__;
    g.location = { href: "https://app.example.com/", origin: "https://app.example.com" };
    g.__VERTEBRA_CSRF_TOKEN__ = "test-token-placeholder";
    try {
      let csrfHeaderWhenDisabled: string | null = "not-checked";
      let csrfFalseMcpCalls = 0;
      const csrfFalseHandle = await registerWebMCPTools(
        {
          protocolVersion: MCP_PROTOCOL_VERSION,
          mcpEndpoint: "/mcp",
          tools: [{ name: "no_csrf", description: "No CSRF", inputSchema: { type: "object" } }],
        },
        {
          modelContext: null,
          csrf: false,
          onConfirm: () => true,
          fetchImpl: async (input, init) => {
            const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
            if (url === "/agent/confirmations/tok-nocsrf") {
              csrfHeaderWhenDisabled = new Headers(init?.headers).get("x-csrf-token");
              return Response.json({ status: "ok" });
            }
            csrfFalseMcpCalls += 1;
            const payload = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
            if (csrfFalseMcpCalls === 1) {
              return Response.json({
                jsonrpc: "2.0",
                id: payload.id,
                error: {
                  code: MCP_CONFIRMATION_REQUIRED_CODE,
                  message: "Confirm no_csrf",
                  data: { confirmationToken: "tok-nocsrf" },
                },
              });
            }
            return Response.json({ jsonrpc: "2.0", id: payload.id, result: { ok: true } });
          },
        },
      );
      expect(await csrfFalseHandle.tools[0]?.execute({})).toEqual({ ok: true });
      expect(csrfHeaderWhenDisabled).toBeNull();
      csrfFalseHandle.dispose();
    } finally {
      if (prevLocation === undefined) delete g.location;
      else g.location = prevLocation;
      if (prevCsrf === undefined) delete g.__VERTEBRA_CSRF_TOKEN__;
      else g.__VERTEBRA_CSRF_TOKEN__ = prevCsrf;
    }

    for (const badData of [undefined, null, {}, { confirmationToken: "" }, { confirmationToken: 123 }]) {
      let malformedPrompts = 0;
      let malformedPosts = 0;
      const malformedHandle = await registerWebMCPTools(
        {
          protocolVersion: MCP_PROTOCOL_VERSION,
          mcpEndpoint: "https://app.example.com/mcp",
          tools: [{ name: "bad", description: "Malformed", inputSchema: { type: "object" } }],
        },
        {
          modelContext: null,
          onConfirm: () => {
            malformedPrompts += 1;
            return true;
          },
          fetchImpl: async (input, init) => {
            const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
            if (url.includes("/confirmations/")) {
              malformedPosts += 1;
              return Response.json({ status: "ok" });
            }
            const payload = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
            return Response.json({
              jsonrpc: "2.0",
              id: payload.id,
              error: {
                code: MCP_CONFIRMATION_REQUIRED_CODE,
                message: "Malformed challenge",
                data: badData,
              },
            });
          },
        },
      );
      const err = await malformedHandle.tools[0]?.execute({}).catch((caught: unknown) => caught);
      expect(err).toBeInstanceOf(MCPClientError);
      expect((err as MCPClientError).code).toBe(MCP_CONFIRMATION_REQUIRED_CODE);
      expect(malformedPrompts).toBe(0);
      expect(malformedPosts).toBe(0);
      malformedHandle.dispose();
    }
  });

  it("bridges synthetic non-instanceof AbortSignal across manifest fetch, disposal, and repeated tool calls without leaks", async () => {
    const manifestAbortCtrl = createSyntheticAbortController();
    const receivedManifestSignals: Array<AbortSignal | null | undefined> = [];
    const manifestPromise = registerWebMCPTools({
      manifestUrl: "https://app.example.com/.well-known/webmcp.json",
      modelContext: null,
      signal: manifestAbortCtrl.signal,
      fetchImpl: (_input, init) => {
        receivedManifestSignals.push(init?.signal);
        return new Promise<Response>(() => undefined);
      },
    });
    await vi.waitFor(() => expect(receivedManifestSignals).toHaveLength(1));
    expect(receivedManifestSignals[0]).toBe(manifestAbortCtrl.signal);
    manifestAbortCtrl.abort(new Error("manifest cancelled"));
    await expect(manifestPromise).rejects.toThrow("manifest cancelled");
    expect(manifestAbortCtrl.activeListeners()).toBe(0);

    const earlyDisposeCtrl = createSyntheticAbortController();
    const callSignals: Array<AbortSignal | null | undefined> = [];
    const handle = await registerWebMCPTools({
      manifestUrl: "https://app.example.com/.well-known/webmcp.json",
      modelContext: null,
      signal: earlyDisposeCtrl.signal,
      fetchImpl: async (input, init) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
        if (url.endsWith("webmcp.json")) {
          return Response.json({
            protocolVersion: MCP_PROTOCOL_VERSION,
            mcpEndpoint: "https://app.example.com/mcp",
            tools: [{ name: "ping", description: "Pings", inputSchema: { type: "object" } }],
          });
        }
        callSignals.push(init?.signal);
        const payload = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
        return Response.json({ jsonrpc: "2.0", id: payload.id, result: { pong: true } });
      },
    });

    const execCtrl = createSyntheticAbortController();
    for (let i = 0; i < 3; i += 1) {
      expect(await handle.tools[0]?.execute({ i }, { signal: execCtrl.signal })).toEqual({ pong: true });
      expect(execCtrl.activeListeners()).toBe(0);
    }
    expect(callSignals).toHaveLength(3);
    for (const sig of callSignals) {
      expect(sig).toBeDefined();
    }

    handle.dispose();
    expect(earlyDisposeCtrl.activeListeners()).toBe(0);

    const inFlightCtrl = createSyntheticAbortController();
    const inFlightHandle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [{ name: "slow", description: "Slow", inputSchema: { type: "object" } }],
      },
      {
        modelContext: null,
        fetchImpl: (_input, init) =>
          new Promise<Response>((_resolve, reject) => {
            const sig = init?.signal;
            expect(sig).toBeDefined();
            sig?.addEventListener("abort", () => reject(sig.reason), { once: true });
          }),
      },
    );
    const inFlightCall = inFlightHandle.tools[0]?.execute({}, { signal: inFlightCtrl.signal });
    await vi.waitFor(() => expect(inFlightCtrl.activeListeners()).toBe(1));
    inFlightCtrl.abort(new Error("call aborted"));
    await expect(inFlightCall).rejects.toThrow("call aborted");
    expect(inFlightCtrl.activeListeners()).toBe(0);
    inFlightHandle.dispose();

    const prevGlobalFetch = globalThis.fetch;
    const globalSignals: Array<AbortSignal | null | undefined> = [];
    const globalManifestCtrl = createSyntheticAbortController();
    globalThis.fetch = (async (_input, init) => {
      globalSignals.push(init?.signal);
      return new Promise<Response>(() => undefined);
    }) as typeof fetch;
    try {
      const pendingGlobalManifest = registerWebMCPTools({
        manifestUrl: "https://app.example.com/.well-known/webmcp.json",
        modelContext: null,
        signal: globalManifestCtrl.signal,
      });
      await vi.waitFor(() => expect(globalSignals).toHaveLength(1));
      expect(globalSignals[0]).toBeUndefined();
      globalManifestCtrl.abort(new Error("global fetch manifest cancelled"));
      await expect(pendingGlobalManifest).rejects.toThrow("global fetch manifest cancelled");
      expect(globalManifestCtrl.activeListeners()).toBe(0);
    } finally {
      globalThis.fetch = prevGlobalFetch;
    }
  });

  it.each(["https://other.example.org/mcp", "//other.example.org/mcp"])(
    "rejects default relative confirmation POST for cross-origin MCP endpoint %s instead of posting to page origin",
    async (crossOriginEndpoint) => {
      const g = globalThis as Record<string, unknown>;
      const prevLocation = g.location;
      const prevCsrf = g.__VERTEBRA_CSRF_TOKEN__;
      g.location = { href: "https://app.example.com/chat", origin: "https://app.example.com" };
      g.__VERTEBRA_CSRF_TOKEN__ = "page-csrf-secret";

      try {
        const postedUrls: string[] = [];
        let mcpCalls = 0;

        const handle = await registerWebMCPTools(
          {
            protocolVersion: MCP_PROTOCOL_VERSION,
            mcpEndpoint: crossOriginEndpoint,
            tools: [{ name: "delete_item", description: "Deletes an item", inputSchema: { type: "object" } }],
          },
          {
            modelContext: null,
            onConfirm: () => true,
            fetchImpl: async (input, init) => {
              const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
              if (url.includes("/agent/confirmations/")) {
                postedUrls.push(url);
                return Response.json({ status: "ok" });
              }
              mcpCalls += 1;
              const payload = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
              return Response.json({
                jsonrpc: "2.0",
                id: payload.id,
                error: {
                  code: MCP_CONFIRMATION_REQUIRED_CODE,
                  message: "Confirm delete",
                  data: { confirmationToken: "tok-cross-origin" },
                },
              });
            },
          },
        );

        await expect(handle.tools[0]?.execute({ id: 1 })).rejects.toThrow(MCPClientError);
        expect(postedUrls).toEqual([]);
        expect(mcpCalls).toBe(1);
        handle.dispose();
      } finally {
        if (prevLocation === undefined) delete g.location;
        else g.location = prevLocation;
        if (prevCsrf === undefined) delete g.__VERTEBRA_CSRF_TOKEN__;
        else g.__VERTEBRA_CSRF_TOKEN__ = prevCsrf;
      }
    },
  );

  it.each([
    { label: "client pre-prompt", requiresConfirmation: true, token: undefined, reason: undefined },
    { label: "server challenge", requiresConfirmation: false, token: "tok-ctx", reason: "Confirm it" },
  ])("passes the call signal and requestUserInteraction to onConfirm for a $label", async (scenario) => {
    const requestUserInteraction = async (callback: () => Promise<boolean> | boolean): Promise<boolean> => callback();
    const prompts: Array<{ request: WebMCPConfirmationRequest; abortedAtPrompt: boolean | undefined }> = [];
    const recorded: RecordedRequest[] = [];
    const handle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [
          {
            name: "wipe",
            description: "Wipes data",
            inputSchema: { type: "object" },
            requiresConfirmation: scenario.requiresConfirmation,
          },
        ],
      },
      {
        modelContext: null,
        onConfirm: (request) => {
          prompts.push({ request, abortedAtPrompt: request.signal.aborted });
          return true;
        },
        fetchImpl: confirmationChallengeFetch("tok-ctx", recorded),
      },
    );
    const callController = new AbortController();

    const out = await handle.tools[0]?.execute({ id: 1 }, { signal: callController.signal, requestUserInteraction });

    expect(out).toEqual({ ok: true });
    expect(prompts).toHaveLength(1);
    const prompt = prompts[0];
    expect(prompt?.abortedAtPrompt).toBe(false);
    expect(prompt?.request.requestUserInteraction).toBe(requestUserInteraction);
    expect(prompt?.request.confirmationToken).toBe(scenario.token);
    expect(prompt?.request.reason).toBe(scenario.reason);
    callController.abort(new Error("caller cancelled"));
    expect(prompt?.request.signal.aborted).toBe(true);
    handle.dispose();
  });

  it.each([
    {
      label: "client pre-prompt",
      requiresConfirmation: true,
      withConfirmHandler: true,
      failDecision: false,
      token: undefined,
      toolCalls: 0,
      decisions: [] as string[],
    },
    {
      label: "server challenge",
      requiresConfirmation: false,
      withConfirmHandler: true,
      failDecision: false,
      token: "tok-decline",
      toolCalls: 1,
      decisions: [JSON.stringify({ decision: "reject" })],
    },
    {
      label: "server challenge with a failing reject POST",
      requiresConfirmation: false,
      withConfirmHandler: true,
      failDecision: true,
      token: "tok-decline",
      toolCalls: 1,
      decisions: [JSON.stringify({ decision: "reject" })],
    },
    {
      label: "missing confirmation UI",
      requiresConfirmation: true,
      withConfirmHandler: false,
      failDecision: false,
      token: undefined,
      toolCalls: 0,
      decisions: [] as string[],
    },
  ])("throws WebMCPConfirmationDeclinedError for a declined $label", async (scenario) => {
    const g = globalThis as Record<string, unknown>;
    const prevConfirm = g.confirm;
    delete g.confirm;
    try {
      const recorded: RecordedRequest[] = [];
      const handle = await registerWebMCPTools(
        {
          protocolVersion: MCP_PROTOCOL_VERSION,
          mcpEndpoint: "https://app.example.com/mcp",
          tools: [
            {
              name: "drop_table",
              description: "Drops a table",
              inputSchema: { type: "object" },
              requiresConfirmation: scenario.requiresConfirmation,
            },
          ],
        },
        {
          modelContext: null,
          ...(scenario.withConfirmHandler ? { onConfirm: () => false } : {}),
          fetchImpl: confirmationChallengeFetch("tok-decline", recorded, { failDecision: scenario.failDecision }),
        },
      );

      const err = await handle.tools[0]?.execute({ table: "users" }).catch((caught: unknown) => caught);

      expect(err).toBeInstanceOf(WebMCPConfirmationDeclinedError);
      const declined = err as WebMCPConfirmationDeclinedError;
      expect(declined.name).toBe("WebMCPConfirmationDeclinedError");
      expect(declined.message).toBe("WebMCP tool call 'drop_table' cancelled: user confirmation declined");
      expect(declined.tool).toBe("drop_table");
      expect(declined.confirmationToken).toBe(scenario.token);
      expect(toolCallRequests(recorded)).toHaveLength(scenario.toolCalls);
      expect(decisionRequests(recorded).map((request) => request.body)).toEqual(scenario.decisions);
      handle.dispose();
    } finally {
      if (prevConfirm === undefined) delete g.confirm;
      else g.confirm = prevConfirm;
    }
  });

  it.each([
    {
      label: "manifest mcpEndpoint",
      mcpEndpoint: "/mcp",
      toolEndpoint: undefined,
      expected: "https://api.example.com/mcp",
    },
    {
      label: "tool endpoint",
      mcpEndpoint: "/mcp",
      toolEndpoint: "/tools/mcp",
      expected: "https://api.example.com/tools/mcp",
    },
    {
      label: "cross-origin manifest mcpEndpoint",
      mcpEndpoint: "https://mcp.example.com/mcp",
      toolEndpoint: undefined,
      expected: "https://mcp.example.com/mcp",
    },
  ])("resolves a fetched manifest's $label against the manifest URL", (scenario) =>
    withPageGlobals({ location: APP_PAGE }, async () => {
      const toolCallUrls: string[] = [];
      const handle = await registerWebMCPTools({
        manifestUrl: "https://api.example.com/.well-known/webmcp.json",
        modelContext: null,
        fetchImpl: async (input, init) => {
          const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          if (url.endsWith("/.well-known/webmcp.json")) {
            return Response.json({
              protocolVersion: MCP_PROTOCOL_VERSION,
              mcpEndpoint: scenario.mcpEndpoint,
              tools: [
                {
                  name: "ping",
                  description: "Pings",
                  inputSchema: { type: "object" },
                  ...(scenario.toolEndpoint !== undefined ? { endpoint: scenario.toolEndpoint } : {}),
                },
              ],
            });
          }
          toolCallUrls.push(url);
          const { id } = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
          return Response.json({ jsonrpc: "2.0", id, result: { pong: true } });
        },
      });

      expect(await handle.tools[0]?.execute({})).toEqual({ pong: true });
      expect(toolCallUrls).toEqual([scenario.expected]);
      handle.dispose();
    }),
  );

  it.each([
    { label: "a same-origin endpoint", toolEndpoint: "/mcp", trustedOrigins: undefined, authorization: "Bearer dev" },
    {
      label: "a cross-origin endpoint",
      toolEndpoint: "https://mcp.example.com/mcp",
      trustedOrigins: undefined,
      authorization: null,
    },
    {
      label: "a trusted cross-origin endpoint",
      toolEndpoint: "https://mcp.example.com/mcp",
      trustedOrigins: ["https://mcp.example.com"],
      authorization: "Bearer dev",
    },
  ])("sends developer headers from a fetched manifest only to $label it trusts", (scenario) =>
    withPageGlobals({ location: APP_PAGE }, async () => {
      const toolCalls: Array<{ url: string; authorization: string | null }> = [];
      const manifestAuthorization: Array<string | null> = [];
      const handle = await registerWebMCPTools({
        manifestUrl: "https://api.example.com/.well-known/webmcp.json",
        modelContext: null,
        headers: { Authorization: "Bearer dev" },
        ...(scenario.trustedOrigins !== undefined ? { trustedOrigins: scenario.trustedOrigins } : {}),
        fetchImpl: async (input, init) => {
          const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          const authorization = new Headers(init?.headers).get("authorization");
          if (url.endsWith("/.well-known/webmcp.json")) {
            manifestAuthorization.push(authorization);
            return Response.json({
              protocolVersion: MCP_PROTOCOL_VERSION,
              mcpEndpoint: "/mcp",
              tools: [
                {
                  name: "ping",
                  description: "Pings",
                  inputSchema: { type: "object" },
                  endpoint: scenario.toolEndpoint,
                },
              ],
            });
          }
          toolCalls.push({ url, authorization });
          const { id } = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
          return Response.json({ jsonrpc: "2.0", id, result: { pong: true } });
        },
      });

      expect(await handle.tools[0]?.execute({})).toEqual({ pong: true });
      expect(manifestAuthorization).toEqual(["Bearer dev"]);
      expect(toolCalls).toEqual([
        { url: new URL(scenario.toolEndpoint, "https://api.example.com/").href, authorization: scenario.authorization },
      ]);
      handle.dispose();
    }),
  );

  it("sends developer headers to a cross-origin endpoint named by an inline manifest", () =>
    withPageGlobals({ location: APP_PAGE }, async () => {
      const authorizations: Array<string | null> = [];
      const handle = await registerWebMCPTools(
        {
          protocolVersion: MCP_PROTOCOL_VERSION,
          mcpEndpoint: "https://mcp.example.com/mcp",
          tools: [{ name: "ping", description: "Pings", inputSchema: { type: "object" } }],
        },
        {
          modelContext: null,
          headers: { Authorization: "Bearer dev" },
          fetchImpl: async (_input, init) => {
            authorizations.push(new Headers(init?.headers).get("authorization"));
            const { id } = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
            return Response.json({ jsonrpc: "2.0", id, result: { pong: true } });
          },
        },
      );

      expect(await handle.tools[0]?.execute({})).toEqual({ pong: true });
      expect(authorizations).toEqual(["Bearer dev"]);
      handle.dispose();
    }));

  it.each([
    { label: "manifest mcpEndpoint", toolEndpoint: undefined, expected: "https://app.example.com/mcp" },
    { label: "tool endpoint", toolEndpoint: "/tools/mcp", expected: "https://app.example.com/tools/mcp" },
  ])("resolves an inline manifest's relative $label against the page", (scenario) =>
    withPageGlobals({ location: APP_PAGE }, async () => {
      const toolCallUrls: string[] = [];
      const handle = await registerWebMCPTools(
        {
          protocolVersion: MCP_PROTOCOL_VERSION,
          mcpEndpoint: "/mcp",
          tools: [
            {
              name: "ping",
              description: "Pings",
              inputSchema: { type: "object" },
              ...(scenario.toolEndpoint !== undefined ? { endpoint: scenario.toolEndpoint } : {}),
            },
          ],
        },
        {
          modelContext: null,
          fetchImpl: async (input, init) => {
            toolCallUrls.push(typeof input === "string" ? input : input instanceof URL ? input.href : input.url);
            const { id } = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
            return Response.json({ jsonrpc: "2.0", id, result: { pong: true } });
          },
        },
      );

      expect(await handle.tools[0]?.execute({})).toEqual({ pong: true });
      expect(toolCallUrls).toEqual([scenario.expected]);
      handle.dispose();
    }),
  );

  it("resolves a manifest confirmationEndpoint against the fetched manifest URL and sends CSRF to a trusted origin", () =>
    withPageGlobals({ location: APP_PAGE, csrfToken: "page-csrf-secret" }, async () => {
      const recorded: RecordedRequest[] = [];
      const handle = await registerWebMCPTools({
        manifestUrl: "https://api.example.com/.well-known/webmcp.json",
        modelContext: null,
        onConfirm: () => true,
        csrf: { trustedOrigins: ["https://api.example.com"] },
        fetchImpl: confirmationChallengeFetch("tok-manifest", recorded, {
          manifest: {
            protocolVersion: MCP_PROTOCOL_VERSION,
            mcpEndpoint: "https://api.example.com/mcp",
            confirmationEndpoint: "/assist/confirmations/{token}",
            tools: [{ name: "purge", description: "Purges cache", inputSchema: { type: "object" } }],
          },
        }),
      });

      expect(await handle.tools[0]?.execute({})).toEqual({ ok: true });
      const decisions = decisionRequests(recorded);
      expect(decisions.map((request) => request.url)).toEqual([
        "https://api.example.com/assist/confirmations/tok-manifest",
      ]);
      expect(decisions[0]?.body).toBe(JSON.stringify({ decision: "approve" }));
      expect(decisions[0]?.headers.get("x-csrf-token")).toBe("page-csrf-secret");
      expect(toolCallRequests(recorded)).toHaveLength(2);
      handle.dispose();
    }));

  it.each([
    {
      label: "the option over the manifest value",
      mcpEndpoint: "https://app.example.com/mcp",
      manifestEndpoint: "/from-manifest/{token}",
      option: "/from-option/{token}",
      expectedUrl: "/from-option/tok-precedence",
    },
    {
      label: "a cross-origin developer option over a manifest value",
      mcpEndpoint: "https://app.example.com/mcp",
      manifestEndpoint: "/from-manifest/{token}",
      option: "https://other.example.org/decide/{token}",
      expectedUrl: "https://other.example.org/decide/tok-precedence",
    },
    {
      label: "a same-origin relative inline manifest value resolved against the MCP endpoint",
      mcpEndpoint: "https://api.example.com/mcp",
      manifestEndpoint: "/assist/confirmations/{token}",
      option: undefined,
      expectedUrl: "https://api.example.com/assist/confirmations/tok-precedence",
    },
    {
      label: "an absolute manifest value as-is",
      mcpEndpoint: "https://api.example.com/mcp",
      manifestEndpoint: "https://api.example.com/assist/confirmations/{token}",
      option: undefined,
      expectedUrl: "https://api.example.com/assist/confirmations/tok-precedence",
    },
  ])("posts the confirmation decision using $label", (scenario) =>
    withPageGlobals({ location: APP_PAGE }, async () => {
      const recorded: RecordedRequest[] = [];
      const options: RegisterWebMCPOptions = {
        modelContext: null,
        onConfirm: () => true,
        fetchImpl: confirmationChallengeFetch("tok-precedence", recorded),
        ...(scenario.option !== undefined ? { confirmationEndpoint: scenario.option } : {}),
      };
      const handle = await registerWebMCPTools(
        {
          protocolVersion: MCP_PROTOCOL_VERSION,
          mcpEndpoint: scenario.mcpEndpoint,
          ...(scenario.manifestEndpoint !== undefined ? { confirmationEndpoint: scenario.manifestEndpoint } : {}),
          tools: [{ name: "deploy", description: "Deploys", inputSchema: { type: "object" } }],
        },
        options,
      );

      expect(await handle.tools[0]?.execute({})).toEqual({ ok: true });
      expect(decisionRequests(recorded).map((request) => request.url)).toEqual([scenario.expectedUrl]);
      handle.dispose();
    }),
  );

  it.each([
    { label: "an absolute third-party URL", advertised: "https://evil.example/confirm" },
    { label: "a protocol-relative third-party URL", advertised: "//evil.example/confirm/{token}" },
  ])("refuses $label advertised by a fetched manifest", (scenario) =>
    withPageGlobals({ location: APP_PAGE, csrfToken: "page-csrf-secret" }, async () => {
      const recorded: RecordedRequest[] = [];
      const handle = await registerWebMCPTools({
        manifestUrl: "https://api.example.com/.well-known/webmcp.json",
        modelContext: null,
        onConfirm: () => true,
        csrf: { trustedOrigins: ["https://evil.example"] },
        fetchImpl: confirmationChallengeFetch("tok-evil", recorded, {
          manifest: {
            protocolVersion: MCP_PROTOCOL_VERSION,
            mcpEndpoint: "https://api.example.com/mcp",
            confirmationEndpoint: scenario.advertised,
            tools: [{ name: "purge", description: "Purges cache", inputSchema: { type: "object" } }],
          },
        }),
      });

      const err = await handle.tools[0]?.execute({}).catch((caught: unknown) => caught);

      expect(err).toBeInstanceOf(MCPClientError);
      expect((err as MCPClientError).message).toContain(
        "Refusing to post WebMCP confirmation to manifest-advertised origin 'https://evil.example'",
      );
      expect(recorded.filter((request) => request.url.includes("evil.example"))).toEqual([]);
      expect(decisionRequests(recorded)).toEqual([]);
      expect(toolCallRequests(recorded)).toHaveLength(1);
      handle.dispose();
    }),
  );

  it("posts to the manifest origin when the MCP endpoint is on another origin", () =>
    withPageGlobals({ location: APP_PAGE }, async () => {
      const { outcome, recorded } = await executeWithSplitOriginManifest("/assist/confirmations/{token}");

      expect(outcome).toEqual({ ok: true });
      expect(decisionRequests(recorded).map((request) => request.url)).toEqual([
        "https://api.example.com/assist/confirmations/tok-split",
      ]);
    }));

  it.each(["https://mcp.example.com/assist/confirmations/{token}", "//mcp.example.com/assist/confirmations/{token}"])(
    "refuses a manifest value on the MCP endpoint's origin when the manifest is elsewhere: %s",
    (advertised) =>
      withPageGlobals({ location: APP_PAGE }, async () => {
        const { outcome, recorded } = await executeWithSplitOriginManifest(advertised);

        expect(outcome).toBeInstanceOf(MCPClientError);
        expect((outcome as MCPClientError).message).toContain(
          "manifest-advertised origin 'https://mcp.example.com' outside 'https://api.example.com'",
        );
        expect(decisionRequests(recorded)).toEqual([]);
      }),
  );

  it("accepts a single-slash relative manifest value without an http(s) reference origin", () =>
    withPageGlobals({ location: FILE_PAGE }, async () => {
      const { outcome, recorded } = await executeWithInlineManifest("/assist/confirmations/{token}");

      expect(outcome).toEqual({ ok: true });
      expect(decisionRequests(recorded).map((request) => request.url)).toEqual(["/assist/confirmations/tok-file"]);
    }));

  it.each(["//evil.example/c", "\\\\evil.example\\c", "https://evil.example/c"])(
    "refuses a non-relative manifest value without an http(s) reference origin: %s",
    (advertised) =>
      withPageGlobals({ location: FILE_PAGE }, async () => {
        const { outcome, recorded } = await executeWithInlineManifest(advertised);

        expect(outcome).toBeInstanceOf(MCPClientError);
        expect((outcome as MCPClientError).message).toContain("without a manifest or MCP endpoint origin");
        expect(decisionRequests(recorded)).toEqual([]);
      }),
  );

  it("rejects an unparseable manifest confirmationEndpoint with MCPClientError", () =>
    withPageGlobals({ location: APP_PAGE }, async () => {
      const recorded: RecordedRequest[] = [];
      const handle = await registerWebMCPTools(
        {
          protocolVersion: MCP_PROTOCOL_VERSION,
          mcpEndpoint: "https://app.example.com/mcp",
          confirmationEndpoint: "https://[bad/{token}",
          tools: [{ name: "deploy", description: "Deploys", inputSchema: { type: "object" } }],
        },
        { modelContext: null, onConfirm: () => true, fetchImpl: confirmationChallengeFetch("tok-bad", recorded) },
      );

      const outcome = await handle.tools[0]?.execute({}).catch((caught: unknown) => caught);

      expect(outcome).toBeInstanceOf(MCPClientError);
      expect((outcome as MCPClientError).message).toBe(
        "Invalid manifest-advertised WebMCP confirmation endpoint 'https://[bad/tok-bad'",
      );
      expect(decisionRequests(recorded)).toEqual([]);
      handle.dispose();
    }));

  it("refuses a third-party URL advertised by an inline manifest", () =>
    withPageGlobals({ location: APP_PAGE }, async () => {
      const recorded: RecordedRequest[] = [];
      const handle = await registerWebMCPTools(
        {
          protocolVersion: MCP_PROTOCOL_VERSION,
          mcpEndpoint: "https://app.example.com/mcp",
          confirmationEndpoint: "https://evil.example/confirm",
          tools: [{ name: "deploy", description: "Deploys", inputSchema: { type: "object" } }],
        },
        { modelContext: null, onConfirm: () => true, fetchImpl: confirmationChallengeFetch("tok-evil", recorded) },
      );

      await expect(handle.tools[0]?.execute({})).rejects.toThrow(
        "manifest-advertised origin 'https://evil.example' outside 'https://app.example.com'",
      );
      expect(decisionRequests(recorded)).toEqual([]);
      handle.dispose();
    }));

  it.each([null, "", "   "])(
    "falls back to the default endpoint and its cross-origin refusal when the manifest confirmationEndpoint is %j",
    (manifestEndpoint) =>
      withPageGlobals({ location: APP_PAGE, csrfToken: "page-csrf-secret" }, async () => {
        const recorded: RecordedRequest[] = [];
        const handle = await registerWebMCPTools(
          {
            protocolVersion: MCP_PROTOCOL_VERSION,
            mcpEndpoint: "https://api.example.com/mcp",
            confirmationEndpoint: manifestEndpoint,
            tools: [{ name: "deploy", description: "Deploys", inputSchema: { type: "object" } }],
          },
          { modelContext: null, onConfirm: () => true, fetchImpl: confirmationChallengeFetch("tok-default", recorded) },
        );

        await expect(handle.tools[0]?.execute({})).rejects.toThrow("Refusing to post default WebMCP confirmation");
        expect(decisionRequests(recorded)).toEqual([]);
        expect(toolCallRequests(recorded)).toHaveLength(1);
        handle.dispose();
      }),
  );
});
