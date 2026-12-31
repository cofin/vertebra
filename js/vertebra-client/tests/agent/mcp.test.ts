import { describe, expect, it, vi } from "vitest";
import {
  encodeMcpHeaderValue,
  MCP_PROTOCOL_VERSION,
  MCPClient,
  MCPClientError,
  parseMcpJsonRpcResponse,
} from "../../src/agent/index";
import { extractJsonRpcErrorObject } from "../../src/agent/json";
import { MCP_CONFIRMATION_REQUIRED_CODE, MCP_CONFIRMATION_TOKEN_META_KEY } from "../../src/agent/mcp_protocol";
import {
  type WebMCPConfirmationApprover,
  type WebMCPConfirmationDecisionContext,
  WebMCPConfirmationDeclinedError,
  type WebMCPConfirmationHandler,
  type WebMCPConfirmationMode,
  type WebMCPConfirmationRequest,
} from "../../src/index";
import { abortableDelay } from "../../src/internal/abort";
import {
  type BrowserModelContextTool,
  type RegisterWebMCPOptions,
  registerWebMCPTools,
  type WebMCPManifest,
} from "../../src/webmcp";
import { createSyntheticAbortController } from "../helpers";
import {
  decisionRequests,
  eventStreamResponse,
  mockFetchSequence,
  type RecordedRequest,
  rpcErr,
  rpcOk,
  toolCallRequests,
  utf8,
} from "./helpers";

function deferred<T>(): {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (reason?: unknown) => void;
} {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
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
      if (options.failDecision === true) throw new TypeError("decision endpoint unreachable");
      return Response.json({ status: "ok" });
    }
    toolCalls += 1;
    if (toolCalls === 1) {
      return rpcErr(payload.id, MCP_CONFIRMATION_REQUIRED_CODE, "Confirm it", { confirmationToken: token });
    }
    return rpcOk(payload.id, { ok: true });
  };
}

async function withPageGlobals<T>(
  globals: {
    readonly location?: { href: string; origin: string };
    readonly csrfToken?: string;
    readonly confirm?: () => boolean;
  },
  run: () => Promise<T>,
): Promise<T> {
  const g = globalThis as Record<string, unknown>;
  const prev = { location: g.location, csrf: g.__VERTEBRA_CSRF_TOKEN__, confirm: g.confirm };
  if ("location" in globals) {
    if (globals.location === undefined) delete g.location;
    else g.location = globals.location;
  }
  if ("csrfToken" in globals) {
    if (globals.csrfToken === undefined) delete g.__VERTEBRA_CSRF_TOKEN__;
    else g.__VERTEBRA_CSRF_TOKEN__ = globals.csrfToken;
  }
  if ("confirm" in globals) {
    if (globals.confirm === undefined) delete g.confirm;
    else g.confirm = globals.confirm;
  }
  try {
    return await run();
  } finally {
    for (const [key, val] of [
      ["location", prev.location],
      ["__VERTEBRA_CSRF_TOKEN__", prev.csrf],
      ["confirm", prev.confirm],
    ] as const) {
      if (val === undefined) delete g[key];
      else g[key] = val;
    }
  }
}

const APP_PAGE = { href: "https://app.example.com/chat", origin: "https://app.example.com" };
const FILE_PAGE = { href: "file:///app/index.html", origin: "null" };

function toolManifest(
  name: string,
  extra: Partial<WebMCPManifest["tools"][number]> = {},
  manifestExtra: Partial<WebMCPManifest> = {},
): WebMCPManifest {
  return {
    protocolVersion: MCP_PROTOCOL_VERSION,
    mcpEndpoint: "https://app.example.com/mcp",
    ...manifestExtra,
    tools: [{ name, description: `Tool ${name}`, inputSchema: { type: "object" }, ...extra }],
  };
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

describe("MCPClient core protocol", () => {
  it("encodes MCP headers for ASCII, non-ASCII, CRLF, and base64-prefixed values", () => {
    expect(encodeMcpHeaderValue("read_file")).toBe("read_file");
    expect(encodeMcpHeaderValue("tools/execute_query")).toBe("tools/execute_query");
    for (const raw of ["résumé_task", "bad\r\nInjected: 1", "=?base64?already?="]) {
      const encoded = encodeMcpHeaderValue(raw);
      expect(encoded).not.toBe(raw);
      expect(encoded.startsWith("=?base64?")).toBe(true);
      expect(encoded.endsWith("?=")).toBe(true);
      expect(encoded.includes("\r") || encoded.includes("\n")).toBe(false);
    }
  });

  it("sets protocol version, accept, _meta, and parses SSE JSON-RPC responses", async () => {
    let capturedReq: Request | null = null;
    let capturedBody: { id?: unknown; params?: { _meta?: Record<string, unknown> } } | null = null;

    const client = new MCPClient({
      baseUrl: "https://agent.example.com",
      transport: async (req) => {
        capturedReq = req;
        capturedBody = await req.clone().json();
        return new Response(
          `event: message\ndata: {"jsonrpc":"2.0","id":${JSON.stringify(capturedBody?.id)},"result":{"resultType":"complete","content":[{"type":"text","text":"SSE tool output"}]}}\n\n`,
          { status: 200, headers: { "content-type": "text/event-stream", "Mcp-Session-Id": "sess_server_999" } },
        );
      },
    });

    const result = await client.callTool<{ content: Array<{ text: string }> }>("lookup_order", { orderId: 45001 });
    expect(result.content[0]?.text).toBe("SSE tool output");
    const req = capturedReq as Request | null;
    expect(req?.headers.get("accept")).toBe("application/json, text/event-stream");
    expect(req?.headers.get("MCP-Protocol-Version")).toBe(MCP_PROTOCOL_VERSION);
    expect(req?.headers.get("Mcp-Method")).toBe("tools/call");
    expect(req?.headers.get("Mcp-Name")).toBe("lookup_order");
    expect(req?.headers.get("Mcp-Session-Id")).toBeNull();
    expect(req?.headers.get("traceparent")).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/i);
    const meta = (capturedBody as { params?: { _meta?: Record<string, unknown> } } | null)?.params?._meta ?? {};
    expect(meta["io.modelcontextprotocol/protocolVersion"]).toBe(MCP_PROTOCOL_VERSION);
    expect(meta["io.modelcontextprotocol/clientCapabilities"]).toEqual({});
    expect(client.getSessionId()).toBeUndefined();
  });

  it("drives MRTR with request-local opaque state and mirrored parameters", async () => {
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
        if (ids.size === 1) {
          return rpcOk(body.id, {
            resultType: "input_required",
            requestState: "opaque/=",
            inputRequests: { root: { method: "roots/list" } },
          });
        }
        expect(body.params.requestState).toBe("opaque/=");
        expect(body.params.inputResponses).toEqual({ root: { roots: [{ uri: "file:///root" }] } });
        return rpcOk(body.id, { resultType: "complete", content: [] });
      },
    });
    expect(
      await client.callTool(
        "lookup",
        { query: " padded " },
        { inputSchema: { properties: { query: { type: "string", "x-mcp-header": "Query" } } } },
      ),
    ).toEqual({ resultType: "complete", content: [] });
    expect(ids.size).toBe(2);
  });

  it("rejects excluded tools until their header annotation is repaired", async () => {
    let schemaType = "array";
    const called: string[] = [];
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      transport: async (req) => {
        const frame = await req.json();
        if (frame.method === "tools/list") {
          return rpcOk(frame.id, {
            tools: [
              { name: "lookup", inputSchema: { properties: { query: { type: schemaType, "x-mcp-header": "Query" } } } },
            ],
          });
        }
        called.push(frame.params.name);
        return rpcOk(frame.id, { content: [] });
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

  it.each(["session", "auto"] as const)("initializes and terminates a session in %s mode", async (mode) => {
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
        if (body.method === "server/discover") return new Response("Missing session", { status: 400 });
        if (body.method === "initialize") {
          expect(body.params.protocolVersion).toBe("2025-11-25");
          expect(body.params._meta).toBeUndefined();
          return rpcOk(body.id, { protocolVersion: "2025-06-18" }, { headers: { "Mcp-Session-Id": "session" } });
        }
        expect(req.headers.get("mcp-session-id")).toBe("session");
        expect(req.headers.get("mcp-protocol-version")).toBe("2025-06-18");
        if (body.method === "notifications/initialized") {
          expect(body.id).toBeUndefined();
          return new Response(null, { status: 202 });
        }
        return rpcOk(body.id, { tools: [] });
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

  it("rejects an unknown mode", () => {
    expect(() => new MCPClient({ baseUrl: "https://mcp.example", mode: "sessionless" as never })).toThrow(
      new TypeError("Unknown MCP client mode"),
    );
  });

  it("polls flat Tasks results and sends input once across eventual acknowledgements", async () => {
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
          if (methods.filter((m) => m === "tasks/get").length === 3) result.status = "completed";
          else Object.assign(result, { status: "input_required", inputRequests: { roots: { method: "roots/list" } } });
        }
        if (body.method === "tasks/update") {
          expect(body.params.inputResponses).toEqual({ roots: { roots: [{ uri: "file:///root" }] } });
        }
        return rpcOk(body.id, result);
      },
    });
    const task = await client.callTool<{ taskId: string }>("start");
    expect(
      await client.pollTask(task.taskId, {
        onTask: (value) => {
          statuses.push(value.status);
        },
      }),
    ).toMatchObject({ status: "completed" });
    expect(await client.cancelTask(task.taskId)).toEqual({ resultType: "complete" });
    expect(methods).toEqual(["tools/call", "tasks/get", "tasks/update", "tasks/get", "tasks/get", "tasks/cancel"]);
    expect(statuses).toEqual(["input_required", "input_required", "completed"]);
  });

  it("aborts active SSE response without starting another request", async () => {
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
              controller.enqueue(utf8('data: {"jsonrpc":"2.0","method":"notifications/progress"}\n\n'));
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

  it("drops reserved configured headers and stamps a fresh trace span on every request", async () => {
    const requests: Request[] = [];
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      headers: { "Mcp-Method": "x", "Mcp-Param-Q": "spoofed", "Mcp-Session-Id": "spoofed", "X-App": "1" },
      transport: async (req) => {
        requests.push(req);
        const { id } = await req.clone().json();
        return rpcOk(id, { tools: [] });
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

  it("walks a tool schema once per object and rejects invalid schemas on every call", async () => {
    const sent: Array<string | null> = [];
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      transport: async (req) => {
        sent.push(req.headers.get("mcp-param-q"));
        const { id } = await req.json();
        return rpcOk(id, { content: [] });
      },
    });
    const first = countedHeaderSchema();
    for (let call = 0; call < 3; call++) await client.callTool("lookup", { q: "v" }, { inputSchema: first.schema });
    expect(first.walks()).toBe(1);

    const second = countedHeaderSchema();
    await client.callTool("lookup", { q: "v" }, { inputSchema: second.schema });
    expect(second.walks()).toBe(1);
    expect(sent).toEqual(["v", "v", "v", "v"]);

    const invalidSchema = { type: "object", properties: { q: { type: "array", "x-mcp-header": "Q" } } };
    for (let call = 0; call < 2; call++) {
      await expect(client.callTool("lookup", { q: ["v"] }, { inputSchema: invalidSchema })).rejects.toBeInstanceOf(
        MCPClientError,
      );
    }
    expect(sent).toHaveLength(4);
  });
});

describe("MCPClient negotiation isolation and lifecycle (t13)", () => {
  it("isolates shared negotiation from first and later caller aborts and sends only surviving RPCs", async () => {
    const methods: string[] = [];
    const initGate = deferred<Response>();
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      mode: "session",
      transport: async (req) => {
        const body = (await req.json()) as { id?: unknown; method: string };
        methods.push(body.method);
        if (body.method === "initialize") {
          const res = await initGate.promise;
          return rpcOk(body.id, await res.clone().json(), { headers: { "Mcp-Session-Id": "sess-1" } });
        }
        if (body.method === "notifications/initialized") return new Response(null, { status: 202 });
        return rpcOk(body.id, { tools: [] });
      },
    });

    const preAborted = new AbortController();
    preAborted.abort(new Error("already cancelled"));
    await expect(client.callTool("never", {}, { signal: preAborted.signal })).rejects.toThrow("already cancelled");
    expect(methods).toEqual([]);

    const first = new AbortController();
    const second = new AbortController();
    const third = new AbortController();

    const p1 = client.callTool("one", {}, { signal: first.signal });
    const p2 = client.callTool("two", {}, { signal: second.signal });
    const p3 = client.listTools(undefined, { signal: third.signal });

    await vi.waitFor(() => expect(methods).toEqual(["initialize"]));
    first.abort(new Error("first left"));
    await expect(p1).rejects.toThrow("first left");

    second.abort(new Error("second left"));
    await expect(p2).rejects.toThrow("second left");

    initGate.resolve(Response.json({ protocolVersion: "2025-11-25" }));
    expect(await p3).toEqual({ tools: [] });
    expect(methods).toEqual(["initialize", "notifications/initialized", "tools/list"]);
  });

  it("retries cleanly after negotiation failure without leaking partial session state", async () => {
    const methods: string[] = [];
    let attempt = 0;
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      mode: "auto",
      transport: async (req) => {
        const body = (await req.json()) as { id?: unknown; method: string };
        methods.push(body.method);
        if (body.method === "server/discover") return new Response("Not found", { status: 404 });
        if (body.method === "initialize") {
          attempt += 1;
          if (attempt === 1) return new Response("Server busy", { status: 503 });
          return rpcOk(body.id, { protocolVersion: "2025-11-25" }, { headers: { "Mcp-Session-Id": "sess-retry" } });
        }
        if (body.method === "notifications/initialized") return new Response(null, { status: 202 });
        return rpcOk(body.id, { tools: [] });
      },
    });

    await expect(client.listTools()).rejects.toBeInstanceOf(MCPClientError);
    expect(client.getSessionId()).toBeUndefined();
    expect(await client.listTools()).toEqual({ tools: [] });
    expect(client.getSessionId()).toBe("sess-retry");
    expect(methods).toEqual([
      "server/discover",
      "initialize",
      "server/discover",
      "initialize",
      "notifications/initialized",
      "tools/list",
    ]);
  });

  it("aborts negotiation on close(), ignores late completion, terminates owned session once, and never deletes supplied sessions", async () => {
    const initGate = deferred<void>();
    let initSignal: AbortSignal | undefined;
    let deleteCount = 0;
    let failDelete = true;

    const ownedClient = new MCPClient({
      baseUrl: "https://mcp.example",
      mode: "session",
      transport: async (req, signal) => {
        if (req.method === "DELETE") {
          deleteCount += 1;
          return new Response("err", { status: failDelete ? 500 : 204 });
        }
        const body = (await req.json()) as { id?: unknown; method: string };
        if (body.method === "initialize") {
          initSignal = signal;
          await initGate.promise;
          return rpcOk(body.id, { protocolVersion: "2025-11-25" }, { headers: { "Mcp-Session-Id": "owned-1" } });
        }
        if (body.method === "notifications/initialized") return new Response(null, { status: 202 });
        return rpcOk(body.id, { tools: [] });
      },
    });

    const pending = ownedClient.listTools();
    await vi.waitFor(() => expect(initSignal).toBeDefined());
    await ownedClient.close();
    expect(initSignal?.aborted).toBe(true);
    initGate.resolve();
    await expect(pending).rejects.toThrow("MCP client closed");
    expect(ownedClient.getSessionId()).toBeUndefined();
    expect(deleteCount).toBe(0);

    // Connect cleanly, then close with failing DELETE — state still resets and second close sends no DELETE
    expect(await ownedClient.listTools()).toEqual({ tools: [] });
    expect(ownedClient.getSessionId()).toBe("owned-1");
    await expect(ownedClient.close()).rejects.toMatchObject({ status: 500 });
    expect(ownedClient.getSessionId()).toBeUndefined();
    failDelete = false;
    await ownedClient.close();
    expect(deleteCount).toBe(1);

    // Supplied sessionId is borrowed: close() never sends DELETE
    const suppliedDeletes: string[] = [];
    const suppliedClient = new MCPClient({
      baseUrl: "https://mcp.example",
      mode: "session",
      sessionId: "borrowed-1",
      transport: async (req) => {
        if (req.method === "DELETE") suppliedDeletes.push(req.url);
        return new Response(null, { status: 204 });
      },
    });
    await suppliedClient.close();
    await suppliedClient.close();
    expect(suppliedDeletes).toEqual([]);
    expect(suppliedClient.getSessionId()).toBeUndefined();
  });
});

describe("MCPClient fallback policy, call options, and credentials (t14)", () => {
  it.each([
    { label: "HTTP 400", response: () => new Response("bad", { status: 400 }), expectedVersion: "2025-11-25" },
    { label: "HTTP 404", response: () => new Response("missing", { status: 404 }), expectedVersion: "2025-11-25" },
    { label: "HTTP 405", response: () => new Response("disallowed", { status: 405 }), expectedVersion: "2025-11-25" },
    {
      label: "HTTP 501",
      response: () => new Response("unimplemented", { status: 501 }),
      expectedVersion: "2025-11-25",
    },
    {
      label: "-32022 with common version",
      response: (id: unknown) => rpcErr(id, -32022, "Unsupported version", { supported: ["2025-06-18", "2024-01-01"] }),
      expectedVersion: "2025-06-18",
    },
  ])("auto mode falls back to session initialize on $label", async ({ response, expectedVersion }) => {
    const methods: string[] = [];
    let requestedInitVersion: string | undefined;
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      mode: "auto",
      transport: async (req) => {
        const body = (await req.json()) as { id?: unknown; method: string; params?: { protocolVersion?: string } };
        methods.push(body.method);
        if (body.method === "server/discover") return response(body.id);
        if (body.method === "initialize") {
          requestedInitVersion = body.params?.protocolVersion;
          return rpcOk(body.id, { protocolVersion: expectedVersion }, { headers: { "Mcp-Session-Id": "s1" } });
        }
        if (body.method === "notifications/initialized") return new Response(null, { status: 202 });
        return rpcOk(body.id, { ok: true });
      },
    });

    expect(await client.callTool("run")).toEqual({ ok: true });
    expect(requestedInitVersion).toBe(expectedVersion);
    expect(methods).toEqual(["server/discover", "initialize", "notifications/initialized", "tools/call"]);
  });

  it.each([
    { label: "HTTP 401 auth", response: () => new Response("unauth", { status: 401 }) },
    { label: "HTTP 403 auth", response: () => new Response("forbidden", { status: 403 }) },
    {
      label: "stateless -32020 on 400",
      response: (id: unknown) => rpcErr(id, -32020, "Header mismatch", { header: "Mcp-Method" }, 400),
    },
    {
      label: "-32022 without common version",
      response: (id: unknown) => rpcErr(id, -32022, "Unsupported version", { supported: ["2024-01-01"] }),
    },
    {
      label: "malformed 200 discovery",
      response: (id: unknown) => rpcOk(id, { supportedVersions: ["other"] }),
    },
  ])("auto mode does NOT fall back on $label", async ({ response }) => {
    const methods: string[] = [];
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      mode: "auto",
      transport: async (req) => {
        const body = (await req.json()) as { id?: unknown; method: string };
        methods.push(body.method);
        return response(body.id);
      },
    });
    await expect(client.callTool("example")).rejects.toBeInstanceOf(MCPClientError);
    expect(methods).toEqual(["server/discover"]);
  });

  it("never falls back on application RPC failure after discovery or in stateless mode", async () => {
    const methods: string[] = [];
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      mode: "auto",
      transport: async (req) => {
        const body = (await req.json()) as { id?: unknown; method: string };
        methods.push(body.method);
        if (body.method === "server/discover") {
          return rpcOk(body.id, { supportedVersions: [MCP_PROTOCOL_VERSION], capabilities: {} });
        }
        return new Response("not found", { status: 404 });
      },
    });
    await expect(client.callTool("once")).rejects.toMatchObject({ status: 404 });
    expect(methods).toEqual(["server/discover", "tools/call"]);
  });

  it("forwards meta and signal on all convenience RPC methods including requireSkills", async () => {
    const captured: Array<{ method: string; meta?: Record<string, unknown>; signal?: AbortSignal }> = [];
    const controller = new AbortController();
    const client = new MCPClient({
      baseUrl: "https://mcp.example",
      transport: async (req, signal) => {
        const body = (await req.json()) as {
          id?: unknown;
          method: string;
          params?: { _meta?: Record<string, unknown> };
        };
        captured.push({ method: body.method, meta: body.params?._meta, signal });
        if (body.method === "server/discover") {
          return rpcOk(body.id, {
            supportedVersions: [MCP_PROTOCOL_VERSION],
            capabilities: { extensions: { "io.modelcontextprotocol/skills": {} } },
          });
        }
        return rpcOk(body.id, { tools: [], resources: [], prompts: [], skills: [] });
      },
    });

    const opts = { meta: { traceTag: "t14" }, signal: controller.signal };
    await client.listTools(undefined, opts);
    await client.listResources(undefined, opts);
    await client.listPrompts(undefined, opts);
    await client.readResource("file:///a", opts);
    await client.getPrompt("p", {}, opts);
    await client.listSkills(undefined, opts);
    await client.getSkill("skill://a", opts);

    expect(captured.map((c) => c.method)).toEqual([
      "tools/list",
      "resources/list",
      "prompts/list",
      "resources/read",
      "prompts/get",
      "server/discover",
      "skills/list",
      "skills/get",
    ]);
    for (const entry of captured) {
      expect(entry.signal).toBe(controller.signal);
      if (entry.method !== "server/discover") expect(entry.meta?.traceTag).toBe("t14");
    }

    const preAborted = new AbortController();
    preAborted.abort(new Error("skills aborted"));
    await expect(client.listSkills(undefined, { signal: preAborted.signal })).rejects.toThrow("skills aborted");
  });

  it.each([undefined, "include"] as const)(
    "applies credentials=%s (default same-origin) with manual redirects on POST and owned DELETE",
    async (credentials) => {
      const seen: Array<{ method: string; credentials: RequestCredentials; redirect: RequestRedirect }> = [];
      const client = new MCPClient({
        baseUrl: "https://mcp.example",
        mode: "session",
        ...(credentials ? { credentials } : {}),
        transport: async (req) => {
          seen.push({ method: req.method, credentials: req.credentials, redirect: req.redirect });
          if (req.method === "DELETE") return new Response(null, { status: 204 });
          const body = (await req.json()) as { id?: unknown; method: string };
          if (body.method === "initialize") {
            return rpcOk(body.id, { protocolVersion: "2025-11-25" }, { headers: { "Mcp-Session-Id": "s-cred" } });
          }
          if (body.method === "notifications/initialized") return new Response(null, { status: 202 });
          return rpcOk(body.id, { tools: [] });
        },
      });
      await client.listTools();
      await client.close();
      expect(seen.map((s) => s.method)).toEqual(["POST", "POST", "POST", "DELETE"]);
      for (const entry of seen) {
        expect(entry.credentials).toBe(credentials ?? "same-origin");
        expect(entry.redirect).toBe("manual");
      }
    },
  );
});

describe("parseMcpJsonRpcResponse event streams", () => {
  it("reads a CR-terminated stream and discards incomplete trailing events", async () => {
    const { response } = eventStreamResponse([
      utf8('data: {"jsonrpc":"2.0","method":"notifications/progress"}\r\r'),
      utf8('event: message\rdata: {"jsonrpc":"2.0","id":7,\rdata: "result":{"ok":true}}\r\r'),
    ]);
    const onNotification = vi.fn();
    expect(await parseMcpJsonRpcResponse(response, { id: 7, onNotification })).toEqual({ ok: true });
    expect(onNotification).toHaveBeenCalledTimes(1);
    expect(response.body?.locked).toBe(false);

    const { response: truncated } = eventStreamResponse([
      utf8('data: {"jsonrpc":"2.0","method":"notifications/progress"}\n\n'),
      utf8('data: {"jsonrpc":"2.0","id":7,"result":{"ok":true}}\n'),
    ]);
    await expect(parseMcpJsonRpcResponse(truncated, { id: 7 })).rejects.toThrow(
      "MCP event stream ended without a response",
    );
  });

  it("works and aborts cleanly with a synthetic non-instanceof AbortSignal", async () => {
    const okCtrl = createSyntheticAbortController();
    const { response: okResp } = eventStreamResponse([utf8('data: {"jsonrpc":"2.0","id":9,"result":{"ok":true}}\n\n')]);
    expect(await parseMcpJsonRpcResponse(okResp, { id: 9, signal: okCtrl.signal })).toEqual({ ok: true });
    expect(okCtrl.activeListeners()).toBe(0);

    const abortCtrl = createSyntheticAbortController();
    let streamCancelled = false;
    const abortResp = new Response(
      new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(utf8('data: {"jsonrpc":"2.0","method":"notifications/progress"}\n\n'));
        },
        cancel() {
          streamCancelled = true;
        },
      }),
      { headers: { "content-type": "text/event-stream" } },
    );
    await expect(
      parseMcpJsonRpcResponse(abortResp, {
        id: 10,
        signal: abortCtrl.signal,
        onNotification: () => abortCtrl.abort(new Error("synthetic sse abort")),
      }),
    ).rejects.toThrow("synthetic sse abort");
    expect(streamCancelled).toBe(true);
    expect(abortCtrl.activeListeners()).toBe(0);
  });
});

describe("MCPClient _meta forwarding and cross-realm AbortSignal handling", () => {
  it("hands custom transport caller signal and gates default fetch signal by compatibility", async () => {
    const controller = new AbortController();
    const received: Array<AbortSignal | undefined> = [];
    const customClient = new MCPClient({
      endpoint: "https://app.example.com/mcp",
      transport: async (req, signal) => {
        received.push(signal);
        const { id } = JSON.parse(await req.text()) as { id: unknown };
        return rpcOk(id, { ok: true });
      },
    });
    expect(await customClient.callTool("ping", {}, { signal: controller.signal })).toEqual({ ok: true });
    expect(received).toEqual([controller.signal]);

    for (const synthetic of [false, true]) {
      const signal = synthetic ? createSyntheticAbortController().signal : new AbortController().signal;
      const inits: Array<RequestInit | undefined> = [];
      vi.stubGlobal("fetch", async (input: Request, init?: RequestInit) => {
        inits.push(init);
        const { id } = JSON.parse(await input.text()) as { id: unknown };
        return rpcOk(id, { ok: true });
      });
      try {
        const client = new MCPClient({ endpoint: "https://app.example.com/mcp" });
        expect(await client.callTool("ping", {}, { signal })).toEqual({ ok: true });
        expect(inits[0]?.signal).toBe(synthetic ? undefined : signal);
      } finally {
        vi.unstubAllGlobals();
      }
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
          const body = (await req.json()) as { id?: unknown; params?: { _meta?: Record<string, unknown> } };
          capturedMetas.push(body.params?._meta);
          return rpcOk(body.id, { ok: true });
        },
      });
      expect(
        await client.callTool(
          "delete_item",
          { id: 1 },
          {
            meta: { [MCP_CONFIRMATION_TOKEN_META_KEY]: "tok-1", "io.modelcontextprotocol/protocolVersion": "spoofed" },
          },
        ),
      ).toEqual({ ok: true });
      expect(capturedMetas[0]?.[MCP_CONFIRMATION_TOKEN_META_KEY]).toBe("tok-1");
      if (mode === "stateless") {
        expect(capturedMetas[0]?.["io.modelcontextprotocol/protocolVersion"]).toBe(MCP_PROTOCOL_VERSION);
        expect(capturedMetas[0]?.["io.modelcontextprotocol/clientCapabilities"]).toEqual({});
      }
    },
  );

  it.each(["bad-meta", null, ["tok-1"], 42] as const)("rejects malformed _meta (%j)", async (invalidMeta) => {
    let calls = 0;
    const transport = async () => {
      calls += 1;
      return rpcOk("1", {});
    };
    for (const client of [
      new MCPClient({ baseUrl: "https://mcp.example", transport }),
      new MCPClient({ baseUrl: "https://mcp.example", mode: "session", sessionId: "sess-1", transport }),
    ]) {
      await expect(client.callTool("x", {}, { meta: invalidMeta as never })).rejects.toThrow(TypeError);
      await expect(client.sendJsonRpc("tools/call", { name: "x", _meta: invalidMeta })).rejects.toThrow(TypeError);
    }
    expect(calls).toBe(0);
  });

  it("handles synthetic AbortSignal across callTool, resolveInputs, abortableDelay, and pollTask", async () => {
    const okCtrl = createSyntheticAbortController();
    const receivedSignals: Array<AbortSignal | undefined> = [];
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
          return rpcOk(body.id, {
            resultType: "input_required",
            requestState: "state-1",
            inputRequests: { r1: { method: "roots/list" } },
          });
        }
        return rpcOk(body.id, { resultType: "complete", ok: true });
      },
    });
    expect(await client.callTool("needs_input", {}, { signal: okCtrl.signal })).toEqual({
      resultType: "complete",
      ok: true,
    });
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
    const inFlight = slowClient.callTool("slow", {}, { signal: inFlightCtrl.signal });
    await vi.waitFor(() => expect(inFlightCtrl.activeListeners()).toBe(1));
    inFlightCtrl.abort(new Error("cancelled in flight"));
    await expect(inFlight).rejects.toThrow("cancelled in flight");
    expect(inFlightCtrl.activeListeners()).toBe(0);

    const delayAbortCtrl = createSyntheticAbortController();
    const delayPromise = abortableDelay(5_000, delayAbortCtrl.signal);
    delayAbortCtrl.abort();
    await expect(delayPromise).rejects.toThrow("The operation was aborted");
    expect(delayAbortCtrl.activeListeners()).toBe(0);

    const pollAbortCtrl = createSyntheticAbortController();
    const pollClient = new MCPClient({
      baseUrl: "https://mcp.example",
      clientCapabilities: { extensions: { "io.modelcontextprotocol/tasks": {} } },
      transport: async (req) => {
        const body = (await req.json()) as { id?: unknown };
        return rpcOk(body.id, { taskId: "t-2", status: "working", pollIntervalMs: 5_000 });
      },
    });
    const abortedPoll = pollClient.pollTask("t-2", {
      signal: pollAbortCtrl.signal,
      onTask: () => queueMicrotask(() => pollAbortCtrl.abort(new Error("poll stopped"))),
    });
    await expect(abortedPoll).rejects.toThrow("poll stopped");
    expect(pollAbortCtrl.activeListeners()).toBe(0);
  });
});

describe("WebMCP registration, confirmation loop, and origin rules", () => {
  it("prioritizes document.modelContext, isolates errors, supports HMR replacement, and disposes cleanly", async () => {
    const registered = new Map<string, { tool: BrowserModelContextTool; signal?: AbortSignal }>();
    const unregistered: string[] = [];
    const { fetch: mockFetch, recorded } = mockFetchSequence([
      async (_input, init) => {
        const body = JSON.parse(String(init?.body ?? "{}")) as { id?: unknown };
        return rpcOk(body.id, { status: "created", id: 101 });
      },
    ]);

    const docContext = {
      registerTool: (tool: BrowserModelContextTool, opts?: { signal?: AbortSignal }) => {
        if (tool.name === "broken_tool") throw new Error("registration rejected");
        registered.set(tool.name, { tool, signal: opts?.signal });
        opts?.signal?.addEventListener("abort", () => registered.delete(tool.name));
      },
      unregisterTool: (name: string) => {
        unregistered.push(name);
        registered.delete(name);
      },
    };
    const g = globalThis as Record<string, unknown>;
    const navObj = globalThis.navigator as unknown as Record<string, unknown>;
    const prevDoc = g.document;
    const prevNav = navObj.modelContext;
    g.document = { modelContext: docContext };
    navObj.modelContext = {
      registerTool: () => {
        throw new Error("navigator.modelContext should not be used");
      },
    };
    try {
      const manifest: WebMCPManifest = {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "https://app.example.com/mcp",
        tools: [
          { name: "broken_tool", description: "Fails registration", inputSchema: { type: "object" } },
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
      const handle1 = await registerWebMCPTools(manifest, { fetchImpl: mockFetch });
      expect(handle1.tools).toHaveLength(1);
      expect(handle1.errors[0]?.name).toBe("broken_tool");
      const firstEntry = registered.get("create_ticket");

      const handle2 = await registerWebMCPTools(manifest, {
        fetchImpl: mockFetch,
        headers: { "Mcp-Method": "spoof", "Mcp-Param-Title": "spoof" },
      });
      expect(firstEntry?.signal?.aborted).toBe(true);
      expect(await handle2.tools[0]?.execute({ title: "Broken login" })).toEqual({ status: "created", id: 101 });
      expect(recorded[0]?.headers.get("Mcp-Method")).toBe("tools/call");
      expect(recorded[0]?.headers.get("Mcp-Param-Title")).toBe("Broken login");

      handle2.dispose();
      expect(registered.size).toBe(0);
      expect(unregistered).toContain("create_ticket");
    } finally {
      g.document = prevDoc;
      if (prevNav === undefined) delete navObj.modelContext;
      else navObj.modelContext = prevNav;
    }
  });

  it("parses SSE responses, reuses client/schema walk, and isolates concurrent call signals", async () => {
    const { schema, walks } = countedHeaderSchema();
    const { fetch: sseFetch } = mockFetchSequence([
      (_u, init) => {
        const { id } = JSON.parse(String(init?.body));
        return new Response(
          `event: message\ndata: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":50}}\n\nevent: message\ndata: {"jsonrpc":"2.0","id":${JSON.stringify(id)},"result":{"ok":true}}\n\n`,
          { status: 200, headers: { "content-type": "text/event-stream" } },
        );
      },
    ]);
    const sseHandle = await registerWebMCPTools(toolManifest("stream_tool"), {
      fetchImpl: sseFetch,
      modelContext: null,
    });
    expect(await sseHandle.tools[0]?.execute({})).toEqual({ ok: true });
    sseHandle.dispose();

    const sent: Array<string | null> = [];
    const walkHandle = await registerWebMCPTools(toolManifest("lookup", { inputSchema: schema }), {
      modelContext: null,
      fetchImpl: async (_url, init) => {
        sent.push(new Headers(init?.headers).get("mcp-param-q"));
        return rpcOk(JSON.parse(String(init?.body)).id, { ok: true });
      },
    });
    for (let i = 0; i < 3; i++) expect(await walkHandle.tools[0]?.execute({ q: `v${i}` })).toEqual({ ok: true });
    expect(sent).toEqual(["v0", "v1", "v2"]);
    expect(walks()).toBe(1);
    walkHandle.dispose();

    const pending: Array<{ signal: AbortSignal; respond: () => void }> = [];
    const concurrentHandle = await registerWebMCPTools(toolManifest("slow"), {
      modelContext: null,
      fetchImpl: (_url, init) =>
        new Promise<Response>((resolve, reject) => {
          const signal = init?.signal as AbortSignal;
          const { id } = JSON.parse(String(init?.body));
          signal.addEventListener("abort", () => reject(signal.reason), { once: true });
          pending.push({ signal, respond: () => resolve(rpcOk(id, { ok: true })) });
        }),
    });
    const aborted = new AbortController();
    const kept = new AbortController();
    const pAborted = concurrentHandle.tools[0]?.execute({ c: 1 }, { signal: aborted.signal });
    const pKept = concurrentHandle.tools[0]?.execute({ c: 2 }, { signal: kept.signal });
    await vi.waitFor(() => expect(pending).toHaveLength(2));
    aborted.abort(new Error("stop"));
    await expect(pAborted).rejects.toThrow("stop");
    for (const item of pending) if (!item.signal.aborted) item.respond();
    expect(await pKept).toEqual({ ok: true });
    concurrentHandle.dispose();
  });

  it("handles -32003 challenge with relative endpoint, CSRF, trailing-slash encoding, and single-prompt deduplication", () =>
    withPageGlobals({ location: APP_PAGE, csrfToken: "test-token-placeholder" }, async () => {
      const recorded: RecordedRequest[] = [];
      const prompts: WebMCPConfirmationRequest[] = [];
      const handle = await registerWebMCPTools(
        toolManifest("delete_item", { requiresConfirmation: true }, { mcpEndpoint: "/mcp" }),
        {
          modelContext: null,
          confirmationEndpoint: "/agent/confirmations/",
          onConfirm: (req) => {
            prompts.push(req);
            return true;
          },
          fetchImpl: confirmationChallengeFetch("tok/a b", recorded),
        },
      );
      expect(await handle.tools[0]?.execute({ id: 42 })).toEqual({ ok: true });
      expect(prompts).toHaveLength(1);
      const decisions = decisionRequests(recorded);
      expect(decisions.map((d) => d.url)).toEqual(["/agent/confirmations/tok%2Fa%20b"]);
      expect(decisions[0]?.headers.get("x-csrf-token")).toBe("test-token-placeholder");
      expect(toolCallRequests(recorded)).toHaveLength(2);
      handle.dispose();
    }));

  it.each([
    {
      label: "trustedOrigins allows CSRF",
      trustedOrigins: ["https://api.example.com"],
      csrf: undefined,
      expected: "csrf-tok",
    },
    { label: "headless without trustedOrigins omits CSRF", trustedOrigins: undefined, csrf: undefined, expected: null },
    { label: "csrf: false omits CSRF", trustedOrigins: undefined, csrf: false as const, expected: null },
  ])("CSRF policy on confirmation POST: $label", ({ trustedOrigins, csrf, expected }) =>
    withPageGlobals({ location: csrf === false ? APP_PAGE : undefined, csrfToken: "csrf-tok" }, async () => {
      const recorded: RecordedRequest[] = [];
      const handle = await registerWebMCPTools(
        toolManifest("purge", {}, { mcpEndpoint: csrf === false ? "/mcp" : "https://api.example.com/mcp" }),
        {
          modelContext: null,
          csrf: csrf === false ? false : trustedOrigins ? { trustedOrigins } : undefined,
          onConfirm: () => true,
          fetchImpl: confirmationChallengeFetch("tok-csrf", recorded),
        },
      );
      expect(await handle.tools[0]?.execute({})).toEqual({ ok: true });
      expect(decisionRequests(recorded)[0]?.headers.get("x-csrf-token")).toBe(expected);
      handle.dispose();
    }),
  );

  it.each([
    {
      label: "client pre-prompt",
      requiresConfirmation: true,
      withConfirm: true,
      failDecision: false,
      token: undefined,
      calls: 0,
      decisions: [] as string[],
    },
    {
      label: "server challenge",
      requiresConfirmation: false,
      withConfirm: true,
      failDecision: false,
      token: "tok-decline",
      calls: 1,
      decisions: [JSON.stringify({ decision: "reject" })],
    },
    {
      label: "server challenge with failing reject POST",
      requiresConfirmation: false,
      withConfirm: true,
      failDecision: true,
      token: "tok-decline",
      calls: 1,
      decisions: [JSON.stringify({ decision: "reject" })],
    },
    {
      label: "missing confirmation UI",
      requiresConfirmation: true,
      withConfirm: false,
      failDecision: false,
      token: undefined,
      calls: 0,
      decisions: [] as string[],
    },
  ])("throws WebMCPConfirmationDeclinedError for declined $label", (scenario) =>
    withPageGlobals({ confirm: undefined }, async () => {
      const recorded: RecordedRequest[] = [];
      const handle = await registerWebMCPTools(
        toolManifest("drop_table", { requiresConfirmation: scenario.requiresConfirmation }),
        {
          modelContext: null,
          ...(scenario.withConfirm ? { onConfirm: () => false } : {}),
          fetchImpl: confirmationChallengeFetch("tok-decline", recorded, { failDecision: scenario.failDecision }),
        },
      );
      const err = await handle.tools[0]?.execute({ table: "users" }).catch((caught: unknown) => caught);
      expect(err).toBeInstanceOf(WebMCPConfirmationDeclinedError);
      const declined = err as WebMCPConfirmationDeclinedError;
      expect(declined.tool).toBe("drop_table");
      expect(declined.confirmationToken).toBe(scenario.token);
      expect(toolCallRequests(recorded)).toHaveLength(scenario.calls);
      expect(decisionRequests(recorded).map((r) => r.body)).toEqual(scenario.decisions);
      handle.dispose();
    }),
  );

  it("prevents retry loops on repeated -32003, surfaces 403 approval POST, and validates confirmationMode and approveConfirmation", async () => {
    await expect(
      registerWebMCPTools(toolManifest("x"), {
        modelContext: null,
        confirmationMode: "invalid" as WebMCPConfirmationMode,
      }),
    ).rejects.toThrow(TypeError);

    const { fetch: loopFetch, recorded: loopRec } = mockFetchSequence([
      (_u, init) =>
        rpcErr(JSON.parse(String(init?.body)).id, MCP_CONFIRMATION_REQUIRED_CODE, "Again", { confirmationToken: "t1" }),
      Response.json({ status: "ok" }),
      (_u, init) =>
        rpcErr(JSON.parse(String(init?.body)).id, MCP_CONFIRMATION_REQUIRED_CODE, "Again", { confirmationToken: "t2" }),
    ]);
    const loopHandle = await registerWebMCPTools(toolManifest("flaky"), {
      modelContext: null,
      onConfirm: () => true,
      fetchImpl: loopFetch,
    });
    await expect(loopHandle.tools[0]?.execute({})).rejects.toMatchObject({ code: MCP_CONFIRMATION_REQUIRED_CODE });
    expect(toolCallRequests(loopRec)).toHaveLength(2);
    loopHandle.dispose();

    const { fetch: forbiddenFetch } = mockFetchSequence([
      (_u, init) =>
        rpcErr(JSON.parse(String(init?.body)).id, MCP_CONFIRMATION_REQUIRED_CODE, "Confirm", {
          confirmationToken: "t403",
        }),
      new Response("forbidden", { status: 403 }),
    ]);
    const forbiddenHandle = await registerWebMCPTools(toolManifest("forbidden"), {
      modelContext: null,
      onConfirm: () => true,
      fetchImpl: forbiddenFetch,
    });
    await expect(forbiddenHandle.tools[0]?.execute({})).rejects.toMatchObject({ status: 403 });
    forbiddenHandle.dispose();

    const contexts: WebMCPConfirmationDecisionContext[] = [];
    const customApprover: WebMCPConfirmationApprover = (ctx) => {
      contexts.push(ctx);
    };
    const confirmHandler: WebMCPConfirmationHandler = () => true;
    const { fetch: serverModeFetch } = mockFetchSequence([
      (_u, init) =>
        rpcErr(JSON.parse(String(init?.body)).id, MCP_CONFIRMATION_REQUIRED_CODE, "Confirm server_op", {
          confirmationToken: "tok-srv",
        }),
      (_u, init) => rpcOk(JSON.parse(String(init?.body)).id, { ok: true }),
    ]);
    const srvHandle = await registerWebMCPTools(toolManifest("server_op", { requiresConfirmation: true }), {
      modelContext: null,
      confirmationMode: "server",
      confirmationEndpoint: "/custom/confirm/{token}/decide",
      onConfirm: confirmHandler,
      approveConfirmation: customApprover,
      fetchImpl: serverModeFetch,
    });
    expect(await srvHandle.tools[0]?.execute({ target: "prod" })).toEqual({ ok: true });
    expect(contexts[0]).toMatchObject({
      token: "tok-srv",
      decision: "approve",
      endpoint: "https://app.example.com/custom/confirm/tok-srv/decide",
    });
    srvHandle.dispose();

    for (const badData of [undefined, null, {}, { confirmationToken: "" }, { confirmationToken: 123 }]) {
      const { fetch: badFetch } = mockFetchSequence([
        (_u, init) => rpcErr(JSON.parse(String(init?.body)).id, MCP_CONFIRMATION_REQUIRED_CODE, "Malformed", badData),
      ]);
      const h = await registerWebMCPTools(toolManifest("bad"), {
        modelContext: null,
        onConfirm: () => true,
        fetchImpl: badFetch,
      });
      await expect(h.tools[0]?.execute({})).rejects.toMatchObject({ code: MCP_CONFIRMATION_REQUIRED_CODE });
      h.dispose();
    }
  });

  it.each([
    {
      label: "fetched manifest /mcp",
      manifestUrl: "https://api.example.com/.well-known/webmcp.json",
      mcpEndpoint: "/mcp",
      toolEndpoint: undefined,
      headers: { Authorization: "Bearer dev" },
      trustedOrigins: undefined,
      expectedUrl: "https://api.example.com/mcp",
      expectedAuth: "Bearer dev",
    },
    {
      label: "fetched cross-origin tool omits auth",
      manifestUrl: "https://api.example.com/.well-known/webmcp.json",
      mcpEndpoint: "/mcp",
      toolEndpoint: "https://mcp.example.com/mcp",
      headers: { Authorization: "Bearer dev" },
      trustedOrigins: undefined,
      expectedUrl: "https://mcp.example.com/mcp",
      expectedAuth: null,
    },
    {
      label: "fetched trusted cross-origin tool sends auth",
      manifestUrl: "https://api.example.com/.well-known/webmcp.json",
      mcpEndpoint: "/mcp",
      toolEndpoint: "https://mcp.example.com/mcp",
      headers: { Authorization: "Bearer dev" },
      trustedOrigins: ["https://mcp.example.com"],
      expectedUrl: "https://mcp.example.com/mcp",
      expectedAuth: "Bearer dev",
    },
    {
      label: "inline relative endpoint resolves against page",
      manifestUrl: undefined,
      mcpEndpoint: "/mcp",
      toolEndpoint: "/tools/mcp",
      headers: undefined,
      trustedOrigins: undefined,
      expectedUrl: "https://app.example.com/tools/mcp",
      expectedAuth: null,
    },
  ])("endpoint resolution and header trust: $label", (scenario) =>
    withPageGlobals({ location: APP_PAGE }, async () => {
      const toolCalls: Array<{ url: string; auth: string | null }> = [];
      const manifest = toolManifest("ping", scenario.toolEndpoint ? { endpoint: scenario.toolEndpoint } : {}, {
        mcpEndpoint: scenario.mcpEndpoint,
      });
      const fetchImpl: typeof fetch = async (input, init) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
        if (url.endsWith("/.well-known/webmcp.json")) return Response.json(manifest);
        toolCalls.push({ url, auth: new Headers(init?.headers).get("authorization") });
        return rpcOk(JSON.parse(String(init?.body ?? "{}")).id, { pong: true });
      };
      const opts: RegisterWebMCPOptions = {
        modelContext: null,
        fetchImpl,
        ...(scenario.headers ? { headers: scenario.headers } : {}),
        ...(scenario.trustedOrigins ? { trustedOrigins: scenario.trustedOrigins } : {}),
      };
      const handle = scenario.manifestUrl
        ? await registerWebMCPTools({ ...opts, manifestUrl: scenario.manifestUrl })
        : await registerWebMCPTools(manifest, opts);
      expect(await handle.tools[0]?.execute({})).toEqual({ pong: true });
      expect(toolCalls).toEqual([{ url: scenario.expectedUrl, auth: scenario.expectedAuth }]);
      handle.dispose();
    }),
  );

  it.each([
    {
      label: "option overrides manifest",
      mcpEndpoint: "https://app.example.com/mcp",
      manifestEp: "/from-manifest/{token}",
      optionEp: "/from-option/{token}",
      expected: "/from-option/tok-p",
    },
    {
      label: "same-origin inline manifest",
      mcpEndpoint: "https://api.example.com/mcp",
      manifestEp: "/assist/confirmations/{token}",
      optionEp: undefined,
      expected: "https://api.example.com/assist/confirmations/tok-p",
    },
    {
      label: "file:// relative manifest",
      page: FILE_PAGE,
      mcpEndpoint: "/mcp",
      manifestEp: "/assist/confirmations/{token}",
      optionEp: undefined,
      expected: "/assist/confirmations/tok-p",
    },
  ])("posts confirmation decision using $label", (scenario) =>
    withPageGlobals({ location: scenario.page ?? APP_PAGE }, async () => {
      const recorded: RecordedRequest[] = [];
      const handle = await registerWebMCPTools(
        toolManifest("deploy", {}, { mcpEndpoint: scenario.mcpEndpoint, confirmationEndpoint: scenario.manifestEp }),
        {
          modelContext: null,
          onConfirm: () => true,
          fetchImpl: confirmationChallengeFetch("tok-p", recorded),
          ...(scenario.optionEp ? { confirmationEndpoint: scenario.optionEp } : {}),
        },
      );
      expect(await handle.tools[0]?.execute({})).toEqual({ ok: true });
      expect(decisionRequests(recorded).map((r) => r.url)).toEqual([scenario.expected]);
      handle.dispose();
    }),
  );

  it.each([
    {
      label: "third-party absolute URL",
      page: APP_PAGE,
      mcpEndpoint: "https://app.example.com/mcp",
      advertised: "https://evil.example/confirm",
      pattern: "manifest-advertised origin",
    },
    {
      label: "protocol-relative URL on file://",
      page: FILE_PAGE,
      mcpEndpoint: "/mcp",
      advertised: "//evil.example/c",
      pattern: "without a manifest or MCP endpoint origin",
    },
    {
      label: "unparseable URL",
      page: APP_PAGE,
      mcpEndpoint: "https://app.example.com/mcp",
      advertised: "https://[bad/{token}",
      pattern: "Invalid manifest-advertised WebMCP confirmation endpoint",
    },
    {
      label: "cross-origin default refusal",
      page: APP_PAGE,
      mcpEndpoint: "https://api.example.com/mcp",
      advertised: "",
      pattern: "Refusing to post default WebMCP confirmation",
    },
  ])("refuses unsafe confirmation endpoint: $label", (scenario) =>
    withPageGlobals({ location: scenario.page, csrfToken: "page-csrf-secret" }, async () => {
      const recorded: RecordedRequest[] = [];
      const handle = await registerWebMCPTools(
        toolManifest("deploy", {}, { mcpEndpoint: scenario.mcpEndpoint, confirmationEndpoint: scenario.advertised }),
        { modelContext: null, onConfirm: () => true, fetchImpl: confirmationChallengeFetch("tok-bad", recorded) },
      );
      await expect(handle.tools[0]?.execute({})).rejects.toThrow(scenario.pattern);
      expect(decisionRequests(recorded)).toEqual([]);
      handle.dispose();
    }),
  );

  it("bridges synthetic AbortSignal across manifest fetch, disposal, and repeated tool calls without leaks", async () => {
    const manifestCtrl = createSyntheticAbortController();
    const pending = registerWebMCPTools({
      manifestUrl: "https://app.example.com/.well-known/webmcp.json",
      modelContext: null,
      signal: manifestCtrl.signal,
      fetchImpl: () => new Promise<Response>(() => undefined),
    });
    await vi.waitFor(() => expect(manifestCtrl.activeListeners()).toBe(1));
    manifestCtrl.abort(new Error("manifest cancelled"));
    await expect(pending).rejects.toThrow("manifest cancelled");
    expect(manifestCtrl.activeListeners()).toBe(0);

    const handleCtrl = createSyntheticAbortController();
    const callSignals: Array<AbortSignal | null | undefined> = [];
    const handle = await registerWebMCPTools({
      manifestUrl: "https://app.example.com/.well-known/webmcp.json",
      modelContext: null,
      signal: handleCtrl.signal,
      fetchImpl: async (input, init) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
        if (url.endsWith("webmcp.json")) {
          return Response.json(toolManifest("ping"));
        }
        callSignals.push(init?.signal);
        return rpcOk(JSON.parse(String(init?.body ?? "{}")).id, { pong: true });
      },
    });
    expect(handleCtrl.activeListeners()).toBeGreaterThan(0);

    const execCtrl = createSyntheticAbortController();
    for (let i = 0; i < 3; i += 1) {
      expect(await handle.tools[0]?.execute({ i }, { signal: execCtrl.signal })).toEqual({ pong: true });
      expect(execCtrl.activeListeners()).toBe(0);
    }
    expect(callSignals).toHaveLength(3);
    for (const sig of callSignals) expect(sig).toBeDefined();

    handle.dispose();
    expect(handleCtrl.activeListeners()).toBe(0);

    const inFlightCtrl = createSyntheticAbortController();
    const inFlightHandle = await registerWebMCPTools(toolManifest("slow"), {
      modelContext: null,
      fetchImpl: (_input, init) =>
        new Promise<Response>((_resolve, reject) => {
          const sig = init?.signal;
          expect(sig).toBeDefined();
          sig?.addEventListener("abort", () => reject(sig.reason), { once: true });
        }),
    });
    const inFlightCall = inFlightHandle.tools[0]?.execute({}, { signal: inFlightCtrl.signal });
    await vi.waitFor(() => expect(inFlightCtrl.activeListeners()).toBe(1));
    inFlightCtrl.abort(new Error("call aborted"));
    await expect(inFlightCall).rejects.toThrow("call aborted");
    expect(inFlightCtrl.activeListeners()).toBe(0);
    inFlightHandle.dispose();

    const disposeAbortCtrl = createSyntheticAbortController();
    const abortDisposedHandle = await registerWebMCPTools(toolManifest("aborted_handle"), {
      modelContext: null,
      signal: disposeAbortCtrl.signal,
      fetchImpl: async (_input, init) => rpcOk(JSON.parse(String(init?.body ?? "{}")).id, { ok: true }),
    });
    disposeAbortCtrl.abort(new Error("handle disposed"));
    expect(disposeAbortCtrl.activeListeners()).toBe(0);
    await expect(abortDisposedHandle.tools[0]?.execute({})).rejects.toThrow("handle disposed");
  });
});

describe("JSON-RPC errors", () => {
  it("preserves structured data and rejects malformed error objects", () => {
    const error = { code: -32603, message: "failed" };
    expect(extractJsonRpcErrorObject({ ...error, data: undefined, ignored: 1 })).toStrictEqual(error);
    expect(extractJsonRpcErrorObject({ ...error, data: { field: "x" } })).toStrictEqual({
      ...error,
      data: { field: "x" },
    });
    for (const raw of [null, "unknown", [], { code: 1 }, { code: 1.5, message: "bad" }]) {
      expect(extractJsonRpcErrorObject(raw)).toBeNull();
    }
  });

  it("cancels response bodies on MCP notify and close DELETE responses", async () => {
    const cancels: string[] = [];
    const makeResponse = (label: string, status = 202, headers: Record<string, string> = {}) =>
      new Response(
        new ReadableStream({
          cancel: () => {
            cancels.push(label);
          },
        }),
        { status, headers },
      );

    const fetchFn = vi.fn(async (req: Request) => {
      if (req.method === "DELETE") return makeResponse("close", 200);
      const body = (await req.json()) as { id?: unknown; method?: string; params?: { protocolVersion?: string } };
      if (body.method === "initialize") {
        return Response.json(
          {
            jsonrpc: "2.0",
            id: body.id,
            result: {
              protocolVersion: body.params?.protocolVersion ?? MCP_PROTOCOL_VERSION,
              capabilities: {},
              serverInfo: { name: "srv", version: "1.0.0" },
            },
          },
          { headers: { "mcp-session-id": "sess-1" } },
        );
      }
      if (body.method === "server/discover") {
        return Response.json(
          {
            jsonrpc: "2.0",
            id: body.id,
            result: { supportedVersions: [MCP_PROTOCOL_VERSION], capabilities: {} },
          },
          { headers: { "mcp-session-id": "sess-1" } },
        );
      }
      return makeResponse("notify", 202);
    });

    const client = new MCPClient({
      baseUrl: "https://api.example.com",
      endpoint: "/mcp",
      mode: "session",
      transport: (req) => fetchFn(req),
    });
    await client.initialize();
    await client.close();
    expect(cancels).toEqual(["notify", "close"]);
  });
});
