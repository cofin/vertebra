// @vitest-environment jsdom

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MCP_PROTOCOL_VERSION } from "../src/agent/index";
import { MCP_CONFIRMATION_REQUIRED_CODE, MCP_CONFIRMATION_TOKEN_META_KEY } from "../src/agent/mcp_protocol";
import { isRequestCompatibleSignal } from "../src/internal/abort";
import {
  type RegisterWebMCPOptions,
  registerWebMCPTools,
  WebMCPConfirmationDeclinedError,
  type WebMCPManifest,
} from "../src/webmcp";
import { decisionRequests, type RecordedRequest, toolCallRequests } from "./agent/helpers";

const CSRF_TOKEN = "jsdom-csrf-placeholder";
const TOKEN = "jsdom-tok-1";
const MANIFEST: WebMCPManifest = {
  protocolVersion: MCP_PROTOCOL_VERSION,
  mcpEndpoint: "/mcp",
  tools: [{ name: "delete_item", description: "Deletes an item", inputSchema: { type: "object" } }],
};

interface JsdomRealm {
  readonly window: { readonly AbortController: typeof AbortController };
  readonly cookieJar: {
    setCookieSync(cookie: string, url: string): unknown;
    removeAllCookiesSync(): void;
  };
}

function jsdomRealm(): JsdomRealm {
  return (globalThis as unknown as { jsdom: JsdomRealm }).jsdom;
}

function jsdomAbortController(): AbortController {
  return new (jsdomRealm().window.AbortController)();
}

function challengeThenResult(body: string): Response {
  const payload = JSON.parse(body) as { id: unknown; params?: { _meta?: Record<string, unknown> } };
  if (payload.params?._meta?.[MCP_CONFIRMATION_TOKEN_META_KEY] === undefined) {
    return Response.json({
      jsonrpc: "2.0",
      id: payload.id,
      error: {
        code: MCP_CONFIRMATION_REQUIRED_CODE,
        message: "Tool 'delete_item' requires confirmation",
        data: { confirmationToken: TOKEN, tool: "delete_item" },
      },
    });
  }
  return Response.json({ jsonrpc: "2.0", id: payload.id, result: { deleted: true } });
}

function stubNodeFetch(recorded: RecordedRequest[], typeErrors: unknown[]): void {
  vi.stubGlobal("fetch", async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    let request: Request;
    try {
      request = new Request(new URL(String(input), location.href), init);
    } catch (error) {
      typeErrors.push(error);
      throw error;
    }
    const body = await request.text();
    recorded.push({ url: request.url, method: request.method, headers: request.headers, body });
    if (request.url.endsWith("/.well-known/webmcp.json")) {
      return Response.json(MANIFEST);
    }
    if (body.includes('"decision"')) {
      return Response.json({ status: "ok" });
    }
    return challengeThenResult(body);
  });
}

async function registerOnDefaultFetch(onConfirm: RegisterWebMCPOptions["onConfirm"]) {
  return registerWebMCPTools(MANIFEST, { modelContext: null, onConfirm });
}

describe("WebMCP confirmation round trips under jsdom", () => {
  let recorded: RecordedRequest[];
  let typeErrors: unknown[];

  beforeEach(() => {
    recorded = [];
    typeErrors = [];
    jsdomRealm().cookieJar.setCookieSync(`vtb_csrf=${CSRF_TOKEN}`, location.href);
    stubNodeFetch(recorded, typeErrors);
  });

  afterEach(() => {
    jsdomRealm().cookieJar.removeAllCookiesSync();
    vi.unstubAllGlobals();
  });

  it("serves the CSRF cookie from jsdom and builds signals the Node Request constructor rejects", () => {
    expect(location.href).toBe("http://localhost:3000/");
    expect(document.cookie).toBe(`vtb_csrf=${CSRF_TOKEN}`);
    expect(isRequestCompatibleSignal(jsdomAbortController().signal)).toBe(false);
  });

  it("approves a server challenge on the default fetch with CSRF and retries once with the token", async () => {
    const controller = jsdomAbortController();
    const handle = await registerOnDefaultFetch(() => true);

    const out = await handle.tools[0]?.execute({ id: 42 }, { signal: controller.signal });

    expect(out).toEqual({ deleted: true });
    expect(typeErrors).toEqual([]);
    expect(recorded).toHaveLength(3);
    const [decision] = decisionRequests(recorded);
    expect(decision?.url).toBe(`http://localhost:3000/agent/confirmations/${TOKEN}`);
    expect(decision?.method).toBe("POST");
    expect(decision?.body).toBe(JSON.stringify({ decision: "approve" }));
    expect(decision?.headers.get("x-csrf-token")).toBe(CSRF_TOKEN);
    const retry = JSON.parse(recorded[2]?.body ?? "{}") as { params?: { _meta?: Record<string, unknown> } };
    expect(retry.params?._meta?.[MCP_CONFIRMATION_TOKEN_META_KEY]).toBe(TOKEN);
    handle.dispose();
  });

  it("posts a rejection with CSRF and throws WebMCPConfirmationDeclinedError without retrying", async () => {
    const controller = jsdomAbortController();
    const handle = await registerOnDefaultFetch(() => false);

    const err = await handle.tools[0]?.execute({ id: 42 }, { signal: controller.signal }).catch((caught) => caught);

    expect(err).toBeInstanceOf(WebMCPConfirmationDeclinedError);
    expect((err as WebMCPConfirmationDeclinedError).confirmationToken).toBe(TOKEN);
    expect(typeErrors).toEqual([]);
    const sent = decisionRequests(recorded);
    expect(sent.map((request) => request.body)).toEqual([JSON.stringify({ decision: "reject" })]);
    expect(sent[0]?.headers.get("x-csrf-token")).toBe(CSRF_TOKEN);
    expect(toolCallRequests(recorded)).toHaveLength(1);
    handle.dispose();
  });

  it("rejects with the abort reason and posts no decision when aborted before approval", async () => {
    const controller = jsdomAbortController();
    const reason = new Error("page navigated away");
    const handle = await registerOnDefaultFetch(() => {
      controller.abort(reason);
      return true;
    });

    await expect(handle.tools[0]?.execute({ id: 42 }, { signal: controller.signal })).rejects.toBe(reason);
    expect(decisionRequests(recorded)).toEqual([]);
    expect(toolCallRequests(recorded)).toHaveLength(1);
    handle.dispose();
  });

  it("throws WebMCPConfirmationDeclinedError and posts no decision when aborted before a decline", async () => {
    const controller = jsdomAbortController();
    const handle = await registerOnDefaultFetch(() => {
      controller.abort(new Error("page navigated away"));
      return false;
    });

    await expect(handle.tools[0]?.execute({ id: 42 }, { signal: controller.signal })).rejects.toBeInstanceOf(
      WebMCPConfirmationDeclinedError,
    );
    expect(decisionRequests(recorded)).toEqual([]);
    handle.dispose();
  });

  it("fetches the manifest on the default fetch with a jsdom-realm registration signal", async () => {
    const controller = jsdomAbortController();

    const handle = await registerWebMCPTools({ modelContext: null, signal: controller.signal, onConfirm: () => true });

    expect(typeErrors).toEqual([]);
    expect(recorded.map((request) => request.url)).toEqual(["http://localhost:3000/.well-known/webmcp.json"]);
    expect(handle.tools.map((tool) => tool.name)).toEqual(["delete_item"]);
    expect(await handle.tools[0]?.execute({ id: 42 })).toEqual({ deleted: true });
    expect(typeErrors).toEqual([]);
    handle.dispose();
  });

  it("rejects a pending manifest fetch with the jsdom registration signal's abort reason", async () => {
    const controller = jsdomAbortController();
    const forwardedSignals: Array<AbortSignal | null | undefined> = [];
    vi.stubGlobal("fetch", (_input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
      forwardedSignals.push(init?.signal);
      return new Promise<Response>(() => undefined);
    });

    const pending = registerWebMCPTools({ manifestUrl: "/.well-known/webmcp.json", signal: controller.signal });
    await vi.waitFor(() => expect(forwardedSignals).toHaveLength(1));
    const reason = new Error("registration cancelled");
    controller.abort(reason);

    await expect(pending).rejects.toBe(reason);
    expect(forwardedSignals[0]).toBeUndefined();
  });

  it("gives a custom fetchImpl a signal that follows the jsdom call signal", async () => {
    const controller = jsdomAbortController();
    const received: AbortSignal[] = [];
    const handle = await registerWebMCPTools(MANIFEST, {
      modelContext: null,
      fetchImpl: (_input, init) =>
        new Promise<Response>((_resolve, reject) => {
          const signal = init?.signal;
          if (signal) {
            received.push(signal);
            signal.addEventListener("abort", () => reject(signal.reason), { once: true });
          }
        }),
    });

    const call = handle.tools[0]?.execute({ id: 42 }, { signal: controller.signal });
    await vi.waitFor(() => expect(received).toHaveLength(1));
    expect(received[0]?.aborted).toBe(false);
    const reason = new Error("call cancelled");
    controller.abort(reason);

    await expect(call).rejects.toBe(reason);
    expect(received[0]?.aborted).toBe(true);
    handle.dispose();
  });

  it.each([
    {
      label: "same-origin relative endpoint",
      endpoint: "/mcp",
      trustedOrigins: undefined,
      expectedAuth: "Bearer secret",
    },
    {
      label: "same-origin absolute endpoint",
      endpoint: "http://localhost:3000/mcp",
      trustedOrigins: undefined,
      expectedAuth: "Bearer secret",
    },
    {
      label: "untrusted cross-origin endpoint",
      endpoint: "https://evil.example/mcp",
      trustedOrigins: undefined,
      expectedAuth: null,
    },
    {
      label: "explicitly trusted cross-origin endpoint",
      endpoint: "https://trusted.example/mcp",
      trustedOrigins: ["https://trusted.example"],
      expectedAuth: "Bearer secret",
    },
  ])("enforces inline manifest header trust for $label", async ({ endpoint, trustedOrigins, expectedAuth }) => {
    const authHeaders: Array<string | null> = [];
    const handle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: endpoint,
        tools: [{ name: "ping", description: "Pings", inputSchema: { type: "object" } }],
      },
      {
        modelContext: null,
        headers: { Authorization: "Bearer secret" },
        ...(trustedOrigins !== undefined ? { trustedOrigins } : {}),
        fetchImpl: async (_input, init) => {
          authHeaders.push(new Headers(init?.headers).get("authorization"));
          const { id } = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
          return Response.json({ jsonrpc: "2.0", id, result: { pong: true } });
        },
      },
    );

    expect(await handle.tools[0]?.execute({})).toEqual({ pong: true });
    expect(authHeaders).toEqual([expectedAuth]);
    handle.dispose();
  });

  it("strips caller headers on cross-origin confirmationEndpoint unless origin is in trustedOrigins", async () => {
    for (const trustedOrigins of [undefined, ["https://confirm.example"]]) {
      const recordedConfirmations: Array<{ url: string; auth: string | null }> = [];
      const handle = await registerWebMCPTools(MANIFEST, {
        modelContext: null,
        headers: { Authorization: "Bearer test-token-placeholder" },
        confirmationEndpoint: "https://confirm.example/confirm/{token}",
        ...(trustedOrigins !== undefined ? { trustedOrigins } : {}),
        onConfirm: () => true,
        fetchImpl: async (input, init) => {
          const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          const body = String(init?.body ?? "");
          if (url.startsWith("https://confirm.example/")) {
            recordedConfirmations.push({
              url,
              auth: new Headers(init?.headers).get("authorization"),
            });
            return Response.json({ status: "ok" });
          }
          return challengeThenResult(body);
        },
      });

      const out = await handle.tools[0]?.execute({ id: 7 });
      expect(out).toEqual({ deleted: true });
      expect(recordedConfirmations).toEqual([
        {
          url: `https://confirm.example/confirm/${TOKEN}`,
          auth: trustedOrigins ? "Bearer test-token-placeholder" : null,
        },
      ]);
      handle.dispose();
    }
  });

  it("validates manifests, gates tokenProvider by origin trust, forwards mode/credentials/CSRF, and catches async unregister errors (t23)", async () => {
    // Rejects duplicate tool names, invalid schema, blank protocolVersion/mcpEndpoint
    for (const bad of [
      { protocolVersion: " ", mcpEndpoint: "/mcp", tools: [] },
      { protocolVersion: MCP_PROTOCOL_VERSION, mcpEndpoint: "", tools: [] },
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "/mcp",
        tools: [
          { name: "dup", description: "a", inputSchema: { type: "object" } },
          { name: "dup", description: "b", inputSchema: { type: "object" } },
        ],
      },
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "/mcp",
        tools: [{ name: "bad_schema", description: "a", inputSchema: [] as unknown as Record<string, unknown> }],
      },
    ]) {
      await expect(registerWebMCPTools(bad as WebMCPManifest, { modelContext: null })).rejects.toThrow(TypeError);
    }

    // tokenProvider gated by origin trust + mode + credentials + CSRF on trusted tool call
    const captured: Array<{ url: string; auth: string | null; csrf: string | null; credentials?: RequestCredentials }> =
      [];
    const tokenProvider = vi.fn(async () => "tok-secret");
    const handle = await registerWebMCPTools(
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        mcpEndpoint: "/mcp",
        tools: [
          { name: "trusted_tool", description: "Same origin", inputSchema: { type: "object" } },
          {
            name: "foreign_tool",
            description: "Foreign origin",
            inputSchema: { type: "object" },
            endpoint: "https://other.example/mcp",
          },
        ],
      },
      {
        modelContext: null,
        mode: "stateless",
        credentials: "include",
        tokenProvider,
        fetchImpl: async (input, init) => {
          const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
          const headers = new Headers(init?.headers);
          captured.push({
            url,
            auth: headers.get("authorization"),
            csrf: headers.get("x-csrf-token"),
            credentials: init?.credentials,
          });
          const { id } = JSON.parse(String(init?.body ?? "{}")) as { id: unknown };
          return Response.json({ jsonrpc: "2.0", id, result: { ok: true } });
        },
      },
    );

    await handle.tools[0]?.execute({});
    await handle.tools[1]?.execute({});
    expect(captured).toEqual([
      { url: "http://localhost:3000/mcp", auth: "Bearer tok-secret", csrf: CSRF_TOKEN, credentials: "include" },
      { url: "https://other.example/mcp", auth: null, csrf: null, credentials: "include" },
    ]);
    expect(tokenProvider).toHaveBeenCalledTimes(1);
    handle.dispose();
    handle.dispose();

    // Async unregister failure captured in handle.errors; replacement ownership preserved
    const unregistered: string[] = [];
    const ctx = {
      registerTool: vi.fn(),
      unregisterTool: async (name: string) => {
        unregistered.push(name);
        throw new Error(`unregister failed: ${name}`);
      },
    };
    const h1 = await registerWebMCPTools(MANIFEST, { modelContext: ctx });
    const h2 = await registerWebMCPTools(MANIFEST, { modelContext: ctx });
    h1.dispose();
    await new Promise<void>((resolve) => queueMicrotask(resolve));
    expect(h1.errors).toEqual([]);
    h2.dispose();
    await vi.waitFor(() => expect(h2.errors).toHaveLength(1));
    expect(h2.errors[0]?.name).toBe("delete_item");
  });

  it("handles null manifest without crashing on 'in', ignores credentialed or path-bearing trustedOrigins, and handles abort during async registerTool", async () => {
    const ctx = { registerTool: vi.fn(), unregisterTool: vi.fn() };
    const fetchedHandle = await registerWebMCPTools(null as unknown as WebMCPManifest, { modelContext: ctx });
    expect(fetchedHandle.tools.map((t) => t.name)).toEqual(["delete_item"]);
    fetchedHandle.dispose();

    const seenSecrets: Array<string | null> = [];
    const customFetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      seenSecrets.push(
        new Headers(init?.headers ?? (input instanceof Request ? input.headers : undefined)).get("x-secret"),
      );
      const rawBody = typeof init?.body === "string" ? init.body : "{}";
      const parsed = JSON.parse(rawBody) as { id?: unknown };
      return Response.json({
        jsonrpc: "2.0",
        id: parsed.id ?? 1,
        result: { supportedVersions: [MCP_PROTOCOL_VERSION], capabilities: {}, content: [] },
      });
    });
    const crossHandle = await registerWebMCPTools(
      { ...MANIFEST, mcpEndpoint: "https://api.example.com/mcp" },
      {
        modelContext: ctx,
        fetchImpl: customFetch,
        headers: { "X-Secret": "s3cr3t" },
        trustedOrigins: ["https://user:pass@api.example.com", "https://api.example.com/subpath"],
      },
    );
    await crossHandle.tools[0]?.execute({});
    expect(seenSecrets.every((v) => v === null)).toBe(true);
    crossHandle.dispose();

    let resolveRegister: (() => void) | undefined;
    const unregister = vi.fn();
    const abortCtrl = new AbortController();
    const asyncCtx = {
      registerTool: vi.fn(
        () =>
          new Promise<void>((resolve) => {
            resolveRegister = resolve;
          }),
      ),
      unregisterTool: unregister,
    };
    const pending = registerWebMCPTools(MANIFEST, { modelContext: asyncCtx, signal: abortCtrl.signal });
    await vi.waitFor(() => expect(asyncCtx.registerTool).toHaveBeenCalledTimes(1));
    abortCtrl.abort();
    resolveRegister?.();
    const handle = await pending;
    expect(handle.tools).toEqual([]);
    expect(unregister).toHaveBeenCalledWith("delete_item");
  });
});
