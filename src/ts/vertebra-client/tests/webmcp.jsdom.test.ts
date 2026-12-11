// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MCP_PROTOCOL_VERSION } from "../src/agent/index";
import {
  isRequestCompatibleSignal,
  MCP_CONFIRMATION_REQUIRED_CODE,
  MCP_CONFIRMATION_TOKEN_META_KEY,
} from "../src/agent/mcp_protocol";
import {
  type RegisterWebMCPOptions,
  registerWebMCPTools,
  WebMCPConfirmationDeclinedError,
  type WebMCPConfirmationRequest,
  type WebMCPManifest,
} from "../src/webmcp";

interface RecordedRequest {
  readonly url: string;
  readonly method: string;
  readonly headers: Headers;
  readonly body: string;
}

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

function decisions(recorded: readonly RecordedRequest[]): RecordedRequest[] {
  return recorded.filter((request) => request.url.includes("/agent/confirmations/"));
}

function toolCalls(recorded: readonly RecordedRequest[]): RecordedRequest[] {
  return recorded.filter((request) => request.body.includes('"tools/call"'));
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
    expect(isRequestCompatibleSignal(controller.signal)).toBe(false);
    const handle = await registerOnDefaultFetch(() => true);

    const out = await handle.tools[0]?.execute({ id: 42 }, { signal: controller.signal });

    expect(out).toEqual({ deleted: true });
    expect(typeErrors).toEqual([]);
    expect(recorded).toHaveLength(3);
    const [decision] = decisions(recorded);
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
    expect(isRequestCompatibleSignal(controller.signal)).toBe(false);
    const handle = await registerOnDefaultFetch(() => false);

    const err = await handle.tools[0]?.execute({ id: 42 }, { signal: controller.signal }).catch((caught) => caught);

    expect(err).toBeInstanceOf(WebMCPConfirmationDeclinedError);
    expect((err as WebMCPConfirmationDeclinedError).confirmationToken).toBe(TOKEN);
    expect(typeErrors).toEqual([]);
    const sent = decisions(recorded);
    expect(sent.map((request) => request.body)).toEqual([JSON.stringify({ decision: "reject" })]);
    expect(sent[0]?.headers.get("x-csrf-token")).toBe(CSRF_TOKEN);
    expect(toolCalls(recorded)).toHaveLength(1);
    handle.dispose();
  });

  it("hands onConfirm a live call signal and the browser requestUserInteraction", async () => {
    const controller = jsdomAbortController();
    expect(isRequestCompatibleSignal(controller.signal)).toBe(false);
    const requestUserInteraction = async (callback: () => Promise<boolean> | boolean): Promise<boolean> => callback();
    const prompts: Array<{ request: WebMCPConfirmationRequest; abortedAtPrompt: boolean | undefined }> = [];
    const handle = await registerOnDefaultFetch((request) => {
      prompts.push({ request, abortedAtPrompt: request.signal?.aborted });
      return true;
    });

    await handle.tools[0]?.execute({ id: 42 }, { signal: controller.signal, requestUserInteraction });

    expect(prompts).toHaveLength(1);
    expect(prompts[0]?.abortedAtPrompt).toBe(false);
    expect(prompts[0]?.request.requestUserInteraction).toBe(requestUserInteraction);
    expect(prompts[0]?.request.confirmationToken).toBe(TOKEN);
    handle.dispose();
  });

  it("rejects with the abort reason and posts no decision when aborted before approval", async () => {
    const controller = jsdomAbortController();
    expect(isRequestCompatibleSignal(controller.signal)).toBe(false);
    const reason = new Error("page navigated away");
    const handle = await registerOnDefaultFetch(() => {
      controller.abort(reason);
      return true;
    });

    await expect(handle.tools[0]?.execute({ id: 42 }, { signal: controller.signal })).rejects.toBe(reason);
    expect(decisions(recorded)).toEqual([]);
    expect(toolCalls(recorded)).toHaveLength(1);
    handle.dispose();
  });

  it("throws WebMCPConfirmationDeclinedError and posts no decision when aborted before a decline", async () => {
    const controller = jsdomAbortController();
    expect(isRequestCompatibleSignal(controller.signal)).toBe(false);
    const handle = await registerOnDefaultFetch(() => {
      controller.abort(new Error("page navigated away"));
      return false;
    });

    await expect(handle.tools[0]?.execute({ id: 42 }, { signal: controller.signal })).rejects.toBeInstanceOf(
      WebMCPConfirmationDeclinedError,
    );
    expect(decisions(recorded)).toEqual([]);
    handle.dispose();
  });

  it("fetches the manifest on the default fetch with a jsdom-realm registration signal", async () => {
    const controller = jsdomAbortController();
    expect(isRequestCompatibleSignal(controller.signal)).toBe(false);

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
    expect(isRequestCompatibleSignal(controller.signal)).toBe(false);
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
    expect(isRequestCompatibleSignal(controller.signal)).toBe(false);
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
});
