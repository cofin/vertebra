import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import manifest from "../package.json";
import { HttpClient } from "../src/client/client";
import { TimeoutError, ValidationError } from "../src/client/errors";
import { computeBackoffDelay } from "../src/client/retry";
import { HotReloadClient } from "../src/hmr/index";
import * as rootExports from "../src/index";
import { WebSocketClient, type WebSocketConnection, type WebSocketConnector } from "../src/websocket";

const packageDir = fileURLToPath(new URL("../", import.meta.url));
const dist = path.join(packageDir, "dist");
const wheel = path.resolve(packageDir, "../../python/vertebra/server/_js/bundle");

function staticModules(entry: string): Map<string, string> {
  const modules = new Map<string, string>();
  const visit = (file: string) => {
    if (modules.has(file)) return;
    const source = readFileSync(file, "utf8");
    modules.set(file, source);
    for (const match of source.matchAll(/\b(?:import|export)\s*(?:[^;"']*?from\s*)?["'](\.[^"']+)["']/g)) {
      if (match[1]) visit(path.resolve(path.dirname(file), match[1]));
    }
  };
  visit(entry);
  return modules;
}

describe.runIf(existsSync(dist))("built client", () => {
  it("packs every declared JavaScript entry and declaration without source maps or decorator helpers", () => {
    expect(Object.keys(manifest.exports)).toHaveLength(27);
    for (const subpath of [
      "./sse",
      "./websocket",
      "./ords",
      "./ords/apex",
      "./agent/mcp",
      "./agent/a2a",
      "./agent/a2ui",
      "./agent/stream",
      "./agent/workflow",
    ]) {
      expect(manifest.exports).toHaveProperty(subpath);
    }
    expect(Object.keys(manifest.exports).filter((key) => key.endsWith("/apex"))).toEqual(["./ords/apex"]);
    for (const entry of Object.values(manifest.exports)) {
      for (const relative of [entry.import, entry.types]) {
        const built = path.resolve(packageDir, relative);
        expect(existsSync(built), built).toBe(true);
        if (existsSync(wheel)) {
          const bundled = path.join(wheel, path.relative(dist, built));
          expect(readFileSync(bundled).equals(readFileSync(built)), bundled).toBe(true);
        }
      }
    }
    for (const directory of [dist, wheel].filter((dir) => existsSync(dir))) {
      const files = readdirSync(directory, { recursive: true, encoding: "utf8" });
      expect(files.filter((file) => file.endsWith(".map"))).toEqual([]);
      for (const file of files.filter((file) => file.endsWith(".js"))) {
        const source = readFileSync(path.join(directory, file), "utf8");
        expect(source.length, file).toBeGreaterThan(0);
        expect(source, file).not.toMatch(/Symbol\.metadata|Already initialized|addInitializer|\/\/# sourceMappingURL=/);
      }
    }
  });

  it("uses Angular's imported Injectable directly after minification", () => {
    const angular = readFileSync(path.join(dist, "angular/index.js"), "utf8");
    const binding = /import\s*\{[^}]*\bInjectable\b(?:\s+as\s+([\w$]+))?[^}]*\}\s*from\s*['"]@angular\/core['"]/.exec(
      angular,
    );
    expect(binding).not.toBeNull();
    expect(angular).toContain(`${binding?.[1] ?? "Injectable"}({providedIn:"root"})(`);
  });

  it("loads the WebSocket protocol only through a dynamic import from React's HTTP client", () => {
    const modules = staticModules(path.join(dist, "react/index.js"));
    const protocol = ["vertebra.livestate.v1", "wsct."];
    for (const [file, source] of modules) {
      for (const literal of protocol) expect(source, file).not.toContain(literal);
    }
    const http = [...modules].find(([, source]) => source.includes("/__vertebra/ws"));
    if (!http) throw new Error("Missing HttpClient chunk");
    const lazy = /\bimport\(["'](\.[^"']+)["']\)/.exec(http[1])?.[1];
    if (!lazy) throw new Error("Missing dynamic import in HttpClient");
    const websocket = staticModules(path.resolve(path.dirname(http[0]), lazy));
    for (const literal of protocol)
      expect([...websocket.values()].some((source) => source.includes(literal))).toBe(true);
  });
});

describe("HttpClient", () => {
  let client: HttpClient;

  beforeEach(() => {
    client = new HttpClient({ baseURL: "http://api.test" });
    vi.stubGlobal("fetch", vi.fn());
  });

  it("exports canonical domain names from root", () => {
    expect(rootExports.computeBackoffDelay).toBe(computeBackoffDelay);
    expect(rootExports.HttpClient).toBe(HttpClient);
    expect(rootExports.WebSocketClient).toBe(WebSocketClient);
    expect(rootExports.HotReloadClient).toBe(HotReloadClient);
    const names = [
      "ACPClient",
      "ACPClientError",
      "ACP_PROTOCOL_VERSION",
      "A2AClient",
      "A2UISurfaceStore",
      "AgentStreamClient",
      "MCPClient",
      "MCPClientError",
      "WorkflowLiveSubscriber",
      "projectA2UISurface",
      "renderA2UISurfaceToHtml",
      "ApexRegion",
      "ApexOfflineOutbox",
      "ORDSClient",
      "ORDSError",
      "encodeOrdsQbe",
      "ArrowStreamClient",
      "ARROW_STREAM_MIME",
      "ClientError",
      "NetworkError",
      "TimeoutError",
      "ServerError",
      "ValidationError",
      "throwParsedError",
      "csrfFetch",
      "createCsrfFetch",
      "getCsrfToken",
      "isTrustedOrigin",
      "DEFAULT_CSRF_COOKIE_NAME",
      "DEFAULT_CSRF_HEADER_NAME",
      "initHotReload",
      "LiveStateClient",
      "HybridLogicalClock",
      "OfflineDeltaQueue",
      "StateOpcode",
      "fnv1aFieldId",
      "fnv1aStateId",
      "createRoutes",
      "routeUrl",
      "wsUrl",
      "interpolateRoutePath",
      "SseClient",
      "SessionStore",
      "store",
      "TraceContext",
      "WASMClient",
      "WASM_MAGIC_BYTES",
      "registerWebMCPTools",
      "WebMCPConfirmationDeclinedError",
    ] satisfies (keyof typeof rootExports)[];
    for (const name of names) expect(rootExports).toHaveProperty(name, expect.anything());
  });

  it("accepts the root client types in a request returning a typed response", async () => {
    const retry = { maxAttempts: 0 } satisfies rootExports.RetryConfig;
    const config = { baseURL: "https://api.test", retry } satisfies rootExports.ClientConfig;
    const options = { timeout: 50 } satisfies rootExports.ClientCallOptions;
    vi.mocked(fetch).mockResolvedValueOnce(Response.json({ id: 42 }));
    const response = (await new HttpClient(config).callWithResponse<undefined, { id: number }>(
      "GET",
      "/user",
      undefined,
      options,
    )) satisfies rootExports.RouteResponse<{ id: number }>;
    expect(response.data.id).toBe(42);
  });

  it("routeUrl and wsUrl support RouteRegistry contracts from root export", () => {
    const httpRoutes = {
      "users.get": { method: "GET", path: "/users/{id}" },
    } as const satisfies rootExports.RouteRegistry;
    const wsRoutes = {
      ws_rooms: { method: "WS", path: "/ws/rooms/{room_id}" },
    } as const satisfies rootExports.RouteRegistry;

    expect(rootExports.routeUrl(httpRoutes, "users.get", { id: 42 }, { query: { active: true, skip: null } })).toBe(
      "/users/42?active=true",
    );
    expect(rootExports.wsUrl(wsRoutes, "ws_rooms", { room_id: "lobby" }, { baseUrl: "http://localhost:8000" })).toBe(
      "ws://localhost:8000/ws/rooms/lobby",
    );
    expect(() => rootExports.routeUrl(httpRoutes, "nope" as keyof typeof httpRoutes)).toThrow("Unknown route: nope");
    expect(() => rootExports.wsUrl(wsRoutes, "nope_ws" as keyof typeof wsRoutes)).toThrow(
      "Unknown WebSocket route: nope_ws",
    );

    const flat = { "users.get": "/users/{id}" } as const;
    const _rejectFlat = () =>
      // @ts-expect-error flat string map is rejected by RouteRegistry
      rootExports.routeUrl(flat, "users.get");
    expect(typeof _rejectFlat).toBe("function");
  });

  it("interpolates path parameters correctly", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(
      new Response(JSON.stringify({ id: 123 }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );

    await client.call("GET", "/users/{id}", { id: 123 });

    expect(mockFetch).toHaveBeenCalledWith(expect.stringContaining("/users/123"), expect.any(Object));
  });

  it("interpolates and URL-encodes path parameters for POST while omitting them from body", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );

    await client.call("POST", "/users/{id}/profile", { id: "user 42/special", role: "admin" });

    expect(mockFetch).toHaveBeenCalledWith(
      expect.stringContaining("/users/user%2042%2Fspecial/profile"),
      expect.objectContaining({
        method: "POST",
        body: JSON.stringify({ role: "admin" }),
      }),
    );
  });

  it("returns undefined on 204 No Content or empty bodies without throwing SyntaxError", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(
      new Response(null, {
        status: 204,
        headers: { "Content-Length": "0" },
      }),
    );

    const res = await client.callWithResponse("DELETE", "/items/1");
    expect(res.status).toBe(204);
    expect(res.data).toBeUndefined();
  });

  it("preserves string correlation IDs in X-Request-ID", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: {
          "Content-Type": "application/json",
          "X-Request-ID": "req-abc-123",
        },
      }),
    );

    const res = await client.callWithResponse("GET", "/ping");
    expect(res.requestId).toBe("req-abc-123");
  });

  it("appends remaining params as query string for GET", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(
      new Response(JSON.stringify([]), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );

    await client.call("GET", "/search", { q: "vertebra", page: 1 });

    const url = mockFetch.mock.calls[0]?.[0] as string;
    expect(url).toContain("q=vertebra");
    expect(url).toContain("page=1");
  });

  it("throws TimeoutError on abort", async () => {
    // Disable retries so abort throws immediately
    const noRetryClient = new HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockImplementation(() => {
      const error = new Error("Abort");
      error.name = "AbortError";
      return Promise.reject(error);
    });

    await expect(noRetryClient.call("GET", "/slow")).rejects.toThrow(TimeoutError);
  });

  it("handles non-JSON error responses", async () => {
    // Disable retries — 500 is retryable by default
    const noRetryClient = new HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(
      new Response("Server Error", {
        status: 500,
        statusText: "Internal Server Error",
      }),
    );

    await expect(noRetryClient.call("GET", "/error")).rejects.toThrow("Internal Server Error");
  });

  it("retries on retryable status codes", async () => {
    const mockFetch = vi.mocked(fetch);
    // First call: 503, second call: 200
    mockFetch.mockResolvedValueOnce(new Response("", { status: 503 })).mockResolvedValueOnce(
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );

    const result = await client.call("GET", "/flaky");
    expect(result).toEqual({ ok: true });
    expect(mockFetch).toHaveBeenCalledTimes(2);
  });

  it("does not retry non-retryable status codes", async () => {
    const noRetryClient = new HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(
      new Response(JSON.stringify({ message: "Forbidden" }), {
        status: 403,
        headers: { "Content-Type": "application/json" },
      }),
    );

    await expect(noRetryClient.call("GET", "/forbidden")).rejects.toThrow("Forbidden");
    expect(mockFetch).toHaveBeenCalledTimes(1);
  });

  it("coalesces concurrent and late unauthorized requests into one refresh", async () => {
    let token = "old";
    let releaseLate: ((response: Response) => void) | undefined;
    const onUnauthorized = vi.fn(async () => {
      token = "new";
      return true;
    });
    const authenticated = new HttpClient({
      baseURL: "https://api.test",
      getAccessToken: async () => token,
      onUnauthorized,
      credentials: "omit",
      retry: { maxAttempts: 0 },
    });
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockImplementation(async (url, options) => {
      const bearer = new Headers(options?.headers).get("authorization");
      expect(options?.credentials).toBe("omit");
      expect(options?.redirect).toBe("manual");
      if (bearer === "Bearer old" && String(url).endsWith("/late")) {
        return new Promise<Response>((resolve) => {
          releaseLate = resolve;
        });
      }
      return bearer === "Bearer new" ? new Response("ok") : new Response(null, { status: 401 });
    });

    const late = authenticated.call("GET", "/late");
    await expect(authenticated.call("GET", "/first")).resolves.toBe("ok");
    if (!releaseLate) throw new Error("expected late response resolver");
    releaseLate(new Response(null, { status: 401 }));
    await expect(late).resolves.toBe("ok");
    expect(onUnauthorized).toHaveBeenCalledOnce();
    expect(mockFetch).toHaveBeenCalledTimes(4);
  });

  it("retries mutations only when enabled per request and never refreshes an explicit header", async () => {
    const getAccessToken = vi.fn(() => "managed");
    const onUnauthorized = vi.fn(async () => true);
    const authenticated = new HttpClient({ baseURL: "https://api.test", getAccessToken, onUnauthorized });
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(new Response(null, { status: 401 }));
    await expect(authenticated.call("POST", "/orders", {})).rejects.toMatchObject({ status: 401 });
    expect(onUnauthorized).not.toHaveBeenCalled();

    mockFetch.mockResolvedValueOnce(new Response(null, { status: 401 })).mockResolvedValueOnce(new Response("ok"));
    await expect(authenticated.call("POST", "/orders", {}, { retryUnauthorized: true })).resolves.toBe("ok");
    expect(onUnauthorized).toHaveBeenCalledOnce();

    mockFetch.mockResolvedValueOnce(new Response(null, { status: 401 }));
    await expect(
      authenticated.call("GET", "/orders", undefined, { headers: { authorization: "Bearer explicit" } }),
    ).rejects.toMatchObject({ status: 401 });
    expect(new Headers(mockFetch.mock.lastCall?.[1]?.headers).get("authorization")).toBe("Bearer explicit");
    expect(onUnauthorized).toHaveBeenCalledOnce();
    expect(getAccessToken).toHaveBeenCalledTimes(3);
  });

  it("refreshes the token actually rejected after a delayed credential read", async () => {
    let token = "first";
    let release: ((value: string) => void) | undefined;
    const delayed = new Promise<string>((resolve) => {
      release = resolve;
    });
    const getAccessToken = vi.fn<() => string | Promise<string>>(() => token).mockImplementationOnce(() => delayed);
    const refresh = vi.fn(async () => {
      token = token === "first" ? "second" : "third";
      return true;
    });
    const client = new HttpClient({ baseURL: "https://api.test", getAccessToken, onUnauthorized: refresh });
    vi.mocked(fetch).mockImplementation(async (url, options) => {
      const sent = new Headers(options?.headers).get("authorization");
      const denied = String(url).endsWith("/fast") ? sent === "Bearer first" : sent === "Bearer second";
      return denied ? new Response(null, { status: 401 }) : new Response("ok");
    });

    const slow = client.call("GET", "/slow");
    await expect(client.call("GET", "/fast")).resolves.toBe("ok");
    if (!release) throw new Error("expected delayed credential resolver");
    release(token);
    await expect(slow).resolves.toBe("ok");
    expect(refresh).toHaveBeenCalledTimes(2);
  });

  it("lets a caller abort during a shared refresh and avoids replay after logout", async () => {
    let token: string | null = "old";
    let complete: ((refreshed: boolean) => void) | undefined;
    const refreshing = new Promise<boolean>((resolve) => {
      complete = resolve;
    });
    const onUnauthorized = vi.fn(() => refreshing);
    const authenticated = new HttpClient({
      baseURL: "https://api.test",
      getAccessToken: () => token,
      onUnauthorized,
    });
    const signal = new AbortController();
    const stop = new DOMException("Stopped by caller", "AbortError");
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockImplementation(async () => new Response(null, { status: 401 }));

    const stopped = expect(authenticated.call("GET", "/canceled", undefined, { signal: signal.signal })).rejects.toBe(
      stop,
    );
    const active = expect(authenticated.call("GET", "/other")).rejects.toMatchObject({ status: 401 });
    await vi.waitFor(() => expect(onUnauthorized).toHaveBeenCalledOnce());
    signal.abort(stop);
    await stopped;
    token = null;
    if (!complete) throw new Error("expected refresh resolver");
    complete(true);
    await active;
    expect(mockFetch).toHaveBeenCalledTimes(2);
  });

  it("rejects a network-path reference outside the configured auth origin before reading the token", async () => {
    const originalLocation = globalThis.location;
    vi.stubGlobal("location", { href: "https://app.test/index.html" });
    try {
      const getAccessToken = vi.fn(() => "managed");
      const sameOrigin = new HttpClient({ baseURL: "", getAccessToken });
      await expect(sameOrigin.call("GET", "//other.test/private")).rejects.toThrow("configured HTTPS origin");
      expect(getAccessToken).not.toHaveBeenCalled();
      expect(fetch).not.toHaveBeenCalled();
    } finally {
      vi.stubGlobal("location", originalLocation);
    }
  });

  it("requires HTTPS for managed bearer and permits HTTP only on explicitly enabled loopback", async () => {
    const getAccessToken = vi.fn(() => "managed");
    const remote = new HttpClient({ baseURL: "http://api.test", allowInsecureLoopback: true, getAccessToken });
    const local = new HttpClient({ baseURL: "http://127.0.0.1:8000", allowInsecureLoopback: true, getAccessToken });
    await expect(remote.call("GET", "/private")).rejects.toThrow("configured HTTPS origin");
    expect(getAccessToken).not.toHaveBeenCalled();
    vi.mocked(fetch).mockResolvedValueOnce(new Response("ok"));
    await expect(local.call("GET", "/private")).resolves.toBe("ok");
    expect(local.getOrigin()).toBe("http://127.0.0.1:8000");
    expect(vi.mocked(fetch).mock.lastCall?.[1]?.credentials).toBe("omit");
  });

  it("requires a managed bearer for the ticket POST and disables status replay per call", async () => {
    let token: string | null = null;
    const client = new HttpClient({ baseURL: "https://api.test", getAccessToken: () => token, credentials: "include" });
    const options = { requireBearer: true, retry: false };
    await expect(client.call("POST", "/ticket", {}, options)).rejects.toThrow("requires a managed bearer token");
    expect(fetch).not.toHaveBeenCalled();
    token = "managed";
    const mocked = vi.mocked(fetch);
    mocked.mockResolvedValueOnce(new Response(null, { status: 503 }));
    await expect(client.call("POST", "/ticket", {}, options)).rejects.toMatchObject({ status: 503 });
    expect(mocked).toHaveBeenCalledOnce();
    expect(mocked.mock.lastCall?.[1]?.credentials).toBe("omit");
  });

  it("enforces transport and redirect safety for an explicit Authorization header", async () => {
    const call = { headers: { Authorization: "Bearer explicit" } };
    const insecure = new HttpClient({ baseURL: "http://api.test" });
    await expect(insecure.call("GET", "/private", undefined, call)).rejects.toThrow("configured HTTPS origin");
    expect(fetch).not.toHaveBeenCalled();
    const secure = new HttpClient({ baseURL: "https://api.test" });
    const mocked = vi.mocked(fetch);
    mocked.mockResolvedValueOnce(new Response(null, { status: 307, headers: { Location: "/other" } }));
    await expect(secure.call("GET", "/private", undefined, call)).rejects.toMatchObject({ status: 307 });
    expect(mocked.mock.lastCall?.[1]).toMatchObject({ credentials: "omit", redirect: "manual" });
  });

  it("replays a bearer POST after a network or status failure only when its caller opts in", async () => {
    const client = new HttpClient({
      baseURL: "https://api.test",
      getAccessToken: () => "secret",
      retry: { initialDelay: 1 },
    });
    const mocked = vi.mocked(fetch);
    mocked.mockResolvedValueOnce(new Response(null, { status: 503 }));
    await expect(client.call("POST", "/private", {})).rejects.toMatchObject({ status: 503 });
    expect(mocked).toHaveBeenCalledOnce();
    mocked.mockResolvedValueOnce(new Response(null, { status: 503 })).mockResolvedValueOnce(new Response("ok"));
    await expect(client.call("POST", "/private", {}, { retry: true })).resolves.toBe("ok");
    expect(mocked).toHaveBeenCalledTimes(3);
  });

  it("parses the configured base URL once across bearer calls and skips URL parsing for simple origin paths", async () => {
    const RealURL = globalThis.URL;
    const parsed: string[] = [];
    class CountingURL extends RealURL {
      constructor(url: string | URL, base?: string | URL) {
        super(url, base);
        parsed.push(String(url));
      }
    }
    vi.stubGlobal("URL", CountingURL);
    try {
      const bearer = new HttpClient({ baseURL: "https://api.test", getAccessToken: () => "managed" });
      vi.mocked(fetch).mockImplementation(async () => new Response("ok"));
      expect(parsed).toEqual([]);
      for (let call = 0; call < 10; call++) {
        await expect(bearer.call("GET", `/items/${call}?page=${call}#top`)).resolves.toBe("ok");
      }
      expect(bearer.getOrigin()).toBe("https://api.test");
      expect(parsed).toEqual(["https://api.test"]);
      await expect(bearer.call("GET", "/items/user@host")).resolves.toBe("ok");
      expect(parsed).toEqual(["https://api.test", "https://api.test/items/user@host"]);
    } finally {
      vi.stubGlobal("URL", RealURL);
    }
  });

  it.each([
    { name: "drops a token that becomes null", tokens: ["a", null], sent: ["Bearer a", null] },
    { name: "sends a rotated token", tokens: ["a", "b"], sent: ["Bearer a", "Bearer b"] },
  ])("$name on a status retry", async ({ tokens, sent }) => {
    const getAccessToken = vi.fn<() => string | null>();
    for (const token of tokens) getAccessToken.mockReturnValueOnce(token);
    const bearer = new HttpClient({ baseURL: "https://api.test", getAccessToken, retry: { initialDelay: 1 } });
    const seen: (string | null)[] = [];
    vi.mocked(fetch).mockImplementation(async (_url, options) => {
      seen.push(new Headers(options?.headers).get("authorization"));
      return seen.length === 1 ? new Response(null, { status: 503 }) : new Response("ok");
    });

    await expect(bearer.call("GET", "/private", undefined, { retry: true })).resolves.toBe("ok");
    expect(seen).toEqual(sent);
  });

  it("rejects with the caller's abort reason before a synchronous token is read", async () => {
    const getAccessToken = vi.fn(() => "managed");
    const bearer = new HttpClient({ baseURL: "https://api.test", getAccessToken });
    const stop = new DOMException("Stopped by caller", "AbortError");
    await expect(bearer.call("GET", "/private", undefined, { signal: AbortSignal.abort(stop) })).rejects.toBe(stop);
    expect(getAccessToken).not.toHaveBeenCalled();
    expect(fetch).not.toHaveBeenCalled();
  });

  it("normalizes and deduplicates mixed-case headers while preserving caller content-type and accept", async () => {
    const customClient = new HttpClient({
      baseURL: "https://api.test",
      headers: { "x-custom": "1", "Content-Type": "text/plain", Accept: "text/csv" },
    });
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
      );

    await customClient.call("POST", "/items", { name: "widget" });
    expect(mockFetch.mock.calls[0]?.[1]?.headers).toEqual({
      "x-custom": "1",
      "content-type": "text/plain",
      accept: "text/csv",
    });

    await customClient.call(
      "POST",
      "/items",
      { name: "widget" },
      {
        headers: {
          "Content-Type": "text/plain",
          "content-type": "text/xml",
          accept: "text/html",
          "X-Custom": "2",
        },
      },
    );

    const headers = mockFetch.mock.calls[1]?.[1]?.headers as Record<string, string>;
    expect(headers).toEqual({
      "x-custom": "2",
      "content-type": "text/xml",
      accept: "text/html",
    });
  });

  it("defaults content-type and accept to application/json when omitted", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );

    await client.call("POST", "/items", { name: "widget" });
    expect(mockFetch.mock.calls[0]?.[1]?.headers).toEqual({
      "content-type": "application/json",
      accept: "application/json",
    });
  });

  it("passes non-JSON BodyInit payloads directly and drops default content-type for FormData", async () => {
    const mockFetch = vi.mocked(fetch);
    const formData = new FormData();
    formData.append("file", "contents");
    const blob = new Blob(["blob-body"], { type: "text/plain" });
    const buffer = new ArrayBuffer(4);
    const view = new Uint8Array([1, 2, 3]);
    const searchParams = new URLSearchParams({ a: "1", b: "2" });
    const stream = new ReadableStream({
      start(controller) {
        controller.close();
      },
    });

    const cases: Array<{ body: BodyInit; expectJsonContentType: boolean }> = [
      { body: formData, expectJsonContentType: false },
      { body: "plain-text", expectJsonContentType: true },
      { body: blob, expectJsonContentType: true },
      { body: buffer, expectJsonContentType: true },
      { body: view, expectJsonContentType: true },
      { body: searchParams, expectJsonContentType: true },
      { body: stream, expectJsonContentType: true },
    ];

    for (const entry of cases) {
      mockFetch.mockResolvedValueOnce(new Response("ok"));
      await client.call("POST", "/upload", entry.body);
      const call = mockFetch.mock.lastCall?.[1];
      expect(call?.body).toBe(entry.body);
      const headers = call?.headers as Record<string, string>;
      if (entry.expectJsonContentType) {
        expect(headers["content-type"]).toBe("application/json");
      } else {
        expect(headers["content-type"]).toBeUndefined();
      }
    }

    mockFetch.mockResolvedValueOnce(new Response("ok"));
    await client.call("POST", "/upload", formData, {
      headers: { "Content-Type": "multipart/form-data; boundary=custom" },
    });
    expect((mockFetch.mock.lastCall?.[1]?.headers as Record<string, string> | undefined)?.["content-type"]).toBe(
      "multipart/form-data; boundary=custom",
    );
  });

  it.each([
    { contentType: "application/json; charset=utf-8" },
    { contentType: "application/problem+json" },
    { contentType: "application/vnd.api+json; charset=utf-8" },
  ])("decodes JSON responses for $contentType", async ({ contentType }) => {
    vi.mocked(fetch).mockResolvedValueOnce(
      new Response(JSON.stringify({ ok: true, media: contentType }), {
        status: 200,
        headers: { "Content-Type": contentType },
      }),
    );

    await expect(client.call("GET", "/resource")).resolves.toEqual({ ok: true, media: contentType });
  });

  it.each([
    {
      name: "RFC 9457 detail over title",
      payload: { type: "about:blank", title: "Bad Request", detail: "Email must be valid", status: 400 },
      expected: "Email must be valid",
    },
    {
      name: "RFC 9457 title when detail absent",
      payload: { type: "about:blank", title: "Resource Conflict", status: 409 },
      expected: "Resource Conflict",
    },
    {
      name: "legacy message and error fallback",
      payload: { error: "Legacy failure" },
      expected: "Legacy failure",
    },
    {
      name: "non-string truthy detail falling back to title",
      payload: { detail: { code: "E_INVALID" }, title: "Validation Failed", status: 400 },
      expected: "Validation Failed",
    },
    {
      name: "numeric detail falling back to message",
      payload: { detail: 42, message: "Bad input", status: 400 },
      expected: "Bad input",
    },
    {
      name: "array detail falling back to error",
      payload: { detail: ["ignored"], error: "Fallback error", status: 400 },
      expected: "Fallback error",
    },
  ])("decodes $name in throwParsedError", async ({ payload, expected }) => {
    const noRetry = new HttpClient({ baseURL: "http://api.test", retry: { maxAttempts: 0 } });
    vi.mocked(fetch).mockResolvedValueOnce(
      new Response(JSON.stringify(payload), {
        status: Number((payload as { status?: number }).status ?? 400),
        headers: { "Content-Type": "application/problem+json" },
      }),
    );

    await expect(noRetry.call("GET", "/fail")).rejects.toThrow(expected);
  });

  it.each([
    {
      name: "array field_errors",
      payload: { detail: "Invalid payload", field_errors: ["bad"] },
      expectedFields: {},
    },
    {
      name: "string errors",
      payload: { detail: "Invalid payload", errors: "invalid" },
      expectedFields: {},
    },
    {
      name: "plain object field_errors",
      payload: { detail: "Invalid payload", field_errors: { email: ["required"] } },
      expectedFields: { email: ["required"] },
    },
  ])("validates fieldErrors shape for 422 $name", async ({ payload, expectedFields }) => {
    const noRetry = new HttpClient({ baseURL: "http://api.test", retry: { maxAttempts: 0 } });
    vi.mocked(fetch).mockResolvedValueOnce(
      new Response(JSON.stringify(payload), {
        status: 422,
        headers: { "Content-Type": "application/problem+json" },
      }),
    );

    let caught: unknown;
    try {
      await noRetry.call("POST", "/validate");
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(ValidationError);
    expect((caught as ValidationError).fieldErrors).toEqual(expectedFields);
  });

  it.each(["get", "head"])(
    "normalizes lowercase %s method to serialize query parameters without body",
    async (method) => {
      vi.mocked(fetch).mockResolvedValueOnce(
        new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
      );

      await client.call(method, "/search", { q: "vertebra", limit: 5 });

      const [url, init] = vi.mocked(fetch).mock.calls[0] ?? [];
      expect(url).toBe("http://api.test/search?q=vertebra&limit=5");
      expect(init?.body).toBeUndefined();
    },
  );

  it("interpolates router-style placeholders and excludes consumed keys from body and query", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(new Response("ok"))
      .mockResolvedValueOnce(new Response("ok"))
      .mockResolvedValueOnce(new Response("ok"));

    await client.call("get", "/users/:id/posts/{postId:int}", { id: 42, postId: 7, sort: "asc" });
    await client.call("POST", "/users/:id", { id: "alice", role: "admin" });
    await client.call("GET", "/files/{*filepath}", { filepath: "docs/a b/readme.md", raw: 1 });

    expect(mockFetch.mock.calls[0]?.[0]).toBe("http://api.test/users/42/posts/7?sort=asc");
    expect(mockFetch.mock.calls[0]?.[1]?.body).toBeUndefined();
    expect(mockFetch.mock.calls[1]?.[0]).toBe("http://api.test/users/alice");
    expect(mockFetch.mock.calls[1]?.[1]?.body).toBe(JSON.stringify({ role: "admin" }));
    expect(mockFetch.mock.calls[2]?.[0]).toBe("http://api.test/files/docs/a%20b/readme.md?raw=1");
  });

  it.each([
    { path: "/files/{*filepath}", input: { filepath: "docs/../secret" } },
    { path: "/users/{id:int}", input: { id: ".." } },
    { path: "/users/{id:int}", input: { id: "%2e%2e" } },
    { path: "/users/:id", input: { id: ".." } },
    { path: "/users/:id", input: { id: "" } },
  ])("rejects invalid or traversal placeholder input for $path", async ({ path, input }) => {
    await expect(client.call("GET", path, input)).rejects.toThrow(/Invalid route parameter/);
    expect(fetch).not.toHaveBeenCalled();
  });

  it("disables timeout abort timers when timeout is 0 and rejects invalid timeouts", async () => {
    expect(() => new HttpClient({ baseURL: "http://api.test", timeout: -1 })).toThrow(TypeError);
    expect(() => new HttpClient({ baseURL: "http://api.test", timeout: Number.NaN })).toThrow(TypeError);
    await expect(client.call("GET", "/items", undefined, { timeout: -5 })).rejects.toThrow(TypeError);

    vi.useFakeTimers();
    try {
      const noTimeoutClient = new HttpClient({
        baseURL: "http://api.test",
        timeout: 0,
        retry: { maxAttempts: 0 },
      });
      const mockFetch = vi.mocked(fetch);
      mockFetch.mockImplementation(
        (_url, init) =>
          new Promise<Response>((resolve, reject) => {
            init?.signal?.addEventListener("abort", () => {
              const err = new Error("Aborted");
              err.name = "AbortError";
              reject(err);
            });
            setTimeout(() => resolve(new Response("ok")), 60_000);
          }),
      );

      const noTimeoutCall = noTimeoutClient.call("GET", "/slow");
      await vi.advanceTimersByTimeAsync(60_000);
      await expect(noTimeoutCall).resolves.toBe("ok");

      const overrideZeroCall = client.call("GET", "/slow", undefined, { timeout: 0 });
      await vi.advanceTimersByTimeAsync(60_000);
      await expect(overrideZeroCall).resolves.toBe("ok");

      const positiveTimeoutCall = noTimeoutClient.call("GET", "/slow", undefined, { timeout: 25 });
      const assertion = expect(positiveTimeoutCall).rejects.toThrow(TimeoutError);
      await vi.advanceTimersByTimeAsync(25);
      await assertion;
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    { header: "-5", expectedDelay: 0 },
    { header: "120", expectedDelay: 30_000 },
    { header: "1.5", expectedDelay: 1_500 },
  ])("clamps numeric Retry-After '$header' to $expectedDelay ms", async ({ header, expectedDelay }) => {
    vi.useFakeTimers();
    try {
      const mockFetch = vi.mocked(fetch);
      mockFetch
        .mockResolvedValueOnce(new Response(null, { status: 429, headers: { "Retry-After": header } }))
        .mockResolvedValueOnce(new Response("ok"));

      const retryClient = new HttpClient({
        baseURL: "http://api.test",
        timeout: 0,
        retry: { maxAttempts: 1, initialDelay: 500 },
      });
      const pending = retryClient.call("GET", "/rate-limited");
      if (expectedDelay > 0) {
        await vi.advanceTimersByTimeAsync(expectedDelay - 1);
        expect(mockFetch).toHaveBeenCalledTimes(1);
        await vi.advanceTimersByTimeAsync(1);
      } else {
        await vi.advanceTimersByTimeAsync(0);
      }
      await expect(pending).resolves.toBe("ok");
      expect(mockFetch).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it("derives absolute wsURL from relative baseURL, forwards wsOptions, and cleans up on close/dispose", async () => {
    const originalLocation = globalThis.location;
    vi.stubGlobal("location", { href: "https://app.test/dashboard" });
    try {
      const fakeSocket: WebSocketConnection = {
        readyState: 1,
        protocol: "",
        binaryType: "blob",
        onopen: null,
        onclose: null,
        onerror: null,
        onmessage: null,
        send: vi.fn(),
        close: vi.fn(),
      };
      const connectSocket = vi.fn<WebSocketConnector>(() => fakeSocket);
      const wsClient = new HttpClient({
        baseURL: "/api",
        wsOptions: { connectSocket },
      });

      const unsub = wsClient.subscribe("updates", () => undefined);
      await vi.waitFor(() => expect(connectSocket).toHaveBeenCalledTimes(1));
      expect(connectSocket.mock.calls[0]?.[0]).toBe("wss://app.test/api/__vertebra/ws");

      wsClient.close();
      expect(fakeSocket.close).toHaveBeenCalledTimes(1);
      unsub();

      const connectLate = vi.fn<WebSocketConnector>(() => fakeSocket);
      const lateClient = new HttpClient({
        baseURL: "",
        wsOptions: { connectSocket: connectLate },
      });
      lateClient.subscribe("stale", () => undefined);
      lateClient.close();
      await import("../src/websocket");
      await Promise.resolve();
      expect(connectLate).not.toHaveBeenCalled();

      lateClient.subscribe("fresh", () => undefined);
      await vi.waitFor(() => expect(connectLate).toHaveBeenCalledTimes(1));
      expect(connectLate.mock.calls[0]?.[0]).toBe("wss://app.test/__vertebra/ws");
      lateClient.close();
    } finally {
      vi.stubGlobal("location", originalLocation);
    }
  });

  it("falls back to http://localhost when deriving wsURL from relative baseURL without location", async () => {
    const originalLocation = globalThis.location;
    vi.stubGlobal("location", undefined);
    try {
      const fakeSocket: WebSocketConnection = {
        readyState: 1,
        protocol: "",
        binaryType: "blob",
        onopen: null,
        onclose: null,
        onerror: null,
        onmessage: null,
        send: vi.fn(),
        close: vi.fn(),
      };
      const connectSocket = vi.fn<WebSocketConnector>(() => fakeSocket);
      const ssrClient = new HttpClient({
        baseURL: "/api",
        wsOptions: { connectSocket },
      });

      ssrClient.subscribe("updates", () => undefined);
      await vi.waitFor(() => expect(connectSocket).toHaveBeenCalledTimes(1));
      expect(connectSocket.mock.calls[0]?.[0]).toBe("ws://localhost/api/__vertebra/ws");
      ssrClient.close();
    } finally {
      vi.stubGlobal("location", originalLocation);
    }
  });

  it.each([
    { headerName: "Authorization", value: "Bearer test-token-placeholder" },
    { headerName: "authorization", value: "Bearer test-token-placeholder" },
  ])(
    "respects case-insensitive $headerName override by disabling managed auth and rejecting requireBearer",
    async ({ headerName, value }) => {
      const getAccessToken = vi.fn(() => "managed-token");
      const onUnauthorized = vi.fn(async () => true);
      const secure = new HttpClient({ baseURL: "https://api.test", getAccessToken, onUnauthorized });
      const insecure = new HttpClient({ baseURL: "http://api.test" });

      await expect(
        secure.call("POST", "/items", { name: "x" }, { headers: { [headerName]: value }, requireBearer: true }),
      ).rejects.toThrow("requires a managed bearer token");
      await expect(insecure.call("GET", "/items", undefined, { headers: { [headerName]: value } })).rejects.toThrow(
        "configured HTTPS origin",
      );

      const mockFetch = vi.mocked(fetch);
      mockFetch.mockResolvedValueOnce(new Response(null, { status: 401 }));
      await expect(secure.call("GET", "/items", undefined, { headers: { [headerName]: value } })).rejects.toMatchObject(
        { status: 401 },
      );
      expect(getAccessToken).not.toHaveBeenCalled();
      expect(onUnauthorized).not.toHaveBeenCalled();
      expect(new Headers(mockFetch.mock.lastCall?.[1]?.headers).get("authorization")).toBe(value);
      expect(mockFetch.mock.lastCall?.[1]).toMatchObject({ credentials: "omit", redirect: "manual" });
    },
  );

  it("defers baseURL parsing until getOrigin or authenticated verifyAuthTarget runs", async () => {
    const invalid = new HttpClient({ baseURL: "http://[invalid", getAccessToken: () => "test-token-placeholder" });
    expect(() => invalid.getOrigin()).toThrow(TypeError);
    await expect(invalid.call("GET", "/items")).rejects.toThrow(TypeError);
    expect(fetch).not.toHaveBeenCalled();
  });

  it.each([
    { name: "protocol-relative cross-origin path", baseURL: "", path: "//evil.example/steal" },
    { name: "backslash cross-origin path", baseURL: "", path: "/\\evil.example" },
    { name: "userinfo in protocol-relative path", baseURL: "", path: "//user:pass@app.test/api" },
    { name: "userinfo in configured baseURL", baseURL: "https://user:pass@api.test", path: "/items" },
  ])("rejects $name in verifyAuthTarget", async ({ baseURL, path }) => {
    const originalLocation = globalThis.location;
    vi.stubGlobal("location", { href: "https://app.test/index.html" });
    try {
      const getAccessToken = vi.fn(() => "test-token-placeholder");
      const authClient = new HttpClient({ baseURL, getAccessToken });
      await expect(authClient.call("GET", path)).rejects.toThrow(
        "Managed credentials require the configured HTTPS origin or explicit HTTP loopback",
      );
      expect(getAccessToken).not.toHaveBeenCalled();
      expect(fetch).not.toHaveBeenCalled();
    } finally {
      vi.stubGlobal("location", originalLocation);
    }
  });

  it("forces URL parsing fallback for suspicious paths on absolute bases", async () => {
    const RealURL = globalThis.URL;
    const parsed: string[] = [];
    class CountingURL extends RealURL {
      constructor(url: string | URL, base?: string | URL) {
        super(url, base);
        parsed.push(String(url));
      }
    }
    vi.stubGlobal("URL", CountingURL);
    try {
      const authClient = new HttpClient({
        baseURL: "https://api.test",
        getAccessToken: () => "test-token-placeholder",
      });
      vi.mocked(fetch).mockImplementation(async () => new Response("ok"));
      for (const path of ["//evil.example/steal", "/\\evil.example", "https://evil.example/api", "/a://b", "/\tfoo"]) {
        await authClient.call("GET", path);
      }
      expect(parsed).toHaveLength(6);
    } finally {
      vi.stubGlobal("URL", RealURL);
    }
  });

  it("handles GET query params and POST bodies across placeholder and non-placeholder paths", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(
        new Response(JSON.stringify([]), { status: 200, headers: { "Content-Type": "application/json" } }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify([]), { status: 200, headers: { "Content-Type": "application/json" } }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ id: 7 }), { status: 200, headers: { "Content-Type": "application/json" } }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ id: 8 }), { status: 200, headers: { "Content-Type": "application/json" } }),
      );

    await client.call("GET", "/items", { q: "rust", limit: 10, skip: undefined, filter: null });
    await client.call("GET", "/items", { skip: undefined, filter: null });
    await client.call("POST", "/items", { name: "bolt", qty: 3 });
    await client.call("POST", "/users/{id}", { id: 7, name: "ada", active: true });

    expect(mockFetch.mock.calls[0]?.[0]).toBe("http://api.test/items?q=rust&limit=10");
    expect(mockFetch.mock.calls[0]?.[1]?.body).toBeUndefined();
    expect(mockFetch.mock.calls[1]?.[0]).toBe("http://api.test/items");
    expect(mockFetch.mock.calls[1]?.[1]?.body).toBeUndefined();
    expect(mockFetch.mock.calls[2]?.[0]).toBe("http://api.test/items");
    expect(mockFetch.mock.calls[2]?.[1]?.body).toBe(JSON.stringify({ name: "bolt", qty: 3 }));
    expect(mockFetch.mock.calls[3]?.[0]).toBe("http://api.test/users/7");
    expect(mockFetch.mock.calls[3]?.[1]?.body).toBe(JSON.stringify({ name: "ada", active: true }));
  });

  it("omits request body when POST is called with an empty object on plain or placeholder paths", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ ok: true }), { status: 200, headers: { "Content-Type": "application/json" } }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ ok: true }), { status: 200, headers: { "Content-Type": "application/json" } }),
      );

    await client.call("POST", "/items", {});
    await client.call("POST", "/items/{id}", {});

    expect(mockFetch.mock.calls[0]?.[0]).toBe("http://api.test/items");
    expect(mockFetch.mock.calls[0]?.[1]?.body).toBeUndefined();
    expect(mockFetch.mock.calls[1]?.[0]).toBe("http://api.test/items/{id}");
    expect(mockFetch.mock.calls[1]?.[1]?.body).toBeUndefined();
  });

  it("validates default and per-request headers immediately as TypeError without retrying as NetworkError", async () => {
    expect(() => new HttpClient({ baseURL: "http://api.test", headers: { "Bad Header": "value" } })).toThrow(TypeError);
    expect(() => new HttpClient({ baseURL: "http://api.test", headers: { "X-Test": "line1\r\nline2" } })).toThrow(
      TypeError,
    );

    const mockFetch = vi.mocked(fetch);
    const retryingClient = new HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 3, initialDelay: 1 },
    });

    await expect(
      retryingClient.call("GET", "/items", undefined, { headers: { "Bad Header": "value" } }),
    ).rejects.toThrow(TypeError);
    await expect(
      retryingClient.call("GET", "/items", undefined, { headers: { "X-Test": "bad\u0100value" } }),
    ).rejects.toThrow(TypeError);
    expect(mockFetch).not.toHaveBeenCalled();
  });
});

describe("computeBackoffDelay", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it.each([
    { attempt: 0, base: 1000, cap: 30_000, low: 500, high: 1000 },
    { attempt: 3, base: 1000, cap: 30_000, low: 4000, high: 8000 },
    { attempt: 10, base: 1000, cap: 5000, low: 2500, high: 5000 },
    { attempt: 2000, base: 1000, cap: 5000, low: 2500, high: 5000 },
  ])("spreads attempt $attempt across [$low, $high] with equal jitter", ({ attempt, base, cap, low, high }) => {
    const random = vi.spyOn(Math, "random");
    random.mockReturnValue(0);
    expect(computeBackoffDelay(attempt, base, cap)).toBe(low);
    random.mockReturnValue(0.5);
    expect(computeBackoffDelay(attempt, base, cap)).toBe((low + high) / 2);
    random.mockReturnValue(0.999);
    const top = computeBackoffDelay(attempt, base, cap);
    expect(Number.isFinite(top)).toBe(true);
    expect(top).toBeCloseTo(high, -1);
    expect(top).toBeLessThanOrEqual(high);
  });

  it("keeps unmocked delays inside the capped range and distinct across calls", () => {
    const delays = Array.from({ length: 200 }, () => computeBackoffDelay(10, 1000, 5000));
    expect(Math.min(...delays)).toBeGreaterThanOrEqual(2500);
    expect(Math.max(...delays)).toBeLessThanOrEqual(5000);
    expect(new Set(delays).size).toBeGreaterThan(100);
  });
});

describe("HttpClient replay safety and CSRF policy", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("does not replay POST or PUT by default without bearer, and allows replay with Idempotency-Key or explicit retry", async () => {
    const mockFetch = vi.fn<typeof fetch>();
    vi.stubGlobal("fetch", mockFetch);
    const client = new HttpClient({
      baseURL: "https://api.test",
      retry: { maxAttempts: 2, initialDelay: 0 },
    });

    mockFetch.mockResolvedValueOnce(new Response("unavailable", { status: 503 }));
    await expect(client.call("POST", "/orders", { item: 1 })).rejects.toThrow();
    expect(mockFetch).toHaveBeenCalledTimes(1);

    mockFetch.mockResolvedValueOnce(new Response("unavailable", { status: 503 }));
    await expect(client.call("PUT", "/orders/1", { item: 2 })).rejects.toThrow();
    expect(mockFetch).toHaveBeenCalledTimes(2);

    mockFetch
      .mockResolvedValueOnce(new Response("unavailable", { status: 503 }))
      .mockResolvedValueOnce(Response.json({ ok: true }));
    await expect(
      client.call("POST", "/orders", { item: 3 }, { headers: { "iDeMpOtEnCy-KeY": "req-123" } }),
    ).resolves.toEqual({ ok: true });
    expect(mockFetch).toHaveBeenCalledTimes(4);

    mockFetch.mockResolvedValueOnce(new Response("unavailable", { status: 503 }));
    await expect(
      client.call("POST", "/orders", { item: 4 }, { headers: { "Idempotency-Key": "   " } }),
    ).rejects.toThrow();
    expect(mockFetch).toHaveBeenCalledTimes(5);

    mockFetch
      .mockResolvedValueOnce(new Response("unavailable", { status: 503 }))
      .mockResolvedValueOnce(new Response(null, { status: 204 }));
    await expect(client.call("HEAD", "/health")).resolves.toBeUndefined();
    expect(mockFetch).toHaveBeenCalledTimes(7);

    mockFetch.mockResolvedValueOnce(new Response("unavailable", { status: 503 }));
    await expect(client.call("GET", "/items", undefined, { retry: false })).rejects.toThrow();
    expect(mockFetch).toHaveBeenCalledTimes(8);
  });

  it("snapshots mutable byte views and URLSearchParams on replayable calls and sends ReadableStream or FormData once", async () => {
    const sentBytes: number[][] = [];
    const mockFetch = vi.fn<typeof fetch>().mockImplementation(async (_url, init) => {
      if (init?.body instanceof Uint8Array) {
        sentBytes.push(Array.from(init.body));
      }
      if (sentBytes.length === 1) {
        return new Response("retry", { status: 503 });
      }
      return Response.json({ ok: true });
    });
    vi.stubGlobal("fetch", mockFetch);
    const client = new HttpClient({
      baseURL: "https://api.test",
      retry: { maxAttempts: 2, initialDelay: 0 },
    });

    const bytes = new Uint8Array([1, 2, 3]);
    const promise = client.call("POST", "/bin", bytes, { retry: true });
    bytes[0] = 99;
    await expect(promise).resolves.toEqual({ ok: true });
    expect(sentBytes).toEqual([
      [1, 2, 3],
      [1, 2, 3],
    ]);

    const stream = new ReadableStream({
      start(controller) {
        controller.enqueue(new Uint8Array([1]));
        controller.close();
      },
    });
    mockFetch.mockResolvedValueOnce(new Response("fail", { status: 503 }));
    await expect(client.call("POST", "/stream", stream, { retry: true })).rejects.toThrow();
    expect(mockFetch).toHaveBeenCalledTimes(3);

    const lockedStream = new ReadableStream({ start: () => undefined });
    lockedStream.getReader();
    await expect(client.call("POST", "/stream", lockedStream)).rejects.toThrow(TypeError);
    expect(mockFetch).toHaveBeenCalledTimes(3);

    const form = new FormData();
    form.append("k", "v");
    mockFetch.mockResolvedValueOnce(new Response("fail", { status: 503 }));
    await expect(client.call("POST", "/form", form, { retry: true })).rejects.toThrow();
    expect(mockFetch).toHaveBeenCalledTimes(4);
  });

  it("applies retry: false and retryUnauthorized: false vetoes to 401 refresh", async () => {
    const onUnauthorized = vi.fn().mockResolvedValue(true);
    const mockFetch = vi.fn<typeof fetch>().mockImplementation(async () => new Response("unauth", { status: 401 }));
    vi.stubGlobal("fetch", mockFetch);
    const client = new HttpClient({
      baseURL: "https://api.test",
      getAccessToken: () => "tok",
      onUnauthorized,
      retry: { maxAttempts: 1, initialDelay: 0 },
    });

    await expect(client.call("GET", "/secret", undefined, { retry: false })).rejects.toMatchObject({ status: 401 });
    expect(onUnauthorized).not.toHaveBeenCalled();

    await expect(client.call("GET", "/secret", undefined, { retryUnauthorized: false })).rejects.toMatchObject({
      status: 401,
    });
    expect(onUnauthorized).not.toHaveBeenCalled();

    await expect(
      client.call("GET", "/secret", undefined, { retry: false, retryUnauthorized: true }),
    ).rejects.toMatchObject({ status: 401 });
    await expect(
      client.call("POST", "/secret", { a: 1 }, { retry: false, retryUnauthorized: true }),
    ).rejects.toMatchObject({ status: 401 });
    expect(onUnauthorized).not.toHaveBeenCalled();
    expect(mockFetch).toHaveBeenCalledTimes(4);
  });

  it("routes non-bearer attempts through csrfFetch when csrf is enabled and rotates tokens on keyed replays", async () => {
    let cookieToken = "tok-1";
    vi.stubGlobal("document", {
      get cookie() {
        return `vtb_csrf=${cookieToken}`;
      },
    });
    vi.stubGlobal("location", { origin: "https://api.test", href: "https://api.test/" });

    const seenCsrf: Array<string | null> = [];
    const seenRedirects: Array<RequestRedirect | undefined> = [];
    let callCount = 0;
    const mockFetch = vi.fn<typeof fetch>().mockImplementation(async (_url, init) => {
      callCount += 1;
      const headers = new Headers(init?.headers);
      seenCsrf.push(headers.get("x-csrf-token"));
      seenRedirects.push(init?.redirect);
      if (callCount === 1) {
        cookieToken = "tok-2";
        return new Response("retry", { status: 503 });
      }
      return Response.json({ ok: true });
    });
    vi.stubGlobal("fetch", mockFetch);

    const client = new HttpClient({
      baseURL: "https://api.test",
      csrf: true,
      retry: { maxAttempts: 1, initialDelay: 0 },
    });

    await expect(client.call("POST", "/items", { a: 1 }, { headers: { "Idempotency-Key": "k-1" } })).resolves.toEqual({
      ok: true,
    });
    expect(seenCsrf).toEqual(["tok-1", "tok-2"]);
    expect(seenRedirects).toEqual(["error", "error"]);

    seenCsrf.length = 0;
    await client.call("GET", "/items");
    expect(seenCsrf).toEqual([null]);

    const untrustedClient = new HttpClient({
      baseURL: "https://other.test",
      csrf: true,
      retry: { maxAttempts: 0 },
    });
    seenCsrf.length = 0;
    await untrustedClient.call("POST", "/items", { a: 1 });
    expect(seenCsrf).toEqual([null]);

    const bearerClient = new HttpClient({
      baseURL: "https://api.test",
      csrf: true,
      getAccessToken: () => "bearer-tok",
      retry: { maxAttempts: 0 },
    });
    seenCsrf.length = 0;
    await bearerClient.call("POST", "/items", { a: 1 }, { requireBearer: true });
    expect(seenCsrf).toEqual([null]);
  });

  it("preserves unsafe 64-bit X-Request-ID integers as strings while parsing safe integers", async () => {
    const unsafeId = "9007199254740993";
    vi.stubGlobal(
      "fetch",
      vi
        .fn()
        .mockResolvedValueOnce(Response.json({ ok: 1 }, { headers: { "X-Request-ID": unsafeId } }))
        .mockResolvedValueOnce(Response.json({ ok: 2 }, { headers: { "X-Request-ID": "42" } })),
    );
    const client = new HttpClient({ baseURL: "https://api.test", retry: { maxAttempts: 0 } });
    const big = await client.callWithResponse("GET", "/big");
    expect(big.requestId).toBe(unsafeId);
    const small = await client.callWithResponse("GET", "/small");
    expect(small.requestId).toBe(42);
  });

  it("validates 422 fieldErrors entries, strips parameterized FormData content-type, rejects hex Retry-After, and cancels bodies on replay throw", async () => {
    const malformedBody = JSON.parse(
      '{"detail":"bad","field_errors":{"email":["required"],"mixed":["a",123],"__proto__":["x"],"constructor":["y"],"bad":"str"}}',
    );
    const mockFetch = vi.fn().mockResolvedValueOnce(Response.json(malformedBody, { status: 422 }));
    vi.stubGlobal("fetch", mockFetch);
    const client = new HttpClient({
      baseURL: "https://api.test",
      headers: { "Content-Type": "application/json; charset=utf-8" },
      retry: { maxAttempts: 0 },
    });
    await expect(client.call("POST", "/users", {})).rejects.toMatchObject({
      fieldErrors: { email: ["required"] },
    });
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();

    const fd = new FormData();
    fd.append("file", "abc");
    mockFetch.mockResolvedValueOnce(Response.json({ ok: true }));
    await client.call("POST", "/upload", fd);
    const uploadHeaders = new Headers(mockFetch.mock.calls[1]?.[1]?.headers);
    expect(uploadHeaders.has("content-type")).toBe(false);

    vi.useFakeTimers();
    try {
      vi.spyOn(Math, "random").mockReturnValue(0);
      const retryClient = new HttpClient({
        baseURL: "https://api.test",
        retry: { maxAttempts: 1, initialDelay: 200 },
      });
      mockFetch
        .mockResolvedValueOnce(new Response("busy", { status: 503, headers: { "Retry-After": "0x10" } }))
        .mockResolvedValueOnce(Response.json({ ok: true }));
      const pending = retryClient.call("GET", "/retry");
      await vi.advanceTimersByTimeAsync(100);
      await expect(pending).resolves.toEqual({ ok: true });
    } finally {
      vi.useRealTimers();
    }

    const cancelSpy = vi.fn().mockResolvedValue(undefined);
    const unauthorized = new Response(
      new ReadableStream({
        cancel: cancelSpy,
      }),
      { status: 401 },
    );
    mockFetch.mockResolvedValueOnce(unauthorized);
    const authClient = new HttpClient({
      baseURL: "https://api.test",
      getAccessToken: () => "tok",
      onUnauthorized: async () => {
        throw new Error("refresh boom");
      },
      retry: { maxAttempts: 0 },
    });
    await expect(authClient.call("GET", "/me")).rejects.toThrow("refresh boom");
    expect(cancelSpy).toHaveBeenCalledTimes(1);

    const foreignSignal = {
      aborted: true,
      reason: new Error("cross-realm abort"),
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
    } as unknown as AbortSignal;
    await expect(client.call("GET", "/abort", undefined, { signal: foreignSignal })).rejects.toThrow(
      "cross-realm abort",
    );
  });
});
