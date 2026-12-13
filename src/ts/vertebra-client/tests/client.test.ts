import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import manifest from "../package.json";
import { HttpClient } from "../src/client/client";
import { TimeoutError } from "../src/client/errors";
import { computeBackoffDelay } from "../src/client/retry";
import { HotReloadClient } from "../src/hmr/index";
import { initHtmx } from "../src/htmx/index";
import * as rootExports from "../src/index";
import { QueryCache } from "../src/react/cache";
import { WebSocketClient } from "../src/websocket";

const packageDir = fileURLToPath(new URL("../", import.meta.url));
const dist = path.join(packageDir, "dist");
const wheel = path.resolve(packageDir, "../../py/vertebra/server/_js/bundle");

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
    expect(Object.keys(manifest.exports)).toHaveLength(19);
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
    const protocol = ["vertebra.livestate.v1", "vertebra.ticket."];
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

  it("normalizes and deduplicates mixed-case headers while keeping JSON content-type and accept authoritative", async () => {
    const customClient = new HttpClient({
      baseURL: "https://api.test",
      headers: { "x-custom": "1", "Content-Type": "text/plain", Accept: "text/csv" },
    });
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );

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

    const headers = mockFetch.mock.calls[0]?.[1]?.headers as Record<string, string>;
    expect(headers).toEqual({
      "x-custom": "2",
      "content-type": "application/json",
      accept: "application/json",
    });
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

describe("QueryCache", () => {
  it("returns undefined from get() when entry is stale", () => {
    const cache = new QueryCache();
    const key = QueryCache.stableKey("GET", "/items", undefined);
    cache.set(key, ["a"]);

    expect(cache.get(key, 5000)?.data).toEqual(["a"]);

    vi.spyOn(Date, "now").mockReturnValue(Date.now() + 10_000);
    expect(cache.get(key, 5000)).toBeUndefined();
    vi.restoreAllMocks();
  });

  it("clears pending promise on rejection so subsequent getOrCreate retries", async () => {
    const cache = new QueryCache();
    const key = QueryCache.stableKey("GET", "/items", undefined);
    let calls = 0;

    await expect(
      cache.getOrCreate(key, 5000, async () => {
        calls++;
        throw new Error("boom");
      }),
    ).rejects.toThrow("boom");

    const data = await cache.getOrCreate(key, 5000, async () => {
      calls++;
      return { ok: true };
    });

    expect(data).toEqual({ ok: true });
    expect(calls).toBe(2);
  });

  it("canonicalizes object key order in stableKey", () => {
    const k1 = QueryCache.stableKey("GET", "/items", { a: 1, b: 2 });
    const k2 = QueryCache.stableKey("GET", "/items", { b: 2, a: 1 });
    expect(k1).toBe(k2);

    const kNested1 = QueryCache.stableKey("POST", "/items", { z: { b: 1, a: 2 }, y: [1, 2] });
    const kNested2 = QueryCache.stableKey("POST", "/items", { y: [1, 2], z: { a: 2, b: 1 } });
    expect(kNested1).toBe(kNested2);
  });

  it("does not refetch on re-entry at staleTime=0 until invalidate bumps epoch", async () => {
    const cache = new QueryCache();
    const key = QueryCache.stableKey("GET", "/items", undefined);
    let calls = 0;
    const fetcher = async () => {
      calls += 1;
      return { count: calls };
    };

    const first = await cache.getOrCreate(key, 0, fetcher);
    expect(first).toEqual({ count: 1 });
    expect(calls).toBe(1);

    const cached = await cache.getOrCreate(key, 0, fetcher);
    expect(cached).toEqual({ count: 1 });
    expect(calls).toBe(1);

    cache.invalidate();
    const refetched = await cache.getOrCreate(key, 0, fetcher);
    expect(refetched).toEqual({ count: 2 });
    expect(calls).toBe(2);
  });
});

describe("initHtmx", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("injects configured headers and JSON Content-Type for non-GET htmx:configRequest events", () => {
    const doc = new EventTarget();
    vi.stubGlobal("document", doc);

    initHtmx({
      baseURL: "http://api.test",
      headers: { "X-Vertebra-Token": "test-token-placeholder" },
    });

    const postHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", headers: postHeaders },
      }),
    );
    expect(postHeaders["X-Vertebra-Token"]).toBe("test-token-placeholder");
    expect(postHeaders["Content-Type"]).toBe("application/json");

    const getHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "GET", headers: getHeaders },
      }),
    );
    expect(getHeaders["X-Vertebra-Token"]).toBe("test-token-placeholder");
    expect(getHeaders["Content-Type"]).toBeUndefined();
  });

  it("logs htmx:responseError details to console.error", () => {
    const doc = new EventTarget();
    vi.stubGlobal("document", doc);
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => undefined);

    initHtmx({ baseURL: "http://api.test" });

    const errorDetail = { xhr: { status: 500 }, pathInfo: { requestPath: "/items" } };
    doc.dispatchEvent(new CustomEvent("htmx:responseError", { detail: errorDetail }));

    expect(errorSpy).toHaveBeenCalledTimes(1);
    expect(errorSpy).toHaveBeenCalledWith("[vertebra:htmx] request failed:", errorDetail);
  });
});
