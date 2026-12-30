import { EventEmitter } from "node:events";
import vm from "node:vm";
import type { Plugin, ViteDevServer } from "vite";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { type RouteRegistry, routeUrl, wsUrl } from "../src/router";
import { generateManifestTypes, type VitePluginOptions, vitePlugin } from "../src/vite/index";
import { jsonResponse } from "./helpers";

function evaluateEmittedModule(code: string): {
  routes: RouteRegistry;
  websocketRoutes: RouteRegistry;
} {
  const transformed = `${code.replace(/export const /g, "const ")}\nresult = { routes, websocketRoutes };`;
  const context: { result?: { routes: RouteRegistry; websocketRoutes: RouteRegistry } } = {};
  vm.runInNewContext(transformed, context);
  if (!context.result) {
    throw new Error("Evaluated module did not produce route exports");
  }
  return context.result;
}

function callPluginHook<TArgs extends unknown[], TResult>(
  hook: ((...args: TArgs) => TResult) | { handler: (...args: TArgs) => TResult } | undefined,
  thisArg: unknown,
  ...args: TArgs
): TResult {
  if (!hook) {
    throw new Error("Expected Vite plugin hook to be defined");
  }
  const fn = typeof hook === "function" ? hook : hook.handler;
  return fn.apply(thisArg, args);
}

describe("Vite plugin adapter", () => {
  beforeEach(() => {
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("resolves virtual module IDs and loads evaluable route exports from manifest", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(
      jsonResponse({
        routes: {
          "users.get": { method: "GET", route: "/users/{id}" },
          "users.create": { method: "POST", route: "/users" },
        },
        websocketRoutes: {
          chat: { route: "/ws/chat/{room}" },
        },
      }),
    );

    const plugin = vitePlugin({
      serverUrl: "http://localhost:8000/",
      virtualModuleName: "virtual:custom-routes",
    });

    const resolved = callPluginHook(plugin.resolveId as Plugin["resolveId"], {}, "virtual:custom-routes", undefined, {
      attributes: {},
      importerAttributes: {},
      importerPhase: "evaluation",
      importerRawId: undefined,
      isEntry: false,
    });
    expect(resolved).toBe("\0virtual:custom-routes");
    expect(
      callPluginHook(plugin.resolveId as Plugin["resolveId"], {}, "./src/main.ts", undefined, {
        attributes: {},
        importerAttributes: {},
        importerPhase: "evaluation",
        importerRawId: undefined,
        isEntry: false,
      }),
    ).toBeNull();

    const code = await callPluginHook(plugin.load as Plugin["load"], {}, "\0virtual:custom-routes", {
      attributes: {},
      phase: "evaluation",
      rawId: "\0virtual:custom-routes",
    });
    expect(typeof code).toBe("string");
    expect(mockFetch).toHaveBeenCalledWith(
      "http://localhost:8000/__vertebra/manifest.json",
      expect.objectContaining({ signal: expect.any(AbortSignal) }),
    );

    const evaluated = evaluateEmittedModule(code as string);
    expect(Object.isFrozen(evaluated.routes)).toBe(true);
    expect(Object.isFrozen(evaluated.websocketRoutes)).toBe(true);
    expect(evaluated.routes["users.get"]).toEqual({ method: "GET", path: "/users/{id}" });
    expect(evaluated.routes["users.create"]).toEqual({ method: "POST", path: "/users" });
    expect(evaluated.websocketRoutes.chat).toEqual({ method: "WS", path: "/ws/chat/{room}" });

    expect(routeUrl(evaluated.routes, "users.get", { id: 42 })).toBe("/users/42");
    expect(wsUrl(evaluated.websocketRoutes, "chat", { room: "lobby" }, { baseUrl: "https://api.test" })).toBe(
      "wss://api.test/ws/chat/lobby",
    );

    expect(
      await callPluginHook(plugin.load as Plugin["load"], {}, "./src/main.ts", {
        attributes: {},
        phase: "evaluation",
        rawId: "./src/main.ts",
      }),
    ).toBeNull();
  });

  it("falls back to frozen empty route exports when manifest server is unreachable", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockRejectedValueOnce(new TypeError("connect ECONNREFUSED"));

    const plugin = vitePlugin({ serverUrl: "http://localhost:9999" });
    const code = await callPluginHook(plugin.load as Plugin["load"], {}, "\0virtual:vertebra-types", {
      attributes: {},
      phase: "evaluation",
      rawId: "\0virtual:vertebra-types",
    });

    expect(warnSpy).toHaveBeenCalledWith(
      "[vertebra] Failed to fetch manifest, using empty stubs:",
      expect.any(TypeError),
    );
    const evaluated = evaluateEmittedModule(code as string);
    expect(evaluated.routes).toEqual({});
    expect(evaluated.websocketRoutes).toEqual({});
    expect(Object.isFrozen(evaluated.routes)).toBe(true);
    expect(Object.isFrozen(evaluated.websocketRoutes)).toBe(true);
  });

  it("polls version on interval, cleans up timer on close, and filters handleHotUpdate to .py files", async () => {
    vi.useFakeTimers();
    vi.spyOn(console, "log").mockImplementation(() => undefined);

    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(new Response("v1", { status: 200 }))
      .mockResolvedValueOnce(new Response("v2", { status: 200 }));

    const fakeMod = { id: "\0virtual:vertebra-types" };
    const getModuleById = vi.fn().mockReturnValue(fakeMod);
    const invalidateModule = vi.fn();
    const wsSend = vi.fn();
    const httpServer = new EventEmitter();

    const fakeServer = {
      moduleGraph: { getModuleById, invalidateModule },
      ws: { send: wsSend },
      httpServer,
    } as unknown as ViteDevServer;

    const plugin = vitePlugin({ serverUrl: "http://localhost:8000", hmr: true });
    callPluginHook(plugin.configureServer as Plugin["configureServer"], {}, fakeServer);

    callPluginHook(
      plugin.handleHotUpdate as Plugin["handleHotUpdate"],
      {},
      {
        file: "/src/App.tsx",
        modules: [],
        read: async () => "",
        server: fakeServer,
        timestamp: 0,
        type: "update",
      },
    );
    expect(mockFetch).not.toHaveBeenCalled();

    callPluginHook(
      plugin.handleHotUpdate as Plugin["handleHotUpdate"],
      {},
      {
        file: "/app/routes.py",
        modules: [],
        read: async () => "",
        server: fakeServer,
        timestamp: 0,
        type: "update",
      },
    );
    await vi.waitFor(() => expect(mockFetch).toHaveBeenCalledTimes(1));
    expect(mockFetch).toHaveBeenCalledWith(
      "http://localhost:8000/__vertebra/types/version",
      expect.objectContaining({ signal: expect.any(AbortSignal) }),
    );
    expect(wsSend).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(1000);
    await vi.waitFor(() => expect(wsSend).toHaveBeenCalledTimes(1));
    expect(getModuleById).toHaveBeenCalledWith("\0virtual:vertebra-types");
    expect(invalidateModule).toHaveBeenCalledWith(fakeMod);
    expect(wsSend).toHaveBeenCalledWith({
      type: "custom",
      event: "vertebra:types-update",
      data: { version: "v2" },
    });

    httpServer.emit("close");
    await vi.advanceTimersByTimeAsync(5000);
    expect(mockFetch).toHaveBeenCalledTimes(2);
  });

  it.each<{ label: string; debug: VitePluginOptions["debug"]; expectLog: boolean }>([
    { label: "default options (silent)", debug: undefined, expectLog: false },
    { label: "debug: false (silent)", debug: false, expectLog: false },
    { label: "debug: true (verbose)", debug: true, expectLog: true },
  ])("guards pollTypes console.log behind debug option for $label", async ({ debug, expectLog }) => {
    vi.useFakeTimers();
    const logSpy = vi.spyOn(console, "log").mockImplementation(() => undefined);

    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(new Response("v1", { status: 200 }))
      .mockResolvedValueOnce(new Response("v2", { status: 200 }));

    const fakeMod = { id: "\0virtual:vertebra-types" };
    const wsSend = vi.fn();
    const httpServer = new EventEmitter();

    const fakeServer = {
      moduleGraph: { getModuleById: vi.fn().mockReturnValue(fakeMod), invalidateModule: vi.fn() },
      ws: { send: wsSend },
      httpServer,
    } as unknown as ViteDevServer;

    const options: VitePluginOptions =
      debug === undefined
        ? { serverUrl: "http://localhost:8000", hmr: true }
        : { serverUrl: "http://localhost:8000", hmr: true, debug };
    const plugin = vitePlugin(options);
    callPluginHook(plugin.configureServer as Plugin["configureServer"], {}, fakeServer);

    await vi.advanceTimersByTimeAsync(1000);
    await vi.waitFor(() => expect(mockFetch).toHaveBeenCalledTimes(1));
    await vi.advanceTimersByTimeAsync(1000);
    await vi.waitFor(() => expect(wsSend).toHaveBeenCalledTimes(1));

    if (expectLog) {
      expect(logSpy).toHaveBeenCalledTimes(1);
      expect(logSpy).toHaveBeenCalledWith("[vertebra] Types updated, triggering HMR");
    } else {
      expect(logSpy).not.toHaveBeenCalled();
    }

    httpServer.emit("close");
  });

  it("generates TypeScript declaration modules with route and websocket helper types", () => {
    const populatedDts = generateManifestTypes(
      {
        routes: {
          "users.get": { method: "GET", route: "/users/{id}" },
        },
        websocketRoutes: {
          chat: { route: "/ws/chat/{room}" },
        },
      },
      "virtual:custom-types",
    );

    expect(populatedDts).toContain('declare module "virtual:custom-types"');
    expect(populatedDts).toContain('readonly "users.get": { readonly method: "GET"; readonly path: "/users/{id}" };');
    expect(populatedDts).toContain('readonly "chat": { readonly method: "WS"; readonly path: "/ws/chat/{room}" };');
    expect(populatedDts).toContain("export type RouteName = keyof typeof routes;");
    expect(populatedDts).toContain("export type WebSocketRouteName = keyof typeof websocketRoutes;");

    const emptyDts = generateManifestTypes({});
    expect(emptyDts).toContain('declare module "virtual:vertebra-types"');
    expect(emptyDts).toContain("Readonly<Record<never, { readonly method: string; readonly path: string }>>");
  });

  it("invalidates virtual module and emits HMR update when recovering after an initial load failure", async () => {
    vi.useFakeTimers();
    vi.spyOn(console, "warn").mockImplementation(() => undefined);

    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockRejectedValueOnce(new TypeError("connect ECONNREFUSED"))
      .mockResolvedValueOnce(new Response("v1", { status: 200 }));

    const fakeMod = { id: "\0virtual:vertebra-types" };
    const getModuleById = vi.fn().mockReturnValue(fakeMod);
    const invalidateModule = vi.fn();
    const wsSend = vi.fn();
    const httpServer = new EventEmitter();

    const fakeServer = {
      moduleGraph: { getModuleById, invalidateModule },
      ws: { send: wsSend },
      httpServer,
    } as unknown as ViteDevServer;

    const plugin = vitePlugin({ serverUrl: "http://localhost:8000", hmr: true, pollIntervalMs: 250 });
    callPluginHook(plugin.configureServer as Plugin["configureServer"], {}, fakeServer);

    const fallbackCode = await callPluginHook(plugin.load as Plugin["load"], {}, "\0virtual:vertebra-types", {
      attributes: {},
      phase: "evaluation",
      rawId: "\0virtual:vertebra-types",
    });
    expect(evaluateEmittedModule(fallbackCode as string).routes).toEqual({});

    await vi.advanceTimersByTimeAsync(250);
    await vi.waitFor(() => expect(wsSend).toHaveBeenCalledTimes(1));

    expect(getModuleById).toHaveBeenCalledWith("\0virtual:vertebra-types");
    expect(invalidateModule).toHaveBeenCalledWith(fakeMod);
    expect(wsSend).toHaveBeenCalledWith({
      type: "custom",
      event: "vertebra:types-update",
      data: { version: "v1" },
    });

    httpServer.emit("close");
  });

  it("rejects load() when failOnError is true and manifest fetch fails", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(new Response("Service Unavailable", { status: 503 }));

    const plugin = vitePlugin({ serverUrl: "http://localhost:8000", failOnError: true });

    await expect(
      callPluginHook(plugin.load as Plugin["load"], {}, "\0virtual:vertebra-types", {
        attributes: {},
        phase: "evaluation",
        rawId: "\0virtual:vertebra-types",
      }),
    ).rejects.toThrow("Server returned 503");
  });

  it("clears polling interval on server.close() in middleware mode (httpServer: null) without double-wrapping", async () => {
    vi.useFakeTimers();
    const mockFetch = vi.mocked(fetch).mockResolvedValue(new Response("v1", { status: 200 }));
    const originalClose = vi.fn().mockResolvedValue(undefined);
    const fakeServer = {
      moduleGraph: { getModuleById: vi.fn(), invalidateModule: vi.fn() },
      ws: { send: vi.fn() },
      httpServer: null,
      close: originalClose,
    } as unknown as ViteDevServer;

    const plugin = vitePlugin({ serverUrl: "http://localhost:8000", hmr: true, pollIntervalMs: 100 });
    callPluginHook(plugin.configureServer as Plugin["configureServer"], {}, fakeServer);
    const wrappedClose = fakeServer.close;
    callPluginHook(plugin.configureServer as Plugin["configureServer"], {}, fakeServer);
    expect(fakeServer.close).toBe(wrappedClose);

    await vi.advanceTimersByTimeAsync(150);
    expect(mockFetch).toHaveBeenCalledTimes(1);

    await fakeServer.close();
    expect(originalClose).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(500);
    expect(mockFetch).toHaveBeenCalledTimes(1);
  });

  it("cancels stale polls on replacement, closeBundle, and preserves server.close rejections without allowing obsolete servers to stop active polling (t28)", async () => {
    vi.useFakeTimers();
    let resolveSlowFetch!: (res: Response) => void;
    const signals: Array<AbortSignal | undefined> = [];
    const mockFetch = vi.mocked(fetch).mockImplementation((_url, init) => {
      signals.push(init?.signal ?? undefined);
      if (signals.length === 1) {
        return new Promise<Response>((resolve) => {
          resolveSlowFetch = resolve;
        });
      }
      return Promise.resolve(new Response(`v${signals.length}`, { status: 200 }));
    });

    const ws1Send = vi.fn();
    const ws2Send = vi.fn();
    const inv1 = vi.fn();
    const inv2 = vi.fn();
    const close1Err = new Error("close failed");
    const server1 = {
      moduleGraph: { getModuleById: vi.fn().mockReturnValue({ id: "m" }), invalidateModule: inv1 },
      ws: { send: ws1Send },
      httpServer: null,
      close: vi.fn().mockRejectedValue(close1Err),
    } as unknown as ViteDevServer;
    const server2 = {
      moduleGraph: { getModuleById: vi.fn().mockReturnValue({ id: "m" }), invalidateModule: inv2 },
      ws: { send: ws2Send },
      httpServer: null,
      close: vi.fn().mockResolvedValue(undefined),
    } as unknown as ViteDevServer;

    const plugin = vitePlugin({ serverUrl: "http://localhost:8000", hmr: true, pollIntervalMs: 100 });
    callPluginHook(plugin.configureServer as Plugin["configureServer"], {}, server1);

    // Start first slow poll; second tick does not overlap (single poll in flight per generation)
    await vi.advanceTimersByTimeAsync(100);
    await vi.advanceTimersByTimeAsync(100);
    expect(mockFetch).toHaveBeenCalledTimes(1);

    // Replace with server2 -> aborts server1's controller; late resolution is ignored
    callPluginHook(plugin.configureServer as Plugin["configureServer"], {}, server2);
    expect(signals[0]?.aborted).toBe(true);
    resolveSlowFetch(new Response("v-stale", { status: 200 }));
    await Promise.resolve();
    await Promise.resolve();
    expect(inv1).not.toHaveBeenCalled();
    expect(ws1Send).not.toHaveBeenCalled();

    // Obsolete server1.close() preserves its rejection and does NOT stop server2's active polling
    await expect(server1.close()).rejects.toBe(close1Err);
    await vi.advanceTimersByTimeAsync(100);
    expect(mockFetch).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(100);
    expect(mockFetch).toHaveBeenCalledTimes(3);
    expect(ws2Send).toHaveBeenCalledTimes(1);

    // closeBundle stops active polling cleanly (double shutdown safe)
    callPluginHook(plugin.closeBundle as Plugin["closeBundle"], {});
    callPluginHook(plugin.closeBundle as Plugin["closeBundle"], {});
    expect(vi.getTimerCount()).toBe(0);
    await vi.advanceTimersByTimeAsync(500);
    expect(mockFetch).toHaveBeenCalledTimes(3);
  });

  it("cancels error response bodies in load() and pollTypes()", async () => {
    vi.useFakeTimers();
    const loadCancel = vi.fn();
    const pollCancel = vi.fn();
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(new Response(new ReadableStream<Uint8Array>({ cancel: loadCancel }), { status: 500 }))
      .mockResolvedValueOnce(new Response(new ReadableStream<Uint8Array>({ cancel: pollCancel }), { status: 503 }));

    const plugin = vitePlugin({ serverUrl: "http://localhost:8000", failOnError: true, pollIntervalMs: 100 });
    await expect(
      callPluginHook(plugin.load as Plugin["load"], {}, "\0virtual:vertebra-types", {
        attributes: {},
        phase: "evaluation",
        rawId: "\0virtual:vertebra-types",
      }),
    ).rejects.toThrow("Server returned 500");
    expect(loadCancel).toHaveBeenCalledTimes(1);

    const server = {
      moduleGraph: { getModuleById: vi.fn(), invalidateModule: vi.fn() },
      ws: { send: vi.fn() },
      httpServer: null,
      close: vi.fn().mockResolvedValue(undefined),
    } as unknown as ViteDevServer;
    callPluginHook(plugin.configureServer as Plugin["configureServer"], {}, server);
    await vi.advanceTimersByTimeAsync(100);
    await vi.waitFor(() => expect(pollCancel).toHaveBeenCalledTimes(1));
    callPluginHook(plugin.closeBundle as Plugin["closeBundle"], {});
  });
});
