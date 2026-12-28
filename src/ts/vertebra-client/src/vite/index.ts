import type { Plugin, ViteDevServer } from "vite";
import { combineSignals } from "../internal/abort";

export {
  DEFAULT_PRELOAD_ERROR_COOLDOWN_MS,
  DEFAULT_PRELOAD_ERROR_STORAGE_KEY,
  installPreloadErrorRecovery,
  type PreloadErrorRecoveryDisposer,
  type PreloadErrorRecoveryOptions,
} from "./preload_recovery";

export interface VitePluginOptions {
  /**
   * Base URL of the Vertebra Python server.
   * @default "http://localhost:8000"
   */
  serverUrl?: string;
  /**
   * Enable HMR for type updates.
   * @default true
   */
  hmr?: boolean;
  /**
   * Virtual module name for types.
   * @default "virtual:vertebra-types"
   */
  virtualModuleName?: string;
  /**
   * Enable verbose debug console logging.
   * @default false
   */
  debug?: boolean;
  /**
   * Polling interval in milliseconds for checking type version updates in dev mode.
   * @default 1000
   */
  pollIntervalMs?: number;
  /**
   * Throw when fetching the manifest fails instead of returning empty route stubs.
   * @default false
   */
  failOnError?: boolean;
}

/**
 * Vite plugin for Vertebra frontend integration.
 *
 * Provides:
 * 1. Virtual module resolution for types fetched from Python.
 * 2. Automatic polling for type updates in dev mode.
 * 3. HMR integration for type changes.
 * 4. Immediate type poll when .py files change.
 */
export interface ManifestRouteEntry {
  method?: string;
  route?: string;
}

export interface ManifestPayload {
  routes?: Record<string, ManifestRouteEntry>;
  websocketRoutes?: Record<string, ManifestRouteEntry>;
}

const EMPTY_MANIFEST_MODULE =
  "export const routes = Object.freeze({});\nexport const websocketRoutes = Object.freeze({});\n";

function cancelUnusedBody(response: Response): void {
  if (response.body && !response.body.locked) {
    void response.body.cancel().catch(() => undefined);
  }
}

function normalizeManifestRoutes(
  rawRoutes: ManifestPayload["routes"],
  fixedMethod?: string,
): Record<string, { method: string; path: string }> {
  const routes: Record<string, { method: string; path: string }> = {};
  if (!rawRoutes || typeof rawRoutes !== "object") {
    return routes;
  }
  for (const [name, entry] of Object.entries(rawRoutes)) {
    routes[name] = {
      method: fixedMethod ?? (typeof entry?.method === "string" ? entry.method : "GET"),
      path: typeof entry?.route === "string" ? entry.route : "",
    };
  }
  return routes;
}

function formatRouteTypeMap(entries: Record<string, { method: string; path: string }>): string {
  const pairs = Object.entries(entries);
  if (pairs.length === 0) {
    return "Readonly<Record<never, { readonly method: string; readonly path: string }>>";
  }
  const lines = pairs.map(
    ([name, entry]) =>
      `    readonly ${JSON.stringify(name)}: { readonly method: ${JSON.stringify(entry.method)}; readonly path: ${JSON.stringify(entry.path)} };`,
  );
  return `{\n${lines.join("\n")}\n  }`;
}

export function generateManifestTypes(manifest: ManifestPayload, virtualModuleName = "virtual:vertebra-types"): string {
  const routes = normalizeManifestRoutes(manifest.routes);
  const websocketRoutes = normalizeManifestRoutes(manifest.websocketRoutes, "WS");
  return [
    `declare module ${JSON.stringify(virtualModuleName)} {`,
    `  export const routes: ${formatRouteTypeMap(routes)};`,
    `  export const websocketRoutes: ${formatRouteTypeMap(websocketRoutes)};`,
    "  export type RouteName = keyof typeof routes;",
    "  export type WebSocketRouteName = keyof typeof websocketRoutes;",
    "}",
    "",
  ].join("\n");
}

function buildManifestModule(manifest: ManifestPayload): string {
  const routes = normalizeManifestRoutes(manifest.routes);
  const websocketRoutes = normalizeManifestRoutes(manifest.websocketRoutes, "WS");
  return `export const routes = Object.freeze(${JSON.stringify(routes)});\nexport const websocketRoutes = Object.freeze(${JSON.stringify(websocketRoutes)});\n`;
}

export function vitePlugin(options: VitePluginOptions = {}): Plugin {
  const {
    serverUrl = "http://localhost:8000",
    hmr = true,
    virtualModuleName = "virtual:vertebra-types",
    debug = false,
    pollIntervalMs = 1000,
    failOnError = false,
  } = options;
  const cleanServerUrl = serverUrl.replace(/\/+$/, "");
  const intervalMs = Number.isFinite(pollIntervalMs) && pollIntervalMs > 0 ? pollIntervalMs : 1000;

  const resolvedVirtualModuleId = `\0${virtualModuleName}`;
  let lastVersion = "";
  let hadLoadError = false;
  let generationCounter = 0;

  interface PollSession {
    readonly id: number;
    readonly server: ViteDevServer;
    readonly controller: AbortController;
    interval: ReturnType<typeof setInterval> | null;
    inFlight: boolean;
    stopped: boolean;
    onHttpClose?: () => void;
  }

  let activeSession: PollSession | null = null;
  const wrappedCloseServers = new WeakSet<ViteDevServer>();

  const stopSession = (session: PollSession | null): void => {
    if (!session || session.stopped) return;
    session.stopped = true;
    if (session.interval !== null) {
      clearInterval(session.interval);
      session.interval = null;
    }
    if (session.onHttpClose) {
      session.server.httpServer?.off?.("close", session.onHttpClose);
      session.onHttpClose = undefined;
    }
    session.controller.abort();
    if (activeSession === session) {
      activeSession = null;
    }
  };

  const pollTimeoutMs = Math.max(5_000, intervalMs * 2);

  const pollTypes = async (session: PollSession | null): Promise<void> => {
    if (!session || session.stopped || session !== activeSession || session.inFlight) return;
    session.inFlight = true;
    const timeoutSignal = typeof AbortSignal.timeout === "function" ? AbortSignal.timeout(pollTimeoutMs) : undefined;
    const { signal: pollSignal, cleanup } = combineSignals(session.controller.signal, timeoutSignal);
    try {
      const response = await fetch(`${cleanServerUrl}/__vertebra/types/version`, {
        signal: pollSignal,
      });
      if (session.stopped || session !== activeSession || session.controller.signal.aborted || !response.ok) {
        cancelUnusedBody(response);
        return;
      }
      const version = await response.text();
      if (session.stopped || session !== activeSession || session.controller.signal.aborted || version === "") {
        return;
      }

      const isRecovery = hadLoadError;
      const isVersionChange = lastVersion !== "" && version !== lastVersion;

      if (isRecovery || isVersionChange) {
        if (debug) {
          console.log("[vertebra] Types updated, triggering HMR");
        }

        const mod = session.server.moduleGraph.getModuleById(resolvedVirtualModuleId);
        if (mod) {
          session.server.moduleGraph.invalidateModule(mod);
        }

        session.server.ws.send({
          type: "custom",
          event: "vertebra:types-update",
          data: { version },
        });
      }
      lastVersion = version;
      hadLoadError = false;
    } catch {
      // Server might be down or aborted, ignore
    } finally {
      cleanup?.();
      session.inFlight = false;
    }
  };

  return {
    name: "vite-plugin-vertebra",

    resolveId(id) {
      if (id === virtualModuleName) {
        return resolvedVirtualModuleId;
      }
      return null;
    },

    async load(id) {
      if (id !== resolvedVirtualModuleId) {
        return null;
      }
      try {
        const response = await fetch(`${cleanServerUrl}/__vertebra/manifest.json`);
        if (!response.ok) {
          cancelUnusedBody(response);
          throw new Error(`Server returned ${response.status}`);
        }
        const manifest = (await response.json()) as ManifestPayload;
        hadLoadError = false;
        return buildManifestModule(manifest);
      } catch (err) {
        hadLoadError = true;
        if (failOnError) {
          throw err instanceof Error ? err : new Error(String(err));
        }
        console.warn("[vertebra] Failed to fetch manifest, using empty stubs:", err);
        return EMPTY_MANIFEST_MODULE;
      }
    },

    configureServer(server) {
      stopSession(activeSession);
      if (!hmr) return;

      const session: PollSession = {
        id: ++generationCounter,
        server,
        controller: new AbortController(),
        interval: null,
        inFlight: false,
        stopped: false,
      };
      activeSession = session;
      session.interval = setInterval(() => {
        void pollTypes(session);
      }, intervalMs);
      const onHttpClose = (): void => {
        stopSession(session);
      };
      session.onHttpClose = onHttpClose;
      server.httpServer?.once("close", onHttpClose);
      if (typeof server.close === "function" && !wrappedCloseServers.has(server)) {
        wrappedCloseServers.add(server);
        const originalClose = server.close.bind(server);
        server.close = (...args: Parameters<ViteDevServer["close"]>): ReturnType<ViteDevServer["close"]> => {
          if (activeSession?.server === server) {
            stopSession(activeSession);
          }
          return originalClose(...args);
        };
      }
    },

    closeBundle() {
      stopSession(activeSession);
    },

    handleHotUpdate({ file }) {
      if (file.endsWith(".py") && activeSession) {
        void pollTypes(activeSession);
      }
    },
  };
}

export default vitePlugin;
