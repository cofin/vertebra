import type { Plugin, ViteDevServer } from "vite";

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
  let devServer: ViteDevServer | null = null;
  let pollInterval: ReturnType<typeof setInterval> | null = null;
  const wrappedCloseServers = new WeakSet<ViteDevServer>();

  const stopPolling = () => {
    if (pollInterval !== null) {
      clearInterval(pollInterval);
      pollInterval = null;
    }
  };

  const pollTypes = async () => {
    if (!devServer) return;
    try {
      const response = await fetch(`${cleanServerUrl}/__vertebra/types/version`);
      if (!response.ok) return;
      const version = await response.text();
      if (version === "") return;

      const isRecovery = hadLoadError;
      const isVersionChange = lastVersion !== "" && version !== lastVersion;

      if (isRecovery || isVersionChange) {
        if (debug) {
          console.log("[vertebra] Types updated, triggering HMR");
        }

        // Invalidate virtual module
        const mod = devServer.moduleGraph.getModuleById(resolvedVirtualModuleId);
        if (mod) {
          devServer.moduleGraph.invalidateModule(mod);
        }

        // Broadcast update to client
        devServer.ws.send({
          type: "custom",
          event: "vertebra:types-update",
          data: { version },
        });
      }
      lastVersion = version;
      hadLoadError = false;
    } catch {
      // Server might be down, ignore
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
        if (!response.ok) throw new Error(`Server returned ${response.status}`);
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
      devServer = server;
      if (!hmr) return;

      stopPolling();
      pollInterval = setInterval(pollTypes, intervalMs);
      server.httpServer?.once("close", stopPolling);
      if (typeof server.close === "function" && !wrappedCloseServers.has(server)) {
        wrappedCloseServers.add(server);
        const originalClose = server.close.bind(server);
        server.close = async () => {
          stopPolling();
          await originalClose();
        };
      }
    },

    closeBundle() {
      stopPolling();
    },

    handleHotUpdate({ file }) {
      if (file.endsWith(".py")) {
        // Python file changed — trigger immediate type poll instead of
        // waiting for the next 1s interval. The Python watcher will have
        // regenerated types by the time this fires.
        pollTypes();
      }
    },
  };
}

export default vitePlugin;
