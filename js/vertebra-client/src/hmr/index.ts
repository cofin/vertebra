import { isPlainObject } from "../internal/http";
import { ReconnectScheduler } from "../internal/reconnect";
import { WS_CLOSED, WS_CLOSING, WS_OPEN } from "../internal/socket";

/**
 * Importing this module leaves the page unchanged. The development server's
 * /__vertebra/hmr-boot.js calls initHotReload() to connect explicitly.
 */
export type ServerMessage =
  | { type: "connected"; timestamp: number }
  | {
      type: "update";
      updates: Array<{ path: string; timestamp: number }>;
      timestamp: number;
    }
  | { type: "css-update"; path: string; timestamp: number }
  | { type: "full-reload"; reason: string; timestamp: number }
  | { type: "ping"; timestamp: number }
  | { type: "types-update"; version: string; timestamp: number };

const DEFAULT_HMR_PATH = "/__vertebra/hmr";
const RECONNECT_MAX_ATTEMPTS = 20;
const RECONNECT_BASE_MS = 1000;
const RECONNECT_MAX_MS = 30_000;
const PING_TIMEOUT_MS = 45_000;

function clearErrorOverlay(): void {
  if (typeof document !== "undefined" && typeof document.getElementById === "function") {
    document.getElementById("__vertebra_error_overlay")?.remove();
  }
}

function reloadPage(): void {
  if (typeof window !== "undefined" && typeof window.location?.reload === "function") {
    window.location.reload();
  }
}

export interface HotReloadOptions {
  /**
   * Enable verbose HMR console logging.
   * @default false
   */
  debug?: boolean;
}

class HotReloadClient {
  private ws: WebSocket | null = null;
  private readonly reconnect = new ReconnectScheduler(RECONNECT_MAX_ATTEMPTS, RECONNECT_BASE_MS, RECONNECT_MAX_MS);
  private pingTimer: ReturnType<typeof setTimeout> | null = null;
  private destroyed = false;

  private readonly hmrPath: string;
  private readonly debug: boolean;

  constructor(hmrPath = DEFAULT_HMR_PATH, options: HotReloadOptions = {}) {
    this.hmrPath = hmrPath.startsWith("/") ? hmrPath : `/${hmrPath}`;
    this.debug = options.debug ?? false;
  }

  private log(message: string): void {
    if (this.debug) {
      console.log(message);
    }
  }

  /** Whether the WebSocket is currently connected. */
  isConnected(): boolean {
    return !this.destroyed && this.ws !== null && this.ws.readyState === WS_OPEN;
  }

  /** Open the WebSocket connection. */
  connect(): void {
    if (this.destroyed || this.ws || typeof window === "undefined") return;

    const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
    const url = `${protocol}//${window.location.host}${this.hmrPath}`;

    try {
      const socket = new WebSocket(url);
      this.ws = socket;
      socket.onopen = () => {
        if (this.destroyed || this.ws !== socket) return;
        this.onOpen();
      };
      socket.onmessage = (event) => {
        if (this.destroyed || this.ws !== socket) return;
        this.onMessage(event);
      };
      socket.onerror = () => {
        if (this.destroyed || this.ws !== socket) return;
        this.handleSocketClose(socket, 1006);
      };
      socket.onclose = (event) => {
        if (this.destroyed || this.ws !== socket) return;
        this.handleSocketClose(socket, event.code);
      };
    } catch {
      this.scheduleReconnect();
    }
  }

  /** Close the WebSocket connection and stop reconnection. */
  destroy(): void {
    if (this.destroyed) return;
    this.destroyed = true;
    this.reconnect.cancel();
    this.disconnect();
    if (typeof window !== "undefined" && window.__vertebra_hmr === this) {
      delete window.__vertebra_hmr;
    }
  }

  private detachSocket(socket: WebSocket): void {
    socket.onopen = null;
    socket.onmessage = null;
    socket.onerror = null;
    socket.onclose = null;
  }

  private disconnect(): void {
    this.clearPingTimer();
    const socket = this.ws;
    if (!socket) return;
    this.ws = null;
    this.detachSocket(socket);
    try {
      socket.close();
    } catch {
      // Socket already closed.
    }
  }

  private handleSocketClose(socket: WebSocket, code: number): void {
    this.ws = null;
    this.detachSocket(socket);
    if (socket.readyState !== WS_CLOSED && socket.readyState !== WS_CLOSING) {
      try {
        socket.close();
      } catch {
        // Socket already closed.
      }
    }
    this.reconnect.closed();
    this.clearPingTimer();
    if (!this.destroyed && code !== 1000) {
      this.scheduleReconnect();
    }
  }

  private onOpen(): void {
    this.log("[vertebra] HMR connected");
    clearErrorOverlay();
    this.reconnect.opened();
    this.resetPingTimer();
  }

  private onMessage(event: MessageEvent): void {
    this.resetPingTimer();

    let rawMsg: unknown;
    try {
      rawMsg = JSON.parse(String(event.data)) as unknown;
    } catch {
      return;
    }

    if (!isPlainObject(rawMsg)) {
      return;
    }

    const kind =
      typeof rawMsg.type === "string" ? rawMsg.type : typeof rawMsg.event === "string" ? rawMsg.event : undefined;

    switch (kind) {
      case "connected":
        clearErrorOverlay();
        this.log("[vertebra] HMR server ready");
        break;

      case "update":
        if (Array.isArray(rawMsg.updates)) {
          const updates = rawMsg.updates.filter(
            (item): item is { path: string; timestamp: number } =>
              isPlainObject(item) && typeof item.path === "string" && typeof item.timestamp === "number",
          );
          this.handleUpdate(updates);
        }
        break;

      case "css-update":
        if (typeof rawMsg.path === "string") {
          clearErrorOverlay();
          this.hotSwapCss(rawMsg.path);
        }
        break;

      case "full-reload":
        this.log(`[vertebra] full reload: ${String(rawMsg.reason ?? rawMsg.path ?? "")}`);
        clearErrorOverlay();
        reloadPage();
        break;

      case "ping":
        if (this.ws?.readyState === WS_OPEN) {
          this.ws.send(JSON.stringify({ type: "pong" }));
        }
        break;

      case "types-update":
      case "vertebra:types-changed":
        this.log(`[vertebra] types updated: ${String(rawMsg.version ?? rawMsg.generation ?? "")}`);
        if (
          typeof window !== "undefined" &&
          typeof window.dispatchEvent === "function" &&
          typeof CustomEvent === "function"
        ) {
          window.dispatchEvent(new CustomEvent("vertebra:types-update", { detail: rawMsg }));
        }
        break;

      default:
        break;
    }
  }

  private handleUpdate(updates: Array<{ path: string; timestamp: number }>): void {
    for (const { path } of updates) {
      if (path.toLowerCase().endsWith(".css")) {
        clearErrorOverlay();
        this.hotSwapCss(path);
      } else {
        this.log(`[vertebra] file changed: ${path}`);
        clearErrorOverlay();
        reloadPage();
        return;
      }
    }
  }

  private hotSwapCss(path: string): void {
    if (typeof window === "undefined" || typeof document === "undefined") {
      return;
    }
    const baseHref = window.location.href || `${window.location.protocol}//${window.location.host}/`;
    let pageOrigin: string;
    try {
      pageOrigin = new URL(baseHref).origin;
    } catch {
      clearErrorOverlay();
      reloadPage();
      return;
    }
    let targetUrl: URL;
    try {
      targetUrl = new URL(path, baseHref);
    } catch {
      clearErrorOverlay();
      reloadPage();
      return;
    }
    if (targetUrl.origin !== pageOrigin) {
      clearErrorOverlay();
      reloadPage();
      return;
    }

    const links = document.querySelectorAll<HTMLLinkElement>('link[rel="stylesheet"]');
    const stamp = String(Date.now());
    let matched = 0;
    for (const link of links) {
      const rawHref = link.href || link.getAttribute("href");
      if (!rawHref) continue;
      let linkUrl: URL;
      try {
        linkUrl = new URL(rawHref, baseHref);
      } catch {
        continue;
      }
      if (linkUrl.origin === pageOrigin && linkUrl.pathname === targetUrl.pathname) {
        linkUrl.searchParams.set("t", stamp);
        link.href = linkUrl.toString();
        matched += 1;
      }
    }

    if (matched > 0) {
      this.log(`[vertebra] CSS hot-swapped: ${path}`);
      return;
    }
    clearErrorOverlay();
    reloadPage();
  }

  private resetPingTimer(): void {
    this.clearPingTimer();
    if (this.destroyed) return;
    this.pingTimer = setTimeout(() => {
      if (this.destroyed) return;
      this.log("[vertebra] ping timeout, reconnecting");
      this.disconnect();
      this.scheduleReconnect();
    }, PING_TIMEOUT_MS);
  }

  private clearPingTimer(): void {
    if (this.pingTimer) {
      clearTimeout(this.pingTimer);
      this.pingTimer = null;
    }
  }

  private scheduleReconnect(): void {
    if (this.destroyed) return;
    if (!this.reconnect.schedule(() => this.connect())) {
      console.error("[vertebra] HMR max reconnect attempts reached");
    }
  }
}

export { HotReloadClient };

declare global {
  interface Window {
    __vertebra_hmr?: HotReloadClient;
  }
}

export function initHotReload(hmrPath?: string, options?: HotReloadOptions): HotReloadClient {
  if (typeof window !== "undefined") window.__vertebra_hmr?.destroy();
  const client = new HotReloadClient(hmrPath, options);
  client.connect();
  if (typeof window !== "undefined") {
    window.__vertebra_hmr = client;
  }
  return client;
}
