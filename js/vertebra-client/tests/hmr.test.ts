import { afterEach, describe, expect, it, vi } from "vitest";
import { HotReloadClient, initHotReload } from "../src/hmr/index";

class FakeHmrSocket {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;

  readonly url: string;
  readyState = FakeHmrSocket.CONNECTING;
  closedCount = 0;
  sent: string[] = [];
  onopen: ((ev: Event) => void) | null = null;
  onmessage: ((ev: MessageEvent) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  onclose: ((ev: CloseEvent) => void) | null = null;

  constructor(url: string) {
    this.url = url;
  }

  send(data: string): void {
    this.sent.push(data);
  }

  close(): void {
    this.closedCount += 1;
    this.readyState = FakeHmrSocket.CLOSED;
  }
}

describe("HotReloadClient", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("constructs without side effects and reports disconnected before connect", () => {
    const client = new HotReloadClient("/__vertebra/hmr");
    expect(client.isConnected()).toBe(false);
  });

  it("replaces stale client cleanly, cancels timers, ignores stale events, and swaps exact same-origin CSS links (t26)", () => {
    vi.useFakeTimers();
    const sockets: FakeHmrSocket[] = [];
    const reload = vi.fn();
    let overlayRemoved = 0;

    const links = [
      {
        _href: "/static/app.css?v=1#main",
        get href() {
          return new URL(this._href, "https://app.example.com/page").href;
        },
        set href(v: string) {
          this._href = v;
        },
        getAttribute(name: string) {
          return name === "href" ? this._href : null;
        },
      },
      {
        _href: "/static/app.css?theme=dark",
        get href() {
          return new URL(this._href, "https://app.example.com/page").href;
        },
        set href(v: string) {
          this._href = v;
        },
        getAttribute(name: string) {
          return name === "href" ? this._href : null;
        },
      },
      {
        _href: "/static/app.css.map",
        get href() {
          return new URL(this._href, "https://app.example.com/page").href;
        },
        set href(v: string) {
          this._href = v;
        },
        getAttribute(name: string) {
          return name === "href" ? this._href : null;
        },
      },
      {
        _href: "https://cdn.other.example/static/app.css",
        get href() {
          return this._href;
        },
        set href(v: string) {
          this._href = v;
        },
        getAttribute(name: string) {
          return name === "href" ? this._href : null;
        },
      },
    ];

    const fakeWindow: Record<string, unknown> = {
      location: { protocol: "https:", host: "app.example.com", href: "https://app.example.com/page", reload },
      dispatchEvent: vi.fn(),
    };
    vi.stubGlobal("window", fakeWindow);
    vi.stubGlobal("document", {
      querySelectorAll: () => links,
      getElementById: (id: string) =>
        id === "__vertebra_error_overlay"
          ? {
              remove: () => {
                overlayRemoved += 1;
              },
            }
          : null,
    });
    vi.stubGlobal(
      "WebSocket",
      class extends FakeHmrSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
        }
      },
    );

    const first = initHotReload("/__vertebra/hmr");
    expect(sockets).toHaveLength(1);
    const s1 = sockets[0];
    if (!s1) throw new Error("expected s1");

    // Trigger error -> schedules reconnect timer, then replace with second client
    const staleError = s1.onerror;
    const staleClose = s1.onclose;
    const staleMsg = s1.onmessage;
    s1.onerror?.({} as Event);
    expect(vi.getTimerCount()).toBe(1);

    const second = initHotReload("/__vertebra/hmr");
    expect(fakeWindow.__vertebra_hmr).toBe(second);
    expect(sockets).toHaveLength(2);
    // Stale callbacks from first client are detached/ignored and cannot affect second
    staleError?.({} as Event);
    staleClose?.({ code: 1006 } as CloseEvent);
    staleMsg?.({ data: JSON.stringify({ type: "full-reload", reason: "stale" }) } as MessageEvent);
    expect(reload).not.toHaveBeenCalled();

    // Open second socket -> clears overlay and starts ping timer
    const s2 = sockets[1];
    if (!s2) throw new Error("expected s2");
    s2.readyState = FakeHmrSocket.OPEN;
    s2.onopen?.({} as Event);
    expect(overlayRemoved).toBe(1);

    // CSS update refreshes BOTH exact same-origin /static/app.css links preserving query & fragment, ignores .map and foreign CDN
    s2.onmessage?.({ data: JSON.stringify({ type: "css-update", path: "/static/app.css" }) } as MessageEvent);
    expect(links[0]?._href).toContain("v=1");
    expect(links[0]?._href).toContain("t=");
    expect(links[0]?._href).toContain("#main");
    expect(links[1]?._href).toContain("theme=dark");
    expect(links[1]?._href).toContain("t=");
    expect(links[2]?._href).toBe("/static/app.css.map");
    expect(links[3]?._href).toBe("https://cdn.other.example/static/app.css");
    expect(reload).not.toHaveBeenCalled();

    // Destroying first again does NOT remove second's global handle
    first.destroy();
    expect(fakeWindow.__vertebra_hmr).toBe(second);

    // Destroying second clears all timers and global handle idempotently
    second.destroy();
    second.destroy();
    expect(fakeWindow.__vertebra_hmr).toBeUndefined();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("normalizes missing leading slash on hmrPath and skips ping when socket is not OPEN", () => {
    vi.useFakeTimers();
    const sockets: FakeHmrSocket[] = [];
    vi.stubGlobal("window", {
      location: { protocol: "http:", host: "127.0.0.1:8000", href: "http://127.0.0.1:8000/", reload: vi.fn() },
    });
    vi.stubGlobal(
      "WebSocket",
      class extends FakeHmrSocket {
        constructor(url: string) {
          super(url);
          sockets.push(this);
        }
      },
    );
    const client = new HotReloadClient("__vertebra/hmr");
    client.connect();
    const sock = sockets[0];
    if (!sock) throw new Error("expected socket");
    expect(sock.url).toBe("ws://127.0.0.1:8000/__vertebra/hmr");
    sock.readyState = FakeHmrSocket.OPEN;
    sock.onopen?.({} as Event);
    sock.readyState = FakeHmrSocket.CLOSING;
    vi.advanceTimersByTime(60_000);
    expect(sock.sent).toEqual([]);
    client.destroy();
  });
});
