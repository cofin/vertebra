import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { HttpClient } from "../src/client/client";
import { HotReloadClient, type HotReloadOptions, initHotReload, type ServerMessage } from "../src/hmr/index";
import { SseClient, WebSocketClient } from "../src/index";
import { BoundedKeySet } from "../src/internal/lru_set";
import { ReconnectScheduler } from "../src/internal/reconnect";
import { readSseEvents, type SseEventMeta } from "../src/internal/sse_events";
import type {
  PubSubWireFrame,
  WebSocketClientOptions,
  WebSocketConnection,
  WebSocketConnectOptions,
} from "../src/websocket";

class MockEventSource {
  static instances: MockEventSource[] = [];
  url: string;
  withCredentials: boolean;
  readyState = 0;
  onopen: ((ev: Event) => void) | null = null;
  onmessage: ((ev: MessageEvent) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  private listeners = new Map<string, Set<(ev: MessageEvent) => void>>();

  constructor(url: string, init?: EventSourceInit) {
    this.url = url;
    this.withCredentials = init?.withCredentials ?? false;
    MockEventSource.instances.push(this);
  }

  addEventListener(type: string, listener: (ev: MessageEvent) => void): void {
    let set = this.listeners.get(type);
    if (!set) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(listener);
  }

  removeEventListener(type: string, listener: (ev: MessageEvent) => void): void {
    this.listeners.get(type)?.delete(listener);
  }

  emitOpen(): void {
    this.readyState = 1;
    this.onopen?.(new Event("open"));
  }

  emitEvent(type: string, data: string, lastEventId = ""): void {
    const ev = new MessageEvent(type, { data, lastEventId });
    if (type === "message") {
      this.onmessage?.(ev);
    }
    const set = this.listeners.get(type);
    if (set) {
      for (const cb of set) {
        cb(ev);
      }
    }
  }

  emitError(): void {
    this.readyState = 2;
    this.onerror?.(new Event("error"));
  }

  close(): void {
    this.readyState = 2;
  }
}

class MockWebSocket {
  static instances: MockWebSocket[] = [];
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;

  url: string;
  protocols?: string | string[];
  protocol = "";
  readyState = MockWebSocket.CONNECTING;
  sent: string[] = [];
  onopen: ((ev: Event) => void) | null = null;
  onmessage: ((ev: MessageEvent) => void) | null = null;
  onclose: ((ev: CloseEvent) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;

  constructor(url: string, protocols?: string | string[]) {
    this.url = url;
    this.protocols = protocols;
    MockWebSocket.instances.push(this);
  }

  send(data: string): void {
    this.sent.push(data);
  }

  close(code = 1000, reason = ""): void {
    this.readyState = MockWebSocket.CLOSED;
    this.onclose?.({ code, reason } as CloseEvent);
  }

  simulateOpen(negotiatedProtocol = ""): void {
    this.readyState = MockWebSocket.OPEN;
    this.protocol = negotiatedProtocol;
    this.onopen?.(new Event("open"));
  }

  simulateMessage(payload: unknown): void {
    const data = typeof payload === "string" ? payload : JSON.stringify(payload);
    this.onmessage?.(new MessageEvent("message", { data }));
  }

  simulateBinary(data: ArrayBuffer | ArrayBufferView | Blob = new ArrayBuffer(1)): void {
    this.onmessage?.(new MessageEvent("message", { data }));
  }

  simulateError(): void {
    this.onerror?.(new Event("error"));
  }
}

describe("SseClient & WebSocketClient", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    MockEventSource.instances = [];
    MockWebSocket.instances = [];
    vi.stubGlobal("EventSource", MockEventSource);
    vi.stubGlobal("WebSocket", MockWebSocket);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("exports canonical SseClient and WebSocketClient classes", () => {
    expect(typeof SseClient).toBe("function");
    expect(typeof WebSocketClient).toBe("function");
  });

  it("tracks Last-Event-ID, dispatches typed handlers, and reconnects with lastEventId query param", () => {
    const client = new SseClient("https://api.example.com/events", {
      baseDelayMs: 100,
      maxDelayMs: 1000,
    });

    const received: Array<{ id: number; text: string }> = [];
    client.on<{ id: number; text: string }>("chat.message", (data, meta) => {
      received.push(data);
      expect(meta.lastEventId).toBe("evt-42");
    });

    client.connect();
    expect(MockEventSource.instances).toHaveLength(1);
    const firstEs = MockEventSource.instances[0];
    if (!firstEs) throw new Error("expected first EventSource instance");
    firstEs.emitOpen();
    firstEs.emitEvent("chat.message", JSON.stringify({ id: 1, text: "hello" }), "evt-42");

    expect(received).toEqual([{ id: 1, text: "hello" }]);
    expect(client.getLastEventId()).toBe("evt-42");

    firstEs.emitError();
    vi.advanceTimersByTime(250);

    expect(MockEventSource.instances).toHaveLength(2);
    const secondEs = MockEventSource.instances[1];
    if (!secondEs) throw new Error("expected second EventSource instance");
    expect(secondEs.url).toBe("https://api.example.com/events?lastEventId=evt-42");
    client.close();
  });

  it("negotiates subprotocols, tracks lastEventId, deduplicates 1024 idempotency keys, and sends heartbeats", () => {
    const wsClient = new WebSocketClient("wss://api.example.com/ws", {
      protocols: ["vtb.pubsub.v1", "json.v1"],
      heartbeatIntervalMs: 1000,
      heartbeatTimeoutMs: 2500,
      baseDelayMs: 100,
    });

    const orders: Array<{ orderId: number }> = [];
    wsClient.subscribe<{ orderId: number }>("orders", (payload) => {
      orders.push(payload);
    });

    expect(MockWebSocket.instances).toHaveLength(1);
    const ws1 = MockWebSocket.instances[0];
    if (!ws1) throw new Error("expected first WebSocket instance");
    expect(ws1.protocols).toEqual(["vtb.pubsub.v1", "json.v1"]);
    ws1.simulateOpen("vtb.pubsub.v1");
    expect(wsClient.getNegotiatedSubprotocol()).toBe("vtb.pubsub.v1");

    const firstSent = ws1.sent[0];
    if (!firstSent) throw new Error("expected initial subscribe frame");
    expect(JSON.parse(firstSent)).toEqual({
      type: "subscribe",
      topic: "orders",
      channels: ["orders"],
      lastEventId: null,
    });

    ws1.simulateMessage({
      type: "event",
      topic: "orders",
      eventId: "10",
      idempotencyKey: "idem-1",
      data: { orderId: 500 },
    });
    ws1.simulateMessage({
      type: "event",
      topic: "orders",
      eventId: "11",
      idempotencyKey: "idem-1",
      data: { orderId: 500 },
    });

    expect(orders).toEqual([{ orderId: 500 }]);

    vi.advanceTimersByTime(1000);
    expect(ws1.sent.some((frame) => JSON.parse(frame).type === "ping")).toBe(true);

    ws1.close(1006, "abnormal");
    vi.advanceTimersByTime(200);

    expect(MockWebSocket.instances).toHaveLength(2);
    const ws2 = MockWebSocket.instances[1];
    if (!ws2) throw new Error("expected second WebSocket instance");
    ws2.simulateOpen("vtb.pubsub.v1");
    const secondSent = ws2.sent[0];
    if (!secondSent) throw new Error("expected reconnect subscribe frame");
    expect(JSON.parse(secondSent)).toEqual({
      type: "subscribe",
      topic: "orders",
      channels: ["orders"],
      lastEventId: "10",
    });

    wsClient.close();
  });

  it("acquires one fresh ticket for an attempt and never exposes it as the negotiated protocol", async () => {
    const getAuthTicket = vi
      .fn()
      .mockResolvedValueOnce("wsct.first_123.secret_1")
      .mockResolvedValueOnce("wsct.second-456.secret_2");
    const client = new WebSocketClient("wss://api.example.com/live/room", {
      getAuthTicket,
      protocols: ["custom.v1"],
      baseDelayMs: 10,
    });
    client.subscribe("room", () => undefined);
    client.connect();
    await vi.advanceTimersByTimeAsync(0);
    expect(getAuthTicket).toHaveBeenCalledTimes(1);
    const first = MockWebSocket.instances[0];
    if (!first) throw new Error("expected the first ticket connection");
    expect(first.url).toBe("wss://api.example.com/live/room");
    expect(first.protocols).toEqual(["custom.v1", "vertebra.livestate.v1", "wsct.first_123.secret_1"]);
    first.simulateOpen("custom.v1");
    expect(client.getNegotiatedSubprotocol()).toBe("custom.v1");
    first.close(1006);
    await vi.advanceTimersByTimeAsync(50);
    const second = MockWebSocket.instances[1];
    if (!second) throw new Error("expected a reconnected WebSocket");
    expect(second.protocols).toEqual(["custom.v1", "vertebra.livestate.v1", "wsct.second-456.secret_2"]);
    second.simulateOpen("wsct.second-456.secret_2");
    expect(client.isConnected()).toBe(false);
    expect(client.getNegotiatedSubprotocol()).toBe("");
    client.close();
  });

  it("aborts pending tickets on close and prevents a late obsolete connection", async () => {
    let release: ((ticket: string) => void) | undefined;
    const getAuthTicket = vi.fn(
      (_signal: AbortSignal) =>
        new Promise<string>((resolve) => {
          release = resolve;
        }),
    );
    const client = new WebSocketClient("wss://api.example.com/live/room", { getAuthTicket });
    client.connect();
    const signal = getAuthTicket.mock.calls[0]?.[0];
    expect(signal?.aborted).toBe(false);
    client.close();
    expect(signal?.aborted).toBe(true);
    if (!release) throw new Error("expected ticket resolver");
    release("expired");
    await vi.advanceTimersByTimeAsync(100_000);
    expect(MockWebSocket.instances).toHaveLength(0);
    expect(getAuthTicket).toHaveBeenCalledTimes(1);
  });

  it("bounds acquisition and handshake attempts by the timeout and reconnect limit", async () => {
    const getAuthTicket = vi.fn(
      (_signal: AbortSignal) =>
        new Promise<string>(() => {
          // Intentionally unresolved so connectTimeoutMs triggers abort.
        }),
    );
    const client = new WebSocketClient("wss://api.example.com/live/room", {
      getAuthTicket,
      connectTimeoutMs: 20,
      baseDelayMs: 10,
      maxReconnectAttempts: 1,
    });
    client.connect();
    await vi.advanceTimersByTimeAsync(100);
    expect(getAuthTicket).toHaveBeenCalledTimes(2);
    expect(getAuthTicket.mock.calls.every(([signal]) => signal.aborted)).toBe(true);
    expect(MockWebSocket.instances).toHaveLength(0);
    client.close();
  });

  it("injects a native bearer header per attempt and closes a socket that completes after logout", async () => {
    let complete: ((socket: WebSocketConnection) => void) | undefined;
    const connectSocket = vi.fn(
      (_url: string, _options: WebSocketConnectOptions) =>
        new Promise<WebSocketConnection>((resolve) => {
          complete = resolve;
        }),
    );
    const getAccessToken = vi.fn().mockResolvedValue("native-secret");
    const options = { connectSocket, getAccessToken, authOrigin: "https://api.example.com" };
    expect(() => new WebSocketClient("ws://api.example.com/live/room", options)).toThrow();
    expect(() => new WebSocketClient("wss://other.example.com/live/room", options)).toThrow();
    const client = new WebSocketClient("wss://api.example.com/live/room", options);
    client.connect();
    await vi.advanceTimersByTimeAsync(0);
    const [url, params] = connectSocket.mock.calls[0] ?? [];
    expect(url).toBe("wss://api.example.com/live/room");
    expect(params?.headers).toEqual({ Authorization: "Bearer native-secret" });
    expect(params?.protocols).toBeUndefined();
    client.close();
    expect(params?.signal.aborted).toBe(true);
    const stale = new MockWebSocket("wss://api.example.com/live/room");
    if (!complete) throw new Error("expected connectSocket resolver");
    complete(stale as unknown as WebSocketConnection);
    await vi.advanceTimersByTimeAsync(0);
    expect(stale.readyState).toBe(MockWebSocket.CLOSED);
    expect(stale.onopen).toBeNull();
    expect(client.isConnected()).toBe(false);
  });

  it("HotReloadClient handles both msg.type and msg.event for css-update and full-reload", () => {
    const reloadSpy = vi.fn();
    vi.stubGlobal("window", {
      location: {
        protocol: "http:",
        host: "localhost:8000",
        reload: reloadSpy,
      },
      dispatchEvent: vi.fn(),
    });

    const hmr = new HotReloadClient("/__vertebra/hmr");
    hmr.connect();
    const ws = MockWebSocket.instances[0];
    if (!ws) throw new Error("expected HMR WebSocket instance");
    ws.simulateOpen();

    const link = { href: "http://localhost:8000/src/app.css?theme=light", getAttribute: () => "/src/app.css" };
    vi.stubGlobal("document", { querySelectorAll: () => [link] });
    const cssMessage: ServerMessage = { type: "css-update", path: "src/app.css", timestamp: 1 };
    ws.simulateMessage(cssMessage);
    const updated = new URL(link.href);
    expect(updated.searchParams.get("theme")).toBe("light");
    expect(updated.searchParams.has("t")).toBe(true);
    expect(reloadSpy).not.toHaveBeenCalled();
    ws.simulateMessage({
      event: "full-reload",
      path: "/src/app.py",
      generation: 2,
    });
    expect(reloadSpy).toHaveBeenCalledTimes(1);
    hmr.destroy();
  });

  it("BoundedKeySet evicts oldest key in O(1) Set order when capacity is exceeded", () => {
    const bks = new BoundedKeySet(3);
    expect(bks.add("k1")).toBe(true);
    expect(bks.add("k1")).toBe(false);
    expect(bks.add("k2")).toBe(true);
    expect(bks.add("k3")).toBe(true);
    expect(bks.size).toBe(3);

    expect(bks.add("k4")).toBe(true);
    expect(bks.size).toBe(3);
    expect(bks.has("k1")).toBe(false);
    expect(bks.has("k2")).toBe(true);
    expect(bks.has("k3")).toBe(true);
    expect(bks.has("k4")).toBe(true);
  });

  it("cancels a pending lazy subscription without opening a socket", async () => {
    const client = new HttpClient({ baseURL: "https://api.test" });
    const unsubscribe = client.subscribe("cancelled", vi.fn());
    unsubscribe();
    unsubscribe();
    await vi.dynamicImportSettled();
    expect(MockWebSocket.instances).toHaveLength(0);
  });

  it("HttpClient.subscribe delegates to WebSocketClient and unsubscribes when last listener leaves", async () => {
    const client = new HttpClient({ baseURL: "http://api.test/" });
    const received: string[] = [];
    const unsubscribe1 = client.subscribe<string>("chat", (data) => received.push(data));
    const unsubscribe2 = client.subscribe<string>("chat", (data) => received.push(data));

    expect(MockWebSocket.instances).toHaveLength(0);
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(1));
    const ws = MockWebSocket.instances[0];
    expect(ws?.url).toBe("ws://api.test/__vertebra/ws");
    if (!ws) throw new Error("expected WebSocket instance");
    ws.simulateOpen();

    ws.simulateMessage({
      type: "event",
      topic: "chat",
      data: "hello",
    });
    expect(received).toEqual(["hello", "hello"]);

    const later = vi.fn();
    const unsubscribe3 = client.subscribe("chat", later);
    ws.simulateMessage({ type: "event", topic: "chat", data: "immediate" });
    expect(later).toHaveBeenCalledWith("immediate");
    expect(MockWebSocket.instances).toHaveLength(1);
    unsubscribe3();

    unsubscribe1();
    expect(ws.sent.some((f) => JSON.parse(f).type === "unsubscribe")).toBe(false);

    // Remove second listener - topic now has 0 listeners, sends unsubscribe and closes
    unsubscribe2();
    expect(
      ws.sent.some((f) => {
        const parsed = JSON.parse(f);
        return parsed.type === "unsubscribe" && parsed.topic === "chat";
      }),
    ).toBe(true);
    expect(ws.readyState).toBe(MockWebSocket.CLOSED);
  });

  it("initHotReload connects and registers window.__vertebra_hmr without top-level import side-effects", () => {
    const fakeWindow: {
      location: { protocol: string; host: string; reload: ReturnType<typeof vi.fn> };
      dispatchEvent: ReturnType<typeof vi.fn>;
      __vertebra_hmr?: HotReloadClient;
    } = {
      location: { protocol: "http:", host: "localhost:3000", reload: vi.fn() },
      dispatchEvent: vi.fn(),
    };
    vi.stubGlobal("window", fakeWindow);

    expect(fakeWindow.__vertebra_hmr).toBeUndefined();
    const hmr = initHotReload();
    expect(fakeWindow.__vertebra_hmr).toBe(hmr);
    hmr.connect();
    expect(MockWebSocket.instances).toHaveLength(1);
    expect(MockWebSocket.instances[0]?.url).toBe("ws://localhost:3000/__vertebra/hmr");
    hmr.destroy();
    expect(fakeWindow.__vertebra_hmr).toBeUndefined();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("answers Rust keepalives, dispatches type events, and reconnects after a missed heartbeat", () => {
    const dispatchEvent = vi.fn();
    vi.stubGlobal("window", {
      location: { protocol: "https:", host: "localhost:8443", reload: vi.fn() },
      dispatchEvent,
    });
    const client = initHotReload();
    const socket = MockWebSocket.instances[0];
    if (!socket) throw new Error("expected HMR WebSocket instance");
    expect(socket.url).toBe("wss://localhost:8443/__vertebra/hmr");
    socket.simulateOpen();
    const payload = {
      type: "types-update",
      event: "vertebra:types-changed",
      generation: 3,
      version: "3",
      path: "models.ts",
      updates: [{ path: "models.ts", timestamp: 3 }],
      timestamp: 3,
      reason: "models.ts",
    };
    socket.simulateMessage(payload);
    expect(dispatchEvent).toHaveBeenCalledWith(
      expect.objectContaining({ type: "vertebra:types-update", detail: payload }),
    );
    vi.advanceTimersByTime(20_000);
    socket.simulateMessage({ type: "ping", timestamp: Date.now() });
    expect(socket.sent).toEqual(['{"type":"pong"}']);
    vi.advanceTimersByTime(44_999);
    expect(client.isConnected()).toBe(true);
    vi.advanceTimersByTime(2_001);
    expect(MockWebSocket.instances).toHaveLength(2);
    client.destroy();
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each<{ label: string; options: HotReloadOptions | undefined; expectLogs: boolean }>([
    { label: "default options (silent)", options: undefined, expectLogs: false },
    { label: "debug: false (silent)", options: { debug: false }, expectLogs: false },
    { label: "debug: true (verbose)", options: { debug: true }, expectLogs: true },
  ])("HotReloadClient respects debug logging for $label", ({ options, expectLogs }) => {
    const logSpy = vi.spyOn(console, "log").mockImplementation(() => undefined);
    const reloadSpy = vi.fn();
    const dispatchEventSpy = vi.fn();
    vi.stubGlobal("window", {
      location: {
        protocol: "http:",
        host: "localhost:8000",
        reload: reloadSpy,
      },
      dispatchEvent: dispatchEventSpy,
    });
    const fakeLink = {
      href: "http://localhost:8000/static/app.css",
      getAttribute: (name: string) => (name === "href" ? "/static/app.css" : null),
    };
    vi.stubGlobal("document", {
      querySelectorAll: () => [fakeLink],
    });

    try {
      const hmr =
        options === undefined
          ? new HotReloadClient("/__vertebra/hmr")
          : new HotReloadClient("/__vertebra/hmr", options);
      hmr.connect();
      const ws = MockWebSocket.instances[0];
      if (!ws) throw new Error("expected HMR WebSocket instance");

      ws.simulateOpen();
      ws.simulateMessage({ type: "connected", timestamp: 1 });
      ws.simulateMessage({ type: "full-reload", reason: "config changed", timestamp: 2 });
      ws.simulateMessage({ type: "types-update", version: "v3", timestamp: 3 });
      ws.simulateMessage({
        type: "update",
        updates: [{ path: "/src/main.py", timestamp: 4 }],
        timestamp: 4,
      });
      ws.simulateMessage({ type: "css-update", path: "/static/app.css" });
      vi.advanceTimersByTime(45_000);

      expect(reloadSpy).toHaveBeenCalledTimes(2);
      expect(dispatchEventSpy).toHaveBeenCalledTimes(1);

      if (expectLogs) {
        expect(logSpy.mock.calls.map(([msg]) => String(msg))).toEqual([
          "[vertebra] HMR connected",
          "[vertebra] HMR server ready",
          "[vertebra] full reload: config changed",
          "[vertebra] types updated: v3",
          "[vertebra] file changed: /src/main.py",
          "[vertebra] CSS hot-swapped: /static/app.css",
          "[vertebra] ping timeout, reconnecting",
        ]);
      } else {
        expect(logSpy).not.toHaveBeenCalled();
      }
      hmr.destroy();
    } finally {
      logSpy.mockRestore();
    }
  });

  it.each<{ label: string; options: HotReloadOptions | undefined; expectLogs: boolean }>([
    { label: "default options", options: undefined, expectLogs: false },
    { label: "debug: true", options: { debug: true }, expectLogs: true },
  ])("initHotReload forwards debug option for $label", ({ options, expectLogs }) => {
    const logSpy = vi.spyOn(console, "log").mockImplementation(() => undefined);
    const fakeWindow: {
      location: { protocol: string; host: string; reload: ReturnType<typeof vi.fn> };
      dispatchEvent: ReturnType<typeof vi.fn>;
      __vertebra_hmr?: HotReloadClient;
    } = {
      location: { protocol: "http:", host: "localhost:3000", reload: vi.fn() },
      dispatchEvent: vi.fn(),
    };
    vi.stubGlobal("window", fakeWindow);

    try {
      const hmr = options === undefined ? initHotReload("/__vertebra/hmr") : initHotReload("/__vertebra/hmr", options);
      const ws = MockWebSocket.instances[0];
      if (!ws) throw new Error("expected HMR WebSocket instance");
      ws.simulateOpen();
      ws.simulateMessage({ type: "connected", timestamp: 1 });

      if (expectLogs) {
        expect(logSpy.mock.calls.map(([msg]) => String(msg))).toEqual([
          "[vertebra] HMR connected",
          "[vertebra] HMR server ready",
        ]);
      } else {
        expect(logSpy).not.toHaveBeenCalled();
      }
      hmr.destroy();
    } finally {
      logSpy.mockRestore();
    }
  });

  describe("reconnect backoff and stable-open reset", () => {
    const LIVESTATE = "vertebra.livestate.v1";

    beforeEach(() => {
      vi.spyOn(Math, "random").mockReturnValue(0.5);
    });

    afterEach(() => {
      vi.restoreAllMocks();
    });

    async function msUntilNext(instances: readonly unknown[], limitMs: number): Promise<number | null> {
      const before = instances.length;
      for (let elapsed = 1; elapsed <= limitMs; elapsed++) {
        if (vi.getTimerCount() === 0) return null;
        await vi.advanceTimersByTimeAsync(1);
        if (instances.length > before) return elapsed;
      }
      return null;
    }

    function socketAt(index: number): MockWebSocket {
      const socket = MockWebSocket.instances[index];
      if (!socket) throw new Error(`expected WebSocket instance ${index}`);
      return socket;
    }

    function expectGrowingGaps(gaps: Array<number | null>, baseDelayMs: number): void {
      gaps.forEach((gap, attempt) => {
        expect(gap).toBeGreaterThanOrEqual((baseDelayMs / 2) * 2 ** attempt);
        expect(gap).toBeLessThanOrEqual(baseDelayMs * 2 ** attempt);
        if (attempt > 0) expect(gap).toBeGreaterThan(gaps[attempt - 1] ?? Number.POSITIVE_INFINITY);
      });
    }

    it.each([
      { mode: "pubsub", ticketed: false },
      { mode: "ticketed", ticketed: true },
    ])("grows the delay and stops at the limit when a $mode server accepts then closes", async ({ ticketed }) => {
      const maxReconnectAttempts = 4;
      const getAuthTicket = vi.fn(async (_signal: AbortSignal) => "ticket_1");
      const client = new WebSocketClient("wss://api.example.com/live/room", {
        baseDelayMs: 100,
        maxDelayMs: 10_000,
        maxReconnectAttempts,
        ...(ticketed ? { getAuthTicket } : {}),
      });
      client.subscribe("room", () => undefined);
      await vi.advanceTimersByTimeAsync(0);

      const gaps: Array<number | null> = [];
      for (let cycle = 0; cycle <= maxReconnectAttempts; cycle++) {
        const socket = socketAt(cycle);
        socket.simulateOpen(ticketed ? LIVESTATE : "");
        expect(client.isConnected()).toBe(true);
        await vi.advanceTimersByTimeAsync(100);
        socket.close(4001, "rejected");
        gaps.push(await msUntilNext(MockWebSocket.instances, 60_000));
      }

      expect(gaps.pop()).toBeNull();
      expect(gaps).toHaveLength(maxReconnectAttempts);
      expectGrowingGaps(gaps, 100);
      expect(MockWebSocket.instances).toHaveLength(maxReconnectAttempts + 1);
      expect(getAuthTicket).toHaveBeenCalledTimes(ticketed ? maxReconnectAttempts + 1 : 0);
      client.close();
      expect(vi.getTimerCount()).toBe(0);
    });

    it.each([
      { stableConnectionMs: 1000, openForMs: 1001, low: 50, high: 100 },
      { stableConnectionMs: 1000, openForMs: 999, low: 100, high: 200 },
      { stableConnectionMs: 0, openForMs: 0, low: 50, high: 100 },
    ])(
      "waits $low to $high ms after a socket stays open $openForMs of $stableConnectionMs stable ms",
      async ({ stableConnectionMs, openForMs, low, high }) => {
        const client = new WebSocketClient("wss://api.example.com/ws", {
          baseDelayMs: 100,
          stableConnectionMs,
          heartbeatTimeoutMs: 60_000,
        });
        client.subscribe("room", () => undefined);
        socketAt(0).close(4001);
        expect(await msUntilNext(MockWebSocket.instances, 1000)).toBe(75);

        socketAt(1).simulateOpen();
        await vi.advanceTimersByTimeAsync(openForMs);
        socketAt(1).close(4001);
        const gap = await msUntilNext(MockWebSocket.instances, 1000);
        expect(gap).toBeGreaterThanOrEqual(low);
        expect(gap).toBeLessThanOrEqual(high);
        client.close();
        expect(vi.getTimerCount()).toBe(0);
      },
    );

    it("keeps the SseClient delay growing when a stream opens then errors inside the stable period", async () => {
      const maxReconnectAttempts = 3;
      const client = new SseClient("https://api.example.com/events", {
        baseDelayMs: 100,
        maxDelayMs: 10_000,
        maxReconnectAttempts,
      });
      client.connect();

      const gaps: Array<number | null> = [];
      for (let cycle = 0; cycle <= maxReconnectAttempts; cycle++) {
        const source = MockEventSource.instances[cycle];
        if (!source) throw new Error(`expected EventSource instance ${cycle}`);
        source.emitOpen();
        await vi.advanceTimersByTimeAsync(100);
        source.emitError();
        gaps.push(await msUntilNext(MockEventSource.instances, 60_000));
      }

      expect(gaps.pop()).toBeNull();
      expectGrowingGaps(gaps, 100);
      expect(MockEventSource.instances).toHaveLength(maxReconnectAttempts + 1);
      client.close();
      expect(vi.getTimerCount()).toBe(0);
    });

    it("resets the SseClient delay once a stream stays open past stableConnectionMs", async () => {
      const client = new SseClient("https://api.example.com/events", { baseDelayMs: 100, stableConnectionMs: 1000 });
      client.connect();
      MockEventSource.instances[0]?.emitError();
      expect(await msUntilNext(MockEventSource.instances, 1000)).toBe(75);
      MockEventSource.instances[1]?.emitOpen();
      await vi.advanceTimersByTimeAsync(1001);
      MockEventSource.instances[1]?.emitError();
      expect(await msUntilNext(MockEventSource.instances, 1000)).toBe(75);
      client.close();
      expect(vi.getTimerCount()).toBe(0);
    });

    it("keeps the HotReloadClient delay growing across accept-then-close cycles", async () => {
      vi.stubGlobal("window", {
        location: { protocol: "http:", host: "localhost:8000", reload: vi.fn() },
        dispatchEvent: vi.fn(),
      });
      vi.spyOn(console, "log").mockImplementation(() => undefined);
      const hmr = new HotReloadClient("/__vertebra/hmr");
      hmr.connect();

      const gaps: Array<number | null> = [];
      for (let cycle = 0; cycle < 3; cycle++) {
        socketAt(cycle).simulateOpen();
        await vi.advanceTimersByTimeAsync(100);
        socketAt(cycle).close(1006);
        gaps.push(await msUntilNext(MockWebSocket.instances, 60_000));
      }

      expectGrowingGaps(gaps, 1000);
      hmr.destroy();
      expect(vi.getTimerCount()).toBe(0);
    });

    it.each([
      { ending: "close() during the stable period", code: null },
      { ending: "a clean server close with code 1000", code: 1000 },
    ])("leaves no timer and opens no socket after $ending", async ({ code }) => {
      const client = new WebSocketClient("wss://api.example.com/ws", { baseDelayMs: 100 });
      client.subscribe("room", () => undefined);
      socketAt(0).simulateOpen();
      await vi.advanceTimersByTimeAsync(100);
      if (code === null) client.close();
      else socketAt(0).close(code);
      expect(vi.getTimerCount()).toBe(0);
      await vi.advanceTimersByTimeAsync(60_000);
      expect(MockWebSocket.instances).toHaveLength(1);
      expect(client.isConnected()).toBe(false);
    });
  });

  describe("topic pruning and connection liveness", () => {
    const PROBE = Uint8Array.of(4);

    function socketAt(index: number): MockWebSocket {
      const socket = MockWebSocket.instances[index];
      if (!socket) throw new Error(`expected WebSocket instance ${index}`);
      return socket;
    }

    function probesSent(socket: MockWebSocket): number {
      return (socket.sent as unknown[]).filter((frame) => frame === PROBE).length;
    }

    function event(topic: string, eventId: string): PubSubWireFrame {
      return { type: "event", topic, eventId };
    }

    function openBinaryClient(options: WebSocketClientOptions = {}) {
      const onConnectionChange = vi.fn();
      const binaryHeartbeat = vi.fn(() => PROBE);
      const client = new WebSocketClient("wss://api.example.com/live/room", {
        onBinaryMessage: () => undefined,
        binaryHeartbeat,
        onConnectionChange,
        baseDelayMs: 100,
        stableConnectionMs: 0,
        ...options,
      });
      client.connect();
      const socket = socketAt(0);
      socket.simulateOpen();
      return { client, socket, onConnectionChange, binaryHeartbeat };
    }

    it("forgets the last event id of a topic once its last subscriber leaves", () => {
      const client = new WebSocketClient("wss://api.example.com/ws");
      const leaveOrders = client.subscribe("orders", () => undefined);
      client.subscribe("chat", () => undefined);
      const socket = socketAt(0);
      socket.simulateOpen();
      socket.simulateMessage(event("orders", "7"));
      socket.simulateMessage(event("chat", "3"));
      expect(client.getLastEventId("orders")).toBe("7");
      expect(client.getLastEventId("chat")).toBe("3");

      leaveOrders();
      expect(client.getLastEventId("orders")).toBeNull();
      expect(client.getLastEventId("chat")).toBe("3");

      socket.simulateMessage(event("orders", "8"));
      expect(client.getLastEventId("orders")).toBeNull();

      client.subscribe("orders", () => undefined);
      expect(JSON.parse(socket.sent.at(-1) ?? "null")).toEqual({
        type: "subscribe",
        topic: "orders",
        channels: ["orders"],
        lastEventId: null,
      });
      client.close();
    });

    it("holds one event id after 9999 of 10000 topics unsubscribe", () => {
      const client = new WebSocketClient("wss://api.example.com/ws");
      const topics = Array.from({ length: 10_000 }, (_, index) => `topic-${index}`);
      const leave = topics.map((topic) => client.subscribe(topic, () => undefined));
      const socket = socketAt(0);
      socket.simulateOpen();
      for (const topic of topics) socket.simulateMessage(event(topic, "1"));
      expect(topics.filter((topic) => client.getLastEventId(topic) !== null)).toHaveLength(10_000);

      for (const unsubscribe of leave.slice(1)) unsubscribe();

      expect(topics.filter((topic) => client.getLastEventId(topic) !== null)).toEqual(["topic-0"]);
      client.close();
    });

    it("replaces a binary socket that stays silent past heartbeat timeout", async () => {
      const { client, onConnectionChange } = openBinaryClient();

      await vi.advanceTimersByTimeAsync(47_000);

      expect(client.isConnected()).toBe(false);
      expect(MockWebSocket.instances).toHaveLength(2);
      expect(onConnectionChange.mock.calls).toEqual([[true], [false]]);
      client.close();
    });

    it.each([
      { mode: "binary", binary: true },
      { mode: "pubsub", binary: false },
    ])("ends a $mode attempt heartbeatTimeoutMs after the last frame without a close event", async ({ binary }) => {
      const onConnectionChange = vi.fn();
      const options = { heartbeatIntervalMs: 100, heartbeatTimeoutMs: 250, baseDelayMs: 100, onConnectionChange };
      let client: WebSocketClient;
      if (binary) {
        client = openBinaryClient(options).client;
      } else {
        client = new WebSocketClient("wss://api.example.com/ws", options);
        client.subscribe("room", () => undefined);
        socketAt(0).simulateOpen();
      }
      const socket = socketAt(0);
      socket.close = vi.fn();

      await vi.advanceTimersByTimeAsync(30);
      if (binary) socket.simulateBinary();
      else socket.simulateMessage({ type: "pong" });
      await vi.advanceTimersByTimeAsync(249);
      expect(client.isConnected()).toBe(true);
      await vi.advanceTimersByTimeAsync(1);

      expect(client.isConnected()).toBe(false);
      expect(onConnectionChange.mock.calls).toEqual([[true], [false]]);
      expect(socket.close).toHaveBeenCalledWith(4000);
      expect(MockWebSocket.instances).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(100);
      expect(MockWebSocket.instances).toHaveLength(2);
      client.close();
      expect(vi.getTimerCount()).toBe(0);
    });

    it.each([
      { room: "quiet", frameEveryMs: null, probes: 10 },
      { room: "busy", frameEveryMs: 50, probes: 0 },
    ])("sends $probes probes in ten intervals to a $room binary room", async ({ frameEveryMs, probes }) => {
      const { client, socket } = openBinaryClient({ heartbeatIntervalMs: 100, heartbeatTimeoutMs: 60_000 });

      for (let elapsed = 50; elapsed <= 1000; elapsed += 50) {
        await vi.advanceTimersByTimeAsync(50);
        if (frameEveryMs !== null && elapsed % frameEveryMs === 0) socket.simulateBinary();
      }

      expect(probesSent(socket)).toBe(probes);
      expect(client.isConnected()).toBe(true);
      client.close();
    });

    it("clears both heartbeat timers on close()", async () => {
      const { client } = openBinaryClient({ heartbeatIntervalMs: 100, heartbeatTimeoutMs: 250 });
      expect(vi.getTimerCount()).toBe(2);
      await vi.advanceTimersByTimeAsync(150);

      client.close();

      expect(vi.getTimerCount()).toBe(0);
    });

    it("runs no timer in binary mode without binaryHeartbeat", async () => {
      const { client, socket } = openBinaryClient({ binaryHeartbeat: undefined });
      expect(vi.getTimerCount()).toBe(0);

      await vi.advanceTimersByTimeAsync(600_000);

      expect(client.isConnected()).toBe(true);
      expect(socket.sent).toHaveLength(0);
      expect(MockWebSocket.instances).toHaveLength(1);
      client.close();
    });

    it("fails the attempt and reconnects when binaryHeartbeat throws", async () => {
      const binaryHeartbeat = vi.fn(() => {
        throw new Error("codec failure");
      });
      const { client, socket, onConnectionChange } = openBinaryClient({
        binaryHeartbeat,
        heartbeatIntervalMs: 100,
        heartbeatTimeoutMs: 60_000,
      });

      await vi.advanceTimersByTimeAsync(100);

      expect(binaryHeartbeat).toHaveBeenCalledTimes(1);
      expect(client.isConnected()).toBe(false);
      expect(socket.readyState).toBe(MockWebSocket.CLOSED);
      expect(onConnectionChange.mock.calls).toEqual([[true], [false]]);
      await vi.advanceTimersByTimeAsync(100);
      expect(MockWebSocket.instances).toHaveLength(2);
      client.close();
    });
  });

  describe("SSE id/retry, SseClient URL/hooks, and WebSocketClient hooks (#533)", () => {
    function makeSseResponse(chunks: string[]): Response {
      const encoder = new TextEncoder();
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          for (const chunk of chunks) {
            controller.enqueue(encoder.encode(chunk));
          }
          controller.close();
        },
      });
      return new Response(stream, {
        headers: { "content-type": "text/event-stream" },
      });
    }

    it("readSseEvents retains id (ignoring null bytes) and non-negative integer retry across events", async () => {
      const streamText = [
        "id: evt-1\nretry: 1500\nevent: update\ndata: first\n\n",
        "id: bad\0id\nretry: -10\nretry: 2.5\nretry: abc\ndata: second\n\n",
        "retry: 0\ndata: third\n\n",
        "id:\ndata: fourth\n\n",
      ];
      const seen: Array<{ data: string; eventName: string; meta: SseEventMeta }> = [];
      const ids: string[] = [];
      const retries: number[] = [];

      const count = await readSseEvents(
        makeSseResponse(streamText),
        (data, eventName, meta) => {
          seen.push({ data, eventName, meta });
          return undefined;
        },
        {
          onLastEventId: (id) => ids.push(id),
          onRetry: (retryMs) => retries.push(retryMs),
        },
      );

      expect(count).toBe(4);
      expect(seen).toEqual([
        { data: "first", eventName: "update", meta: { id: "evt-1", retry: 1500 } },
        { data: "second", eventName: "", meta: { id: "evt-1", retry: 1500 } },
        { data: "third", eventName: "", meta: { id: "evt-1", retry: 0 } },
        { data: "fourth", eventName: "", meta: { id: "", retry: 0 } },
      ]);
      expect(ids).toEqual(["evt-1", ""]);
      expect(retries).toEqual([1500, 0]);
    });

    it.each([
      {
        label: "absolute URL with existing lastEventId and fragment",
        url: "https://api.example.com/events?lastEventId=old&stream=1#section-2",
        queryParam: undefined,
        expected: "https://api.example.com/events?lastEventId=evt-9&stream=1#section-2",
      },
      {
        label: "relative path with existing custom param and fragment",
        url: "/events?cursor=old&stream=1#top",
        queryParam: "cursor",
        expected: "/events?cursor=evt-9&stream=1#top",
      },
      {
        label: "bare relative path with fragment",
        url: "events#bottom",
        queryParam: undefined,
        expected: "events?lastEventId=evt-9#bottom",
      },
    ])(
      "SseClient.buildConnectionUrl preserves #fragment and replaces param for $label",
      ({ url, queryParam, expected }) => {
        const client = new SseClient(url, {
          initialLastEventId: "evt-9",
          lastEventIdQueryParam: queryParam,
        });
        client.connect();
        expect(MockEventSource.instances[0]?.url).toBe(expected);
        client.close();
      },
    );

    it("SseClient isolates listener errors, fires onError, onConnectionChange, and onReconnectExhausted", async () => {
      const onError = vi.fn();
      const onConnectionChange = vi.fn();
      const onReconnectExhausted = vi.fn();
      const secondHandler = vi.fn();
      const boom = new Error("listener exploded");

      const client = new SseClient("https://api.example.com/events", {
        maxReconnectAttempts: 1,
        baseDelayMs: 10,
        maxDelayMs: 10,
        onError,
        onConnectionChange,
        onReconnectExhausted,
      });

      client.on("msg", () => {
        throw boom;
      });
      client.on("msg", secondHandler);

      client.connect();
      const es1 = MockEventSource.instances[0];
      if (!es1) throw new Error("expected first EventSource");
      es1.emitOpen();
      expect(onConnectionChange).toHaveBeenCalledWith(true);

      es1.emitEvent("msg", JSON.stringify({ ok: true }), "1");
      expect(secondHandler).toHaveBeenCalledTimes(1);
      expect(onError).toHaveBeenCalledWith(boom);

      es1.emitError();
      expect(onConnectionChange).toHaveBeenLastCalledWith(false);
      expect(onError).toHaveBeenCalledTimes(2);
      expect(onReconnectExhausted).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(20);
      const es2 = MockEventSource.instances[1];
      if (!es2) throw new Error("expected second EventSource");
      es2.emitError();
      expect(onReconnectExhausted).toHaveBeenCalledTimes(1);
      expect(onConnectionChange).toHaveBeenCalledTimes(2);
      client.close();
    });

    it("WebSocketClient reports publish status, onError, onClose, onReconnectExhausted, and isolates subscriber errors", async () => {
      const onError = vi.fn();
      const onClose = vi.fn();
      const onReconnectExhausted = vi.fn();
      const secondSubscriber = vi.fn();
      const handlerError = new Error("subscriber failed");

      const client = new WebSocketClient("wss://api.example.com/ws", {
        maxReconnectAttempts: 1,
        baseDelayMs: 10,
        maxDelayMs: 10,
        onError,
        onClose,
        onReconnectExhausted,
      });

      expect(client.publish("chat", { text: "offline" })).toBe(false);

      client.subscribe("chat", () => {
        throw handlerError;
      });
      client.subscribe("chat", secondSubscriber);

      const ws1 = MockWebSocket.instances[0];
      if (!ws1) throw new Error("expected first WebSocket");
      ws1.simulateOpen();
      expect(client.publish("chat", { text: "online" })).toBe(true);

      ws1.simulateMessage({ type: "event", topic: "chat", data: "hi" });
      expect(secondSubscriber).toHaveBeenCalledWith("hi", expect.objectContaining({ topic: "chat" }));
      expect(onError).toHaveBeenCalledWith(handlerError);

      ws1.simulateError();
      expect(onError).toHaveBeenCalledTimes(2);
      expect(onClose).toHaveBeenCalledWith({ code: 1000, reason: "" });
      expect(onReconnectExhausted).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(20);
      const ws2 = MockWebSocket.instances[1];
      if (!ws2) throw new Error("expected second WebSocket");
      ws2.simulateOpen();
      ws2.close(4002, "server shutdown");
      expect(onClose).toHaveBeenLastCalledWith({ code: 4002, reason: "server shutdown" });
      expect(onReconnectExhausted).toHaveBeenCalledTimes(1);
      client.close();
    });

    it.each([
      { kind: "ticket", credential: null, expectError: false },
      { kind: "ticket", credential: "invalid ticket!", expectError: true },
      { kind: "token", credential: null, expectError: false },
      { kind: "token", credential: "bad token!", expectError: true },
    ])(
      "WebSocketClient openManaged distinguishes null from invalid $kind ($credential)",
      async ({ kind, credential, expectError }) => {
        const onError = vi.fn();
        const connectSocket = vi.fn();
        const client =
          kind === "ticket"
            ? new WebSocketClient("wss://api.example.com/live/room", {
                getAuthTicket: async () => credential,
                onError,
              })
            : new WebSocketClient("wss://api.example.com/live/room", {
                connectSocket,
                authOrigin: "https://api.example.com",
                getAccessToken: async () => credential,
                onError,
              });

        client.connect();
        await vi.advanceTimersByTimeAsync(0);

        expect(MockWebSocket.instances).toHaveLength(0);
        expect(connectSocket).not.toHaveBeenCalled();
        if (expectError) {
          expect(onError).toHaveBeenCalledTimes(1);
          expect(onError.mock.calls[0]?.[0]).toBeInstanceOf(TypeError);
        } else {
          expect(onError).not.toHaveBeenCalled();
        }
        client.close();
      },
    );

    it("WebSocketClient decodes Blob binary frames in FIFO order and returns false from publish in binary mode", async () => {
      const received: number[][] = [];
      const client = new WebSocketClient("wss://api.example.com/bin", {
        onBinaryMessage: (frame) => {
          const view =
            frame instanceof ArrayBuffer
              ? new Uint8Array(frame)
              : new Uint8Array(frame.buffer, frame.byteOffset, frame.byteLength);
          received.push(Array.from(view));
        },
      });

      client.connect();
      const ws = MockWebSocket.instances[0];
      if (!ws) throw new Error("expected binary WebSocket");
      ws.simulateOpen();

      expect(client.publish("ignored", { a: 1 })).toBe(false);

      const bytes = new Uint8Array([10, 20, 30, 40]);
      const blob = new Blob([bytes]);
      ws.simulateBinary(blob);
      await vi.waitFor(() => expect(received).toHaveLength(1));
      expect(received[0]).toEqual([10, 20, 30, 40]);

      received.length = 0;
      const slowBlob = new Blob([new Uint8Array([1])]);
      const fastBlob = new Blob([new Uint8Array([2])]);
      let releaseSlowBlob!: (buffer: ArrayBuffer) => void;
      vi.spyOn(slowBlob, "arrayBuffer").mockImplementation(
        () =>
          new Promise<ArrayBuffer>((resolve) => {
            releaseSlowBlob = resolve;
          }),
      );

      ws.simulateBinary(slowBlob);
      ws.simulateBinary(fastBlob);
      ws.simulateBinary(new Uint8Array([3]));
      await Promise.resolve();
      expect(received).toHaveLength(0);

      releaseSlowBlob(new Uint8Array([1]).buffer);
      await vi.waitFor(() => expect(received).toHaveLength(3));
      expect(received).toEqual([[1], [2], [3]]);
      client.close();
    });

    it("SseClient cleans up listeners and reattaches them when reconnecting after readyState CLOSED", () => {
      const client = new SseClient("https://api.example.com/events");
      const received: unknown[] = [];
      client.on("msg", (data) => received.push(data));

      client.connect();
      const es1 = MockEventSource.instances[0];
      if (!es1) throw new Error("expected first EventSource");
      es1.emitOpen();
      es1.emitEvent("msg", JSON.stringify({ step: 1 }));
      expect(received).toEqual([{ step: 1 }]);

      es1.readyState = 2;
      client.connect();
      const es2 = MockEventSource.instances[1];
      if (!es2) throw new Error("expected second EventSource");

      es1.emitEvent("msg", JSON.stringify({ step: "stale" }));
      es2.emitOpen();
      es2.emitEvent("msg", JSON.stringify({ step: 2 }));
      expect(received).toEqual([{ step: 1 }, { step: 2 }]);
      client.close();
    });

    it("ReconnectScheduler cancels any previously armed timer when schedule() is called twice", async () => {
      vi.spyOn(Math, "random").mockReturnValue(0.5);
      const scheduler = new ReconnectScheduler(5, 100, 1000);
      const first = vi.fn();
      const second = vi.fn();

      expect(scheduler.schedule(first)).toBe(true);
      expect(scheduler.schedule(second)).toBe(true);

      await vi.advanceTimersByTimeAsync(1000);
      expect(first).not.toHaveBeenCalled();
      expect(second).toHaveBeenCalledTimes(1);
      scheduler.cancel();
    });
  });
});
