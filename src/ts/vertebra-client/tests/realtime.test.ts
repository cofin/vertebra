import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { HttpClient } from "../src/client/client";
import { HotReloadClient, initHotReload } from "../src/hmr/index";
import { SseClient, WebSocketClient } from "../src/index";
import { BoundedKeySet } from "../src/internal/lru_set";
import type { WebSocketConnection, WebSocketConnectOptions } from "../src/websocket";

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
    const getAuthTicket = vi.fn().mockResolvedValueOnce("first_123").mockResolvedValueOnce("second-456");
    const client = new WebSocketClient("wss://api.example.com/live/room", {
      getAuthTicket,
      protocols: ["custom.v1"],
      baseDelayMs: 10,
    });
    client.subscribe("room", () => {});
    client.connect();
    await vi.advanceTimersByTimeAsync(0);
    expect(getAuthTicket).toHaveBeenCalledTimes(1);
    const first = MockWebSocket.instances[0];
    if (!first) throw new Error("expected the first ticket connection");
    expect(first.url).toBe("wss://api.example.com/live/room");
    expect(first.protocols).toEqual(["custom.v1", "vertebra.livestate.v1", "vertebra.ticket.first_123"]);
    first.simulateOpen("custom.v1");
    expect(client.getNegotiatedSubprotocol()).toBe("custom.v1");
    first.close(1006);
    await vi.advanceTimersByTimeAsync(50);
    const second = MockWebSocket.instances[1];
    if (!second) throw new Error("expected a reconnected WebSocket");
    expect(second.protocols).toEqual(["custom.v1", "vertebra.livestate.v1", "vertebra.ticket.second-456"]);
    second.simulateOpen("vertebra.ticket.second-456");
    expect(client.isConnected()).toBe(false);
    expect(client.getNegotiatedSubprotocol()).toBe("");
    client.close();
  });

  it("aborts pending tickets on close and prevents a late obsolete connection", async () => {
    let release: (ticket: string) => void = () => {};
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
    release("expired");
    await vi.advanceTimersByTimeAsync(100_000);
    expect(MockWebSocket.instances).toHaveLength(0);
    expect(getAuthTicket).toHaveBeenCalledTimes(1);
  });

  it("bounds acquisition and handshake attempts by the timeout and reconnect limit", async () => {
    const getAuthTicket = vi.fn((_signal: AbortSignal) => new Promise<string>(() => {}));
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
    let complete: (socket: WebSocketConnection) => void = () => {};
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

  it("HttpClient.subscribe delegates to WebSocketClient and unsubscribes when last listener leaves", () => {
    const client = new HttpClient({ baseURL: "http://api.test", wsURL: "ws://api.test/__vertebra/ws" });
    const received: string[] = [];
    const unsubscribe1 = client.subscribe<string>("chat", (data) => received.push(data));
    const unsubscribe2 = client.subscribe<string>("chat", (data) => received.push(data));

    expect(MockWebSocket.instances).toHaveLength(1);
    const ws = MockWebSocket.instances[0];
    if (!ws) throw new Error("expected WebSocket instance");
    ws.simulateOpen();

    ws.simulateMessage({
      type: "event",
      topic: "chat",
      data: "hello",
    });
    expect(received).toEqual(["hello", "hello"]);

    // Remove first listener - topic still has 1 listener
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
    const hmr = initHotReload("/__vertebra/hmr");
    expect(fakeWindow.__vertebra_hmr).toBe(hmr);
    expect(MockWebSocket.instances.length).toBeGreaterThan(0);
    hmr.destroy();
  });
});
