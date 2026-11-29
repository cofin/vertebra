import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { HttpClient } from "../src/client/client";
import {
  fnv1aFieldId,
  fnv1aStateId,
  HybridLogicalClock,
  LiveStateClient,
  type StateDeltaMessage,
  StateOpcode,
} from "../src/live/index";

class LiveSocket {
  static instances: LiveSocket[] = [];
  readonly sent: unknown[] = [];
  binaryType: BinaryType = "blob";
  readyState = 0;
  protocol = "";
  onopen: ((event: Event) => void) | null = null;
  onclose: ((event: CloseEvent) => void) | null = null;
  onmessage: ((event: MessageEvent) => void) | null = null;
  onerror: ((event: Event) => void) | null = null;

  constructor(
    readonly url: string,
    readonly protocols?: string[],
  ) {
    LiveSocket.instances.push(this);
  }

  open(): void {
    this.readyState = 1;
    this.protocol = "vertebra.livestate.v1";
    this.onopen?.(new Event("open"));
  }

  close(code = 1000): void {
    this.readyState = 3;
    this.onclose?.({ code } as CloseEvent);
  }

  send(value: unknown): void {
    this.sent.push(value);
  }

  receive(value: ArrayBuffer): void {
    this.onmessage?.(new MessageEvent("message", { data: value }));
  }
}

describe("LiveStateClient and HLC synchronization", () => {
  it("computes FNV-1a state and field IDs matching Rust core", () => {
    expect(fnv1aStateId("GameState")).toBe(0x374157f8ddd4c9a8n);
    expect(fnv1aFieldId("score")).toBe(0xd22f9095);
  });

  it("queues optimistic updates while offline and flushes on reconnect", () => {
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient(
      "GameState",
      { score: 0, title: "lobby" },
      {
        connected: false,
        onSend: (delta) => sent.push(delta),
      },
    );

    const delta = client.mutate("score", 42, 1000n);
    expect(client.getSnapshot().score).toBe(42);
    expect(client.pendingOfflineCount).toBe(1);
    expect(sent).toHaveLength(0);

    const staleRejected = client.applyServerDelta({
      opcode: StateOpcode.FieldSet,
      stateId: client.stateId,
      fieldId: fnv1aFieldId("score"),
      timestampNs: (delta.timestampNs ?? 1n) - 1n,
      value: 10,
    });
    expect(staleRejected).toBe(false);
    expect(client.getSnapshot().score).toBe(42);

    const flushed = client.setConnected(true);
    expect(flushed).toHaveLength(1);
    expect(sent).toHaveLength(1);
    expect(client.pendingOfflineCount).toBe(0);
  });

  it("maintains monotonic HLC timestamps across ticks", () => {
    const hlc = new HybridLogicalClock(5000n, 0);
    const t1 = hlc.tick(5000n);
    const t2 = hlc.tick(5000n);
    expect(t2 > t1).toBe(true);
  });

  it("deletes a field when applying StateOpcode.FieldDelete", () => {
    const client = new LiveStateClient("GameState", { score: 10, title: "level1" });
    expect(client.getSnapshot().title).toBe("level1");

    const success = client.applyServerDelta({
      opcode: StateOpcode.FieldDelete,
      stateId: client.stateId,
      fieldId: fnv1aFieldId("title"),
      timestampNs: 2000n,
    });
    expect(success).toBe(true);
    expect("title" in client.getSnapshot()).toBe(false);
  });

  it("produces state and field IDs matching expected hex representation", () => {
    expect(fnv1aStateId("GameState").toString(16)).toBe("374157f8ddd4c9a8");
    expect(fnv1aFieldId("score").toString(16)).toBe("d22f9095");
  });
});

describe("LiveState ticket transport", () => {
  beforeEach(() => {
    LiveSocket.instances = [];
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", LiveSocket);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("rotates the bearer through HttpClient and reconnects with fresh binary LiveState tickets", async () => {
    const live = new LiveStateClient("GameState", { score: 0, retired: "deleted while offline" });
    const decode = vi.fn(() => ({
      opcode: StateOpcode.SyncResponse,
      stateId: live.stateId,
      value: { score: 9 },
    }));
    const encode = vi.fn((delta: StateDeltaMessage) => Uint8Array.of(delta.opcode));
    let token = "initial-secret";
    const onUnauthorized = vi.fn(async () => {
      token = "rotated-secret";
      return true;
    });
    const fetch = vi
      .fn()
      .mockResolvedValueOnce(Response.json({ ticket: "first" }))
      .mockResolvedValueOnce(Response.json({}, { status: 401 }))
      .mockResolvedValueOnce(Response.json({ ticket: "second" }));
    vi.stubGlobal("fetch", fetch);
    const client = new HttpClient({
      baseURL: "https://api.example.com",
      getAccessToken: () => token,
      onUnauthorized,
    });
    const dispose = live.connectTransport({
      url: "wss://api.example.com/live/game",
      topic: "game",
      codec: { encode, decode },
      ticket: { client, path: "/live/ticket" },
      baseDelayMs: 10,
    });
    live.mutate("score", 2);
    expect(live.pendingOfflineCount).toBe(1);
    await vi.advanceTimersByTimeAsync(0);
    const first = LiveSocket.instances[0];
    if (!first) throw new Error("expected first LiveState socket");
    expect(first.protocols).toEqual(["vertebra.livestate.v1", "vertebra.ticket.first"]);
    first.open();
    expect(first.binaryType).toBe("arraybuffer");
    expect(first.sent).toEqual([Uint8Array.of(StateOpcode.SyncRequest), Uint8Array.of(StateOpcode.FieldSet)]);
    first.receive(new ArrayBuffer(1));
    expect(live.getSnapshot()).toEqual({ score: 9 });
    first.close(4001);
    await vi.advanceTimersByTimeAsync(50);
    const second = LiveSocket.instances[1];
    if (!second) throw new Error("expected second LiveState socket");
    expect(second.protocols).toEqual(["vertebra.livestate.v1", "vertebra.ticket.second"]);
    expect(second.url).toBe("wss://api.example.com/live/game");
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
    expect(fetch).toHaveBeenCalledTimes(3);
    expect(fetch.mock.calls.map(([, init]) => new Headers(init.headers).get("Authorization"))).toEqual([
      "Bearer initial-secret",
      "Bearer initial-secret",
      "Bearer rotated-secret",
    ]);
    for (const [url, init] of fetch.mock.calls) {
      expect(url).toBe("https://api.example.com/live/ticket");
      expect(init.method).toBe("POST");
      expect(init.credentials).toBe("omit");
      expect(init.redirect).toBe("manual");
      expect(JSON.parse(init.body)).toEqual({ topic: "game" });
    }
    dispose();
    expect(second.readyState).toBe(3);
    expect(second.onmessage).toBeNull();
  });

  it("does not retry prohibited ticket issuance or open a socket with a malformed ticket", async () => {
    const client = new HttpClient({ baseURL: "https://api.example.com", getAccessToken: () => "token" });
    const live = new LiveStateClient("GameState", { score: 0 });
    const codec = { encode: () => new ArrayBuffer(0), decode: () => null };
    const ticket = { client, path: "/live/ticket" };
    const options = { url: "wss://api.example.com/live/game", topic: "game", codec, ticket };
    expect(() => live.connectTransport({ ...options, url: "wss://other.example.com/live/game" })).toThrow();
    const fetch = vi.fn().mockResolvedValueOnce(Response.json({}, { status: 403 }));
    vi.stubGlobal("fetch", fetch);
    const dispose = live.connectTransport(options);
    await vi.advanceTimersByTimeAsync(100_000);
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(LiveSocket.instances).toHaveLength(0);
    dispose();
    fetch.mockResolvedValueOnce(Response.json({ ticket: "malformed.ticket" }));
    const disposeMalicious = live.connectTransport(options);
    await vi.advanceTimersByTimeAsync(100_000);
    expect(fetch).toHaveBeenCalledTimes(2);
    expect(LiveSocket.instances).toHaveLength(0);
    disposeMalicious();
  });

  it("does not open or replay a pending ticket request after logout during token refresh", async () => {
    let finishRefresh: (refreshed: boolean) => void = () => {};
    let token: string | null = "expired-token";
    const onUnauthorized = vi.fn(
      () =>
        new Promise<boolean>((resolve) => {
          finishRefresh = resolve;
        }),
    );
    const fetch = vi.fn().mockResolvedValueOnce(Response.json({}, { status: 401 }));
    vi.stubGlobal("fetch", fetch);
    const client = new HttpClient({ baseURL: "https://api.example.com", getAccessToken: () => token, onUnauthorized });
    const live = new LiveStateClient("GameState", { score: 0 });
    const dispose = live.connectTransport({
      url: "wss://api.example.com/live/game",
      topic: "game",
      codec: { encode: () => new ArrayBuffer(0), decode: () => null },
      ticket: { client, path: "/live/ticket" },
    });
    await vi.advanceTimersByTimeAsync(0);
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
    const signal = fetch.mock.calls[0]?.[1].signal;
    expect(signal?.aborted).toBe(false);
    token = null;
    dispose();
    expect(signal?.aborted).toBe(true);
    finishRefresh(true);
    await vi.advanceTimersByTimeAsync(100_000);
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(LiveSocket.instances).toHaveLength(0);
  });

  it("does not follow a ticket redirect or replay a POST without refresh permission", async () => {
    const token = vi.fn().mockReturnValue("token");
    const onUnauthorized = vi.fn().mockResolvedValue(true);
    const client = new HttpClient({ baseURL: "https://api.example.com", getAccessToken: token, onUnauthorized });
    const options = {
      url: "wss://api.example.com/live/game",
      topic: "game",
      codec: { encode: () => new ArrayBuffer(0), decode: () => null },
      ticket: { client, path: "/live/ticket", retryUnauthorized: false },
    };
    const live = new LiveStateClient("GameState", { score: 0 });
    const fetch = vi
      .fn()
      .mockResolvedValueOnce(Response.redirect("https://other.example.com/live/ticket", 307))
      .mockResolvedValueOnce(Response.json({}, { status: 401 }));
    vi.stubGlobal("fetch", fetch);
    expect(() =>
      live.connectTransport({ ...options, ticket: { client, path: "//other.example.com/ticket" } }),
    ).toThrow();
    const disposeRedirected = live.connectTransport(options);
    await vi.advanceTimersByTimeAsync(100_000);
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(fetch.mock.calls[0]?.[1].redirect).toBe("manual");
    disposeRedirected();
    const disposeUnauthorized = live.connectTransport(options);
    await vi.advanceTimersByTimeAsync(100_000);
    expect(fetch).toHaveBeenCalledTimes(2);
    expect(onUnauthorized).not.toHaveBeenCalled();
    expect(LiveSocket.instances).toHaveLength(0);
    disposeUnauthorized();
  });
});
