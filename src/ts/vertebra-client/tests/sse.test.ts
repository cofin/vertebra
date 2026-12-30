import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { SseClient } from "../src/sse";

class FakeEventSource {
  static instances: FakeEventSource[] = [];
  readyState = 0;
  onopen: ((ev: Event) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  private readonly listeners = new Map<string, Set<EventListener>>();

  constructor(
    public readonly url: string,
    public readonly init?: EventSourceInit,
  ) {
    FakeEventSource.instances.push(this);
  }

  addEventListener(type: string, listener: EventListener): void {
    let set = this.listeners.get(type);
    if (!set) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(listener);
  }

  removeEventListener(type: string, listener: EventListener): void {
    this.listeners.get(type)?.delete(listener);
  }

  close(): void {
    this.readyState = 2;
  }

  emitOpen(): void {
    this.readyState = 1;
    this.onopen?.(new Event("open"));
  }

  emitError(): void {
    this.onerror?.(new Event("error"));
  }

  emitMessage(type: string, data: string, lastEventId = ""): void {
    const event = new MessageEvent(type, { data, lastEventId });
    for (const listener of this.listeners.get(type) ?? []) {
      listener(event);
    }
  }
}

describe("SseClient pause, resume, abort, and event identity", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    FakeEventSource.instances = [];
    vi.stubGlobal("EventSource", FakeEventSource);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("supports pause(), resume via connect(), resetReconnect(), and AbortSignal", async () => {
    const exhausted = vi.fn();
    const client = new SseClient("/events", {
      baseDelayMs: 100,
      maxReconnectAttempts: 1,
      onReconnectExhausted: exhausted,
    });
    const received: unknown[] = [];
    client.on("message", (data) => received.push(data));

    client.connect();
    const first = FakeEventSource.instances[0];
    if (!first) throw new Error("expected EventSource");
    first.emitOpen();
    first.emitMessage("message", JSON.stringify({ n: 1 }), "evt-1");
    expect(client.getLastEventId()).toBe("evt-1");

    first.emitError();
    client.pause();
    await vi.advanceTimersByTimeAsync(10_000);
    expect(FakeEventSource.instances).toHaveLength(1);

    client.connect();
    const second = FakeEventSource.instances[1];
    if (!second) throw new Error("expected resumed EventSource");
    expect(second.url).toBe("/events?lastEventId=evt-1");
    second.emitOpen();
    second.emitMessage("message", JSON.stringify({ n: 2 }), "");
    expect(client.getLastEventId()).toBeNull();
    second.emitMessage("message", JSON.stringify({ n: 3 }), "evt-2");
    expect(client.getLastEventId()).toBe("evt-2");
    second.emitMessage("message", JSON.stringify({ n: 4 }), "");
    expect(client.getLastEventId()).toBeNull();

    second.emitError();
    expect(exhausted).toHaveBeenCalledTimes(1);
    client.resetReconnect();
    client.connect();
    expect(FakeEventSource.instances).toHaveLength(3);
    client.close();

    const preAborted = new AbortController();
    preAborted.abort();
    const abortedClient = new SseClient("/events", { signal: preAborted.signal });
    abortedClient.connect();
    expect(FakeEventSource.instances).toHaveLength(3);

    const activeAbort = new AbortController();
    const liveClient = new SseClient("/events", { signal: activeAbort.signal });
    liveClient.connect();
    expect(FakeEventSource.instances).toHaveLength(4);
    activeAbort.abort();
    liveClient.connect();
    expect(FakeEventSource.instances).toHaveLength(4);
  });

  it("delivers distinct messages sharing an inherited lastEventId, deduplicates explicit idempotencyKey, and respects parseJson: false", () => {
    const rawReceived: unknown[] = [];
    const rawClient = new SseClient("/raw", { parseJson: false });
    rawClient.on("message", (data) => rawReceived.push(data));
    rawClient.connect();
    const rawEs = FakeEventSource.instances[0];
    if (!rawEs) throw new Error("expected EventSource");
    rawEs.emitOpen();
    rawEs.emitMessage("message", '{"a":1}', "id-1");
    expect(rawReceived).toEqual(['{"a":1}']);
    rawClient.close();

    const jsonReceived: unknown[] = [];
    const jsonClient = new SseClient("/json");
    jsonClient.on("message", (data) => jsonReceived.push(data));
    jsonClient.connect();
    const jsonEs = FakeEventSource.instances[1];
    if (!jsonEs) throw new Error("expected EventSource");
    jsonEs.emitOpen();
    jsonEs.emitMessage("message", JSON.stringify({ seq: 1 }), "same-id");
    jsonEs.emitMessage("message", JSON.stringify({ seq: 2 }), "same-id");
    jsonEs.emitMessage("message", JSON.stringify({ seq: 3, idempotencyKey: "k1" }), "same-id");
    jsonEs.emitMessage("message", JSON.stringify({ seq: 4, idempotencyKey: "k1" }), "same-id");
    expect(jsonReceived).toEqual([{ seq: 1 }, { seq: 2 }, { seq: 3, idempotencyKey: "k1" }]);
    jsonClient.close();
  });

  it("clears initialLastEventId when an event arrives with an empty id", () => {
    const client = new SseClient("/events", { initialLastEventId: "init-99" });
    client.on("message", () => undefined);
    client.connect();
    const es = FakeEventSource.instances[0];
    if (!es) throw new Error("expected EventSource");
    expect(es.url).toBe("/events?lastEventId=init-99");
    expect(client.getLastEventId()).toBe("init-99");
    es.emitOpen();
    es.emitMessage("message", JSON.stringify({ ok: true }), "");
    expect(client.getLastEventId()).toBeNull();
    client.close();
  });

  it("permanently closes on close() so subsequent connect() and on() are no-ops", () => {
    const client = new SseClient("/events");
    const received: unknown[] = [];
    client.on("message", (data) => received.push(data));
    client.connect();
    expect(FakeEventSource.instances).toHaveLength(1);
    client.close();
    const lateUnsub = client.on("message", (data) => received.push(data));
    expect(() => lateUnsub()).not.toThrow();
    client.connect();
    expect(FakeEventSource.instances).toHaveLength(1);
    FakeEventSource.instances[0]?.emitMessage("message", JSON.stringify({ n: 1 }), "id-1");
    expect(received).toEqual([]);
  });
});
