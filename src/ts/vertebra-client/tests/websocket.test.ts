import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { type PubSubWireFrame, WebSocketClient } from "../src/websocket";

class FakeWebSocket {
  static instances: FakeWebSocket[] = [];
  readyState = 0;
  protocol = "";
  binaryType: BinaryType = "blob";
  onopen: ((ev: Event) => void) | null = null;
  onclose: ((ev: CloseEvent) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  onmessage: ((ev: MessageEvent) => void) | null = null;
  sent: Array<string | ArrayBuffer | ArrayBufferView> = [];

  constructor(
    public readonly url: string,
    public readonly protocols?: string | string[],
  ) {
    FakeWebSocket.instances.push(this);
  }

  send(data: string | ArrayBuffer | ArrayBufferView): void {
    this.sent.push(data);
  }

  close(code = 1000, reason = ""): void {
    this.readyState = 3;
    this.onclose?.({ code, reason } as CloseEvent);
  }

  open(): void {
    this.readyState = 1;
    this.onopen?.(new Event("open"));
  }

  receive(frame: unknown): void {
    this.onmessage?.({ data: typeof frame === "string" ? frame : JSON.stringify(frame) } as MessageEvent);
  }
}

describe("WebSocketClient connect deadlines, control frames, and borrow mode", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    FakeWebSocket.instances = [];
    vi.stubGlobal("WebSocket", FakeWebSocket);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("applies the 30s connect deadline to browser sockets and dispatches ack/error frames before idempotency deduplication", async () => {
    const acks: PubSubWireFrame[] = [];
    const errors: unknown[] = [];
    const events: unknown[] = [];

    const client = new WebSocketClient("wss://api.test/ws", {
      baseDelayMs: 100,
      onAck: (frame) => acks.push(frame),
      onError: (err) => errors.push(err),
    });

    client.subscribe("room", (data) => events.push(data));
    expect(FakeWebSocket.instances).toHaveLength(1);

    await vi.advanceTimersByTimeAsync(30_000);
    expect(FakeWebSocket.instances[0]?.readyState).toBe(3);

    await vi.advanceTimersByTimeAsync(200);
    expect(FakeWebSocket.instances).toHaveLength(2);
    const second = FakeWebSocket.instances[1];
    if (!second) throw new Error("expected second WebSocket");
    second.open();

    second.receive({ type: "ack", topic: "room", idempotencyKey: "dup-key", eventId: "999" });
    second.receive({ type: "error", topic: "room", idempotencyKey: "dup-key", data: { code: "E_DENIED" } });
    second.receive({ type: "event", topic: "room", idempotencyKey: "dup-key", eventId: "1", data: { ok: true } });
    second.receive({ type: "event", topic: "room", idempotencyKey: "dup-key", eventId: "2", data: { ok: false } });

    expect(acks).toHaveLength(1);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(Error);
    expect((errors[0] as Error).cause).toEqual({
      type: "error",
      topic: "room",
      idempotencyKey: "dup-key",
      data: { code: "E_DENIED" },
    });
    expect(events).toEqual([{ ok: true }]);
    expect(client.getLastEventId("room")).toBe("1");
    client.close();
  });

  it("supports non-closing borrow mode via autoConnect: false and autoClose: false", () => {
    const client = new WebSocketClient("wss://api.test/ws");
    const unsub = client.subscribe("room", () => undefined, { autoConnect: false, autoClose: false });
    expect(FakeWebSocket.instances).toHaveLength(0);

    client.connect();
    const socket = FakeWebSocket.instances[0];
    if (!socket) throw new Error("expected WebSocket");
    socket.open();
    expect(client.isConnected()).toBe(true);

    unsub();
    expect(client.isConnected()).toBe(true);
    expect(socket.readyState).toBe(1);
    client.close();
  });

  it("surfaces invalid negotiated ticket subprotocol errors via onError", async () => {
    const errors: unknown[] = [];
    const client = new WebSocketClient("wss://api.test/ws", {
      getAuthTicket: () => "wsct.valid_id_12345678901234.secret_value_123456789012345678901234567890",
      onError: (err) => errors.push(err),
    });
    client.connect();
    await Promise.resolve();
    await Promise.resolve();
    const socket = FakeWebSocket.instances[0];
    if (!socket) throw new Error("expected WebSocket");
    expect(socket.protocols).toEqual([
      "vertebra.livestate.v1",
      "wsct.valid_id_12345678901234.secret_value_123456789012345678901234567890",
    ]);
    socket.protocol = "wsct.valid_id_12345678901234.secret_value_123456789012345678901234567890";
    socket.open();
    expect(errors).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(Error);
    expect((errors[0] as Error).message).toContain("Invalid WebSocket negotiated subprotocol");
    expect(client.isConnected()).toBe(false);
    client.close();
  });
});
