import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { HttpClient } from "../src/client/client";
import { ClientError, TimeoutError } from "../src/client/errors";
import {
  fnv1aFieldId,
  fnv1aStateId,
  HybridLogicalClock,
  LiveStateClient,
  type LiveStateTransportOptions,
  OfflineDeltaQueue,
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

  open(protocol = "vertebra.livestate.v1"): void {
    this.readyState = 1;
    this.protocol = protocol;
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

  it("keeps one queued delta per field across repeated offline writes", () => {
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient("GameState", { score: 0 }, { connected: false, onSend: (d) => sent.push(d) });

    for (let n = 1; n <= 1000; n++) client.mutate("score", n);
    expect(client.pendingOfflineCount).toBe(1);

    client.setConnected(true);
    expect(sent).toHaveLength(1);
    expect(sent[0]?.value).toBe(1000);
    expect(client.pendingOfflineCount).toBe(0);
  });

  it("evicts the oldest field when the offline queue reaches maxOfflineDeltas", () => {
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient(
      "GameState",
      { a: 0, b: 0, c: 0 },
      { connected: false, maxOfflineDeltas: 2, onSend: (d) => sent.push(d) },
    );

    client.mutate("a", 1);
    client.mutate("b", 2);
    client.mutate("c", 3);
    expect(client.pendingOfflineCount).toBe(2);

    client.setConnected(true);
    expect(sent.map((d) => d.fieldId)).toEqual([fnv1aFieldId("b"), fnv1aFieldId("c")]);
  });

  it("evicts the first 44 of 300 fields at the default offline capacity", () => {
    const queue = new OfflineDeltaQueue();
    for (let fieldId = 0; fieldId < 300; fieldId++) {
      queue.enqueue({ opcode: StateOpcode.FieldSet, stateId: 1n, fieldId, timestampNs: BigInt(fieldId + 1) });
    }
    expect(queue.size).toBe(256);
    const drained = queue.drain();
    expect(drained[0]?.fieldId).toBe(44);
    expect(drained.at(-1)?.fieldId).toBe(299);
    expect(queue.size).toBe(0);
  });

  it.each([0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY])(
    "rejects an offline queue capacity of %s",
    (maxEntries) => {
      expect(() => new OfflineDeltaQueue(maxEntries)).toThrow(TypeError);
      expect(() => new LiveStateClient("GameState", { score: 0 }, { maxOfflineDeltas: maxEntries })).toThrow(TypeError);
    },
  );

  it("keeps every queued action delta that has no field id, in order", () => {
    const queue = new OfflineDeltaQueue();
    queue.enqueue({ opcode: StateOpcode.ActionCall, stateId: 1n, callId: 1n, value: "first" });
    queue.enqueue({ opcode: StateOpcode.ActionCall, stateId: 1n, callId: 2n, value: "second" });
    expect(queue.size).toBe(2);
    expect(queue.drain().map((d) => d.value)).toEqual(["first", "second"]);
  });

  it.each([
    { name: "keeps the newer delta when an older one arrives later", first: 20n, second: 10n, kept: "first" },
    { name: "lets the new delta win a timestamp tie", first: 10n, second: 10n, kept: "second" },
    { name: "replaces an older delta with a newer one", first: 10n, second: 20n, kept: "second" },
  ])("$name", ({ first, second, kept }) => {
    const queue = new OfflineDeltaQueue();
    queue.enqueue({ opcode: StateOpcode.FieldSet, stateId: 1n, fieldId: 7, timestampNs: first, value: "first" });
    queue.enqueue({ opcode: StateOpcode.FieldSet, stateId: 1n, fieldId: 8, timestampNs: 1n, value: "other" });
    queue.enqueue({ opcode: StateOpcode.FieldSet, stateId: 1n, fieldId: 7, timestampNs: second, value: "second" });
    expect(queue.drain().map((d) => d.value)).toEqual([kept, "other"]);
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

  it("accepts the server echo of a local write without copying state or notifying", () => {
    const client = new LiveStateClient("GameState", { score: 0, title: "lobby" });
    const listener = vi.fn();
    client.subscribe(listener);

    const delta = client.mutate("score", 5);
    const afterWrite = client.getSnapshot();
    expect(client.applyServerDelta(delta)).toBe(true);

    expect(listener).toHaveBeenCalledTimes(1);
    expect(client.getSnapshot()).toBe(afterWrite);
  });

  it("sends a repeated local write of the same value without notifying", () => {
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient("GameState", { score: 5 }, { onSend: (d) => sent.push(d) });
    const listener = vi.fn();
    client.subscribe(listener);
    const before = client.getSnapshot();

    const first = client.mutate("score", 5, 1000n);
    const second = client.mutate("score", 5, 1000n);

    expect(sent).toEqual([first, second]);
    expect((second.timestampNs ?? 0n) > (first.timestampNs ?? 0n)).toBe(true);
    expect(listener).not.toHaveBeenCalled();
    expect(client.getSnapshot()).toBe(before);
  });

  it.each([
    {
      name: "a FieldSet carrying the current value",
      delta: { opcode: StateOpcode.FieldSet, fieldId: fnv1aFieldId("score"), timestampNs: 2000n, value: 10 },
    },
    {
      name: "an ObjectReplace carrying the current value",
      delta: { opcode: StateOpcode.ObjectReplace, fieldId: fnv1aFieldId("score"), timestampNs: 2000n, value: 10 },
    },
    {
      name: "a FieldDelete for an absent key",
      delta: { opcode: StateOpcode.FieldDelete, fieldId: fnv1aFieldId("title"), timestampNs: 2000n },
    },
  ])("accepts $name without copying state or notifying", ({ delta }) => {
    const client = new LiveStateClient<{ score: number; title?: string }>("GameState", { score: 10, title: "x" });
    client.applyServerDelta({
      opcode: StateOpcode.FieldDelete,
      stateId: client.stateId,
      fieldId: fnv1aFieldId("title"),
      timestampNs: 1000n,
    });
    const listener = vi.fn();
    client.subscribe(listener);
    const before = client.getSnapshot();

    expect(client.applyServerDelta({ ...delta, stateId: client.stateId })).toBe(true);

    expect(listener).not.toHaveBeenCalled();
    expect(client.getSnapshot()).toBe(before);
  });

  it("batchMutate updates 3 fields with one notification and monotonic FieldSet deltas", () => {
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient(
      "GameState",
      { score: 0, lives: 3, title: "lobby" },
      { onSend: (delta) => sent.push(delta) },
    );
    const listener = vi.fn();
    client.subscribe(listener);

    const deltas = client.batchMutate({ score: 15, lives: 2, title: "arena" }, 5000n);

    expect(deltas).toHaveLength(3);
    expect(sent).toEqual(deltas);
    expect(deltas.every((d) => d.opcode === StateOpcode.FieldSet && d.stateId === client.stateId)).toBe(true);
    const [d0, d1, d2] = deltas;
    expect((d1?.timestampNs ?? 0n) > (d0?.timestampNs ?? 0n)).toBe(true);
    expect((d2?.timestampNs ?? 0n) > (d1?.timestampNs ?? 0n)).toBe(true);
    expect(client.getSnapshot()).toEqual({ score: 15, lives: 2, title: "arena" });
    expect(listener).toHaveBeenCalledTimes(1);
    expect(listener).toHaveBeenLastCalledWith(client.getSnapshot());
  });

  it("batchMutate queues all 3 deltas while offline and avoids cloning on empty or no-op updates", () => {
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient(
      "GameState",
      { score: 10, lives: 3, title: "lobby" },
      { connected: false, onSend: (delta) => sent.push(delta) },
    );
    const listener = vi.fn();
    client.subscribe(listener);
    const initial = client.getSnapshot();

    expect(client.batchMutate({})).toEqual([]);
    expect(client.getSnapshot()).toBe(initial);
    expect(listener).not.toHaveBeenCalled();

    const noOpDeltas = client.batchMutate({ score: 10, title: "lobby" }, 1000n);
    expect(noOpDeltas).toHaveLength(2);
    expect(client.getSnapshot()).toBe(initial);
    expect(listener).not.toHaveBeenCalled();
    expect(client.pendingOfflineCount).toBe(2);

    const offlineDeltas = client.batchMutate({ score: 20, lives: 4, title: "boss" }, 2000n);
    expect(offlineDeltas).toHaveLength(3);
    expect(client.pendingOfflineCount).toBe(3);
    expect(sent).toHaveLength(0);
    expect(listener).toHaveBeenCalledTimes(1);

    const flushed = client.setConnected(true);
    expect(flushed).toHaveLength(3);
    expect(sent).toHaveLength(3);
  });

  it("applyServerDeltas applies mixed frames including SyncResponse with one notification and exact counts", () => {
    const client = new LiveStateClient<{
      score: number;
      title?: string;
      level: number;
      synced?: boolean;
      extra?: string;
    }>("GameState", { score: 0, title: "lobby", level: 1 });
    const localScore = client.mutate("score", 50, 3000n);
    const listener = vi.fn();
    client.subscribe(listener);

    const accepted = client.applyServerDeltas([
      {
        opcode: StateOpcode.FieldSet,
        stateId: client.stateId,
        fieldId: fnv1aFieldId("score"),
        timestampNs: (localScore.timestampNs ?? 1n) - 1n,
        value: 1,
      },
      {
        opcode: StateOpcode.FieldSet,
        stateId: 999n,
        fieldId: fnv1aFieldId("level"),
        timestampNs: (localScore.timestampNs ?? 0n) + 10n,
        value: 99,
      },
      {
        opcode: StateOpcode.FieldSet,
        stateId: client.stateId,
        fieldId: fnv1aFieldId("level"),
        timestampNs: (localScore.timestampNs ?? 0n) + 10n,
        value: 2,
      },
      {
        opcode: StateOpcode.FieldDelete,
        stateId: client.stateId,
        fieldId: fnv1aFieldId("title"),
        timestampNs: (localScore.timestampNs ?? 0n) + 11n,
      },
      {
        opcode: StateOpcode.SyncResponse,
        stateId: client.stateId,
        value: { synced: true },
      },
      {
        opcode: StateOpcode.BatchPatch,
        stateId: client.stateId,
        timestampNs: (localScore.timestampNs ?? 0n) + 12n,
        value: { score: 60, extra: "ok" },
      },
    ]);

    expect(accepted).toBe(4);
    expect(listener).toHaveBeenCalledTimes(1);
    expect(client.getSnapshot()).toEqual({ score: 60, level: 2, synced: true, extra: "ok" });
    expect("title" in client.getSnapshot()).toBe(false);
    expect(listener).toHaveBeenLastCalledWith(client.getSnapshot());
  });

  it("applyServerDeltas notifies once when a pending draft flushes before a no-op SyncResponse and skips no-op batches", () => {
    const client = new LiveStateClient("GameState", { score: 10, title: "lobby" });
    const listener = vi.fn();
    client.subscribe(listener);
    const initial = client.getSnapshot();

    expect(client.applyServerDeltas([])).toBe(0);
    expect(
      client.applyServerDeltas([
        {
          opcode: StateOpcode.FieldSet,
          stateId: client.stateId,
          fieldId: fnv1aFieldId("score"),
          timestampNs: 1000n,
          value: 10,
        },
      ]),
    ).toBe(1);
    expect(client.getSnapshot()).toBe(initial);
    expect(listener).not.toHaveBeenCalled();

    const accepted = client.applyServerDeltas([
      {
        opcode: StateOpcode.FieldSet,
        stateId: client.stateId,
        fieldId: fnv1aFieldId("score"),
        timestampNs: 2000n,
        value: 25,
      },
      {
        opcode: StateOpcode.SyncResponse,
        stateId: client.stateId,
        value: { title: "lobby" },
      },
    ]);
    expect(accepted).toBe(2);
    expect(client.getSnapshot()).toEqual({ score: 25, title: "lobby" });
    expect(listener).toHaveBeenCalledTimes(1);
  });

  it("applies a 50-field BatchPatch with one notification, adding unknown fields", () => {
    const client = new LiveStateClient<Record<string, number>>("GameState", { f0: -1 });
    const listener = vi.fn();
    client.subscribe(listener);
    const value = Object.fromEntries(Array.from({ length: 50 }, (_, i) => [`f${i}`, i]));

    const accepted = client.applyServerDelta({
      opcode: StateOpcode.BatchPatch,
      stateId: client.stateId,
      timestampNs: 2000n,
      value,
    });

    expect(accepted).toBe(true);
    expect(listener).toHaveBeenCalledTimes(1);
    expect(client.getSnapshot()).toEqual(value);
    expect(listener).toHaveBeenLastCalledWith(client.getSnapshot());
  });

  it("keeps fields written locally after a BatchPatch timestamp and applies the rest", () => {
    const client = new LiveStateClient("GameState", { score: 0, lives: 3, title: "lobby", level: 1 });
    const scoreDelta = client.mutate("score", 9, 2000n);
    client.mutate("lives", 2, 2000n);
    const listener = vi.fn();
    client.subscribe(listener);

    const accepted = client.applyServerDelta({
      opcode: StateOpcode.BatchPatch,
      stateId: client.stateId,
      timestampNs: (scoreDelta.timestampNs ?? 1n) - 1n,
      value: { score: 1, lives: 1, title: "arena", level: 2 },
    });

    expect(accepted).toBe(true);
    expect(client.getSnapshot()).toEqual({ score: 9, lives: 2, title: "arena", level: 2 });
    expect(listener).toHaveBeenCalledTimes(1);
  });

  it("returns false without notifying when a BatchPatch loses on every field", () => {
    const client = new LiveStateClient("GameState", { score: 0, title: "lobby" });
    const scoreDelta = client.mutate("score", 9, 2000n);
    client.mutate("title", "arena", 2000n);
    const listener = vi.fn();
    client.subscribe(listener);
    const before = client.getSnapshot();

    const accepted = client.applyServerDelta({
      opcode: StateOpcode.BatchPatch,
      stateId: client.stateId,
      timestampNs: (scoreDelta.timestampNs ?? 1n) - 1n,
      value: { score: 1, title: "stale" },
    });

    expect(accepted).toBe(false);
    expect(listener).not.toHaveBeenCalled();
    expect(client.getSnapshot()).toBe(before);
  });

  it.each([
    { name: "an array value", patch: { timestampNs: 2000n, value: [1, 2] } },
    { name: "a null value", patch: { timestampNs: 2000n, value: null } },
    { name: "a missing value", patch: { timestampNs: 2000n } },
    { name: "a scalar value", patch: { timestampNs: 2000n, value: "score" } },
    { name: "a missing timestamp", patch: { value: { score: 1 } } },
    { name: "another stateId", patch: { stateId: 1n, timestampNs: 2000n, value: { score: 1 } } },
  ])("rejects a BatchPatch with $name and leaves state untouched", ({ patch }) => {
    const client = new LiveStateClient("GameState", { score: 0 });
    const listener = vi.fn();
    client.subscribe(listener);
    const before = client.getSnapshot();

    const accepted = client.applyServerDelta({ opcode: StateOpcode.BatchPatch, stateId: client.stateId, ...patch });

    expect(accepted).toBe(false);
    expect(listener).not.toHaveBeenCalled();
    expect(client.getSnapshot()).toBe(before);
  });

  it("notifies for a SyncResponse only when it changes state", () => {
    const client = new LiveStateClient<Record<string, unknown>>("GameState", { score: 0, title: "lobby" });
    const listener = vi.fn();
    client.subscribe(listener);
    const before = client.getSnapshot();
    const sync = (value: Record<string, unknown>) =>
      client.applyServerDelta({ opcode: StateOpcode.SyncResponse, stateId: client.stateId, value });

    expect(sync({ score: 0, title: "lobby" })).toBe(true);
    expect(sync({ title: "lobby" })).toBe(true);
    expect(listener).not.toHaveBeenCalled();
    expect(client.getSnapshot()).toBe(before);

    expect(sync({ score: 1 })).toBe(true);
    expect(sync({ extra: undefined })).toBe(true);
    expect(listener).toHaveBeenCalledTimes(2);
    expect(client.getSnapshot()).toEqual({ score: 1, title: "lobby", extra: undefined });
    expect(Object.keys(client.getSnapshot())).toEqual(["score", "title", "extra"]);
  });

  it("stamps 1000 writes to one key with the same field id", () => {
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient<Record<string, number>>("GameState", {}, { onSend: (d) => sent.push(d) });

    for (let n = 0; n < 1000; n++) client.mutate("unseeded", n);

    expect(sent).toHaveLength(1000);
    expect(new Set(sent.map((d) => d.fieldId))).toEqual(new Set([fnv1aFieldId("unseeded")]));
  });

  it("produces state and field IDs matching expected hex representation", () => {
    expect(fnv1aStateId("GameState").toString(16)).toBe("374157f8ddd4c9a8");
    expect(fnv1aFieldId("score").toString(16)).toBe("d22f9095");
  });

  it("rolls over wallMs and resets logical to 0 in HybridLogicalClock tick() and receive() past 0xffff", () => {
    const wall = 1_797_000_000_000n;
    const clock = new HybridLogicalClock(wall, 0xffff);
    const ticked = clock.tick(wall);
    expect(ticked).toBe(((wall + 1n) << 16n) | 0n);
    expect(clock.wallMs).toBe(wall + 1n);
    expect(clock.logical).toBe(0);

    const equalWall = new HybridLogicalClock(wall, 0xffff);
    const eqRecv = equalWall.receive((wall << 16n) | 0xffffn, wall);
    expect(eqRecv).toBe(((wall + 1n) << 16n) | 0n);

    const behindWall = new HybridLogicalClock(wall - 10n, 3);
    const remoteMax = ((wall + 5n) << 16n) | 0xffffn;
    const aheadRecv = behindWall.receive(remoteMax, wall - 10n);
    expect(aheadRecv).toBe(((wall + 6n) << 16n) | 0n);

    const aheadLocal = new HybridLogicalClock(wall + 5n, 0xffff);
    const localMaxRecv = aheadLocal.receive((wall << 16n) | 1n, wall);
    expect(localMaxRecv).toBe(((wall + 6n) << 16n) | 0n);
  });

  it("deleteField() deletes local state, emits FieldDelete, queues offline, and skips notify when absent", () => {
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient<{ score: number; title?: string }>(
      "GameState",
      { score: 10, title: "lobby" },
      { onSend: (d) => sent.push(d) },
    );
    const listener = vi.fn();
    client.subscribe(listener);

    const before = client.getSnapshot();
    const deleted = client.deleteField("title", 5000n);
    expect(deleted.opcode).toBe(StateOpcode.FieldDelete);
    expect(deleted.stateId).toBe(client.stateId);
    expect(deleted.fieldId).toBe(fnv1aFieldId("title"));
    expect(deleted.timestampNs).toBe((5000n << 16n) | 0n);
    expect(Object.hasOwn(client.getSnapshot(), "title")).toBe(false);
    expect(client.getSnapshot()).not.toBe(before);
    expect(listener).toHaveBeenCalledTimes(1);
    expect(sent).toEqual([deleted]);

    const afterDelete = client.getSnapshot();
    const absentDelta = client.deleteField("title", 5000n);
    expect(absentDelta.opcode).toBe(StateOpcode.FieldDelete);
    expect((absentDelta.timestampNs ?? 0n) > (deleted.timestampNs ?? 0n)).toBe(true);
    expect(client.getSnapshot()).toBe(afterDelete);
    expect(listener).toHaveBeenCalledTimes(1);

    client.setConnected(false);
    expect(client.isConnected()).toBe(false);
    client.mutate("score", 99, 6000n);
    const offlineDelete = client.deleteField("score", 6000n);
    expect(client.pendingOfflineCount).toBe(1);
    expect(Object.hasOwn(client.getSnapshot(), "score")).toBe(false);
    const flushed = client.setConnected(true);
    expect(client.isConnected()).toBe(true);
    expect(flushed).toEqual([offlineDelete]);
    expect(sent.at(-1)).toEqual(offlineDelete);
  });

  it("preserves per-field ObjectReplace and supports field-less whole-state ObjectReplace with LWW guards", () => {
    const client = new LiveStateClient<Record<string, unknown>>("GameState", { score: 10, title: "lobby" });
    const listener = vi.fn();
    client.subscribe(listener);

    const perFieldAccepted = client.applyServerDelta({
      opcode: StateOpcode.ObjectReplace,
      stateId: client.stateId,
      fieldId: fnv1aFieldId("score"),
      timestampNs: 100n,
      value: 25,
    });
    expect(perFieldAccepted).toBe(true);
    expect(client.getSnapshot()).toEqual({ score: 25, title: "lobby" });
    expect(listener).toHaveBeenCalledTimes(1);

    expect(
      client.applyServerDelta({
        opcode: StateOpcode.ObjectReplace,
        stateId: client.stateId,
        value: { score: 99 },
      }),
    ).toBe(false);
    expect(
      client.applyServerDelta({
        opcode: StateOpcode.ObjectReplace,
        stateId: client.stateId,
        timestampNs: 99n,
        value: { score: 99 },
      }),
    ).toBe(false);
    expect(
      client.applyServerDelta({
        opcode: StateOpcode.ObjectReplace,
        stateId: client.stateId,
        timestampNs: 200n,
        value: ["not-a-record"],
      }),
    ).toBe(false);
    expect(client.getSnapshot()).toEqual({ score: 25, title: "lobby" });

    const wholeAccepted = client.applyServerDelta({
      opcode: StateOpcode.ObjectReplace,
      stateId: client.stateId,
      timestampNs: 200n,
      value: { score: 50, level: 2 },
    });
    expect(wholeAccepted).toBe(true);
    expect(client.getSnapshot()).toEqual({ score: 50, level: 2 });
    expect(listener).toHaveBeenCalledTimes(2);

    const settled = client.getSnapshot();
    expect(
      client.applyServerDelta({
        opcode: StateOpcode.ObjectReplace,
        stateId: client.stateId,
        timestampNs: 200n,
        value: { score: 50, level: 2 },
      }),
    ).toBe(true);
    expect(client.getSnapshot()).toBe(settled);
    expect(listener).toHaveBeenCalledTimes(2);

    expect(
      client.applyServerDelta({
        opcode: StateOpcode.FieldSet,
        stateId: client.stateId,
        fieldId: fnv1aFieldId("title"),
        timestampNs: 150n,
        value: "stale",
      }),
    ).toBe(false);
    expect(client.getSnapshot()).toEqual({ score: 50, level: 2 });
  });

  it("callAction() sends monotonic ActionCall frames, resolves matching ActionResult, and handles offline queuing", async () => {
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient("GameState", { score: 0 }, { onSend: (d) => sent.push(d) });

    const p1 = client.callAction<{ ok: boolean }>("award", { points: 5 });
    const p2 = client.callAction<number>("award", { points: 10 });
    expect(sent).toHaveLength(2);
    expect(sent[0]).toEqual({
      opcode: StateOpcode.ActionCall,
      stateId: client.stateId,
      fieldId: fnv1aFieldId("award"),
      callId: 1n,
      value: { points: 5 },
    });
    expect(sent[1]?.callId).toBe(2n);

    expect(
      client.applyServerDelta({
        opcode: StateOpcode.ActionResult,
        stateId: client.stateId,
        callId: 999n,
        value: { ok: false },
      }),
    ).toBe(false);
    expect(
      client.applyServerDelta({
        opcode: StateOpcode.ActionResult,
        stateId: client.stateId,
        callId: 2n,
        value: 15,
      }),
    ).toBe(true);
    expect(
      client.applyServerDelta({
        opcode: StateOpcode.ActionResult,
        stateId: client.stateId,
        callId: 1n,
        value: { ok: true },
      }),
    ).toBe(true);

    await expect(p1).resolves.toEqual({ ok: true });
    await expect(p2).resolves.toBe(15);

    client.setConnected(false);
    const p3 = client.callAction<string>("award", { points: 1 });
    const p4 = client.callAction<string>("award", { points: 2 });
    expect(client.pendingOfflineCount).toBe(2);
    client.setConnected(true);
    expect(sent).toHaveLength(4);
    expect(sent[2]?.callId).toBe(3n);
    expect(sent[3]?.callId).toBe(4n);
    client.applyServerDeltas([
      { opcode: StateOpcode.ActionResult, stateId: client.stateId, callId: 3n, value: "three" },
      { opcode: StateOpcode.ActionResult, stateId: client.stateId, callId: 4n, value: "four" },
    ]);
    await expect(p3).resolves.toBe("three");
    await expect(p4).resolves.toBe("four");
  });

  it.each([
    { name: "string error payload", value: { error: "permission denied" }, expected: "permission denied" },
    { name: "nested error object payload", value: { error: { message: "bad args" } }, expected: "bad args" },
    { name: "ok=false payload", value: { ok: false, message: "rejected" }, expected: "rejected" },
    { name: "Error instance payload", value: new Error("boom"), expected: "boom" },
  ])("callAction() rejects on $name", async ({ value, expected }) => {
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient("GameState", { score: 0 }, { onSend: (d) => sent.push(d) });
    const pending = client.callAction("run");
    const callId = sent[0]?.callId;
    client.applyServerDelta({
      opcode: StateOpcode.ActionResult,
      stateId: client.stateId,
      callId,
      value,
    });
    await expect(pending).rejects.toThrow(expected);
    if (!(value instanceof Error)) {
      await expect(pending).rejects.toBeInstanceOf(ClientError);
    }
  });

  it("callAction() rejects on timeout and AbortSignal and cleans up pending state", async () => {
    vi.useFakeTimers();
    try {
      const sent: StateDeltaMessage[] = [];
      const client = new LiveStateClient("GameState", { score: 0 }, { onSend: (d) => sent.push(d) });

      const timedOut = client.callAction("slow", undefined, { timeoutMs: 50 });
      const timedOutAssertion = expect(timedOut).rejects.toBeInstanceOf(TimeoutError);
      await vi.advanceTimersByTimeAsync(50);
      await timedOutAssertion;
      expect(
        client.applyServerDelta({
          opcode: StateOpcode.ActionResult,
          stateId: client.stateId,
          callId: sent[0]?.callId,
          value: "late",
        }),
      ).toBe(false);

      const preAborted = new AbortController();
      preAborted.abort(new Error("already cancelled"));
      await expect(client.callAction("ignored", undefined, { signal: preAborted.signal })).rejects.toThrow(
        "already cancelled",
      );
      expect(sent).toHaveLength(1);

      const controller = new AbortController();
      const aborted = client.callAction("cancellable", undefined, {
        timeoutMs: 1000,
        signal: controller.signal,
      });
      const abortedAssertion = expect(aborted).rejects.toThrow("user cancelled");
      controller.abort(new Error("user cancelled"));
      await abortedAssertion;
      expect(vi.getTimerCount()).toBe(0);
      expect(
        client.applyServerDelta({
          opcode: StateOpcode.ActionResult,
          stateId: client.stateId,
          callId: sent[1]?.callId,
          value: "late",
        }),
      ).toBe(false);
    } finally {
      vi.useRealTimers();
    }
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
    const responses = [
      Response.json({ ticket: "first" }),
      Response.json({}, { status: 401 }),
      Response.json({ ticket: "second" }),
    ];
    const authorizations: (string | null)[] = [];
    const fetch = vi.fn(async (_url: string, init: RequestInit) => {
      authorizations.push(new Headers(init.headers).get("Authorization"));
      const response = responses.shift();
      if (!response) throw new Error("unexpected ticket request");
      return response;
    });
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
    expect(first.sent).toEqual([Uint8Array.of(StateOpcode.FieldSet), Uint8Array.of(StateOpcode.SyncRequest)]);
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
    expect(authorizations).toEqual(["Bearer initial-secret", "Bearer initial-secret", "Bearer rotated-secret"]);
    for (const [url, init] of fetch.mock.calls) {
      expect(url).toBe("https://api.example.com/live/ticket");
      expect(init.method).toBe("POST");
      expect(init.credentials).toBe("omit");
      expect(init.redirect).toBe("manual");
      expect(JSON.parse(String(init.body))).toEqual({ topic: "game" });
    }
    dispose();
    expect(second.readyState).toBe(3);
    expect(second.onmessage).toBeNull();
  });

  it.each([
    ["vertebra.livestate.v1", true],
    ["vertebra.ticket.first", false],
  ])("opens on server protocol %s only when it is the LiveState protocol", async (selected, accepted) => {
    const live = new LiveStateClient("GameState", { score: 0 });
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => Response.json({ ticket: "first" })),
    );
    const client = new HttpClient({ baseURL: "https://api.example.com", getAccessToken: () => "secret" });
    const dispose = live.connectTransport({
      url: "wss://api.example.com/live/game",
      topic: "game",
      codec: { encode: (delta: StateDeltaMessage) => Uint8Array.of(delta.opcode), decode: vi.fn() },
      ticket: { client, path: "/live/ticket" },
      baseDelayMs: 10,
    });
    await vi.advanceTimersByTimeAsync(0);
    const socket = LiveSocket.instances[0];
    if (!socket) throw new Error("expected a LiveState socket");
    expect(socket.protocols).toEqual(["vertebra.livestate.v1", "vertebra.ticket.first"]);
    socket.open(selected);
    expect(socket.sent).toEqual(accepted ? [Uint8Array.of(StateOpcode.SyncRequest)] : []);
    expect(socket.readyState).toBe(accepted ? 1 : 3);
    dispose();
  });

  it("replaces state from a transport snapshot and stays silent when the snapshot repeats", async () => {
    const live = new LiveStateClient<Record<string, unknown>>("GameState", { score: 0, retired: "gone" });
    let snapshot: Record<string, unknown> = { score: 9 };
    const dispose = live.connectTransport({
      url: "wss://api.example.com/live/game",
      topic: "game",
      codec: {
        encode: (delta) => Uint8Array.of(delta.opcode),
        decode: () => ({ opcode: StateOpcode.SyncResponse, stateId: live.stateId, value: snapshot }),
      },
    });
    await vi.advanceTimersByTimeAsync(0);
    const socket = LiveSocket.instances[0];
    if (!socket) throw new Error("expected LiveState socket");
    socket.open();
    const listener = vi.fn();
    live.subscribe(listener);

    socket.receive(new ArrayBuffer(1));
    expect(live.getSnapshot()).toEqual({ score: 9 });
    expect(listener).toHaveBeenCalledTimes(1);
    const replaced = live.getSnapshot();

    snapshot = { score: 9 };
    socket.receive(new ArrayBuffer(1));
    expect(listener).toHaveBeenCalledTimes(1);
    expect(live.getSnapshot()).toBe(replaced);

    snapshot = { level: 9 };
    socket.receive(new ArrayBuffer(1));
    expect(live.getSnapshot()).toEqual({ score: 9 });
    expect(listener).toHaveBeenCalledTimes(1);
    dispose();
  });

  async function openScoreRoom<TState extends Record<string, unknown>>(
    initialState: TState,
    beforeOpen?: (live: LiveStateClient<TState>) => void,
    transportOptions: Partial<LiveStateTransportOptions> = {},
  ) {
    const live = new LiveStateClient<TState>("GameState", initialState);
    const inbound: StateDeltaMessage[] = [];
    const dispose = live.connectTransport({
      url: "wss://api.example.com/live/game",
      topic: "game",
      baseDelayMs: 10,
      ...transportOptions,
      codec: {
        encode: (delta) => delta as unknown as ArrayBuffer,
        decode: () => inbound.shift() ?? null,
      },
    });
    beforeOpen?.(live);
    await vi.advanceTimersByTimeAsync(0);
    const socket = LiveSocket.instances.at(-1);
    if (!socket) throw new Error("expected LiveState socket");
    socket.open();
    const deliver = (target: LiveSocket, message: StateDeltaMessage): void => {
      inbound.push(message);
      target.receive(new ArrayBuffer(1));
    };
    const snapshot = (target: LiveSocket, value: Record<string, unknown>): void =>
      deliver(target, { opcode: StateOpcode.SyncResponse, stateId: live.stateId, value });
    return { live, socket, deliver, snapshot, dispose };
  }

  function sentOpcodes(socket: LiveSocket): number[] {
    return (socket.sent as StateDeltaMessage[]).map((delta) => delta.opcode);
  }

  it("flushes an offline write before SyncRequest so the snapshot never reverts it", async () => {
    const seen: number[] = [];
    const { live, socket, deliver, snapshot, dispose } = await openScoreRoom({ score: 0 }, (client) => {
      client.subscribe((state) => seen.push(state.score));
      client.mutate("score", 5);
    });

    const server = { score: 0 };
    for (const frame of [...socket.sent] as StateDeltaMessage<number>[]) {
      if (frame.opcode === StateOpcode.SyncRequest) {
        snapshot(socket, { ...server });
      } else if (frame.opcode === StateOpcode.FieldSet && frame.value !== undefined) {
        server.score = frame.value;
        deliver(socket, frame);
      }
    }

    expect(seen.filter((score) => score < 5)).toHaveLength(0);
    expect(sentOpcodes(socket)).toEqual([StateOpcode.FieldSet, StateOpcode.SyncRequest]);
    expect(live.getSnapshot()).toEqual({ score: 5 });
    dispose();
  });

  it("keeps a write made during the sync and converges on the follow-up snapshot", async () => {
    const { live, socket, snapshot, dispose } = await openScoreRoom({ score: 0 });
    const request = StateOpcode.SyncRequest;
    const write = StateOpcode.FieldSet;
    expect(sentOpcodes(socket)).toEqual([request]);

    live.mutate("score", 7);
    snapshot(socket, { score: 1 });
    expect(live.getSnapshot()).toEqual({ score: 7 });
    expect(sentOpcodes(socket)).toEqual([request, write, request]);

    live.mutate("score", 8);
    snapshot(socket, { score: 7 });
    expect(live.getSnapshot()).toEqual({ score: 8 });
    expect(sentOpcodes(socket)).toEqual([request, write, request, write, request]);

    snapshot(socket, { score: 9 });
    expect(live.getSnapshot()).toEqual({ score: 9 });
    expect(sentOpcodes(socket)).toHaveLength(5);
    dispose();
  });

  it.each([
    {
      name: "removes a retired field that has no newer local write",
      write: undefined,
      expected: { score: 3 },
      requests: 1,
    },
    {
      name: "keeps a field the snapshot omits when it was written after the request",
      write: "b",
      expected: { score: 3, draft: "b" },
      requests: 2,
    },
  ])("$name", async ({ write, expected, requests }) => {
    const initial: Record<string, unknown> = { score: 0, draft: "a" };
    const { live, socket, snapshot, dispose } = await openScoreRoom(initial);
    if (write !== undefined) live.mutate("draft", write);

    snapshot(socket, { score: 3 });

    expect(live.getSnapshot()).toEqual(expected);
    expect(sentOpcodes(socket).filter((opcode) => opcode === StateOpcode.SyncRequest)).toHaveLength(requests);
    dispose();
  });

  it("drops the pending sync mark when the socket closes before its snapshot", async () => {
    const { live, socket, snapshot, dispose } = await openScoreRoom({ score: 0 });
    live.mutate("score", 7);
    socket.close(1006);
    await vi.advanceTimersByTimeAsync(50);
    const reopened = LiveSocket.instances[1];
    if (!reopened) throw new Error("expected reconnected LiveState socket");
    reopened.open();

    snapshot(reopened, { score: 1 });

    expect(live.getSnapshot()).toEqual({ score: 1 });
    expect(sentOpcodes(reopened)).toEqual([StateOpcode.SyncRequest]);
    dispose();
  });

  it("probes a quiet room with a SyncRequest whose unchanged snapshot notifies no listener", async () => {
    const heartbeat = { heartbeatIntervalMs: 100, heartbeatTimeoutMs: 1000 };
    const { live, socket, snapshot, dispose } = await openScoreRoom({ score: 0 }, undefined, heartbeat);
    const request = StateOpcode.SyncRequest;
    snapshot(socket, { score: 4 });
    const listener = vi.fn();
    live.subscribe(listener);
    expect(sentOpcodes(socket)).toEqual([request]);

    await vi.advanceTimersByTimeAsync(200);
    expect(sentOpcodes(socket)).toEqual([request, request]);
    const before = live.getSnapshot();
    snapshot(socket, { score: 4 });

    expect(listener).not.toHaveBeenCalled();
    expect(live.getSnapshot()).toBe(before);
    await vi.advanceTimersByTimeAsync(1000);
    expect(LiveSocket.instances).toHaveLength(1);
    dispose();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("queues writes and mints a fresh ticket after a silent room passes the heartbeat timeout", async () => {
    const tickets = ["first", "second"];
    const fetch = vi.fn(async () => Response.json({ ticket: tickets.shift() }));
    vi.stubGlobal("fetch", fetch);
    const client = new HttpClient({ baseURL: "https://api.example.com", getAccessToken: () => "token" });
    const { live, socket, dispose } = await openScoreRoom({ score: 0 }, undefined, {
      ticket: { client, path: "/live/ticket" },
      heartbeatIntervalMs: 100,
      heartbeatTimeoutMs: 250,
    });
    live.mutate("score", 1);
    expect(live.pendingOfflineCount).toBe(0);

    await vi.advanceTimersByTimeAsync(250);

    expect(socket.readyState).toBe(3);
    expect(sentOpcodes(socket)).toEqual([
      StateOpcode.SyncRequest,
      StateOpcode.FieldSet,
      StateOpcode.SyncRequest,
      StateOpcode.SyncRequest,
    ]);
    live.mutate("score", 2);
    expect(live.pendingOfflineCount).toBe(1);
    expect(sentOpcodes(socket)).toHaveLength(4);

    await vi.advanceTimersByTimeAsync(50);
    const reopened = LiveSocket.instances[1];
    if (!reopened) throw new Error("expected reconnected LiveState socket");
    expect(fetch).toHaveBeenCalledTimes(2);
    expect(reopened.protocols).toEqual(["vertebra.livestate.v1", "vertebra.ticket.second"]);
    reopened.open();
    expect(sentOpcodes(reopened)).toEqual([StateOpcode.FieldSet, StateOpcode.SyncRequest]);
    expect(live.pendingOfflineCount).toBe(0);
    dispose();
  });

  it("coalesces sync marks per connection and preserves local writes after the outstanding mark", async () => {
    const initial: Record<string, unknown> = { score: 0, draft: "a" };
    const heartbeat = { heartbeatIntervalMs: 100, heartbeatTimeoutMs: 60_000 };
    const { live, socket, snapshot, dispose } = await openScoreRoom(initial, undefined, heartbeat);
    const requests = (): number => sentOpcodes(socket).filter((opcode) => opcode === StateOpcode.SyncRequest).length;

    live.mutate("score", 7);
    await vi.advanceTimersByTimeAsync(100);
    expect(requests()).toBe(2);
    live.mutate("draft", "b");

    snapshot(socket, { score: 1, draft: "a" });
    expect(live.getSnapshot()).toEqual({ score: 7, draft: "b" });
    expect(requests()).toBe(3);

    snapshot(socket, { score: 3, draft: "a" });
    expect(live.getSnapshot()).toEqual({ score: 3, draft: "a" });
    expect(requests()).toBe(3);

    snapshot(socket, { score: 4, draft: "c" });
    expect(live.getSnapshot()).toEqual({ score: 3, draft: "a" });
    expect(requests()).toBe(3);
    dispose();
  });

  it("preserves locally modified kept fields, requests follow-up sync, and rejects unsolicited duplicate snapshots", async () => {
    const initial: Record<string, unknown> = { score: 0, draft: "local-0", extra: "remove-me" };
    const { live, socket, snapshot, dispose } = await openScoreRoom(initial);
    const listener = vi.fn();
    live.subscribe(listener);

    live.mutate("draft", "local-1");
    listener.mockClear();

    snapshot(socket, { score: 42, draft: "stale-server" });
    expect(live.getSnapshot()).toEqual({ score: 42, draft: "local-1" });
    expect(listener).toHaveBeenCalledTimes(1);

    const settled = live.getSnapshot();
    snapshot(socket, { score: 42, draft: "local-1" });
    expect(live.getSnapshot()).toBe(settled);
    expect(listener).toHaveBeenCalledTimes(1);

    snapshot(socket, { score: 42 });
    expect(live.getSnapshot()).toEqual({ score: 42, draft: "local-1" });
    expect(listener).toHaveBeenCalledTimes(1);
    dispose();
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
    let finishRefresh: ((refreshed: boolean) => void) | undefined;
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
    if (!finishRefresh) throw new Error("expected refresh callback");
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

  it("wires isConnected(), onConnectionChange, onError, and callAction() over transport", async () => {
    const connectionEvents: boolean[] = [];
    const errors: unknown[] = [];
    const live = new LiveStateClient("GameState", { score: 0 });
    expect(live.isConnected()).toBe(true);

    const inbound: StateDeltaMessage[] = [];
    const dispose = live.connectTransport({
      url: "wss://api.example.com/live/game",
      topic: "game",
      baseDelayMs: 10,
      onConnectionChange: (connected) => connectionEvents.push(connected),
      onError: (err) => errors.push(err),
      codec: {
        encode: (delta) => delta as unknown as ArrayBuffer,
        decode: () => {
          const next = inbound.shift();
          if (next === undefined) throw new Error("decode failed");
          return next;
        },
      },
    });
    expect(live.isConnected()).toBe(false);

    await vi.advanceTimersByTimeAsync(0);
    const socket = LiveSocket.instances[0];
    if (!socket) throw new Error("expected LiveState socket");
    socket.open();
    expect(live.isConnected()).toBe(true);
    expect(connectionEvents).toEqual([true]);

    const healthyListener = vi.fn();
    live.subscribe(() => {
      throw new Error("listener boom");
    });
    live.subscribe(healthyListener);

    live.mutate("score", 7);
    expect(healthyListener).toHaveBeenCalledWith({ score: 7 });
    expect(errors).toHaveLength(1);
    expect((errors[0] as Error).message).toBe("listener boom");

    const actionPromise = live.callAction<string>("doubleScore", { factor: 2 });
    const actionFrame = (socket.sent as StateDeltaMessage[]).find((d) => d.opcode === StateOpcode.ActionCall);
    expect(actionFrame?.fieldId).toBe(fnv1aFieldId("doubleScore"));
    inbound.push({
      opcode: StateOpcode.ActionResult,
      stateId: live.stateId,
      callId: actionFrame?.callId,
      value: "done",
    });
    socket.receive(new ArrayBuffer(1));
    await expect(actionPromise).resolves.toBe("done");

    socket.receive(new ArrayBuffer(1));
    expect(errors).toHaveLength(2);
    expect((errors[1] as Error).message).toBe("decode failed");

    dispose();
    expect(live.isConnected()).toBe(false);
    expect(connectionEvents).toEqual([true, false]);
  });

  it("atomically rejects __proto__, constructor, prototype, unknown fieldIds, and hash collisions without partial writes", () => {
    const errors: unknown[] = [];
    const live = new LiveStateClient<{ count: number }>(
      "ProtoGuard",
      { count: 1 },
      { onError: (err) => errors.push(err) },
    );
    const maliciousBatch = JSON.parse('{"__proto__":{"polluted":true},"constructor":"bad","count":2}') as Record<
      string,
      unknown
    >;

    expect(
      live.applyServerDelta({
        opcode: StateOpcode.BatchPatch,
        stateId: live.stateId,
        timestampNs: 100n,
        value: maliciousBatch,
      }),
    ).toBe(false);
    expect(live.getSnapshot()).toEqual({ count: 1 });
    expect((live.getSnapshot() as Record<string, unknown>).polluted).toBeUndefined();
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();

    expect(
      live.applyServerDelta({
        opcode: StateOpcode.FieldSet,
        stateId: live.stateId,
        fieldId: 0xdeadbeef,
        timestampNs: 500n,
        value: "unknown",
      }),
    ).toBe(false);
    expect(live.getSnapshot()).toEqual({ count: 1 });

    expect(
      live.applyServerDelta({
        opcode: StateOpcode.SyncResponse,
        stateId: live.stateId,
        value: JSON.parse('{"__proto__":{"polluted":true},"count":3}') as Record<string, unknown>,
      }),
    ).toBe(false);
    expect(live.getSnapshot()).toEqual({ count: 1 });

    expect(
      live.applyServerDelta({
        opcode: StateOpcode.ObjectReplace,
        stateId: live.stateId,
        timestampNs: 300n,
        value: JSON.parse('{"__proto__":{"polluted":true},"constructor":"bad","count":4}') as Record<string, unknown>,
      }),
    ).toBe(false);
    expect(live.getSnapshot()).toEqual({ count: 1 });
    expect(Object.hasOwn(live.getSnapshot(), "constructor")).toBe(false);
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();
    expect(errors.length).toBeGreaterThanOrEqual(4);
  });

  it("rejects evicted offline actions, preserves unsent deltas when flush throws, and rejects pending actions on transport dispose", async () => {
    let shouldThrow = false;
    const sent: StateDeltaMessage[] = [];
    const client = new LiveStateClient(
      "GameState",
      { a: 0, b: 0 },
      {
        connected: false,
        maxOfflineDeltas: 1,
        onSend: (delta) => {
          if (shouldThrow) throw new Error("send failed");
          sent.push(delta);
        },
      },
    );
    const evictedAction = client.callAction("first");
    const evictedCheck = expect(evictedAction).rejects.toThrow();
    client.mutate("a", 1);
    await evictedCheck;

    const multi = new LiveStateClient(
      "GameState",
      { a: 0, b: 0 },
      {
        connected: false,
        maxOfflineDeltas: 4,
        onSend: (delta) => {
          if (sent.length === 1) throw new Error("mid-flush boom");
          sent.push(delta);
        },
      },
    );
    shouldThrow = false;
    multi.mutate("a", 1);
    multi.mutate("b", 2);
    expect(() => multi.setConnected(true)).toThrow("mid-flush boom");
    expect(sent).toHaveLength(1);
    expect(multi.pendingOfflineCount).toBe(1);

    const attached = new LiveStateClient("GameState", { a: 0 });
    const detach = attached.connectTransport({
      url: "wss://api.example.com/live/game",
      topic: "game",
      codec: {
        encode: () => Uint8Array.of(StateOpcode.ActionCall),
        decode: () => ({ opcode: StateOpcode.SyncResponse, stateId: attached.stateId }),
      },
    });
    const sock = LiveSocket.instances.at(-1);
    if (!sock) throw new Error("expected LiveState socket");
    sock.open();
    const inflight = attached.callAction("pending");
    detach();
    await expect(inflight).rejects.toThrow();
  });
});
