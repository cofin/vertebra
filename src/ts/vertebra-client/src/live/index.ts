import type { HttpClient } from "../client/client";
import { ClientError } from "../client/errors";
import { type WebSocketBinaryFrame, WebSocketClient, type WebSocketClientOptions } from "../websocket";

export const StateOpcode = {
  FieldSet: 0x01,
  FieldDelete: 0x02,
  ObjectReplace: 0x03,
  SyncRequest: 0x04,
  SyncResponse: 0x05,
  ActionCall: 0x06,
  ActionResult: 0x07,
  BatchPatch: 0x08,
} as const;

export type StateOpcodeValue = (typeof StateOpcode)[keyof typeof StateOpcode];

const FNV64_OFFSET = 0xcbf29ce484222325n;
const FNV64_PRIME = 0x100000001b3n;
const FNV64_MASK = 0xffffffffffffffffn;

const FNV32_OFFSET = 0x811c9dc5;
const FNV32_PRIME = 0x01000193;
const HLC_WALL_MASK = 0x0000ffffffffffffn;

const UTF8_ENCODER = new TextEncoder();

export function fnv1aStateId(name: string): bigint {
  const bytes = UTF8_ENCODER.encode(name);
  let hash = FNV64_OFFSET;
  for (const byte of bytes) {
    hash ^= BigInt(byte);
    hash = (hash * FNV64_PRIME) & FNV64_MASK;
  }
  return hash;
}

export function fnv1aFieldId(name: string): number {
  const bytes = UTF8_ENCODER.encode(name);
  let hash = FNV32_OFFSET;
  for (const byte of bytes) {
    hash ^= byte;
    hash = Math.imul(hash, FNV32_PRIME) >>> 0;
  }
  return hash >>> 0;
}

export class HybridLogicalClock {
  wallMs: bigint;
  logical: number;

  constructor(wallMs = 0n, logical = 0) {
    this.wallMs = wallMs & HLC_WALL_MASK;
    this.logical = logical & 0xffff;
  }

  pack(): bigint {
    return ((this.wallMs & HLC_WALL_MASK) << 16n) | BigInt(this.logical & 0xffff);
  }

  static unpack(packed: bigint): HybridLogicalClock {
    return new HybridLogicalClock((packed >> 16n) & HLC_WALL_MASK, Number(packed & 0xffffn));
  }

  tick(nowMs: bigint = BigInt(Date.now())): bigint {
    const clamped = nowMs & HLC_WALL_MASK;
    if (clamped > this.wallMs) {
      this.wallMs = clamped;
      this.logical = 0;
    } else {
      this.logical = Math.min(0xffff, this.logical + 1);
    }
    return this.pack();
  }

  receive(remotePacked: bigint, nowMs: bigint = BigInt(Date.now())): bigint {
    const remote = HybridLogicalClock.unpack(remotePacked);
    const clamped = nowMs & HLC_WALL_MASK;
    if (clamped > this.wallMs && clamped > remote.wallMs) {
      this.wallMs = clamped;
      this.logical = 0;
    } else if (this.wallMs === remote.wallMs) {
      this.logical = Math.min(0xffff, Math.max(this.logical, remote.logical) + 1);
    } else if (remote.wallMs > this.wallMs) {
      this.wallMs = remote.wallMs;
      this.logical = Math.min(0xffff, remote.logical + 1);
    } else {
      this.logical = Math.min(0xffff, this.logical + 1);
    }
    return this.pack();
  }
}

export interface StateDeltaMessage<T = unknown> {
  opcode: StateOpcodeValue;
  stateId: bigint;
  fieldId?: number;
  timestampNs?: bigint;
  value?: T;
  callId?: bigint;
}

const DEFAULT_MAX_OFFLINE_DELTAS = 256;

/** Bounded offline queue that holds one delta per field and evicts the oldest entry at capacity. */
export class OfflineDeltaQueue {
  private readonly entries = new Map<number | string, StateDeltaMessage>();
  private readonly maxEntries: number;
  private sequence = 0;

  constructor(maxEntries = DEFAULT_MAX_OFFLINE_DELTAS) {
    if (!Number.isInteger(maxEntries) || maxEntries < 1) {
      throw new TypeError("OfflineDeltaQueue maxEntries must be a positive integer");
    }
    this.maxEntries = maxEntries;
  }

  enqueue(delta: StateDeltaMessage): void {
    if (delta.fieldId === undefined) {
      this.insert(String(this.sequence++), delta);
      return;
    }
    const queued = this.entries.get(delta.fieldId);
    if (queued === undefined) {
      this.insert(delta.fieldId, delta);
    } else if ((delta.timestampNs ?? 0n) >= (queued.timestampNs ?? 0n)) {
      this.entries.set(delta.fieldId, delta);
    }
  }

  drain(): StateDeltaMessage[] {
    const drained = [...this.entries.values()];
    this.entries.clear();
    return drained;
  }

  get size(): number {
    return this.entries.size;
  }

  private insert(key: number | string, delta: StateDeltaMessage): void {
    if (this.entries.size >= this.maxEntries) {
      const oldest = this.entries.keys().next();
      if (!oldest.done) this.entries.delete(oldest.value);
    }
    this.entries.set(key, delta);
  }
}

export type LiveStateListener<TState> = (state: Readonly<TState>) => void;

export interface LiveStateTransportCodec {
  /** Encode a compact MessagePack LiveState frame with its 64-bit fields intact. */
  encode(delta: StateDeltaMessage): WebSocketBinaryFrame;
  /** Decode a frame or return null for malformed input. */
  decode(frame: WebSocketBinaryFrame): StateDeltaMessage | null;
}

export interface LiveStateTicketOptions {
  client: HttpClient;
  /** Guarded POST path on the configured API origin. */
  path: string;
  /** Replay issuance after credential refresh only. The endpoint rejects before minting. Defaults to true. */
  retryUnauthorized?: boolean;
}

export interface LiveStateTransportOptions
  extends Omit<WebSocketClientOptions, "getAuthTicket" | "onConnectionChange" | "onBinaryMessage" | "binaryHeartbeat"> {
  url: string;
  /** Room/topic corresponding to the configured socket route. */
  topic: string;
  codec: LiveStateTransportCodec;
  /** Browser ticket authentication. Omit this to use cookies or an injected native bearer connector. */
  ticket?: LiveStateTicketOptions;
}

export class LiveStateClient<TState extends Record<string, unknown>> {
  readonly stateName: string;
  readonly stateId: bigint;
  private state: TState;
  private readonly hlc = new HybridLogicalClock();
  private readonly fieldTimestamps = new Map<number, bigint>();
  private readonly fieldIds = new Map<string, number>();
  private readonly fieldIdToKey = new Map<number, keyof TState & string>();
  private readonly listeners = new Set<LiveStateListener<TState>>();
  private readonly offlineQueue: OfflineDeltaQueue;
  private connected = true;
  private readonly onSend?: (delta: StateDeltaMessage) => void;
  private transport: { socket: WebSocketClient; codec: LiveStateTransportCodec } | null = null;
  private syncMarks: bigint[] = [];

  constructor(
    stateName: string,
    initialState: TState,
    options?: {
      connected?: boolean;
      onSend?: (delta: StateDeltaMessage) => void;
      /** Upper bound on deltas held while offline. Defaults to 256. */
      maxOfflineDeltas?: number;
    },
  ) {
    this.offlineQueue = new OfflineDeltaQueue(options?.maxOfflineDeltas);
    this.stateName = stateName;
    this.stateId = fnv1aStateId(stateName);
    this.state = { ...initialState };
    this.connected = options?.connected ?? true;
    this.onSend = options?.onSend;
    for (const key of Object.keys(initialState)) {
      this.fieldIdFor(key);
    }
  }

  getSnapshot(): Readonly<TState> {
    return this.state;
  }

  get pendingOfflineCount(): number {
    return this.offlineQueue.size;
  }

  subscribe(listener: LiveStateListener<TState>): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  /** Connect directly to a binary LiveState room. The returned cleanup cancels pending authentication and retries. */
  connectTransport(options: LiveStateTransportOptions): () => void {
    if (this.transport !== null) throw new TypeError("A LiveState transport is already attached");
    const { url, topic, codec, ticket, ...socketOptions } = options;
    if (!topic.trim()) throw new TypeError("LiveState transport requires a room topic");
    if (ticket && socketOptions.getAccessToken) {
      throw new TypeError("Choose browser ticket or native bearer authentication for the LiveState transport");
    }
    const ticketOrigin = ticket?.client.getOrigin();
    if (ticket && ticketOrigin) validateTicketPath(ticket.path, ticketOrigin);
    const socket = new WebSocketClient(url, {
      ...socketOptions,
      authOrigin: ticketOrigin ?? socketOptions.authOrigin,
      getAuthTicket: ticket ? (signal) => requestTicket(ticket, topic, signal) : undefined,
      onBinaryMessage: (frame) => {
        let delta: StateDeltaMessage | null;
        try {
          delta = codec.decode(frame);
        } catch {
          return;
        }
        if (delta?.opcode === StateOpcode.SyncResponse) {
          this.applyServerSnapshot(delta, true);
        } else if (delta !== null) {
          this.applyServerDelta(delta);
        }
      },
      binaryHeartbeat: () => this.syncRequestFrame(codec),
      onConnectionChange: (connected) => {
        if (this.transport?.socket !== socket) return;
        this.syncMarks = [];
        this.setConnected(connected);
        if (connected) this.requestSync();
      },
    });
    this.transport = { socket, codec };
    this.setConnected(false);
    socket.connect();
    return () => {
      if (this.transport?.socket !== socket) return;
      this.transport = null;
      this.syncMarks = [];
      this.setConnected(false);
      socket.close();
    };
  }

  setConnected(connected: boolean): StateDeltaMessage[] {
    this.connected = connected;
    if (connected) {
      return this.flushOfflineQueue();
    }
    return [];
  }

  mutate<K extends keyof TState & string>(key: K, value: TState[K], nowMs?: bigint): StateDeltaMessage<TState[K]> {
    const fieldId = this.fieldIdFor(key);
    const ts = this.hlc.tick(nowMs);
    this.fieldTimestamps.set(fieldId, ts);
    const changed = !Object.is(this.state[key], value);
    if (changed) this.state = { ...this.state, [key]: value };
    const delta: StateDeltaMessage<TState[K]> = {
      opcode: StateOpcode.FieldSet,
      stateId: this.stateId,
      fieldId,
      timestampNs: ts,
      value,
    };
    if (this.connected) {
      this.sendDelta(delta);
    } else {
      this.offlineQueue.enqueue(delta);
    }
    if (changed) this.notify();
    return delta;
  }

  applyServerDelta(delta: StateDeltaMessage): boolean {
    if (delta.stateId !== this.stateId) {
      return false;
    }
    if (delta.opcode === StateOpcode.BatchPatch) {
      return this.applyBatchPatch(delta);
    }
    const isSet = delta.opcode === StateOpcode.FieldSet || delta.opcode === StateOpcode.ObjectReplace;
    if (
      (isSet || delta.opcode === StateOpcode.FieldDelete) &&
      delta.fieldId !== undefined &&
      delta.timestampNs !== undefined
    ) {
      const currentTs = this.fieldTimestamps.get(delta.fieldId) ?? 0n;
      if (delta.timestampNs < currentTs) {
        return false;
      }
      this.hlc.receive(delta.timestampNs);
      this.fieldTimestamps.set(delta.fieldId, delta.timestampNs);
      const key = this.fieldIdToKey.get(delta.fieldId);
      if (key === undefined) return true;
      if (isSet) {
        if (Object.is(this.state[key], delta.value)) return true;
        this.state = { ...this.state, [key]: delta.value };
      } else {
        if (!Object.hasOwn(this.state, key)) return true;
        const nextState = { ...this.state };
        delete nextState[key];
        this.state = nextState;
      }
      this.notify();
      return true;
    }
    return delta.opcode === StateOpcode.SyncResponse && this.applyServerSnapshot(delta, false);
  }

  flushOfflineQueue(): StateDeltaMessage[] {
    if (this.transport && !this.transport.socket.isConnected()) return [];
    const drained = this.offlineQueue.drain();
    for (const delta of drained) {
      this.sendDelta(delta);
    }
    return drained;
  }

  private sendDelta(delta: StateDeltaMessage): void {
    if (this.transport) {
      const { socket, codec } = this.transport;
      if (!socket.sendBinary(codec.encode(delta))) this.offlineQueue.enqueue(delta);
    } else {
      this.onSend?.(delta);
    }
  }

  /** Encode a `SyncRequest` and record the clock reading its snapshot is compared against. */
  private syncRequestFrame(codec: LiveStateTransportCodec): WebSocketBinaryFrame {
    this.syncMarks.push(this.hlc.pack());
    return codec.encode({ opcode: StateOpcode.SyncRequest, stateId: this.stateId });
  }

  private requestSync(): void {
    if (!this.transport) return;
    const { socket, codec } = this.transport;
    if (!socket.sendBinary(this.syncRequestFrame(codec))) this.syncMarks.pop();
  }

  /** List the fields stamped after `mark`, which a snapshot requested at `mark` cannot reflect. */
  private fieldsWrittenAfter(mark: bigint | undefined): string[] {
    const keys: string[] = [];
    if (mark === undefined) return keys;
    for (const [fieldId, timestamp] of this.fieldTimestamps) {
      const key = timestamp > mark ? this.fieldIdToKey.get(fieldId) : undefined;
      if (key !== undefined) keys.push(key);
    }
    return keys;
  }

  private fieldIdFor(key: string): number {
    let fieldId = this.fieldIds.get(key);
    if (fieldId === undefined) {
      fieldId = fnv1aFieldId(key);
      this.fieldIds.set(key, fieldId);
      this.fieldIdToKey.set(fieldId, key as keyof TState & string);
    }
    return fieldId;
  }

  /** Apply every field that passes last-write-wins with one state copy and one notification. */
  private applyBatchPatch(delta: StateDeltaMessage): boolean {
    const { timestampNs, value } = delta;
    if (timestampNs === undefined || !isFieldRecord(value)) {
      return false;
    }
    this.hlc.receive(timestampNs);
    const current: Record<string, unknown> = this.state;
    let next: Record<string, unknown> | null = null;
    let accepted = false;
    for (const key of Object.keys(value)) {
      const fieldId = this.fieldIdFor(key);
      if (timestampNs < (this.fieldTimestamps.get(fieldId) ?? 0n)) continue;
      this.fieldTimestamps.set(fieldId, timestampNs);
      accepted = true;
      const fieldValue = value[key];
      if (Object.is(current[key], fieldValue) && Object.hasOwn(current, key)) continue;
      next ??= { ...current };
      next[key] = fieldValue;
    }
    if (next !== null) {
      this.state = next as TState;
      this.notify();
    }
    return accepted;
  }

  private applyServerSnapshot(delta: StateDeltaMessage, replace: boolean): boolean {
    if (delta.stateId !== this.stateId || !isFieldRecord(delta.value)) {
      return false;
    }
    const current: Record<string, unknown> = this.state;
    const kept = replace ? this.fieldsWrittenAfter(this.syncMarks.shift()) : [];
    let incoming = delta.value;
    if (kept.length > 0) {
      incoming = { ...incoming };
      for (const key of kept) {
        if (Object.hasOwn(current, key)) incoming[key] = current[key];
        else delete incoming[key];
      }
    }
    const keys = Object.keys(incoming);
    let differs = replace && keys.length !== Object.keys(current).length;
    for (const key of keys) {
      this.fieldIdFor(key);
      differs ||= !Object.is(current[key], incoming[key]) || !Object.hasOwn(current, key);
    }
    if (differs) {
      this.state = (replace ? { ...incoming } : { ...current, ...incoming }) as TState;
      this.notify();
    }
    if (kept.length > 0 && this.transport?.socket.isConnected()) this.requestSync();
    return true;
  }

  private notify(): void {
    const snapshot = this.getSnapshot();
    for (const listener of this.listeners) {
      listener(snapshot);
    }
  }
}

function isFieldRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function validateTicketPath(path: string, origin: string): void {
  if (
    !path.startsWith("/") ||
    path.startsWith("//") ||
    /[?#{}\\]/.test(path) ||
    new URL(path, origin).pathname !== path
  ) {
    throw new TypeError("LiveState ticket issuance requires a fixed path on the configured API origin");
  }
}

async function requestTicket(
  options: LiveStateTicketOptions,
  topic: string,
  signal: AbortSignal,
): Promise<string | null> {
  try {
    const result = await options.client.call<{ topic: string }, { ticket?: unknown }>(
      "POST",
      options.path,
      { topic },
      {
        signal,
        requireBearer: true,
        retry: false,
        retryUnauthorized: options.retryUnauthorized ?? true,
      },
    );
    return typeof result?.ticket === "string" ? result.ticket : null;
  } catch (error: unknown) {
    if (signal.aborted) throw error;
    if (error instanceof SyntaxError || error instanceof TypeError) return null;
    if (
      error instanceof ClientError &&
      error.status !== undefined &&
      error.status < 500 &&
      ![408, 429].includes(error.status)
    ) {
      return null;
    }
    throw error;
  }
}
