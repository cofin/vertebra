import type { HttpClient } from "../client/client";
import { ClientError, TimeoutError } from "../client/errors";
import { abortReason } from "../internal/abort";
import { HybridLogicalClock } from "../internal/hlc";
import { isPlainObject, isSafeKey } from "../internal/http";
import type { QueryFilter } from "../internal/query_cache";
import { UTF8_ENCODER } from "../internal/text";
import { type WebSocketBinaryFrame, WebSocketClient, type WebSocketClientOptions } from "../websocket";
import { decodeMsgpack, defaultLiveStateCodec, encodeMsgpack } from "./msgpack";

export { decodeMsgpack, defaultLiveStateCodec, encodeMsgpack, HybridLogicalClock };

export const StateOpcode = {
  FieldSet: 0x01,
  FieldDelete: 0x02,
  ObjectReplace: 0x03,
  SyncRequest: 0x04,
  SyncResponse: 0x05,
  ActionCall: 0x06,
  ActionResult: 0x07,
  BatchPatch: 0x08,
  Ping: 0x09,
  Pong: 0x0a,
} as const;

export type StateOpcodeValue = (typeof StateOpcode)[keyof typeof StateOpcode];

const FNV64_OFFSET = 0xcbf29ce484222325n;
const FNV64_PRIME = 0x100000001b3n;
const FNV64_MASK = 0xffffffffffffffffn;

const FNV32_OFFSET = 0x811c9dc5;
const FNV32_PRIME = 0x01000193;

export function fnv1aStateId(name: string, key?: string): bigint {
  const qualified = key ? `${name}:${key}` : name;
  const bytes = UTF8_ENCODER.encode(qualified);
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

export interface StateDeltaMessage<T = unknown> {
  opcode: StateOpcodeValue;
  stateId: bigint;
  fieldId?: number;
  timestampNs?: bigint;
  value?: T;
  callId?: bigint;
  sequence?: number;
  lastSequence?: number;
}

const DEFAULT_MAX_OFFLINE_DELTAS = 256;

/** Bounded offline queue that holds one delta per field and evicts the oldest entry at capacity. */
export class OfflineDeltaQueue {
  private readonly entries = new Map<number | string, StateDeltaMessage>();
  private readonly maxEntries: number;
  private readonly onEvict?: (delta: StateDeltaMessage) => void;
  private sequence = 0;

  constructor(maxEntries = DEFAULT_MAX_OFFLINE_DELTAS, onEvict?: (delta: StateDeltaMessage) => void) {
    if (!Number.isInteger(maxEntries) || maxEntries < 1) {
      throw new TypeError("OfflineDeltaQueue maxEntries must be a positive integer");
    }
    this.maxEntries = maxEntries;
    this.onEvict = onEvict;
  }

  enqueue(delta: StateDeltaMessage): void {
    if (delta.opcode === StateOpcode.ActionCall || delta.fieldId === undefined) {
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
      const oldest = this.entries.entries().next();
      if (!oldest.done) {
        this.entries.delete(oldest.value[0]);
        this.onEvict?.(oldest.value[1]);
      }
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

export interface QueryInvalidator {
  /** Invalidate matching query entries in a QueryCache or compatible store. */
  invalidate(filter?: QueryFilter): void;
}

export type LiveStateQueryFilter<TState> =
  | string
  | readonly QueryFilter[]
  | ((
      state: Readonly<TState>,
      delta: StateDeltaMessage | null,
    ) => QueryFilter | readonly QueryFilter[] | null | undefined);

export interface LiveStateQueryInvalidationOptions<TState> {
  cache: QueryInvalidator;
  filter: LiveStateQueryFilter<TState>;
  /** Only invalidate on incoming remote server updates. Defaults to true. */
  onlyOnRemote?: boolean;
}

export interface LiveStateTransportOptions
  extends Omit<WebSocketClientOptions, "getAuthTicket" | "onConnectionChange" | "onBinaryMessage" | "binaryHeartbeat"> {
  url: string;
  /** Room/topic corresponding to the configured socket route. */
  topic: string;
  /** Binary wire codec. Defaults to the built-in zero-dependency MessagePack codec. */
  codec?: LiveStateTransportCodec;
  /** Browser ticket authentication. Omit this to use cookies or an injected native bearer connector. */
  ticket?: LiveStateTicketOptions;
  /** Optional QueryCache invalidation binding active for the lifetime of this transport. */
  invalidateQueries?: LiveStateQueryInvalidationOptions<Record<string, unknown>>;
  /** Called when the LiveState transport connection state changes. */
  onConnectionChange?: (connected: boolean) => void;
  /** Called when the transport, decoder, or a state listener raises an error. */
  onError?: (error: unknown) => void;
}

interface PendingActionCall {
  resolve: (value: unknown) => void;
  reject: (reason?: unknown) => void;
  cleanup: () => void;
}

export class LiveStateClient<TState extends Record<string, unknown>> {
  readonly stateName: string;
  readonly stateId: bigint;
  private state: TState;
  private readonly hlc = new HybridLogicalClock();
  private readonly fieldTimestamps = new Map<number, bigint>();
  private readonly fieldIds = new Map<string, number>();
  private readonly fieldIdToKey = new Map<number, keyof TState & string>();
  private replaceWatermark = 0n;
  private readonly listeners = new Set<LiveStateListener<TState>>();
  private readonly deltaListeners = new Set<(state: Readonly<TState>, delta: StateDeltaMessage | null) => void>();
  private readonly offlineQueue: OfflineDeltaQueue;
  private readonly pendingActions = new Map<bigint, PendingActionCall>();
  private nextCallId = 1n;
  private lastSequence = 0;
  private connected = true;
  private readonly onSend?: (delta: StateDeltaMessage) => void;
  private readonly onError?: (error: unknown) => void;
  private transport: {
    socket: WebSocketClient;
    codec: LiveStateTransportCodec;
    onError?: (error: unknown) => void;
    stopInvalidation?: () => void;
  } | null = null;
  private syncMark: bigint | null = null;

  constructor(
    stateName: string,
    initialState: TState,
    options?: {
      stateKey?: string;
      connected?: boolean;
      onSend?: (delta: StateDeltaMessage) => void;
      onError?: (error: unknown) => void;
      /** Upper bound on deltas held while offline. Defaults to 256. */
      maxOfflineDeltas?: number;
    },
  ) {
    this.offlineQueue = new OfflineDeltaQueue(options?.maxOfflineDeltas, (evicted) => {
      if (evicted.opcode === StateOpcode.ActionCall && evicted.callId !== undefined) {
        this.rejectPendingAction(evicted.callId, new Error("LiveState action evicted from offline queue"));
      }
    });
    const qualifiedName = options?.stateKey ? `${stateName}:${options.stateKey}` : stateName;
    this.stateName = qualifiedName;
    this.stateId = fnv1aStateId(stateName, options?.stateKey);
    this.state = { ...initialState };
    this.connected = options?.connected ?? true;
    this.onSend = options?.onSend;
    this.onError = options?.onError;
    for (const key of Object.keys(initialState)) {
      this.fieldIdFor(key);
    }
  }

  getSnapshot(): Readonly<TState> {
    return this.state;
  }

  isConnected(): boolean {
    return this.connected;
  }

  getLastSequence(): number {
    return this.lastSequence;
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

  /** Bind a QueryCache or compatible invalidator to state changes from this LiveStateClient. */
  bindQueryCache(
    cache: QueryInvalidator,
    filter: LiveStateQueryFilter<TState>,
    options?: { signal?: AbortSignal; onlyOnRemote?: boolean },
  ): () => void {
    const signal = options?.signal;
    if (signal?.aborted) {
      return () => undefined;
    }
    const onlyOnRemote = options?.onlyOnRemote ?? true;
    const listener = (state: Readonly<TState>, delta: StateDeltaMessage | null): void => {
      if (onlyOnRemote && delta === null) return;
      const resolved = typeof filter === "function" ? filter(state, delta) : filter;
      if (resolved === null || resolved === undefined) return;
      if (Array.isArray(resolved)) {
        for (const item of resolved) {
          cache.invalidate(item);
        }
      } else {
        cache.invalidate(resolved as QueryFilter);
      }
    };
    this.deltaListeners.add(listener);
    let active = true;
    const dispose = (): void => {
      if (!active) return;
      active = false;
      this.deltaListeners.delete(listener);
      if (signal && onAbort) {
        signal.removeEventListener("abort", onAbort);
      }
    };
    const onAbort = signal ? () => dispose() : undefined;
    if (signal && onAbort) {
      signal.addEventListener("abort", onAbort, { once: true });
    }
    return dispose;
  }

  /** Connect directly to a binary LiveState room. The returned cleanup cancels pending authentication and retries. */
  connectTransport(options: LiveStateTransportOptions): () => void {
    if (this.transport !== null) throw new TypeError("A LiveState transport is already attached");
    const {
      url,
      topic,
      codec = defaultLiveStateCodec,
      ticket,
      invalidateQueries,
      onConnectionChange,
      onError,
      ...socketOptions
    } = options;
    if (!topic.trim()) throw new TypeError("LiveState transport requires a room topic");
    if (ticket && socketOptions.getAccessToken) {
      throw new TypeError("Choose browser ticket or native bearer authentication for the LiveState transport");
    }
    const ticketOrigin = ticket?.client.getOrigin();
    if (ticket && ticketOrigin) validateTicketPath(ticket.path, ticketOrigin);
    const stopInvalidation = invalidateQueries
      ? this.bindQueryCache(invalidateQueries.cache, invalidateQueries.filter as LiveStateQueryFilter<TState>, {
          onlyOnRemote: invalidateQueries.onlyOnRemote,
        })
      : undefined;
    const socket = new WebSocketClient(url, {
      ...socketOptions,
      onError,
      authOrigin: ticketOrigin ?? socketOptions.authOrigin,
      getAuthTicket: ticket ? (signal) => requestTicket(ticket, topic, signal) : undefined,
      onBinaryMessage: (frame) => {
        this.handleIncomingFrame(frame, codec, socket, onError);
      },
      binaryHeartbeat: () => this.pingFrame(codec),
      onConnectionChange: (connected) => {
        if (this.transport?.socket !== socket) return;
        this.syncMark = null;
        this.setConnected(connected);
        if (connected) this.requestSync();
        try {
          onConnectionChange?.(connected);
        } catch (error: unknown) {
          onError?.(error);
        }
      },
    });
    this.transport = { socket, codec, onError, stopInvalidation };
    this.setConnected(false);
    socket.connect();
    return () => {
      if (this.transport?.socket !== socket) return;
      const wasConnected = this.connected;
      const cleanupInvalidation = this.transport.stopInvalidation;
      this.transport = null;
      this.syncMark = null;
      cleanupInvalidation?.();
      this.setConnected(false);
      this.rejectAllPendingActions(new Error("LiveState transport disconnected"));
      socket.close();
      if (wasConnected) {
        try {
          onConnectionChange?.(false);
        } catch (error: unknown) {
          onError?.(error);
        }
      }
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

  batchMutate(updates: Partial<TState>, nowMs?: bigint): StateDeltaMessage[] {
    const keys = Object.keys(updates);
    if (keys.length === 0) return [];
    const preflight = this.preflightKeys(keys);
    if (!preflight.ok) {
      throw preflight.error;
    }
    this.commitPreflight(preflight.newEntries);
    const current: Record<string, unknown> = this.state;
    const source: Record<string, unknown> = updates;
    let next: Record<string, unknown> | null = null;
    const deltas: StateDeltaMessage[] = [];
    for (const key of keys) {
      const value = source[key];
      const fieldId = this.fieldIdFor(key);
      const ts = this.hlc.tick(nowMs);
      this.fieldTimestamps.set(fieldId, ts);
      if (!Object.is(current[key], value)) {
        next ??= { ...current };
        next[key] = value;
      }
      deltas.push({
        opcode: StateOpcode.FieldSet,
        stateId: this.stateId,
        fieldId,
        timestampNs: ts,
        value,
      });
    }
    if (next !== null) {
      this.state = next as TState;
    }
    for (const delta of deltas) {
      if (this.connected) {
        this.sendDelta(delta);
      } else {
        this.offlineQueue.enqueue(delta);
      }
    }
    if (next !== null) {
      this.notify();
    }
    return deltas;
  }

  deleteField<K extends keyof TState & string>(key: K, nowMs?: bigint): StateDeltaMessage {
    const fieldId = this.fieldIdFor(key);
    const ts = this.hlc.tick(nowMs);
    this.fieldTimestamps.set(fieldId, ts);
    const changed = Object.hasOwn(this.state, key);
    if (changed) {
      const next: Record<string, unknown> = { ...this.state };
      delete next[key];
      this.state = next as TState;
    }
    const delta: StateDeltaMessage = {
      opcode: StateOpcode.FieldDelete,
      stateId: this.stateId,
      fieldId,
      timestampNs: ts,
    };
    if (this.connected) {
      this.sendDelta(delta);
    } else {
      this.offlineQueue.enqueue(delta);
    }
    if (changed) this.notify();
    return delta;
  }

  callAction<TResult = unknown>(
    action: string,
    payload?: unknown,
    options?: { timeoutMs?: number; signal?: AbortSignal },
  ): Promise<TResult> {
    if (options?.timeoutMs !== undefined && (!Number.isFinite(options.timeoutMs) || options.timeoutMs <= 0)) {
      return Promise.reject(new TypeError("LiveState action timeout must be finite and positive"));
    }
    const signal = options?.signal;
    if (signal?.aborted) {
      return Promise.reject(abortReason(signal));
    }
    const callId = this.nextCallId++;
    const delta: StateDeltaMessage = {
      opcode: StateOpcode.ActionCall,
      stateId: this.stateId,
      fieldId: fnv1aFieldId(action),
      callId,
      value: payload,
    };
    return new Promise<TResult>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout> | null = null;
      let onAbort: (() => void) | undefined;
      const cleanup = () => {
        if (timer !== null) {
          clearTimeout(timer);
          timer = null;
        }
        if (onAbort && signal) {
          signal.removeEventListener("abort", onAbort);
          onAbort = undefined;
        }
      };
      this.pendingActions.set(callId, {
        resolve: resolve as (value: unknown) => void,
        reject,
        cleanup,
      });
      if (options?.timeoutMs !== undefined) {
        const timeoutMs = options.timeoutMs;
        timer = setTimeout(() => {
          const pending = this.pendingActions.get(callId);
          if (!pending) return;
          this.pendingActions.delete(callId);
          pending.cleanup();
          pending.reject(new TimeoutError(`LiveState action '${action}' timed out after ${timeoutMs}ms`));
        }, timeoutMs);
      }
      if (signal) {
        onAbort = () => {
          const pending = this.pendingActions.get(callId);
          if (!pending) return;
          this.pendingActions.delete(callId);
          pending.cleanup();
          pending.reject(abortReason(signal));
        };
        signal.addEventListener("abort", onAbort, { once: true });
      }
      try {
        if (this.connected) {
          this.sendDelta(delta);
        } else {
          this.offlineQueue.enqueue(delta);
        }
      } catch (error: unknown) {
        const pending = this.pendingActions.get(callId);
        if (pending) {
          this.pendingActions.delete(callId);
          pending.cleanup();
          pending.reject(error);
        }
      }
    });
  }

  applyServerDelta(delta: StateDeltaMessage): boolean {
    if (delta.stateId !== this.stateId) {
      return false;
    }
    if (delta.opcode === StateOpcode.ActionResult) {
      return this.handleActionResult(delta);
    }
    if (delta.opcode === StateOpcode.Ping || delta.opcode === StateOpcode.Pong) {
      if (delta.opcode !== StateOpcode.Pong || delta.timestampNs === undefined) {
        this.recordSequence(delta.sequence);
      }
      return true;
    }
    if (delta.opcode === StateOpcode.BatchPatch) {
      const accepted = this.applyBatchPatch(delta);
      if (accepted) this.recordSequence(delta.sequence);
      return accepted;
    }
    if (delta.opcode === StateOpcode.SyncResponse) {
      return this.applyServerSnapshot(delta, false);
    }
    const result = this.applySingleDeltaToDraft(delta, null);
    if (result.accepted) {
      this.recordSequence(delta.sequence);
    }
    if (result.next !== null) {
      this.state = result.next as TState;
      this.notify(delta);
    }
    return result.accepted;
  }

  private handleIncomingFrame(
    frame: WebSocketBinaryFrame,
    codec: LiveStateTransportCodec,
    socket: WebSocketClient,
    onError?: (error: unknown) => void,
  ): void {
    let delta: StateDeltaMessage | null;
    try {
      delta = codec.decode(frame);
    } catch (error: unknown) {
      onError?.(error);
      return;
    }
    if (delta === null) return;
    if (delta.opcode === StateOpcode.Ping) {
      if (delta.stateId === this.stateId || delta.stateId === 0n) {
        socket.sendBinary(
          codec.encode({
            opcode: StateOpcode.Pong,
            stateId: this.stateId,
            timestampNs: delta.timestampNs,
          }),
        );
      }
      return;
    }
    if (delta.opcode === StateOpcode.Pong) {
      if (delta.stateId === this.stateId || delta.stateId === 0n) {
        if (delta.timestampNs !== undefined) {
          const seq = delta.sequence ?? 0;
          if (Number.isInteger(seq) && seq >= 0 && seq !== this.lastSequence) {
            this.requestSync();
          }
        } else {
          this.recordSequence(delta.sequence);
          this.syncMark = null;
        }
      }
      return;
    }
    if (delta.opcode === StateOpcode.SyncResponse) {
      this.applyServerSnapshot(delta, true);
      return;
    }
    const accepted = this.applyServerDelta(delta);
    if (accepted && delta.sequence !== undefined && delta.sequence > 0) {
      this.syncMark = null;
    }
  }

  private applyServerDeltaInBatch(
    delta: StateDeltaMessage,
    next: Record<string, unknown> | null,
  ): { accepted: boolean; changed: boolean; next: Record<string, unknown> | null; emitted: boolean } {
    if (delta.opcode === StateOpcode.ActionResult) {
      return { accepted: this.handleActionResult(delta), changed: false, next, emitted: false };
    }
    if (delta.opcode === StateOpcode.Ping || delta.opcode === StateOpcode.Pong) {
      if (delta.opcode !== StateOpcode.Pong || delta.timestampNs === undefined) {
        this.recordSequence(delta.sequence);
      }
      return { accepted: true, changed: false, next, emitted: false };
    }
    if (delta.opcode === StateOpcode.SyncResponse) {
      const committed = next !== null;
      if (committed) {
        this.state = next as TState;
      }
      const snapshot = this.applyServerSnapshotState(delta, false);
      return {
        accepted: snapshot.accepted,
        changed: committed || snapshot.changed,
        next: null,
        emitted: snapshot.accepted,
      };
    }
    const result =
      delta.opcode === StateOpcode.BatchPatch
        ? this.applyBatchPatchToDraft(delta, next)
        : this.applySingleDeltaToDraft(delta, next);
    if (result.accepted) {
      this.recordSequence(delta.sequence);
    }
    return { accepted: result.accepted, changed: false, next: result.next, emitted: result.accepted };
  }

  applyServerDeltas(deltas: readonly StateDeltaMessage[]): number {
    let acceptedCount = 0;
    let next: Record<string, unknown> | null = null;
    let changed = false;
    let lastDelta: StateDeltaMessage | null = null;

    for (const delta of deltas) {
      if (delta.stateId !== this.stateId) continue;
      const step = this.applyServerDeltaInBatch(delta, next);
      next = step.next;
      if (step.accepted) acceptedCount++;
      if (step.changed) changed = true;
      if (step.emitted) lastDelta = delta;
    }

    if (next !== null) {
      this.state = next as TState;
      changed = true;
    }
    if (changed) {
      this.notify(lastDelta);
    }
    return acceptedCount;
  }

  private rejectPendingAction(callId: bigint, reason: unknown): void {
    const pending = this.pendingActions.get(callId);
    if (!pending) return;
    this.pendingActions.delete(callId);
    pending.cleanup();
    pending.reject(reason);
  }

  private rejectAllPendingActions(reason: unknown): void {
    if (this.pendingActions.size === 0) return;
    const entries = [...this.pendingActions.values()];
    this.pendingActions.clear();
    for (const pending of entries) {
      pending.cleanup();
      pending.reject(reason);
    }
  }

  flushOfflineQueue(): StateDeltaMessage[] {
    if (this.transport && !this.transport.socket.isConnected()) return [];
    const drained = this.offlineQueue.drain();
    const sent: StateDeltaMessage[] = [];
    for (let i = 0; i < drained.length; i += 1) {
      const delta = drained[i];
      if (!delta) continue;
      try {
        if (this.sendDelta(delta)) {
          sent.push(delta);
        }
      } catch (error) {
        for (let j = i; j < drained.length; j += 1) {
          const remaining = drained[j];
          if (remaining) this.offlineQueue.enqueue(remaining);
        }
        throw error;
      }
    }
    return sent;
  }

  private sendDelta(delta: StateDeltaMessage): boolean {
    if (this.transport) {
      const { socket, codec } = this.transport;
      if (!socket.sendBinary(codec.encode(delta))) {
        this.offlineQueue.enqueue(delta);
        return false;
      }
      return true;
    }
    this.onSend?.(delta);
    return true;
  }

  /** Encode a lightweight Ping frame for quiet-room heartbeat liveness checks. */
  private pingFrame(codec: LiveStateTransportCodec): WebSocketBinaryFrame {
    return codec.encode({
      opcode: StateOpcode.Ping,
      stateId: this.stateId,
      timestampNs: BigInt(Date.now()),
    });
  }

  private recordSequence(sequence?: number): void {
    if (sequence !== undefined && Number.isInteger(sequence) && sequence > this.lastSequence) {
      this.lastSequence = sequence;
    }
  }

  private requestSync(): void {
    if (!this.transport) return;
    if (this.syncMark !== null) return;
    const { socket, codec } = this.transport;
    const mark = this.hlc.pack();
    this.syncMark = mark;
    const request: StateDeltaMessage =
      this.lastSequence > 0
        ? { opcode: StateOpcode.SyncRequest, stateId: this.stateId, lastSequence: this.lastSequence }
        : { opcode: StateOpcode.SyncRequest, stateId: this.stateId };
    if (!socket.sendBinary(codec.encode(request))) {
      if (this.syncMark === mark) {
        this.syncMark = null;
      }
    }
  }

  private reportError(error: unknown): void {
    (this.transport?.onError ?? this.onError)?.(error);
  }

  /** List the fields stamped after `mark`, which a snapshot requested at `mark` cannot reflect. */
  private fieldsWrittenAfter(mark: bigint | null): string[] {
    const keys: string[] = [];
    if (mark === null) return keys;
    for (const [fieldId, timestamp] of this.fieldTimestamps) {
      const key = timestamp > mark ? this.fieldIdToKey.get(fieldId) : undefined;
      if (key !== undefined) keys.push(key);
    }
    return keys;
  }

  private fieldTimestamp(fieldId: number): bigint {
    return this.fieldTimestamps.get(fieldId) ?? this.replaceWatermark;
  }

  private pruneAbsentFields(retainedKeys: ReadonlySet<string>): void {
    for (const [key, fieldId] of this.fieldIds) {
      if (!retainedKeys.has(key)) {
        this.fieldIds.delete(key);
        this.fieldIdToKey.delete(fieldId);
        this.fieldTimestamps.delete(fieldId);
      }
    }
  }

  private preflightKeys(
    keys: readonly string[],
  ): { ok: true; newEntries: Map<number, string> } | { ok: false; error: TypeError } {
    const newEntries = new Map<number, string>();
    for (const key of keys) {
      if (!isSafeKey(key)) {
        return { ok: false, error: new TypeError(`Unsafe LiveState field name: "${key}"`) };
      }
      const existingId = this.fieldIds.get(key);
      if (existingId !== undefined) {
        continue;
      }
      const fieldId = fnv1aFieldId(key);
      const registeredKey = this.fieldIdToKey.get(fieldId);
      if (registeredKey !== undefined && registeredKey !== key) {
        return {
          ok: false,
          error: new TypeError(`LiveState field name "${key}" collides with "${registeredKey}" (fieldId ${fieldId})`),
        };
      }
      const pendingKey = newEntries.get(fieldId);
      if (pendingKey !== undefined && pendingKey !== key) {
        return {
          ok: false,
          error: new TypeError(`LiveState field name "${key}" collides with "${pendingKey}" (fieldId ${fieldId})`),
        };
      }
      newEntries.set(fieldId, key);
    }
    return { ok: true, newEntries };
  }

  private commitPreflight(newEntries: Map<number, string>): void {
    for (const [fieldId, key] of newEntries) {
      this.fieldIds.set(key, fieldId);
      this.fieldIdToKey.set(fieldId, key as keyof TState & string);
    }
  }

  private fieldIdFor(key: string): number {
    let fieldId = this.fieldIds.get(key);
    if (fieldId === undefined) {
      if (!isSafeKey(key)) {
        throw new TypeError(`Unsafe LiveState field name: "${key}"`);
      }
      fieldId = fnv1aFieldId(key);
      const existingKey = this.fieldIdToKey.get(fieldId);
      if (existingKey !== undefined && existingKey !== key) {
        throw new TypeError(`LiveState field name "${key}" collides with "${existingKey}" (fieldId ${fieldId})`);
      }
      this.fieldIds.set(key, fieldId);
      this.fieldIdToKey.set(fieldId, key as keyof TState & string);
    }
    return fieldId;
  }

  private handleActionResult(delta: StateDeltaMessage): boolean {
    if (delta.callId === undefined) {
      return false;
    }
    const pending = this.pendingActions.get(delta.callId);
    if (!pending) {
      return false;
    }
    this.pendingActions.delete(delta.callId);
    pending.cleanup();
    const failure = extractActionError(delta.value);
    if (failure !== undefined) {
      pending.reject(failure);
    } else {
      pending.resolve(delta.value);
    }
    return true;
  }

  private applySingleDeltaToDraft(
    delta: StateDeltaMessage,
    next: Record<string, unknown> | null,
  ): { accepted: boolean; next: Record<string, unknown> | null } {
    if (delta.opcode === StateOpcode.ObjectReplace && delta.fieldId === undefined) {
      return this.applyWholeObjectReplaceToDraft(delta, next);
    }
    const isSet = delta.opcode === StateOpcode.FieldSet || delta.opcode === StateOpcode.ObjectReplace;
    if (
      !(isSet || delta.opcode === StateOpcode.FieldDelete) ||
      delta.fieldId === undefined ||
      delta.timestampNs === undefined
    ) {
      return { accepted: false, next };
    }
    if (delta.timestampNs < this.fieldTimestamp(delta.fieldId)) {
      return { accepted: false, next };
    }
    const key = this.fieldIdToKey.get(delta.fieldId);
    if (key === undefined) {
      this.reportError(new TypeError(`Unknown LiveState fieldId: ${delta.fieldId}`));
      if (this.transport?.socket.isConnected()) {
        this.requestSync();
      }
      return { accepted: false, next };
    }
    if (!isSafeKey(key)) {
      this.reportError(new TypeError(`Unsafe LiveState field name: "${key}"`));
      return { accepted: false, next };
    }
    this.hlc.receive(delta.timestampNs);
    this.fieldTimestamps.set(delta.fieldId, delta.timestampNs);
    const base: Record<string, unknown> = next ?? this.state;
    if (isSet) {
      if (Object.is(base[key], delta.value) && Object.hasOwn(base, key)) {
        return { accepted: true, next };
      }
      const draft = next ?? { ...base };
      draft[key] = delta.value;
      return { accepted: true, next: draft };
    }
    if (!Object.hasOwn(base, key)) {
      return { accepted: true, next };
    }
    const draft = next ?? { ...base };
    delete draft[key];
    return { accepted: true, next: draft };
  }

  private applyWholeObjectReplaceToDraft(
    delta: StateDeltaMessage,
    next: Record<string, unknown> | null,
  ): { accepted: boolean; next: Record<string, unknown> | null } {
    const { timestampNs, value } = delta;
    if (timestampNs === undefined || !isPlainObject(value)) {
      return { accepted: false, next };
    }
    const keys = Object.keys(value);
    const preflight = this.preflightKeys(keys);
    if (!preflight.ok) {
      this.reportError(preflight.error);
      return { accepted: false, next };
    }
    let maxFieldTimestamp = this.replaceWatermark;
    for (const ts of this.fieldTimestamps.values()) {
      if (ts > maxFieldTimestamp) maxFieldTimestamp = ts;
    }
    if (timestampNs < maxFieldTimestamp) {
      return { accepted: false, next };
    }
    this.commitPreflight(preflight.newEntries);
    this.hlc.receive(timestampNs);
    this.replaceWatermark = timestampNs;
    this.pruneAbsentFields(new Set(keys));
    for (const fieldId of this.fieldIdToKey.keys()) {
      this.fieldTimestamps.set(fieldId, timestampNs);
    }
    const base: Record<string, unknown> = next ?? this.state;
    let differs = keys.length !== countOwnKeys(base);
    if (!differs) {
      for (const key of keys) {
        if (!Object.is(base[key], value[key]) || !Object.hasOwn(base, key)) {
          differs = true;
          break;
        }
      }
    }
    return { accepted: true, next: differs ? copySafeFields(value, keys) : next };
  }

  private applyBatchPatchToDraft(
    delta: StateDeltaMessage,
    next: Record<string, unknown> | null,
  ): { accepted: boolean; next: Record<string, unknown> | null } {
    const { timestampNs, value } = delta;
    if (timestampNs === undefined || !isPlainObject(value)) {
      return { accepted: false, next };
    }
    const keys = Object.keys(value);
    const preflight = this.preflightKeys(keys);
    if (!preflight.ok) {
      this.reportError(preflight.error);
      return { accepted: false, next };
    }
    let draft = next;
    let accepted = false;
    for (const key of keys) {
      const existingId = this.fieldIds.get(key);
      const currentTs = existingId !== undefined ? this.fieldTimestamp(existingId) : this.replaceWatermark;
      if (timestampNs < currentTs) continue;
      const fieldId = existingId ?? this.fieldIdFor(key);
      this.fieldTimestamps.set(fieldId, timestampNs);
      accepted = true;
      const fieldValue = value[key];
      const base: Record<string, unknown> = draft ?? this.state;
      if (Object.is(base[key], fieldValue) && Object.hasOwn(base, key)) continue;
      draft ??= { ...base };
      draft[key] = fieldValue;
    }
    if (accepted) {
      this.hlc.receive(timestampNs);
    }
    return { accepted, next: draft };
  }

  /** Apply every field that passes last-write-wins with one state copy and one notification. */
  private applyBatchPatch(delta: StateDeltaMessage): boolean {
    const result = this.applyBatchPatchToDraft(delta, null);
    if (result.next !== null) {
      this.state = result.next as TState;
      this.notify(delta);
    }
    return result.accepted;
  }

  private advanceSnapshotTimestamps(rawKeys: string[], snapTs: bigint): void {
    this.hlc.receive(snapTs);
    for (const key of rawKeys) {
      const fieldId = this.fieldIds.get(key);
      if (fieldId !== undefined && (this.fieldTimestamps.get(fieldId) ?? 0n) < snapTs) {
        this.fieldTimestamps.set(fieldId, snapTs);
      }
    }
  }

  private finalizeReplaceSnapshot(
    rawKeys: string[],
    keys: string[],
    kept: readonly string[],
    delta: StateDeltaMessage,
  ): void {
    if (delta.timestampNs !== undefined) {
      this.advanceSnapshotTimestamps(rawKeys, delta.timestampNs);
      if (delta.timestampNs > this.replaceWatermark) {
        this.replaceWatermark = delta.timestampNs;
      }
    }
    const retainedKeys = new Set(keys);
    for (const key of kept) {
      retainedKeys.add(key);
    }
    this.pruneAbsentFields(retainedKeys);
    this.lastSequence =
      delta.sequence !== undefined && Number.isInteger(delta.sequence) && delta.sequence >= 0 ? delta.sequence : 0;
  }

  private applyServerSnapshotState(
    delta: StateDeltaMessage,
    replace: boolean,
  ): { accepted: boolean; changed: boolean } {
    if (delta.stateId !== this.stateId || !isPlainObject(delta.value)) {
      return { accepted: false, changed: false };
    }
    if (replace && this.transport !== null && this.syncMark === null) {
      this.reportError(new TypeError("Rejected unsolicited LiveState replacement snapshot"));
      return { accepted: false, changed: false };
    }
    const rawKeys = Object.keys(delta.value);
    const preflight = this.preflightKeys(rawKeys);
    if (!preflight.ok) {
      this.reportError(preflight.error);
      return { accepted: false, changed: false };
    }
    this.commitPreflight(preflight.newEntries);
    const current: Record<string, unknown> = this.state;
    const mark = replace ? this.syncMark : null;
    if (replace) this.syncMark = null;
    const kept = replace ? this.fieldsWrittenAfter(mark) : [];
    const incomingCloned = kept.length > 0;
    const incoming = incomingCloned ? overlayKeptFields(delta.value, rawKeys, current, kept) : delta.value;
    const keys = incomingCloned ? Object.keys(incoming) : rawKeys;
    if (replace) {
      this.finalizeReplaceSnapshot(rawKeys, keys, kept, delta);
    } else {
      this.recordSequence(delta.sequence);
    }
    const differs = snapshotDiffers(current, incoming, keys, replace);
    if (differs) {
      this.state = (
        replace
          ? incomingCloned
            ? incoming
            : copySafeFields(incoming, keys)
          : mergeSafeFields(current, incoming, keys)
      ) as TState;
    }
    if (incomingCloned && this.transport?.socket.isConnected()) this.requestSync();
    return { accepted: true, changed: differs };
  }

  private applyServerSnapshot(delta: StateDeltaMessage, replace: boolean): boolean {
    const result = this.applyServerSnapshotState(delta, replace);
    if (result.changed) {
      this.notify(delta);
    }
    return result.accepted;
  }

  private notify(delta: StateDeltaMessage | null = null): void {
    const snapshot = this.getSnapshot();
    const onError = this.transport?.onError ?? this.onError;
    for (const listener of this.listeners) {
      try {
        listener(snapshot);
      } catch (error: unknown) {
        onError?.(error);
      }
    }
    for (const listener of this.deltaListeners) {
      try {
        listener(snapshot, delta);
      } catch (error: unknown) {
        onError?.(error);
      }
    }
  }
}

function extractActionError(value: unknown): unknown {
  if (value instanceof Error) {
    return value;
  }
  if (!isPlainObject(value)) {
    return undefined;
  }
  const errorValue = value.error;
  if (errorValue !== undefined && errorValue !== null && errorValue !== false) {
    if (errorValue instanceof Error) {
      return errorValue;
    }
    const status = typeof value.status === "number" ? value.status : undefined;
    if (typeof errorValue === "string") {
      return new ClientError(errorValue, status);
    }
    if (isPlainObject(errorValue) && typeof errorValue.message === "string") {
      const nestedStatus = typeof errorValue.status === "number" ? errorValue.status : status;
      return new ClientError(errorValue.message, nestedStatus);
    }
    return new ClientError(String(errorValue), status);
  }
  if (value.ok === false) {
    const status = typeof value.status === "number" ? value.status : undefined;
    const message =
      typeof value.message === "string"
        ? value.message
        : typeof value.detail === "string"
          ? value.detail
          : "LiveState action failed";
    return new ClientError(message, status);
  }
  return undefined;
}

function countOwnKeys(record: Record<string, unknown>): number {
  let count = 0;
  for (const key in record) {
    if (Object.hasOwn(record, key)) count++;
  }
  return count;
}

function copySafeFields(source: Record<string, unknown>, keys: readonly string[]): Record<string, unknown> {
  const copy: Record<string, unknown> = {};
  for (const key of keys) {
    if (isSafeKey(key)) {
      copy[key] = source[key];
    }
  }
  return copy;
}

function mergeSafeFields(
  base: Record<string, unknown>,
  incoming: Record<string, unknown>,
  incomingKeys: readonly string[],
): Record<string, unknown> {
  const merged: Record<string, unknown> = { ...base };
  for (const key of incomingKeys) {
    if (isSafeKey(key)) {
      merged[key] = incoming[key];
    }
  }
  return merged;
}

function overlayKeptFields(
  incoming: Record<string, unknown>,
  incomingKeys: readonly string[],
  current: Record<string, unknown>,
  kept: readonly string[],
): Record<string, unknown> {
  const cloned = copySafeFields(incoming, incomingKeys);
  for (const key of kept) {
    if (!isSafeKey(key)) continue;
    if (Object.hasOwn(current, key)) cloned[key] = current[key];
    else delete cloned[key];
  }
  return cloned;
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

function snapshotDiffers(
  current: Record<string, unknown>,
  incoming: Record<string, unknown>,
  keys: string[],
  replace: boolean,
): boolean {
  for (const key of keys) {
    if (!Object.is(current[key], incoming[key]) || !Object.hasOwn(current, key)) {
      return true;
    }
  }
  return replace && keys.length !== countOwnKeys(current);
}
