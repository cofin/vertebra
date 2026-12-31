import { isPlainObject, isSafeKey } from "../internal/http";
import {
  defaultLiveStateCodec,
  fnv1aFieldId,
  LiveStateClient,
  type LiveStateTransportCodec,
  type LiveStateTransportOptions,
  type StateDeltaMessage,
  StateOpcode,
} from "../live/index";

export const WORKFLOW_LIVE_STATE_NAME = "vertebra.agent.workflow.graph.WorkflowLiveState";

export interface PendingInterruptPayload {
  interruptId: string;
  nodeName: string;
  message: string;
  payload: Record<string, unknown>;
  responseSchema: Record<string, unknown> | null;
}

export interface WorkflowLiveStatePayload {
  [key: string]: unknown;
  runId: string;
  workflowName: string;
  status: string;
  activeNodes: string[];
  completedNodes: string[];
  nodeOutputs: Record<string, unknown>;
  activeRoutes: Record<string, string[]>;
  pendingInterrupts: PendingInterruptPayload[];
  nodeErrors: Record<string, string>;
}

const WORKFLOW_FIELD_MAP: Record<string, keyof WorkflowLiveStatePayload & string> = {
  run_id: "runId",
  workflow_name: "workflowName",
  active_nodes: "activeNodes",
  completed_nodes: "completedNodes",
  node_outputs: "nodeOutputs",
  active_routes: "activeRoutes",
  pending_interrupts: "pendingInterrupts",
  node_errors: "nodeErrors",
};

const SNAKE_FIELD_ID_TO_CAMEL = new Map<number, number>(
  Object.entries(WORKFLOW_FIELD_MAP).map(([snakeKey, camelKey]) => [fnv1aFieldId(snakeKey), fnv1aFieldId(camelKey)]),
);

const PENDING_INTERRUPTS_FIELD_ID = fnv1aFieldId("pendingInterrupts");

function normalizePendingInterrupt(entry: unknown): unknown {
  if (!isPlainObject(entry)) return entry;
  if (
    "interruptId" in entry &&
    "nodeName" in entry &&
    !("interrupt_id" in entry) &&
    !("node_name" in entry) &&
    !("response_schema" in entry)
  ) {
    return entry;
  }
  const interruptId =
    typeof entry.interruptId === "string"
      ? entry.interruptId
      : typeof entry.interrupt_id === "string"
        ? entry.interrupt_id
        : "";
  const nodeName =
    typeof entry.nodeName === "string" ? entry.nodeName : typeof entry.node_name === "string" ? entry.node_name : "";
  const message = typeof entry.message === "string" ? entry.message : "";
  const payload = isPlainObject(entry.payload) ? entry.payload : {};
  let responseSchema: Record<string, unknown> | null = null;
  if (isPlainObject(entry.responseSchema)) {
    responseSchema = entry.responseSchema;
  } else if (isPlainObject(entry.response_schema)) {
    responseSchema = entry.response_schema;
  }
  return {
    interruptId,
    nodeName,
    message,
    payload,
    responseSchema,
  } satisfies PendingInterruptPayload;
}

function normalizePendingInterruptList(value: unknown): unknown {
  return Array.isArray(value) ? value.map(normalizePendingInterrupt) : value;
}

function normalizeRecordPayload(record: Record<string, unknown>): Record<string, unknown> {
  const normalized: Record<string, unknown> = {};
  for (const [rawKey, rawValue] of Object.entries(record)) {
    const mappedKey = Object.hasOwn(WORKFLOW_FIELD_MAP, rawKey) ? WORKFLOW_FIELD_MAP[rawKey] : rawKey;
    if (mappedKey === undefined || !isSafeKey(mappedKey)) {
      continue;
    }
    if (mappedKey === rawKey || !Object.hasOwn(record, mappedKey)) {
      normalized[mappedKey] = mappedKey === "pendingInterrupts" ? normalizePendingInterruptList(rawValue) : rawValue;
    }
  }
  return normalized;
}

function normalizeWorkflowDelta(delta: StateDeltaMessage): StateDeltaMessage {
  if (
    delta.opcode === StateOpcode.BatchPatch ||
    delta.opcode === StateOpcode.SyncResponse ||
    (delta.opcode === StateOpcode.ObjectReplace && delta.fieldId === undefined)
  ) {
    if (!isPlainObject(delta.value)) return delta;
    return { ...delta, value: normalizeRecordPayload(delta.value) };
  }
  if (
    delta.fieldId !== undefined &&
    (delta.opcode === StateOpcode.FieldSet ||
      delta.opcode === StateOpcode.FieldDelete ||
      delta.opcode === StateOpcode.ObjectReplace)
  ) {
    const nextFieldId = SNAKE_FIELD_ID_TO_CAMEL.get(delta.fieldId) ?? delta.fieldId;
    if (delta.opcode !== StateOpcode.FieldDelete && nextFieldId === PENDING_INTERRUPTS_FIELD_ID) {
      return { ...delta, fieldId: nextFieldId, value: normalizePendingInterruptList(delta.value) };
    }
    if (nextFieldId !== delta.fieldId) {
      return { ...delta, fieldId: nextFieldId };
    }
  }
  return delta;
}

export class WorkflowLiveSubscriber {
  readonly roomName: string;
  private readonly liveClient: LiveStateClient<WorkflowLiveStatePayload>;
  private readonly listeners = new Set<(state: WorkflowLiveStatePayload) => void>();
  private unsubscribe?: () => void;
  private detachTransport?: () => void;
  private disposed = false;

  constructor(roomName: string, client?: LiveStateClient<WorkflowLiveStatePayload>) {
    if (roomName.trim() === "") {
      throw new TypeError("WorkflowLiveSubscriber roomName must not be blank");
    }
    this.roomName = roomName;
    const initial: WorkflowLiveStatePayload = {
      runId: "",
      workflowName: "",
      status: "pending",
      activeNodes: [],
      completedNodes: [],
      nodeOutputs: {},
      activeRoutes: {},
      pendingInterrupts: [],
      nodeErrors: {},
    };
    this.liveClient = client ?? new LiveStateClient<WorkflowLiveStatePayload>(WORKFLOW_LIVE_STATE_NAME, initial);

    this.unsubscribe = this.liveClient.subscribe((state) => {
      for (const listener of this.listeners) {
        listener(state);
      }
    });
  }

  /** Attach a live-state transport bound to this subscriber's room topic. */
  connectTransport(options: Omit<LiveStateTransportOptions, "topic">): () => void {
    if (this.disposed) {
      throw new Error("WorkflowLiveSubscriber has been disposed");
    }
    if (this.detachTransport !== undefined) {
      throw new Error("WorkflowLiveSubscriber transport is already connected");
    }
    const baseCodec = options.codec ?? defaultLiveStateCodec;
    const codec: LiveStateTransportCodec = {
      encode: (delta) => baseCodec.encode(delta),
      decode: (payload) => {
        const decoded = baseCodec.decode(payload);
        return decoded === null ? null : normalizeWorkflowDelta(decoded);
      },
    };
    const rawDetach = this.liveClient.connectTransport({
      ...options,
      topic: this.roomName,
      codec,
    });
    const detach = (): void => {
      if (this.detachTransport !== detach) return;
      this.detachTransport = undefined;
      rawDetach();
    };
    this.detachTransport = detach;
    return detach;
  }

  /** Release owned transport, the `LiveStateClient` subscription, and every listener. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    const detach = this.detachTransport;
    detach?.();
    this.detachTransport = undefined;
    this.unsubscribe?.();
    this.unsubscribe = undefined;
    this.listeners.clear();
  }

  subscribe(listener: (state: WorkflowLiveStatePayload) => void): () => void {
    if (this.disposed) return () => undefined;
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  applyDelta(delta: StateDeltaMessage): boolean {
    return this.liveClient.applyServerDelta(normalizeWorkflowDelta(delta));
  }

  getState(): Readonly<WorkflowLiveStatePayload> {
    return this.liveClient.getSnapshot();
  }
}
