import { LiveStateClient, type StateDeltaMessage } from "../live/index";

export interface WorkflowLiveStatePayload {
  [key: string]: unknown;
  runId: string;
  workflowName: string;
  status: string;
  activeNodes: string[];
  completedNodes: string[];
  nodeOutputs: Record<string, unknown>;
}

export class WorkflowLiveSubscriber {
  readonly roomName: string;
  private readonly liveClient: LiveStateClient<WorkflowLiveStatePayload>;
  private readonly listeners = new Set<(state: WorkflowLiveStatePayload) => void>();
  private unsubscribe?: () => void;

  constructor(roomName: string, client?: LiveStateClient<WorkflowLiveStatePayload>) {
    this.roomName = roomName;
    const initial: WorkflowLiveStatePayload = {
      runId: "",
      workflowName: "",
      status: "pending",
      activeNodes: [],
      completedNodes: [],
      nodeOutputs: {},
    };
    this.liveClient = client ?? new LiveStateClient<WorkflowLiveStatePayload>("WorkflowLiveState", initial);

    this.unsubscribe = this.liveClient.subscribe((state) => {
      for (const listener of this.listeners) {
        listener(state);
      }
    });
  }

  /** Release the `LiveStateClient` subscription and drop every listener. */
  dispose(): void {
    this.unsubscribe?.();
    this.unsubscribe = undefined;
    this.listeners.clear();
  }

  subscribe(listener: (state: WorkflowLiveStatePayload) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  applyDelta(delta: StateDeltaMessage): boolean {
    return this.liveClient.applyServerDelta(delta);
  }

  getState(): Readonly<WorkflowLiveStatePayload> {
    return this.liveClient.getSnapshot();
  }
}
