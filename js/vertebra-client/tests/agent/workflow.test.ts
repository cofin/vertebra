import { describe, expect, it, vi } from "vitest";
import { WORKFLOW_LIVE_STATE_NAME, type WorkflowLiveStatePayload, WorkflowLiveSubscriber } from "../../src/agent/index";
import { fnv1aFieldId, fnv1aStateId, LiveStateClient, StateOpcode } from "../../src/live/index";
import { interpolateRoutePath, type RouteDefinition, type RouteRegistry, routeUrl, wsUrl } from "../../src/router";

describe("WorkflowLiveSubscriber", () => {
  it("WorkflowLiveSubscriber updates reactive state on FieldSet deltas", () => {
    const subscriber = new WorkflowLiveSubscriber("workflow:run_123");
    const states: string[] = [];

    const unsubscribe = subscriber.subscribe((state) => {
      states.push(state.status);
    });

    const sid = fnv1aStateId(WORKFLOW_LIVE_STATE_NAME);
    const statusFid = fnv1aFieldId("status");

    subscriber.applyDelta({
      opcode: StateOpcode.FieldSet,
      stateId: sid,
      fieldId: statusFid,
      timestampNs: 1000n,
      value: "running",
    });

    expect(subscriber.getState().status).toBe("running");
    expect(states).toContain("running");

    subscriber.applyDelta({
      opcode: StateOpcode.FieldSet,
      stateId: sid,
      fieldId: statusFid,
      timestampNs: 2000n,
      value: "completed",
    });

    expect(subscriber.getState().status).toBe("completed");
    expect(states).toContain("completed");

    unsubscribe();
  });

  it("drops constructor and prototype keys from normalized workflow payloads", () => {
    const subscriber = new WorkflowLiveSubscriber("workflow:run_safe");
    const sid = fnv1aStateId(WORKFLOW_LIVE_STATE_NAME);
    subscriber.applyDelta({
      opcode: StateOpcode.BatchPatch,
      stateId: sid,
      timestampNs: 1000n,
      value: JSON.parse('{"__proto__":"bad","constructor":"bad","prototype":"bad","status":"running"}'),
    });
    const state = subscriber.getState() as unknown as Record<string, unknown>;
    expect(Object.hasOwn(state, "constructor")).toBe(false);
    expect(Object.hasOwn(state, "prototype")).toBe(false);
    expect(Object.hasOwn(state, "__proto__")).toBe(false);
    expect(subscriber.getState().status).toBe("running");
  });

  it("stops its listeners and leaves the shared LiveStateClient subscribed", () => {
    const live = new LiveStateClient<WorkflowLiveStatePayload>(WORKFLOW_LIVE_STATE_NAME, {
      runId: "",
      workflowName: "",
      status: "pending",
      activeNodes: [],
      completedNodes: [],
      nodeOutputs: {},
      activeRoutes: {},
      pendingInterrupts: [],
      nodeErrors: {},
    });
    const direct = vi.fn();
    live.subscribe(direct);
    const subscriber = new WorkflowLiveSubscriber("workflow:run_123", live);
    const listener = vi.fn();
    subscriber.subscribe(listener);
    const status = (value: string, timestampNs: bigint) => ({
      opcode: StateOpcode.FieldSet,
      stateId: fnv1aStateId(WORKFLOW_LIVE_STATE_NAME),
      fieldId: fnv1aFieldId("status"),
      timestampNs,
      value,
    });

    subscriber.applyDelta(status("running", 1000n));
    subscriber.dispose();
    subscriber.dispose();
    subscriber.applyDelta(status("completed", 2000n));

    expect(listener).toHaveBeenCalledTimes(1);
    expect(direct).toHaveBeenCalledTimes(2);
    expect(subscriber.getState().status).toBe("completed");
  });

  it("normalizes Python snake-case FieldSet, FieldDelete, ObjectReplace, SyncResponse, and BatchPatch deltas", () => {
    const subscriber = new WorkflowLiveSubscriber("workflow:run_snake");
    const sid = fnv1aStateId(WORKFLOW_LIVE_STATE_NAME);

    expect(subscriber.getState()).toEqual({
      runId: "",
      workflowName: "",
      status: "pending",
      activeNodes: [],
      completedNodes: [],
      nodeOutputs: {},
      activeRoutes: {},
      pendingInterrupts: [],
      nodeErrors: {},
    });

    subscriber.applyDelta({
      opcode: StateOpcode.FieldSet,
      stateId: sid,
      fieldId: fnv1aFieldId("active_routes"),
      timestampNs: 1000n,
      value: { router: ["branch_a", "branch_b"] },
    });
    subscriber.applyDelta({
      opcode: StateOpcode.FieldSet,
      stateId: sid,
      fieldId: fnv1aFieldId("pending_interrupts"),
      timestampNs: 2000n,
      value: [
        {
          interrupt_id: "int_1",
          node_name: "approval",
          message: "Approve deployment?",
          payload: { target: "prod" },
          response_schema: { type: "object" },
        },
        {
          interruptId: "int_2",
          nodeName: "confirm",
          message: "Confirm?",
          payload: {},
          responseSchema: null,
        },
      ],
    });
    subscriber.applyDelta({
      opcode: StateOpcode.FieldSet,
      stateId: sid,
      fieldId: fnv1aFieldId("node_errors"),
      timestampNs: 3000n,
      value: { step_a: "boom" },
    });

    expect(subscriber.getState().activeRoutes).toEqual({ router: ["branch_a", "branch_b"] });
    expect(subscriber.getState().pendingInterrupts).toEqual([
      {
        interruptId: "int_1",
        nodeName: "approval",
        message: "Approve deployment?",
        payload: { target: "prod" },
        responseSchema: { type: "object" },
      },
      {
        interruptId: "int_2",
        nodeName: "confirm",
        message: "Confirm?",
        payload: {},
        responseSchema: null,
      },
    ]);
    expect(subscriber.getState().nodeErrors).toEqual({ step_a: "boom" });

    subscriber.applyDelta({
      opcode: StateOpcode.BatchPatch,
      stateId: sid,
      timestampNs: 4000n,
      value: {
        run_id: "run_42",
        workflow_name: "deploy_pipeline",
        active_nodes: ["approval"],
        completedNodes: ["prepare"],
        node_outputs: { prepare: { ok: true } },
      },
    });

    expect(subscriber.getState()).toEqual({
      runId: "run_42",
      workflowName: "deploy_pipeline",
      status: "pending",
      activeNodes: ["approval"],
      completedNodes: ["prepare"],
      nodeOutputs: { prepare: { ok: true } },
      activeRoutes: { router: ["branch_a", "branch_b"] },
      pendingInterrupts: [
        {
          interruptId: "int_1",
          nodeName: "approval",
          message: "Approve deployment?",
          payload: { target: "prod" },
          responseSchema: { type: "object" },
        },
        {
          interruptId: "int_2",
          nodeName: "confirm",
          message: "Confirm?",
          payload: {},
          responseSchema: null,
        },
      ],
      nodeErrors: { step_a: "boom" },
    });

    subscriber.applyDelta({
      opcode: StateOpcode.FieldDelete,
      stateId: sid,
      fieldId: fnv1aFieldId("node_errors"),
      timestampNs: 5000n,
    });
    expect("nodeErrors" in subscriber.getState()).toBe(false);

    subscriber.applyDelta({
      opcode: StateOpcode.SyncResponse,
      stateId: sid,
      value: {
        status: "paused",
        node_errors: { step_b: "timeout" },
      },
    });
    expect(subscriber.getState().status).toBe("paused");
    expect(subscriber.getState().nodeErrors).toEqual({ step_b: "timeout" });

    subscriber.applyDelta({
      opcode: StateOpcode.ObjectReplace,
      stateId: sid,
      timestampNs: 6000n,
      value: {
        run_id: "run_42",
        workflow_name: "deploy_pipeline",
        status: "completed",
        active_nodes: [],
        completed_nodes: ["prepare", "approval"],
        node_outputs: { approval: "done" },
        active_routes: {},
        pending_interrupts: [],
        node_errors: {},
      },
    });
    expect(subscriber.getState()).toEqual({
      runId: "run_42",
      workflowName: "deploy_pipeline",
      status: "completed",
      activeNodes: [],
      completedNodes: ["prepare", "approval"],
      nodeOutputs: { approval: "done" },
      activeRoutes: {},
      pendingInterrupts: [],
      nodeErrors: {},
    });
  });

  it("ignores Object.prototype keys in normalizeRecordPayload when payload contains toString or constructor", () => {
    const subscriber = new WorkflowLiveSubscriber("workflow:proto_safe");
    const sid = fnv1aStateId(WORKFLOW_LIVE_STATE_NAME);

    subscriber.applyDelta({
      opcode: StateOpcode.BatchPatch,
      stateId: sid,
      timestampNs: 1000n,
      value: JSON.parse('{"run_id":"r-1","toString":"custom-str","__proto__":{"polluted":true}}') as Record<
        string,
        unknown
      >,
    });

    const state = subscriber.getState() as Record<string, unknown>;
    expect(state.runId).toBe("r-1");
    expect(state.toString).toBe("custom-str");
    expect(Object.hasOwn(state, "__proto__")).toBe(false);
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();
  });

  it("rejects blank roomName and binds connectTransport to room topic with snake_case normalization and safe teardown (t17)", async () => {
    expect(() => new WorkflowLiveSubscriber("")).toThrow(TypeError);
    expect(() => new WorkflowLiveSubscriber("   ")).toThrow(TypeError);

    const sockets: Array<{
      url: string;
      closed: number;
      emitBinary: (bytes: Uint8Array) => void;
    }> = [];

    const connectSocket = async (url: string) => {
      const ws = {
        readyState: 1 as 0 | 1 | 2 | 3,
        protocol: "",
        binaryType: "arraybuffer" as BinaryType,
        onopen: null as ((ev: Event) => void) | null,
        onclose: null as ((ev: CloseEvent) => void) | null,
        onerror: null as ((ev: Event) => void) | null,
        onmessage: null as ((ev: MessageEvent) => void) | null,
        send: vi.fn(),
        close() {
          record.closed += 1;
          ws.readyState = 3;
          ws.onclose?.({ code: 1000, reason: "" } as CloseEvent);
        },
      };
      const record = {
        url,
        closed: 0,
        emitBinary(bytes: Uint8Array) {
          ws.onmessage?.({
            data: bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength),
          } as MessageEvent);
        },
      };
      sockets.push(record);
      queueMicrotask(() => ws.onopen?.({} as Event));
      return ws;
    };

    const encoder = new TextEncoder();
    const decoder = new TextDecoder();
    const codec = {
      encode: (delta: Parameters<WorkflowLiveSubscriber["applyDelta"]>[0]) =>
        encoder.encode(JSON.stringify(delta, (_k, v) => (typeof v === "bigint" ? `${v}n` : v))),
      decode: (frame: ArrayBuffer | ArrayBufferView) => {
        const bytes =
          frame instanceof ArrayBuffer
            ? new Uint8Array(frame)
            : new Uint8Array(frame.buffer, frame.byteOffset, frame.byteLength);
        return JSON.parse(decoder.decode(bytes), (_k, v) =>
          typeof v === "string" && /^\d+n$/.test(v) ? BigInt(v.slice(0, -1)) : v,
        );
      },
    };

    const connectSpy = vi.spyOn(LiveStateClient.prototype, "connectTransport");
    try {
      const roomA = new WorkflowLiveSubscriber("workflow:run_a");
      const roomB = new WorkflowLiveSubscriber("workflow:run_b");

      const detachA = roomA.connectTransport({ url: "wss://app.example.com/live", connectSocket, codec });
      const detachB = roomB.connectTransport({ url: "wss://app.example.com/live", connectSocket, codec });
      expect(() => roomA.connectTransport({ url: "wss://app.example.com/live", connectSocket, codec })).toThrow(
        "already connected",
      );
      expect(connectSpy.mock.calls.map((c) => c[0].topic)).toEqual(["workflow:run_a", "workflow:run_b"]);

      await vi.waitFor(() => expect(sockets).toHaveLength(2));
      await new Promise<void>((resolve) => queueMicrotask(resolve));

      // Server sends snake_case delta through transport -> normalized before LiveStateClient validation
      sockets[0]?.emitBinary(
        codec.encode({
          opcode: StateOpcode.FieldSet,
          stateId: fnv1aStateId(WORKFLOW_LIVE_STATE_NAME),
          fieldId: fnv1aFieldId("run_id"),
          timestampNs: 1000n,
          value: "run_a_val",
        }),
      );
      expect(roomA.getState().runId).toBe("run_a_val");

      // Detach, reattach, and invoke stale detach — new attachment survives
      detachA();
      expect(sockets[0]?.closed).toBe(1);
      const detachA2 = roomA.connectTransport({ url: "wss://app.example.com/live", connectSocket, codec });
      await vi.waitFor(() => expect(sockets).toHaveLength(3));
      await new Promise<void>((resolve) => queueMicrotask(resolve));
      detachA();
      expect(sockets[2]?.closed).toBe(0);
      roomA.dispose();
      roomA.dispose();
      expect(sockets[2]?.closed).toBe(1);
      detachA2();
      expect(sockets[2]?.closed).toBe(1);
      expect(() => roomA.connectTransport({ url: "wss://app.example.com/live", connectSocket, codec })).toThrow(
        "disposed",
      );

      // Injected LiveStateClient's existing transport survives subscriber disposal
      const sharedLive = new LiveStateClient<WorkflowLiveStatePayload>(WORKFLOW_LIVE_STATE_NAME, {
        runId: "",
        workflowName: "",
        status: "pending",
        activeNodes: [],
        completedNodes: [],
        nodeOutputs: {},
        activeRoutes: {},
        pendingInterrupts: [],
        nodeErrors: {},
      });
      const sharedDetach = sharedLive.connectTransport({
        url: "wss://app.example.com/live",
        topic: "external:topic",
        connectSocket,
        codec,
      });
      await vi.waitFor(() => expect(sockets).toHaveLength(4));
      const borrowed = new WorkflowLiveSubscriber("workflow:borrowed", sharedLive);
      borrowed.dispose();
      expect(sockets[3]?.closed).toBe(0);
      sharedDetach();

      detachB();
      roomB.dispose();
    } finally {
      connectSpy.mockRestore();
    }
  });
});

describe("routeUrl and wsUrl", () => {
  it("routeUrl and wsUrl interpolate typed path and query parameters cleanly", () => {
    const httpRoutes = {
      "get.users.by_id": { method: "GET", path: "/users/{id}" },
    } as const satisfies RouteRegistry;
    const wsRoutes = {
      chat_room: { method: "WS", path: "/ws/rooms/{room_id}" },
    } as const satisfies RouteRegistry;
    const def: RouteDefinition = httpRoutes["get.users.by_id"];
    expect(def.method).toBe("GET");

    expect(interpolateRoutePath("/items/{id:int}", { id: 42 }, { page: 2, empty: null, skipped: undefined })).toBe(
      "/items/42?page=2",
    );
    expect(
      routeUrl(
        httpRoutes,
        "get.users.by_id",
        { id: 7 },
        { baseUrl: "https://api.example.com/", query: { tab: "profile", omit: undefined, blank: null, page: 1 } },
      ),
    ).toBe("https://api.example.com/users/7?tab=profile&page=1");
    expect(
      wsUrl(
        wsRoutes,
        "chat_room",
        { room_id: "general" },
        { baseUrl: "https://api.example.com", query: { token: "abc", skip: null } },
      ),
    ).toBe("wss://api.example.com/ws/rooms/general?token=abc");
    expect(() => routeUrl(httpRoutes, "missing.route" as keyof typeof httpRoutes)).toThrow(
      "Unknown route: missing.route",
    );
    expect(() => wsUrl(wsRoutes, "missing_ws" as keyof typeof wsRoutes)).toThrow("Unknown WebSocket route: missing_ws");

    const flatHttp = { "get.users.by_id": "/users/{id}" } as const;
    const flatWs = { chat_room: "/ws/rooms/{room_id}" } as const;
    const _rejectFlatHttp = () =>
      // @ts-expect-error flat string map is not a RouteRegistry
      routeUrl(flatHttp, "get.users.by_id");
    const _rejectFlatWs = () =>
      // @ts-expect-error flat string map is not a RouteRegistry
      wsUrl(flatWs, "chat_room");
    expect(typeof _rejectFlatHttp).toBe("function");
    expect(typeof _rejectFlatWs).toBe("function");
  });
});
