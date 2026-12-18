import { describe, expect, it, vi } from "vitest";
import { type WorkflowLiveStatePayload, WorkflowLiveSubscriber } from "../../src/agent/index";
import { fnv1aFieldId, fnv1aStateId, LiveStateClient, StateOpcode } from "../../src/live/index";
import { interpolateRoutePath, type RouteDefinition, type RouteRegistry, routeUrl, wsUrl } from "../../src/router";

describe("WorkflowLiveSubscriber", () => {
  it("WorkflowLiveSubscriber updates reactive state on FieldSet deltas", () => {
    const subscriber = new WorkflowLiveSubscriber("workflow:run_123");
    const states: string[] = [];

    const unsubscribe = subscriber.subscribe((state) => {
      states.push(state.status);
    });

    const sid = fnv1aStateId("WorkflowLiveState");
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

  it("stops its listeners and leaves the shared LiveStateClient subscribed", () => {
    const live = new LiveStateClient<WorkflowLiveStatePayload>("WorkflowLiveState", {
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
      stateId: fnv1aStateId("WorkflowLiveState"),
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
    const sid = fnv1aStateId("WorkflowLiveState");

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
    const sid = fnv1aStateId("WorkflowLiveState");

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
