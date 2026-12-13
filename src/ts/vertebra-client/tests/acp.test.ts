import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ACP_PROTOCOL_VERSION,
  ACP_REQUEST_CANCELLED,
  ACP_RESOURCE_NOT_FOUND,
  ACPClient,
  ACPClientError,
  type ACPPermissionOutcome,
  type ACPPermissionRequest,
  type ACPSessionUpdate,
  type ACPWebSocketLike,
} from "../src/acp";
import { decodeSocketPayload, extractRpcError } from "../src/acp/parsers";
import { ACPClient as RootACPClient } from "../src/index";
import { createDeferred } from "./helpers";

class FakeWebSocket implements ACPWebSocketLike {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;

  readonly url: string;
  readonly protocols?: string | string[];
  readyState = FakeWebSocket.CONNECTING;
  readonly sentFrames: string[] = [];
  closedWith: { code?: number; reason?: string } | null = null;

  onopen: ((this: WebSocket, ev: Event) => unknown) | null = null;
  onmessage: ((this: WebSocket, ev: MessageEvent) => unknown) | null = null;
  onerror: ((this: WebSocket, ev: Event) => unknown) | null = null;
  onclose: ((this: WebSocket, ev: CloseEvent) => unknown) | null = null;

  constructor(url: string, protocols?: string | string[]) {
    this.url = url;
    this.protocols = protocols;
  }

  send(data: string | ArrayBufferLike | Blob | ArrayBufferView): void {
    if (this.readyState !== FakeWebSocket.OPEN) {
      throw new Error("Socket is not open");
    }
    this.sentFrames.push(String(data));
  }

  close(code?: number, reason?: string): void {
    this.closedWith = { code, reason };
    this.readyState = FakeWebSocket.CLOSED;
  }

  parsedSent(): Record<string, unknown>[] {
    return this.sentFrames.map((frame) => JSON.parse(frame) as Record<string, unknown>);
  }

  lastSent(): Record<string, unknown> {
    const raw = this.sentFrames[this.sentFrames.length - 1];
    if (!raw) {
      throw new Error("Expected at least one sent WebSocket frame");
    }
    return JSON.parse(raw) as Record<string, unknown>;
  }

  simulateOpen(): void {
    this.readyState = FakeWebSocket.OPEN;
    this.onopen?.call(this as unknown as WebSocket, new Event("open"));
  }

  simulateMessage(payload: unknown): void {
    const data = typeof payload === "string" ? payload : JSON.stringify(payload);
    this.onmessage?.call(this as unknown as WebSocket, new MessageEvent("message", { data }));
  }

  simulateError(): void {
    this.onerror?.call(this as unknown as WebSocket, new Event("error"));
  }

  simulateClose(code = 1000, reason = ""): void {
    this.readyState = FakeWebSocket.CLOSED;
    const event = { code, reason } as CloseEvent;
    this.onclose?.call(this as unknown as WebSocket, event);
  }
}

async function flushMicrotasks(ticks = 6): Promise<void> {
  for (let i = 0; i < ticks; i += 1) {
    await Promise.resolve();
  }
}

describe("ACP frame parsers", () => {
  it.each([
    [{ code: 123, message: "server", data: { id: 3 } }, 123, "server", { id: 3 }],
    [{ code: 234, message: "" }, 234, "ACP error", undefined],
    [{ message: "bad request", data: 0 }, -32603, "bad request", 0],
    [{ code: 1.1, message: "fractional" }, -32603, "fractional", undefined],
    [{ code: 456 }, 456, "ACP error", undefined],
    ["plain", -32603, "plain", undefined],
  ] as const)("preserves ACP error details for %j", (raw, code, message, data) => {
    const error = extractRpcError(raw);
    expect(error).toBeInstanceOf(ACPClientError);
    expect(error).toMatchObject({ name: "ACPClientError", code, message, data });
  });

  it("decodes exactly the bytes in a text, binary, or sliced frame", () => {
    const bytes = new TextEncoder().encode("[δ]");
    expect(decodeSocketPayload("δ")).toBe("δ");
    expect(decodeSocketPayload(bytes.buffer)).toBe("[δ]");
    expect(decodeSocketPayload(bytes.subarray(1, -1))).toBe("δ");
    expect(decodeSocketPayload(new DataView(bytes.buffer, 1, bytes.length - 2))).toBe("δ");
    expect(decodeSocketPayload({})).toBeNull();
  });
});

async function connectedClient() {
  const ws = new FakeWebSocket("wss://agent.example.com/acp");
  const errors: ACPClientError[] = [];
  const client = new ACPClient(ws.url, {
    webSocketFactory: () => {
      queueMicrotask(() => ws.simulateOpen());
      return ws;
    },
    onProtocolError: (error) => {
      errors.push(error);
    },
  });
  await client.connect();
  const chunk = (text: string) =>
    ws.simulateMessage({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "s",
        update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } },
      },
    });
  return { client, ws, errors, chunk };
}

function chunkText(update: ACPSessionUpdate): string | null | undefined {
  return Array.isArray(update.content) ? undefined : update.content?.text;
}

describe("ACPClient", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("re-exports ACPClient from root @vertebra/client entrypoint", () => {
    expect(RootACPClient).toBe(ACPClient);
  });

  it("connects with single-use connect token query param and completes initialize handshake", async () => {
    const sockets: FakeWebSocket[] = [];
    const client = new ACPClient({
      url: "wss://agent.example.com/acp?workspace=main",
      connectToken: async () => "wsct.id123.secret456",
      clientInfo: { name: "studio-ui", version: "1.2.0" },
      webSocketFactory: (url, protocols) => {
        const ws = new FakeWebSocket(url, protocols);
        sockets.push(ws);
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });

    const initPromise = client.initialize();
    await vi.waitFor(() => {
      expect(sockets[0]?.sentFrames.length).toBe(1);
    });

    const ws = sockets[0];
    expect(ws).toBeDefined();
    expect(ws?.url).toBe("wss://agent.example.com/acp?workspace=main&connect_token=wsct.id123.secret456");

    const req = ws?.lastSent();
    expect(req).toEqual({
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: ACP_PROTOCOL_VERSION,
        clientCapabilities: {
          fs: { readTextFile: false, writeTextFile: false },
          terminal: false,
        },
        clientInfo: { name: "studio-ui", version: "1.2.0" },
      },
    });

    ws?.simulateMessage({
      jsonrpc: "2.0",
      id: 1,
      result: {
        protocolVersion: 1,
        agentCapabilities: {
          loadSession: true,
          promptCapabilities: { image: false, audio: false, embeddedContext: true },
          mcpCapabilities: { http: true, sse: false, stdio: false },
          sessionCapabilities: { list: {}, fork: {}, resume: {}, close: {} },
        },
        agentInfo: { name: "vertebra-agent", version: "0.12.0", title: "Vertebra Agent" },
        authMethods: [{ id: "oauth", name: "OAuth 2.1" }],
      },
    });

    const result = await initPromise;
    expect(result.protocolVersion).toBe(1);
    expect(result.agentCapabilities.loadSession).toBe(true);
    expect(result.agentInfo?.name).toBe("vertebra-agent");
    expect(result.authMethods).toEqual([{ id: "oauth", name: "OAuth 2.1", description: undefined }]);
    expect(client.isConnected).toBe(true);
    expect(client.negotiatedProtocolVersion).toBe(1);
    expect(client.agentCapabilities?.loadSession).toBe(true);
  });

  it("rejects reserved credential query parameter names for connectTokenParam", () => {
    for (const forbidden of ["token", "access_token", "authorization", "bearer", "jwt"]) {
      expect(
        () =>
          new ACPClient("wss://agent.example.com/acp", {
            connectToken: "wsct.a.b",
            connectTokenParam: forbidden,
          }),
      ).toThrow(TypeError);
    }
  });

  it("delivers synchronous global and session updates inline", async () => {
    const { client, ws, chunk } = await connectedClient();
    const order: string[] = [];
    client.onUpdate((update) => {
      order.push(`${chunkText(update)}:global`);
    });
    const prompt = client.prompt("s", "ask", {
      onUpdate: (update) => {
        order.push(`${chunkText(update)}:session`);
      },
    });
    chunk("A");
    chunk("B");
    expect(order).toEqual(["A:global", "A:session", "B:global", "B:session"]);
    ws.simulateMessage({ jsonrpc: "2.0", id: ws.lastSent().id, result: { stopReason: "end_turn" } });
    await prompt;
  });

  it("queues later handlers, updates, and responses behind the first asynchronous handler", async () => {
    const { client, ws, errors, chunk } = await connectedClient();
    const gate = createDeferred<void>();
    const order: string[] = [];
    client.onUpdate((update) => {
      order.push(`${chunkText(update)}:h0`);
    });
    client.onUpdate(async (update) => {
      await gate.promise;
      order.push(`${chunkText(update)}:h1`);
      if (chunkText(update) === "A") throw new Error("async failure");
    });
    const prompt = client
      .prompt("s", "ask", {
        onUpdate: (update) => {
          order.push(`${chunkText(update)}:h2`);
        },
      })
      .then(() => {
        order.push("done");
      });
    chunk("A");
    chunk("B");
    ws.simulateMessage({ jsonrpc: "2.0", id: ws.lastSent().id, result: { stopReason: "end_turn" } });
    expect(order).toEqual(["A:h0"]);
    await flushMicrotasks();
    expect(order).toEqual(["A:h0"]);
    gate.resolve();
    await prompt;
    expect(order).toEqual(["A:h0", "A:h1", "A:h2", "B:h0", "B:h1", "B:h2", "done"]);
    expect(errors).toMatchObject([{ code: -32603, message: "async failure" }]);
    chunk("C");
    expect(order.at(-1)).toBe("C:h0");
  });

  it("isolates synchronous exceptions and snapshots subscriptions before dispatch", async () => {
    const { client, errors, chunk } = await connectedClient();
    const order: string[] = [];
    const unsubscribe = client.onUpdate(() => {
      unsubscribe();
      client.onUpdate(() => {
        order.push("added");
      });
      throw new Error("sync failure");
    });
    client.onUpdate((update) => {
      order.push(chunkText(update) ?? "");
    });
    chunk("A");
    chunk("B");
    expect(order).toEqual(["A", "B", "added"]);
    expect(errors).toMatchObject([{ code: -32603, message: "sync failure" }]);
  });

  it("streams session/update chunks in strict FIFO order and flushes async callbacks before prompt resolves", async () => {
    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const globalOrder: string[] = [];
    const promptOrder: string[] = [];

    const client = new ACPClient("wss://agent.example.com/acp", {
      onUpdate: async (update, sessionId) => {
        if (update.sessionUpdate === "agent_message_chunk" && update.content && !Array.isArray(update.content)) {
          const text = update.content.text ?? "";
          if (text === "first ") {
            await new Promise((resolve) => setTimeout(resolve, 15));
          }
          globalOrder.push(`${sessionId}:${text}`);
        }
      },
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });

    await client.connect();

    const promptPromise = client.prompt("acp-s1", "Explain Vertebra", {
      onUpdate: (update) => {
        if (update.sessionUpdate === "agent_message_chunk" && update.content && !Array.isArray(update.content)) {
          promptOrder.push(update.content.text ?? "");
        } else if (update.sessionUpdate === "plan") {
          promptOrder.push(`plan:${update.entries?.length ?? 0}`);
        }
      },
    });

    const sent = ws.lastSent();
    expect(sent.method).toBe("session/prompt");
    expect(sent.params).toEqual({
      sessionId: "acp-s1",
      prompt: [{ type: "text", text: "Explain Vertebra" }],
    });

    ws.simulateMessage({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "acp-s1",
        update: {
          sessionUpdate: "plan",
          entries: [
            { content: "Inspect codebase", status: "completed", priority: "high" },
            { content: "Summarize architecture", status: "in_progress", priority: "medium" },
          ],
        },
      },
    });
    ws.simulateMessage({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "acp-s1",
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: "first " },
        },
      },
    });
    ws.simulateMessage({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "acp-s1",
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: "second" },
        },
      },
    });
    ws.simulateMessage({
      jsonrpc: "2.0",
      id: sent.id,
      result: {
        stopReason: "end_turn",
        usage: {
          inputTokens: 12,
          outputTokens: 8,
          thoughtTokens: 0,
          cachedReadTokens: 0,
          cachedWriteTokens: 0,
          totalTokens: 20,
        },
      },
    });

    const result = await promptPromise;
    expect(result.stopReason).toBe("end_turn");
    expect(result.usage?.totalTokens).toBe(20);
    expect(globalOrder).toEqual(["acp-s1:first ", "acp-s1:second"]);
    expect(promptOrder).toEqual(["plan:2", "first ", "second"]);
  });

  it("handles mid-turn session/request_permission for approve, reject, cancel, missing handler, and throwing handler", async () => {
    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const receivedRequests: ACPPermissionRequest[] = [];
    let nextDecision: (() => Promise<ACPPermissionOutcome> | ACPPermissionOutcome) | null = null;

    const client = new ACPClient("wss://agent.example.com/acp", {
      onPermissionRequest: async (request) => {
        receivedRequests.push(request);
        if (!nextDecision) {
          return { outcome: "cancelled" };
        }
        return nextDecision();
      },
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });

    await client.connect();

    const makePermissionFrame = (id: number | string) => ({
      jsonrpc: "2.0",
      id,
      method: "session/request_permission",
      params: {
        sessionId: "acp-s1",
        toolCall: { toolCallId: "tc-1", title: "write_file", kind: "edit", status: "pending", rawInput: { path: "a" } },
        options: [
          { optionId: "allow_once", name: "Allow once", kind: "allow_once" },
          { optionId: "reject_once", name: "Reject", kind: "reject_once" },
        ],
      },
    });

    // 1. Approve
    nextDecision = async () => ({ outcome: "selected", optionId: "allow_once" });
    ws.simulateMessage(makePermissionFrame(101));
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: 101,
      result: { outcome: { outcome: "selected", optionId: "allow_once" } },
    });

    // 2. Reject
    nextDecision = () => ({ outcome: "selected", optionId: "reject_once" });
    ws.simulateMessage(makePermissionFrame("req-102"));
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: "req-102",
      result: { outcome: { outcome: "selected", optionId: "reject_once" } },
    });

    // 3. Explicit cancel
    nextDecision = () => ({ outcome: "cancelled" });
    ws.simulateMessage(makePermissionFrame(103));
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: 103,
      result: { outcome: { outcome: "cancelled" } },
    });

    // 4. Handler throws -> fail-closed cancelled
    nextDecision = async () => {
      throw new Error("UI modal crashed");
    };
    ws.simulateMessage(makePermissionFrame(104));
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: 104,
      result: { outcome: { outcome: "cancelled" } },
    });

    // 5. No handler configured -> fail-closed cancelled
    client.setPermissionHandler(null);
    ws.simulateMessage(makePermissionFrame(105));
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: 105,
      result: { outcome: { outcome: "cancelled" } },
    });

    expect(receivedRequests).toHaveLength(4);
    expect(receivedRequests[0]?.toolCall.toolCallId).toBe("tc-1");
  });

  it("supports newSession, loadSession replay, listSessions, cancel, setMode, setConfigOption, and closeSession", async () => {
    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const client = new ACPClient("wss://agent.example.com/acp", {
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });
    await client.connect();

    // newSession
    const newSessionPromise = client.newSession({ cwd: "/workspace/app" });
    const newReq = ws.lastSent();
    expect(newReq.method).toBe("session/new");
    expect(newReq.params).toEqual({ cwd: "/workspace/app", mcpServers: [] });
    ws.simulateMessage({
      jsonrpc: "2.0",
      id: newReq.id,
      result: {
        sessionId: "acp-123",
        modes: {
          currentModeId: "planner",
          availableModes: [
            { id: "planner", name: "Planner" },
            { id: "coder", name: "Coder" },
          ],
        },
      },
    });
    const created = await newSessionPromise;
    expect(created.sessionId).toBe("acp-123");
    expect(created.modes?.currentModeId).toBe("planner");

    // loadSession with history replay
    const replayed: ACPSessionUpdate[] = [];
    const loadPromise = client.loadSession("acp-123", "/workspace/app", {
      onUpdate: (update) => {
        replayed.push(update);
      },
    });
    const loadReq = ws.lastSent();
    expect(loadReq.method).toBe("session/load");
    expect(loadReq.params).toEqual({ sessionId: "acp-123", cwd: "/workspace/app", mcpServers: [] });
    ws.simulateMessage({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "acp-123",
        update: { sessionUpdate: "user_message_chunk", content: { type: "text", text: "Hi" } },
      },
    });
    ws.simulateMessage({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: "acp-123",
        update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Hello!" } },
      },
    });
    ws.simulateMessage({
      jsonrpc: "2.0",
      id: loadReq.id,
      result: { sessionId: "acp-123" },
    });
    const loaded = await loadPromise;
    expect(loaded.sessionId).toBe("acp-123");
    expect(replayed.map((u) => u.sessionUpdate)).toEqual(["user_message_chunk", "agent_message_chunk"]);

    // listSessions
    const listPromise = client.listSessions({ cwd: "/workspace/app", cursor: "MTA=", limit: 10 });
    const listReq = ws.lastSent();
    expect(listReq.method).toBe("session/list");
    expect(listReq.params).toEqual({ cwd: "/workspace/app", cursor: "MTA=", limit: 10 });
    ws.simulateMessage({
      jsonrpc: "2.0",
      id: listReq.id,
      result: {
        sessions: [{ sessionId: "acp-123", cwd: "/workspace/app", title: "Hi", updatedAt: "2026-12-10T00:00:00Z" }],
        nextCursor: "MjA=",
      },
    });
    const listed = await listPromise;
    expect(listed.sessions).toHaveLength(1);
    expect(listed.nextCursor).toBe("MjA=");

    // setMode
    const modePromise = client.setMode("acp-123", "coder");
    const modeReq = ws.lastSent();
    expect(modeReq.method).toBe("session/set_mode");
    expect(modeReq.params).toEqual({ sessionId: "acp-123", modeId: "coder" });
    ws.simulateMessage({ jsonrpc: "2.0", id: modeReq.id, result: {} });
    await modePromise;

    // setConfigOption
    const configPromise = client.setConfigOption("acp-123", "model", "gemini-2.5-pro");
    const configReq = ws.lastSent();
    expect(configReq.method).toBe("session/set_config_option");
    expect(configReq.params).toEqual({ sessionId: "acp-123", configId: "model", value: "gemini-2.5-pro" });
    ws.simulateMessage({
      jsonrpc: "2.0",
      id: configReq.id,
      result: {
        configOptions: [
          {
            id: "model",
            name: "Model",
            type: "select",
            category: "model",
            currentValue: "gemini-2.5-pro",
            options: [{ value: "gemini-2.5-pro", name: "gemini-2.5-pro" }],
          },
        ],
      },
    });
    const configResult = await configPromise;
    expect(configResult.configOptions[0]?.currentValue).toBe("gemini-2.5-pro");

    // cancel (notification without id)
    await client.cancel("acp-123");
    const cancelFrame = ws.lastSent();
    expect(cancelFrame).toEqual({
      jsonrpc: "2.0",
      method: "session/cancel",
      params: { sessionId: "acp-123" },
    });
    expect("id" in cancelFrame).toBe(false);

    // closeSession
    const closeSessionPromise = client.closeSession("acp-123");
    const closeReq = ws.lastSent();
    expect(closeReq.method).toBe("session/close");
    ws.simulateMessage({ jsonrpc: "2.0", id: closeReq.id, result: {} });
    await closeSessionPromise;
  });

  it("rejects batch array frames and null-ID requests with protocol errors", async () => {
    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const protocolErrors: ACPClientError[] = [];
    const permissionSpy = vi.fn(() => ({ outcome: "selected", optionId: "allow_once" }) as ACPPermissionOutcome);

    const client = new ACPClient("wss://agent.example.com/acp", {
      onPermissionRequest: permissionSpy,
      onProtocolError: (err) => protocolErrors.push(err),
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });
    await client.connect();

    // Batch array frame
    ws.simulateMessage([{ jsonrpc: "2.0", id: 1, method: "session/request_permission", params: {} }]);
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: null,
      error: { code: -32600, message: "JSON-RPC batch requests are not supported by ACP" },
    });

    // Null-ID request frame
    ws.simulateMessage({
      jsonrpc: "2.0",
      id: null,
      method: "session/request_permission",
      params: { sessionId: "acp-1", toolCall: {}, options: [] },
    });
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: null,
      error: { code: -32600, message: "Invalid Request: request id must be a string or integer" },
    });

    // Malformed JSON
    ws.simulateMessage("{not valid json");
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: null,
      error: { code: -32700, message: "Parse error" },
    });

    // Unsupported server RPC method
    ws.simulateMessage({ jsonrpc: "2.0", id: 42, method: "fs/read_text_file", params: { path: "/etc/passwd" } });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: 42,
      error: { code: -32601, message: "Unsupported client RPC method: fs/read_text_file" },
    });

    expect(permissionSpy).not.toHaveBeenCalled();
    expect(protocolErrors.map((e) => e.code)).toEqual([-32600, -32600, -32700]);
  });

  it("propagates remote JSON-RPC errors as ACPClientError with code and data", async () => {
    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const client = new ACPClient("wss://agent.example.com/acp", {
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });
    await client.connect();

    const loadPromise = client.loadSession("acp-missing", "/workspace");
    const req = ws.lastSent();
    ws.simulateMessage({
      jsonrpc: "2.0",
      id: req.id,
      error: {
        code: ACP_RESOURCE_NOT_FOUND,
        message: "ACP session not found: acp-missing",
        data: { sessionId: "acp-missing" },
      },
    });

    await expect(loadPromise).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_RESOURCE_NOT_FOUND,
      message: "ACP session not found: acp-missing",
      data: { sessionId: "acp-missing" },
    });
  });

  it("rejects all pending outbound requests on WebSocket close or error and blocks sends after close", async () => {
    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const closedEvents: Array<{ code: number; reason: string }> = [];
    const client = new ACPClient("wss://agent.example.com/acp", {
      onClose: (event) => closedEvents.push(event),
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });
    await client.connect();

    const p1 = client.listSessions();
    const p2 = client.prompt("acp-1", "Still running");
    ws.simulateClose(1011, "server restart");

    await expect(p1).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_REQUEST_CANCELLED,
    });
    await expect(p2).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_REQUEST_CANCELLED,
    });
    expect(closedEvents).toEqual([{ code: 1011, reason: "server restart" }]);
    expect(client.isClosed).toBe(true);
    expect(client.isConnected).toBe(false);

    // Subsequent calls on closed client reject cleanly
    await expect(client.listSessions()).rejects.toBeInstanceOf(ACPClientError);
    await expect(client.cancel("acp-1")).rejects.toBeInstanceOf(ACPClientError);
    await expect(client.connect()).rejects.toBeInstanceOf(ACPClientError);
  });

  it("rejects pending requests on socket error and enforces request timeouts with fake timers", async () => {
    vi.useFakeTimers();

    const ws1 = new FakeWebSocket("wss://agent.example.com/acp");
    const errClient = new ACPClient("wss://agent.example.com/acp", {
      webSocketFactory: () => {
        queueMicrotask(() => ws1.simulateOpen());
        return ws1;
      },
    });
    const connect1 = errClient.connect();
    await vi.runAllTicks();
    await connect1;

    const pendingOnError = errClient.newSession("/workspace");
    ws1.simulateError();
    await expect(pendingOnError).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_REQUEST_CANCELLED,
      message: "ACP WebSocket error",
    });

    const ws2 = new FakeWebSocket("wss://agent.example.com/acp");
    const timeoutClient = new ACPClient("wss://agent.example.com/acp", {
      requestTimeoutMs: 500,
      webSocketFactory: () => {
        queueMicrotask(() => ws2.simulateOpen());
        return ws2;
      },
    });
    const connect2 = timeoutClient.connect();
    await vi.runAllTicks();
    await connect2;

    const slowPrompt = timeoutClient.prompt("acp-1", "Slow turn");
    const expectation = expect(slowPrompt).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_REQUEST_CANCELLED,
    });
    await vi.advanceTimersByTimeAsync(500);
    await expectation;
    timeoutClient.close();
  });

  it("supports static connectToken with custom param, authenticate/authStatus, resume/fork, onUpdate unsubscribe, and AbortSignal", async () => {
    const sockets: FakeWebSocket[] = [];
    const client = new ACPClient("wss://agent.example.com/acp", {
      connectToken: "wsct.static.token",
      connectTokenParam: "acp_ticket",
      webSocketFactory: (url, protocols) => {
        const ws = new FakeWebSocket(url, protocols);
        sockets.push(ws);
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });

    await client.connect();
    const ws = sockets[0];
    expect(ws?.url).toBe("wss://agent.example.com/acp?acp_ticket=wsct.static.token");
    if (!ws) {
      throw new Error("Expected WebSocket");
    }

    // authenticate & authStatus
    const authPromise = client.authenticate("bearer", { token: "tok" });
    const authReq = ws.lastSent();
    expect(authReq.method).toBe("authenticate");
    ws.simulateMessage({ jsonrpc: "2.0", id: authReq.id, result: { authenticated: true } });
    expect(await authPromise).toEqual({ authenticated: true });

    const statusPromise = client.authStatus();
    const statusReq = ws.lastSent();
    expect(statusReq.method).toBe("auth/status");
    ws.simulateMessage({ jsonrpc: "2.0", id: statusReq.id, result: { authenticated: true, userId: "u-1" } });
    expect(await statusPromise).toEqual({ authenticated: true, userId: "u-1" });

    // resumeSession & forkSession
    const resumePromise = client.resumeSession("acp-1", "/ws");
    const resumeReq = ws.lastSent();
    expect(resumeReq.method).toBe("session/resume");
    ws.simulateMessage({ jsonrpc: "2.0", id: resumeReq.id, result: { sessionId: "acp-1" } });
    expect((await resumePromise).sessionId).toBe("acp-1");

    const forkPromise = client.forkSession("acp-1", { cwd: "/ws-fork" });
    const forkReq = ws.lastSent();
    expect(forkReq.method).toBe("session/fork");
    ws.simulateMessage({ jsonrpc: "2.0", id: forkReq.id, result: { sessionId: "acp-2" } });
    expect((await forkPromise).sessionId).toBe("acp-2");

    // onUpdate subscribe & unsubscribe
    const seen: string[] = [];
    const unsubscribe = client.onUpdate((update) => {
      seen.push(update.sessionUpdate);
    });
    ws.simulateMessage({
      jsonrpc: "2.0",
      method: "session/update",
      params: { sessionId: "acp-2", update: { sessionUpdate: "current_mode_update", currentModeId: "coder" } },
    });
    await flushMicrotasks();
    unsubscribe();
    ws.simulateMessage({
      jsonrpc: "2.0",
      method: "session/update",
      params: { sessionId: "acp-2", update: { sessionUpdate: "session_info_update", title: "Ignored" } },
    });
    await flushMicrotasks();
    expect(seen).toEqual(["current_mode_update"]);

    // AbortSignal cancels pending prompt request cleanly
    const controller = new AbortController();
    const abortedPrompt = client.prompt("acp-2", "Cancel me", { signal: controller.signal });
    controller.abort();
    await expect(abortedPrompt).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_REQUEST_CANCELLED,
    });

    client.close();
  });
});
