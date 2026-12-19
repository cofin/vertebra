import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ACP_PROTOCOL_VERSION,
  ACP_REQUEST_CANCELLED,
  ACP_RESOURCE_NOT_FOUND,
  ACPClient,
  ACPClientError,
  type ACPFilesystemHandler,
  type ACPPermissionOutcome,
  type ACPPermissionRequest,
  type ACPSessionUpdate,
  type ACPTerminalHandler,
  type ACPTransportMode,
  type ACPWebSocketLike,
} from "../src/acp";
import { ACPHttpTransport } from "../src/acp/http_transport";
import {
  appendQueryParameter,
  buildClientCapabilities,
  decodeSocketPayload,
  extractRpcError,
  validateConnectTokenTarget,
} from "../src/acp/parsers";
import {
  ACPClient as RootACPClient,
  type ACPFilesystemHandler as RootACPFilesystemHandler,
  type ACPTerminalHandler as RootACPTerminalHandler,
  type ACPTransportMode as RootACPTransportMode,
} from "../src/index";
import { createDeferred } from "./helpers";

class FakeWebSocket implements ACPWebSocketLike {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;

  readonly url: string;
  readonly protocols?: string | string[];
  readyState = FakeWebSocket.CONNECTING;
  binaryType?: BinaryType;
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
    const isBinary =
      payload instanceof ArrayBuffer ||
      ArrayBuffer.isView(payload) ||
      (typeof Blob !== "undefined" && payload instanceof Blob);
    const data = typeof payload === "string" || isBinary ? payload : JSON.stringify(payload);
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
    vi.unstubAllGlobals();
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
    const firstUpdateGate = createDeferred<void>();

    const client = new ACPClient("wss://agent.example.com/acp", {
      onUpdate: async (update, sessionId) => {
        if (update.sessionUpdate === "agent_message_chunk" && update.content && !Array.isArray(update.content)) {
          const text = update.content.text ?? "";
          if (text === "first ") {
            await firstUpdateGate.promise;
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

    firstUpdateGate.resolve();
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

  it("advertises client fs/terminal capabilities only when handlers are registered and not disabled", async () => {
    expect(buildClientCapabilities({ fs: { readTextFile: true, writeTextFile: true }, terminal: true })).toEqual({
      fs: { readTextFile: false, writeTextFile: false },
      terminal: false,
    });

    const readOnlyFs: ACPFilesystemHandler = {
      readTextFile: async ({ path }) => path,
    };
    expect(buildClientCapabilities(undefined, { filesystemHandler: readOnlyFs })).toEqual({
      fs: { readTextFile: true, writeTextFile: false },
      terminal: false,
    });

    const fullFs: ACPFilesystemHandler = {
      readTextFile: async ({ path }) => ({ content: path }),
      writeTextFile: async () => undefined,
    };
    const terminalHandler: ACPTerminalHandler = {
      create: async () => "term-1",
      output: async () => ({ output: "ok" }),
      waitForExit: async () => ({ exitCode: 0 }),
      kill: async () => undefined,
      release: async () => undefined,
    };

    expect(
      buildClientCapabilities(
        { fs: { writeTextFile: false }, terminal: true },
        { filesystemHandler: fullFs, terminalHandler },
      ),
    ).toEqual({
      fs: { readTextFile: true, writeTextFile: false },
      terminal: true,
    });

    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const client = new ACPClient("wss://agent.example.com/acp", {
      filesystemHandler: fullFs,
      terminalHandler,
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });
    const initPromise = client.initialize();
    await vi.waitFor(() => {
      expect(ws.sentFrames.length).toBe(1);
    });
    expect(ws.lastSent().params).toMatchObject({
      clientCapabilities: {
        fs: { readTextFile: true, writeTextFile: true },
        terminal: true,
      },
    });
    ws.simulateMessage({
      jsonrpc: "2.0",
      id: ws.lastSent().id,
      result: { protocolVersion: 1, agentCapabilities: {} },
    });
    await initPromise;
    client.close();
  });

  it("dispatches fs/* and terminal/* server RPCs and rejects absent handlers with -32601", async () => {
    const writes: Array<{ sessionId: string; path: string; content: string }> = [];
    const terminalCalls: string[] = [];
    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const client = new ACPClient("wss://agent.example.com/acp", {
      filesystemHandler: {
        readTextFile: async ({ sessionId, path, line, limit }) => {
          if (path === "/missing") {
            throw new ACPClientError("File not found", { code: ACP_RESOURCE_NOT_FOUND });
          }
          if (path === "/obj") {
            return { content: `${sessionId}:obj` };
          }
          return `${sessionId}:${path}:${line ?? 0}:${limit ?? 0}`;
        },
        writeTextFile: async (params) => {
          writes.push(params);
        },
      },
      terminalHandler: {
        create: async ({ command, args, cwd }) => {
          terminalCalls.push(`create:${command}:${(args ?? []).join(",")}:${cwd ?? ""}`);
          return "term-42";
        },
        output: async ({ terminalId }) => {
          terminalCalls.push(`output:${terminalId}`);
          return { output: "hello\n", truncated: false };
        },
        waitForExit: async ({ terminalId }) => {
          terminalCalls.push(`wait:${terminalId}`);
          return { exitCode: 0, signal: null };
        },
        kill: async ({ terminalId }) => {
          terminalCalls.push(`kill:${terminalId}`);
        },
        release: async ({ terminalId }) => {
          terminalCalls.push(`release:${terminalId}`);
        },
      },
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });
    await client.connect();

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: 1,
      method: "fs/read_text_file",
      params: { sessionId: "s-1", path: "/app/main.ts", line: 10, limit: 5 },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: 1, result: { content: "s-1:/app/main.ts:10:5" } });

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: 2,
      method: "fs/read_text_file",
      params: { sessionId: "s-1", path: "/obj" },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: 2, result: { content: "s-1:obj" } });

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: 3,
      method: "fs/read_text_file",
      params: { sessionId: "s-1", path: "/missing" },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: 3,
      error: { code: ACP_RESOURCE_NOT_FOUND, message: "File not found" },
    });

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: 4,
      method: "fs/write_text_file",
      params: { sessionId: "s-1", path: "/app/out.txt", content: "updated" },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: 4, result: {} });
    expect(writes).toEqual([{ sessionId: "s-1", path: "/app/out.txt", content: "updated" }]);

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: 5,
      method: "terminal/create",
      params: { sessionId: "s-1", command: "pytest", args: ["-q"], cwd: "/repo" },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: 5, result: { terminalId: "term-42" } });

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: 6,
      method: "terminal/output",
      params: { sessionId: "s-1", terminalId: "term-42" },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: 6, result: { output: "hello\n", truncated: false } });

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: 7,
      method: "terminal/wait_for_exit",
      params: { sessionId: "s-1", terminalId: "term-42" },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: 7, result: { exitCode: 0, signal: null } });

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: 8,
      method: "terminal/kill",
      params: { sessionId: "s-1", terminalId: "term-42" },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: 8, result: {} });

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: 9,
      method: "terminal/release",
      params: { sessionId: "s-1", terminalId: "term-42" },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: 9, result: {} });
    expect(terminalCalls).toEqual([
      "create:pytest:-q:/repo",
      "output:term-42",
      "wait:term-42",
      "kill:term-42",
      "release:term-42",
    ]);
    client.close();

    const { client: bareClient, ws: bareWs } = await connectedClient();
    for (const [idx, method] of [
      "fs/read_text_file",
      "fs/write_text_file",
      "terminal/create",
      "terminal/output",
      "terminal/wait_for_exit",
      "terminal/kill",
      "terminal/release",
    ].entries()) {
      bareWs.simulateMessage({ jsonrpc: "2.0", id: 100 + idx, method, params: {} });
      await flushMicrotasks();
      expect(bareWs.lastSent()).toEqual({
        jsonrpc: "2.0",
        id: 100 + idx,
        error: { code: -32601, message: `Unsupported client RPC method: ${method}` },
      });
    }
    bareClient.close();
  });

  it("enforces WSS, loopback, credential, and origin guards when connectToken is configured", async () => {
    expect(() => appendQueryParameter("://not valid", "connect_token", "tok")).toThrow(TypeError);
    expect(() => appendQueryParameter("/relative/acp", "connect_token", "tok")).toThrow(TypeError);

    const tokenFactory = vi.fn(async () => "wsct.secret");

    for (const badUrl of [
      "ws://agent.example.com/acp",
      "ws://127.0.0.1:8000/acp",
      "ws://localhost:8000/acp",
      "ws://[::1]:8000/acp",
      "wss://user:pass@agent.example.com/acp",
      "://invalid-url",
    ]) {
      const client = new ACPClient(badUrl, {
        connectToken: tokenFactory,
        webSocketFactory: () => new FakeWebSocket(badUrl),
      });
      await expect(client.connect()).rejects.toThrow(TypeError);
    }
    expect(tokenFactory).not.toHaveBeenCalled();

    const remoteLoopbackClient = new ACPClient("ws://agent.example.com/acp", {
      connectToken: tokenFactory,
      allowInsecureLoopback: true,
      webSocketFactory: (url) => new FakeWebSocket(url),
    });
    await expect(remoteLoopbackClient.connect()).rejects.toThrow(TypeError);
    expect(tokenFactory).not.toHaveBeenCalled();

    const disallowedOriginClient = new ACPClient("wss://agent.example.com/acp", {
      connectToken: tokenFactory,
      allowedOrigins: ["https://other.example.com"],
      webSocketFactory: (url) => new FakeWebSocket(url),
    });
    await expect(disallowedOriginClient.connect()).rejects.toThrow(TypeError);
    expect(tokenFactory).not.toHaveBeenCalled();

    for (const loopbackUrl of ["ws://localhost:8000/acp", "ws://127.0.0.1:8000/acp", "ws://[::1]:8000/acp"]) {
      const sockets: FakeWebSocket[] = [];
      const localClient = new ACPClient(loopbackUrl, {
        connectToken: "wsct.local",
        allowInsecureLoopback: true,
        webSocketFactory: (url) => {
          const ws = new FakeWebSocket(url);
          sockets.push(ws);
          queueMicrotask(() => ws.simulateOpen());
          return ws;
        },
      });
      await localClient.connect();
      expect(sockets[0]?.url).toBe(`${loopbackUrl}?connect_token=wsct.local`);
      localClient.close();
    }

    vi.stubGlobal("location", {
      href: "https://app.example.com/workspace",
      origin: "https://app.example.com",
    });

    const crossOriginClient = new ACPClient("wss://other.example.com/acp", {
      connectToken: tokenFactory,
      webSocketFactory: (url) => new FakeWebSocket(url),
    });
    await expect(crossOriginClient.connect()).rejects.toThrow(TypeError);
    expect(tokenFactory).not.toHaveBeenCalled();

    const relativeSockets: FakeWebSocket[] = [];
    const sameOriginClient = new ACPClient("/acp", {
      connectToken: tokenFactory,
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        relativeSockets.push(ws);
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });
    await sameOriginClient.connect();
    expect(relativeSockets[0]?.url).toBe("wss://app.example.com/acp?connect_token=wsct.secret");
    expect(tokenFactory).toHaveBeenCalledTimes(1);
    sameOriginClient.close();

    expect(
      validateConnectTokenTarget("https://agent.example.com/acp", {
        allowedOrigins: ["https://agent.example.com"],
      }),
    ).toBe("wss://agent.example.com/acp");
  });

  it("configures arraybuffer binaryType and decodes ArrayBuffer, Uint8Array, and Blob frames in order", async () => {
    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const seen: string[] = [];
    const client = new ACPClient("wss://agent.example.com/acp", {
      onUpdate: (update) => {
        seen.push(chunkText(update) ?? "");
      },
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });
    await client.connect();
    expect(ws.binaryType).toBe("arraybuffer");

    const encoder = new TextEncoder();
    const mkUpdate = (text: string) =>
      JSON.stringify({
        jsonrpc: "2.0",
        method: "session/update",
        params: {
          sessionId: "s-bin",
          update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } },
        },
      });

    ws.simulateMessage(encoder.encode(mkUpdate("arraybuffer")).buffer);
    ws.simulateMessage(encoder.encode(mkUpdate("uint8")));
    ws.simulateMessage(new Blob([mkUpdate("blob")], { type: "application/json" }));
    ws.simulateMessage(mkUpdate("after-blob"));

    await vi.waitFor(() => {
      expect(seen).toEqual(["arraybuffer", "uint8", "blob", "after-blob"]);
    });

    const promptPromise = client.prompt("s-bin", "ping");
    const req = ws.lastSent();
    ws.simulateMessage(new Blob([JSON.stringify({ jsonrpc: "2.0", id: req.id, result: { stopReason: "end_turn" } })]));
    expect((await promptPromise).stopReason).toBe("end_turn");
    client.close();

    let roReadyState = FakeWebSocket.CONNECTING;
    const readOnlySocket: ACPWebSocketLike = {
      get readyState(): number {
        return roReadyState;
      },
      onopen: null,
      onclose: null,
      onerror: null,
      onmessage: null,
      send: () => undefined,
      close: () => undefined,
      get binaryType(): BinaryType {
        return "blob";
      },
    };
    const roClient = new ACPClient("wss://agent.example.com/acp", {
      webSocketFactory: () => {
        queueMicrotask(() => {
          roReadyState = FakeWebSocket.OPEN;
          readOnlySocket.onopen?.call(readOnlySocket as unknown as WebSocket, new Event("open"));
        });
        return readOnlySocket;
      },
    });
    await roClient.connect();
    expect(roClient.isConnected).toBe(true);
    roClient.close();
  });

  it("sends session/cancel when aborting prompt or loadSession and supports AbortSignal on connect", async () => {
    const connectWs = new FakeWebSocket("wss://agent.example.com/acp");
    const connectController = new AbortController();
    const abortedConnectClient = new ACPClient("wss://agent.example.com/acp", {
      webSocketFactory: () => connectWs,
    });
    const connectPromise = abortedConnectClient.connect(connectController.signal);
    connectController.abort();
    await expect(connectPromise).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_REQUEST_CANCELLED,
    });
    expect(connectWs.closedWith).toEqual({ code: 1000, reason: "Connection aborted" });

    const preAborted = new AbortController();
    preAborted.abort();
    const factorySpy = vi.fn(() => new FakeWebSocket("wss://agent.example.com/acp"));
    const preAbortedClient = new ACPClient("wss://agent.example.com/acp", { webSocketFactory: factorySpy });
    await expect(preAbortedClient.connect(preAborted.signal)).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_REQUEST_CANCELLED,
    });
    expect(factorySpy).not.toHaveBeenCalled();

    const { client, ws } = await connectedClient();

    const promptController = new AbortController();
    const promptPromise = client.prompt("sess-prompt", "Cancel turn", { signal: promptController.signal });
    promptController.abort();
    await expect(promptPromise).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_REQUEST_CANCELLED,
    });
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      method: "session/cancel",
      params: { sessionId: "sess-prompt" },
    });

    const loadController = new AbortController();
    const loadPromise = client.loadSession("sess-load", "/workspace", { signal: loadController.signal });
    loadController.abort();
    await expect(loadPromise).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_REQUEST_CANCELLED,
    });
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      method: "session/cancel",
      params: { sessionId: "sess-load" },
    });

    const sentCountBeforePreAbort = ws.sentFrames.length;
    await expect(client.prompt("sess-pre", "Never sent", { signal: preAborted.signal })).rejects.toMatchObject({
      code: ACP_REQUEST_CANCELLED,
    });
    expect(ws.sentFrames.length).toBe(sentCountBeforePreAbort);

    client.close();
  });

  it("supports Streamable HTTP POST/GET SSE/DELETE lifecycle and SSE POST responses", async () => {
    const modeCheck: ACPTransportMode = "http";
    const rootModeCheck: RootACPTransportMode = modeCheck;
    const fsCheck: ACPFilesystemHandler | RootACPFilesystemHandler = {};
    const termCheck: ACPTerminalHandler | RootACPTerminalHandler | undefined = undefined;
    expect([rootModeCheck, fsCheck, termCheck]).toHaveLength(3);

    const encoder = new TextEncoder();
    let getController: ReadableStreamDefaultController<Uint8Array> | undefined;
    let getAborted = false;
    const requests: Array<{ url: string; method: string; headers: Record<string, string>; body: string | null }> = [];

    const handleMockPost = (rpc: Record<string, unknown>): Response => {
      if (rpc.id === undefined) {
        return new Response(null, { status: 202, headers: { "acp-session-id": "acp-http-sess-1" } });
      }
      if (rpc.method === "initialize") {
        return new Response(
          JSON.stringify({
            jsonrpc: "2.0",
            id: rpc.id,
            result: { protocolVersion: 1, agentCapabilities: { loadSession: true } },
          }),
          {
            status: 200,
            headers: { "content-type": "application/json", "acp-session-id": "acp-http-sess-1" },
          },
        );
      }
      if (rpc.method === "session/new") {
        return new Response(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, result: { sessionId: "acp-s1" } }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }
      if (rpc.method === "session/prompt") {
        const sseBody = [
          `id: evt-p1\nevent: message\ndata: ${JSON.stringify({
            jsonrpc: "2.0",
            method: "session/update",
            params: {
              sessionId: "acp-s1",
              update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "hi " } },
            },
          })}\n\n`,
          `id: evt-p2\nevent: message\ndata: ${JSON.stringify({
            jsonrpc: "2.0",
            id: rpc.id,
            result: { stopReason: "end_turn" },
          })}\n\n`,
        ].join("");
        return new Response(sseBody, { status: 200, headers: { "content-type": "text/event-stream" } });
      }
      return new Response(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, result: {} }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    };

    const mockFetch: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = (init?.method ?? "GET").toUpperCase();
      const headersObj = Object.fromEntries(new Headers(init?.headers).entries());
      const body = typeof init?.body === "string" ? init.body : null;
      requests.push({ url, method, headers: headersObj, body });

      if (method === "GET") {
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            getController = controller;
          },
        });
        init?.signal?.addEventListener(
          "abort",
          () => {
            getAborted = true;
            try {
              getController?.close();
            } catch {
              // Stream already closed.
            }
          },
          { once: true },
        );
        return new Response(stream, {
          status: 200,
          headers: { "content-type": "text/event-stream", "acp-session-id": "acp-http-sess-1" },
        });
      }
      if (method === "DELETE") {
        return new Response(null, { status: 204 });
      }
      return handleMockPost(JSON.parse(body ?? "{}") as Record<string, unknown>);
    };

    const updates: string[] = [];
    const client = new RootACPClient("https://agent.example.com/acp", {
      transport: "http",
      headers: { Authorization: "Bearer test-token-placeholder" },
      fetch: mockFetch,
      onUpdate: (update) => {
        if (update.sessionUpdate === "agent_message_chunk" && update.content && !Array.isArray(update.content)) {
          updates.push(update.content.text ?? "");
        }
      },
    });

    const init = await client.initialize();
    expect(init.protocolVersion).toBe(ACP_PROTOCOL_VERSION);
    expect(client.isConnected).toBe(true);

    expect(requests[0]).toMatchObject({
      url: "https://agent.example.com/acp",
      method: "POST",
      headers: {
        authorization: "Bearer test-token-placeholder",
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
      },
    });
    expect(requests[0]?.headers["acp-session-id"]).toBeUndefined();

    await vi.waitFor(() => {
      expect(requests.some((req) => req.method === "GET")).toBe(true);
    });
    const getReq = requests.find((req) => req.method === "GET");
    expect(getReq?.headers).toMatchObject({
      authorization: "Bearer test-token-placeholder",
      accept: "text/event-stream",
      "acp-session-id": "acp-http-sess-1",
    });

    getController?.enqueue(
      encoder.encode(
        `id: evt-1\nevent: message\ndata: ${JSON.stringify({
          jsonrpc: "2.0",
          method: "session/update",
          params: {
            sessionId: "acp-s1",
            update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "sse-" } },
          },
        })}\n\n`,
      ),
    );
    await vi.waitFor(() => {
      expect(updates).toEqual(["sse-"]);
    });

    const session = await client.newSession("/workspace");
    expect(session.sessionId).toBe("acp-s1");
    expect(requests[requests.length - 1]?.headers["acp-session-id"]).toBe("acp-http-sess-1");

    const promptResult = await client.prompt("acp-s1", "hello");
    expect(promptResult.stopReason).toBe("end_turn");
    expect(updates).toEqual(["sse-", "hi "]);

    await client.cancel("acp-s1");
    const cancelReq = requests[requests.length - 1];
    expect(cancelReq?.method).toBe("POST");
    expect(cancelReq?.headers["acp-session-id"]).toBe("acp-http-sess-1");
    expect(JSON.parse(cancelReq?.body ?? "{}")).toEqual({
      jsonrpc: "2.0",
      method: "session/cancel",
      params: { sessionId: "acp-s1" },
    });

    client.close();
    await flushMicrotasks();

    expect(getAborted).toBe(true);
    expect(client.isClosed).toBe(true);
    const deleteReq = requests[requests.length - 1];
    expect(deleteReq).toMatchObject({
      url: "https://agent.example.com/acp",
      method: "DELETE",
      headers: {
        authorization: "Bearer test-token-placeholder",
        "acp-session-id": "acp-http-sess-1",
      },
    });
  });

  it("falls back to Streamable HTTP in auto mode only for HTTP-capable targets", async () => {
    const methods: string[] = [];
    const onClose = vi.fn();
    const mockFetch: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const method = (init?.method ?? "GET").toUpperCase();
      methods.push(`${method}:${url}`);
      if (method === "GET") {
        return new Response(new ReadableStream(), { status: 200, headers: { "content-type": "text/event-stream" } });
      }
      if (method === "DELETE") {
        return new Response(null, { status: 204 });
      }
      const rpc = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
      return new Response(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, result: { protocolVersion: 1 } }), {
        status: 200,
        headers: { "content-type": "application/json", "acp-session-id": "auto-sess-1" },
      });
    };

    const client = new ACPClient("https://agent.example.com/acp", {
      transport: "auto",
      fetch: mockFetch,
      onClose,
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        queueMicrotask(() => ws.simulateClose(1006, "Upgrade Required"));
        return ws;
      },
    });

    const init = await client.initialize();
    expect(init.protocolVersion).toBe(1);
    expect(client.isConnected).toBe(true);
    expect(onClose).not.toHaveBeenCalled();
    expect(methods).toContain("POST:https://agent.example.com/acp");
    expect(methods).toContain("GET:https://agent.example.com/acp");
    client.close();
    expect(onClose).toHaveBeenCalledTimes(1);

    const wsOnlyClient = new ACPClient("wss://agent.example.com/acp", {
      transport: "auto",
      fetch: mockFetch,
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        queueMicrotask(() => ws.simulateClose(1006, "WS failed"));
        return ws;
      },
    });
    await expect(wsOnlyClient.connect()).rejects.toBeInstanceOf(ACPClientError);
    expect(wsOnlyClient.isClosed).toBe(true);
  });

  it("reconnects unexpected WebSocket and HTTP SSE closures with Last-Event-ID and maxReconnectAttempts", async () => {
    vi.useFakeTimers();

    const sockets: FakeWebSocket[] = [];
    const wsOnReconnect = vi.fn();
    const wsOnClose = vi.fn();
    const wsClient = new ACPClient("wss://agent.example.com/acp", {
      autoReconnect: true,
      maxReconnectAttempts: 2,
      onReconnect: wsOnReconnect,
      onClose: wsOnClose,
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        sockets.push(ws);
        return ws;
      },
    });

    const firstConnect = wsClient.connect();
    await vi.runAllTicks();
    sockets[0]?.simulateOpen();
    await firstConnect;
    expect(wsClient.isConnected).toBe(true);
    expect(wsOnReconnect).not.toHaveBeenCalled();

    sockets[0]?.simulateClose(1006, "Dropped");
    expect(wsClient.isConnected).toBe(false);
    expect(wsClient.isClosed).toBe(false);
    expect(wsOnClose).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(1000);
    expect(sockets).toHaveLength(2);
    sockets[1]?.simulateOpen();
    await flushMicrotasks();
    expect(wsClient.isConnected).toBe(true);
    expect(wsOnReconnect).toHaveBeenCalledTimes(1);

    sockets[1]?.simulateClose(1006, "Dropped again");
    expect(wsClient.isClosed).toBe(false);
    expect(sockets).toHaveLength(2);
    const manualReconnect = wsClient.connect();
    expect(sockets).toHaveLength(3);
    sockets[2]?.simulateOpen();
    await manualReconnect;
    expect(wsClient.isConnected).toBe(true);
    expect(wsOnReconnect).toHaveBeenCalledTimes(2);

    sockets[2]?.simulateClose(1006, "Gone");
    await vi.advanceTimersByTimeAsync(1000);
    sockets[3]?.simulateClose(1006, "Retry 1 failed");
    await flushMicrotasks();
    await vi.advanceTimersByTimeAsync(2000);
    sockets[4]?.simulateClose(1006, "Retry 2 failed");
    await flushMicrotasks();
    expect(wsClient.isClosed).toBe(true);
    expect(wsOnClose).toHaveBeenCalledTimes(1);

    const encoder = new TextEncoder();
    const sseGetHeaders: Array<Record<string, string>> = [];
    let getAttempt = 0;
    const httpUpdates: string[] = [];
    const httpOnReconnect = vi.fn();

    const httpFetch: typeof fetch = async (_input, init) => {
      const method = (init?.method ?? "GET").toUpperCase();
      const headersObj: Record<string, string> = {};
      if (init?.headers) {
        for (const [k, v] of new Headers(init.headers).entries()) {
          headersObj[k] = v;
        }
      }
      if (method === "DELETE") {
        return new Response(null, { status: 204 });
      }
      if (method === "POST") {
        const rpc = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
        return new Response(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, result: { protocolVersion: 1 } }), {
          status: 200,
          headers: { "content-type": "application/json", "acp-session-id": "http-reconn-1" },
        });
      }
      sseGetHeaders.push(headersObj);
      getAttempt += 1;
      if (getAttempt === 1) {
        const stream1 = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(
              encoder.encode(
                `id: evt-10\nevent: message\ndata: ${JSON.stringify({
                  jsonrpc: "2.0",
                  method: "session/update",
                  params: {
                    sessionId: "s1",
                    update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "first" } },
                  },
                })}\n\n`,
              ),
            );
            controller.close();
          },
        });
        return new Response(stream1, { status: 200, headers: { "content-type": "text/event-stream" } });
      }
      const stream2 = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(
            encoder.encode(
              `id: evt-11\nevent: message\ndata: ${JSON.stringify({
                jsonrpc: "2.0",
                method: "session/update",
                params: {
                  sessionId: "s1",
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "second" } },
                },
              })}\n\n`,
            ),
          );
          init?.signal?.addEventListener("abort", () => {
            try {
              controller.close();
            } catch {
              // Stream already closed.
            }
          });
        },
      });
      return new Response(stream2, { status: 200, headers: { "content-type": "text/event-stream" } });
    };

    const httpClient = new ACPClient("https://agent.example.com/acp", {
      transport: "http",
      autoReconnect: true,
      maxReconnectAttempts: 3,
      fetch: httpFetch,
      onReconnect: httpOnReconnect,
      onUpdate: (update) => {
        if (update.sessionUpdate === "agent_message_chunk" && update.content && !Array.isArray(update.content)) {
          httpUpdates.push(update.content.text ?? "");
        }
      },
    });

    await httpClient.initialize();
    await vi.runAllTicks();
    await flushMicrotasks();
    expect(httpUpdates).toEqual(["first"]);
    expect(httpOnReconnect).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(1000);
    await flushMicrotasks();
    expect(sseGetHeaders).toHaveLength(2);
    expect(sseGetHeaders[1]?.["acp-session-id"]).toBe("http-reconn-1");
    expect(sseGetHeaders[1]?.["last-event-id"]).toBe("evt-10");
    expect(httpOnReconnect).toHaveBeenCalledTimes(1);
    expect(httpUpdates).toEqual(["first", "second"]);

    httpClient.close();
  });

  it("normalizes HTTP/relative URLs for auto sockets, falls back on createSocket errors, and keeps connectToken guards strict", async () => {
    const socketUrls: string[] = [];
    const fetchSpy = vi.fn<typeof fetch>(async (_input, init) => {
      const method = (init?.method ?? "GET").toUpperCase();
      if (method === "GET") {
        return new Response(new ReadableStream(), { status: 200, headers: { "content-type": "text/event-stream" } });
      }
      if (method === "DELETE") {
        return new Response(null, { status: 204 });
      }
      const rpc = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
      return new Response(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, result: { protocolVersion: 1 } }), {
        status: 200,
        headers: { "content-type": "application/json", "acp-session-id": "auto-sync-err" },
      });
    });

    const httpsAutoClient = new ACPClient("https://agent.example.com/acp", {
      transport: "auto",
      fetch: fetchSpy,
      webSocketFactory: (url) => {
        socketUrls.push(url);
        throw new SyntaxError("WebSocket rejected synchronously");
      },
    });
    const initResult = await httpsAutoClient.initialize();
    expect(initResult.protocolVersion).toBe(1);
    expect(socketUrls).toEqual(["wss://agent.example.com/acp"]);
    expect(httpsAutoClient.isConnected).toBe(true);
    httpsAutoClient.close();

    vi.stubGlobal("location", {
      href: "https://app.example.com/workspace",
      origin: "https://app.example.com",
    });
    const relativeSocketUrls: string[] = [];
    const relativeAutoClient = new ACPClient("/acp", {
      transport: "auto",
      fetch: fetchSpy,
      webSocketFactory: (url) => {
        relativeSocketUrls.push(url);
        throw new DOMException("WS unavailable", "SecurityError");
      },
    });
    await relativeAutoClient.connect();
    expect(relativeSocketUrls).toEqual(["wss://app.example.com/acp"]);
    expect(relativeAutoClient.isConnected).toBe(true);
    relativeAutoClient.close();

    const guardedFetch = vi.fn<typeof fetch>();
    const badOriginClient = new ACPClient("https://other.example.com/acp", {
      transport: "auto",
      connectToken: "wsct.secret",
      fetch: guardedFetch,
      webSocketFactory: () => new FakeWebSocket("wss://other.example.com/acp"),
    });
    await expect(badOriginClient.connect()).rejects.toThrow(TypeError);
    expect(guardedFetch).not.toHaveBeenCalled();

    const insecureHttpClient = new ACPClient("http://agent.example.com/acp", {
      transport: "auto",
      connectToken: "wsct.secret",
      allowedOrigins: ["http://agent.example.com"],
      fetch: guardedFetch,
      webSocketFactory: () => new FakeWebSocket("ws://agent.example.com/acp"),
    });
    await expect(insecureHttpClient.connect()).rejects.toThrow(TypeError);
    expect(guardedFetch).not.toHaveBeenCalled();
  });

  it("retries HTTP SSE reconnect when 200 OK has response.body === null and reschedules failed manual connect during reconnect", async () => {
    vi.useFakeTimers();

    const encoder = new TextEncoder();
    let getAttempt = 0;
    const sseOnReconnect = vi.fn();
    const sseOnClose = vi.fn();
    const sseUpdates: string[] = [];

    const sseFetch: typeof fetch = async (_input, init) => {
      const method = (init?.method ?? "GET").toUpperCase();
      if (method === "DELETE") {
        return new Response(null, { status: 204 });
      }
      if (method === "POST") {
        const rpc = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
        return new Response(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, result: { protocolVersion: 1 } }), {
          status: 200,
          headers: { "content-type": "application/json", "acp-session-id": "http-null-body" },
        });
      }
      getAttempt += 1;
      if (getAttempt === 1) {
        return new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              controller.close();
            },
          }),
          { status: 200, headers: { "content-type": "text/event-stream" } },
        );
      }
      if (getAttempt === 2) {
        return new Response(null, { status: 200, headers: { "content-type": "text/event-stream" } });
      }
      const stream3 = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(
            encoder.encode(
              `id: evt-3\nevent: message\ndata: ${JSON.stringify({
                jsonrpc: "2.0",
                method: "session/update",
                params: {
                  sessionId: "s1",
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "recovered" } },
                },
              })}\n\n`,
            ),
          );
          init?.signal?.addEventListener("abort", () => {
            try {
              controller.close();
            } catch {
              // Stream already closed.
            }
          });
        },
      });
      return new Response(stream3, { status: 200, headers: { "content-type": "text/event-stream" } });
    };

    const sseClient = new ACPClient("https://agent.example.com/acp", {
      transport: "http",
      autoReconnect: true,
      maxReconnectAttempts: 3,
      fetch: sseFetch,
      onReconnect: sseOnReconnect,
      onClose: sseOnClose,
      onUpdate: (update) => {
        if (update.sessionUpdate === "agent_message_chunk" && update.content && !Array.isArray(update.content)) {
          sseUpdates.push(update.content.text ?? "");
        }
      },
    });

    await sseClient.initialize();
    await flushMicrotasks();

    await vi.advanceTimersToNextTimerAsync();
    await flushMicrotasks();
    expect(getAttempt).toBe(2);
    expect(sseClient.isConnected).toBe(false);
    expect(sseClient.isClosed).toBe(false);
    expect(sseOnReconnect).not.toHaveBeenCalled();

    await vi.advanceTimersToNextTimerAsync();
    await flushMicrotasks();
    expect(getAttempt).toBe(3);
    expect(sseClient.isConnected).toBe(true);
    expect(sseOnReconnect).toHaveBeenCalledTimes(1);
    expect(sseUpdates).toEqual(["recovered"]);
    sseClient.close();

    const sockets: FakeWebSocket[] = [];
    const onReconnect = vi.fn();
    const wsClient = new ACPClient("wss://agent.example.com/acp", {
      autoReconnect: true,
      maxReconnectAttempts: 2,
      onReconnect,
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        sockets.push(ws);
        return ws;
      },
    });

    const first = wsClient.connect();
    sockets[0]?.simulateOpen();
    await first;

    sockets[0]?.simulateClose(1006, "Dropped");
    expect(wsClient.isClosed).toBe(false);

    const manualConnect = wsClient.connect();
    expect(sockets).toHaveLength(2);
    sockets[1]?.simulateClose(1006, "Manual retry failed");
    await expect(manualConnect).rejects.toBeInstanceOf(ACPClientError);
    expect(wsClient.isClosed).toBe(false);

    await vi.advanceTimersToNextTimerAsync();
    expect(sockets).toHaveLength(3);
    sockets[2]?.simulateOpen();
    await flushMicrotasks();
    expect(wsClient.isConnected).toBe(true);
    expect(onReconnect).toHaveBeenCalledTimes(1);
    wsClient.close();
  });

  it("preserves receiver `this` for stateful class ACPFilesystemHandler and ACPTerminalHandler", async () => {
    class StatefulFilesystemHandler implements ACPFilesystemHandler {
      private readonly prefix = "fs:";
      private readonly files = new Map<string, string>([["/tmp/a.txt", "hello"]]);

      async readTextFile(params: { sessionId: string; path: string }) {
        return { content: `${this.prefix}${this.files.get(params.path) ?? ""}` };
      }

      async writeTextFile(params: { sessionId: string; path: string; content: string }) {
        this.files.set(params.path, params.content);
      }
    }

    class StatefulTerminalHandler implements ACPTerminalHandler {
      private readonly tag = "term";
      private counter = 0;

      async create(params: { sessionId: string; command: string }) {
        this.counter += 1;
        return { terminalId: `${this.tag}-${this.counter}:${params.command}` };
      }

      async output(params: { sessionId: string; terminalId: string }) {
        return { output: `${this.tag}:${params.terminalId}`, truncated: false };
      }

      async waitForExit(_params: { sessionId: string; terminalId: string }) {
        return { exitCode: this.counter > 0 ? 0 : 1, signal: null };
      }

      async kill(_params: { sessionId: string; terminalId: string }) {
        this.counter += 10;
      }

      async release(_params: { sessionId: string; terminalId: string }) {
        this.counter = 0;
      }
    }

    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const fsHandler = new StatefulFilesystemHandler();
    const termHandler = new StatefulTerminalHandler();
    const client = new ACPClient("wss://agent.example.com/acp", {
      filesystemHandler: fsHandler,
      terminalHandler: termHandler,
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });
    await client.connect();

    ws.simulateMessage({ jsonrpc: "2.0", id: "r1", method: "fs/read_text_file", params: { path: "/tmp/a.txt" } });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: "r1", result: { content: "fs:hello" } });

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: "r2",
      method: "fs/write_text_file",
      params: { path: "/tmp/b.txt", content: "world" },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: "r2", result: {} });

    ws.simulateMessage({ jsonrpc: "2.0", id: "r3", method: "fs/read_text_file", params: { path: "/tmp/b.txt" } });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: "r3", result: { content: "fs:world" } });

    ws.simulateMessage({ jsonrpc: "2.0", id: "t1", method: "terminal/create", params: { command: "echo" } });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: "t1", result: { terminalId: "term-1:echo" } });

    ws.simulateMessage({ jsonrpc: "2.0", id: "t2", method: "terminal/output", params: { terminalId: "term-1:echo" } });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: "t2",
      result: { output: "term:term-1:echo", truncated: false },
    });

    ws.simulateMessage({
      jsonrpc: "2.0",
      id: "t3",
      method: "terminal/wait_for_exit",
      params: { terminalId: "term-1:echo" },
    });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: "t3", result: { exitCode: 0, signal: null } });

    ws.simulateMessage({ jsonrpc: "2.0", id: "t4", method: "terminal/kill", params: { terminalId: "term-1:echo" } });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: "t4", result: {} });

    ws.simulateMessage({ jsonrpc: "2.0", id: "t5", method: "terminal/release", params: { terminalId: "term-1:echo" } });
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: "t5", result: {} });

    client.close();
  });

  it("rejects in-flight WebSocket connect() immediately when close() is called and clears connect timer", async () => {
    vi.useFakeTimers();
    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const client = new ACPClient("wss://agent.example.com/acp", {
      connectTimeoutMs: 30_000,
      webSocketFactory: () => ws,
    });

    const connectPromise = client.connect();
    expect(vi.getTimerCount()).toBe(1);

    client.close(1000, "Cancelled");
    expect(vi.getTimerCount()).toBe(0);
    await expect(connectPromise).rejects.toMatchObject({
      code: ACP_REQUEST_CANCELLED,
      message: "ACP client closed",
    });
    expect(client.isClosed).toBe(true);
  });

  it("times out HTTP notifications, replies, and DELETE cleanup via requestTimeoutMs", async () => {
    vi.useFakeTimers();
    const signals: AbortSignal[] = [];
    const client = new ACPClient("https://agent.example.com/acp", {
      transport: "http",
      requestTimeoutMs: 250,
      fetch: (_input, init) => {
        const body = typeof init?.body === "string" ? init.body : "";
        if (init?.method === "POST" && body.includes('"initialize"')) {
          return Promise.resolve(
            new Response(JSON.stringify({ jsonrpc: "2.0", id: 1, result: { protocolVersion: 1 } }), {
              status: 200,
              headers: { "content-type": "application/json", "acp-session-id": "sess-timeout" },
            }),
          );
        }
        if (init?.method === "GET") {
          return new Promise<Response>(() => undefined);
        }
        if (init?.signal) {
          signals.push(init.signal);
        }
        return new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => reject(new DOMException("Timed out", "AbortError")), {
            once: true,
          });
        });
      },
    });

    await client.initialize();

    const cancelPromise = client.cancel("s-1");
    const cancelRejection = expect(cancelPromise).rejects.toThrow("Timed out");
    expect(signals).toHaveLength(1);
    expect(signals[0]?.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(250);
    await cancelRejection;
    expect(signals[0]?.aborted).toBe(true);

    client.close();
    expect(signals).toHaveLength(2);
    expect(signals[1]?.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(250);
    expect(signals[1]?.aborted).toBe(true);
  });

  it("does not assign httpSseAbortController when openHttpSseConnection receives a pre-aborted signal", async () => {
    const fetchMock = vi.fn(
      async () =>
        new Response(JSON.stringify({ jsonrpc: "2.0", id: 1, result: {} }), {
          status: 200,
          headers: { "content-type": "application/json", "acp-session-id": "sess-preaborted" },
        }),
    );
    const transport = new ACPHttpTransport({
      url: "https://agent.example.com/acp",
      fetchImpl: fetchMock,
      requestTimeoutMs: 5000,
      isClosedOrManuallyClosed: () => false,
      nextRequestId: () => 1,
      setPending: () => undefined,
      takePending: () => undefined,
      processDecodedPayload: () => undefined,
      waitForNotificationQueue: async () => undefined,
      reportProtocolError: () => undefined,
      onSseOpened: () => undefined,
      onSseExit: () => undefined,
    });

    await transport.sendHttpNotification("notifications/init", {});
    expect(transport.sessionId).toBe("sess-preaborted");

    const preAborted = new AbortController();
    preAborted.abort();
    await expect(transport.openHttpSseConnection(preAborted.signal)).rejects.toMatchObject({
      code: ACP_REQUEST_CANCELLED,
    });
    expect(
      (transport as unknown as { httpSseAbortController: AbortController | null }).httpSseAbortController,
    ).toBeNull();
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });
});
