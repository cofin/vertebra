import { afterEach, describe, expect, it, vi } from "vitest";
import { ACPHttpTransport } from "../src/acp/http_transport";
import {
  appendQueryParameter,
  buildClientCapabilities,
  decodeSocketPayload,
  extractRpcError,
  isStopReason,
  isValidRequestId,
  normalizePermissionOutcome,
  optionalNullableString,
  parseAgentCapabilities,
  parseAuthMethods,
  parseConfigOptions,
  parseImplementationInfo,
  parsePermissionRequest,
  parseSessionModes,
  parseSessionUpdate,
  parseUsage,
  registerPendingRequest,
  requestKey,
  startAbortScope,
  validateConnectTokenParam,
  validateConnectTokenTarget,
  validatePositiveFinite,
} from "../src/acp/parsers";
import { JSONRPC_INTERNAL_ERROR } from "../src/acp/types";
import {
  ACP_PROTOCOL_VERSION,
  ACP_REQUEST_CANCELLED,
  ACP_RESOURCE_NOT_FOUND,
  ACP_UNSUPPORTED_PROTOCOL_VERSION,
  ACPClient,
  ACPClientError,
  type ACPFilesystemHandler,
  type ACPPermissionOutcome,
  type ACPPermissionRequest,
  type ACPSessionUpdate,
  type ACPTerminalHandler,
  type ACPWebSocketLike,
} from "../src/agent/acp";
import { createDeferred } from "./helpers";

class FakeWebSocket implements ACPWebSocketLike {
  static readonly CONNECTING = 0 as const;
  static readonly OPEN = 1 as const;
  static readonly CLOSING = 2 as const;
  static readonly CLOSED = 3 as const;

  readonly url: string;
  readonly protocols?: string | string[];
  readyState: ACPWebSocketLike["readyState"] = FakeWebSocket.CONNECTING;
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
    if (this.readyState !== FakeWebSocket.OPEN) throw new Error("Socket is not open");
    this.sentFrames.push(String(data));
  }

  close(code?: number, reason?: string): void {
    this.closedWith = { code, reason };
    this.readyState = FakeWebSocket.CLOSED;
  }

  lastSent(): Record<string, unknown> {
    const raw = this.sentFrames[this.sentFrames.length - 1];
    if (!raw) throw new Error("Expected at least one sent WebSocket frame");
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
    this.onclose?.call(this as unknown as WebSocket, { code, reason } as CloseEvent);
  }
}

async function flushMicrotasks(ticks = 6): Promise<void> {
  for (let i = 0; i < ticks; i += 1) await Promise.resolve();
}

function updateFrame(sessionId: string, text: string) {
  return {
    jsonrpc: "2.0",
    method: "session/update",
    params: { sessionId, update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } } },
  };
}

function chunkText(update: ACPSessionUpdate): string | null | undefined {
  return Array.isArray(update.content) ? undefined : update.content?.text;
}

async function connectedClient(extraOptions: Partial<ConstructorParameters<typeof ACPClient>[1]> = {}) {
  const ws = new FakeWebSocket("wss://agent.example.com/acp");
  const errors: ACPClientError[] = [];
  const client = new ACPClient(ws.url, {
    ...extraOptions,
    webSocketFactory: () => {
      queueMicrotask(() => ws.simulateOpen());
      return ws;
    },
    onProtocolError: (error) => {
      errors.push(error);
      extraOptions.onProtocolError?.(error);
    },
  });
  await client.connect();
  const chunk = (text: string, sessionId = "s") => ws.simulateMessage(updateFrame(sessionId, text));
  return { client, ws, errors, chunk };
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

  it("decodes text, binary, and sliced frames", () => {
    const bytes = new TextEncoder().encode("[δ]");
    expect(decodeSocketPayload("δ")).toBe("δ");
    expect(decodeSocketPayload(bytes.buffer)).toBe("[δ]");
    expect(decodeSocketPayload(bytes.subarray(1, -1))).toBe("δ");
    expect(decodeSocketPayload(new DataView(bytes.buffer, 1, bytes.length - 2))).toBe("δ");
    expect(decodeSocketPayload({})).toBeNull();
  });

  const originalLocation = Object.getOwnPropertyDescriptor(globalThis, "location");

  afterEach(() => {
    if (originalLocation) {
      Object.defineProperty(globalThis, "location", originalLocation);
    } else {
      Reflect.deleteProperty(globalThis, "location");
    }
  });

  it("validates request IDs, stop reasons, nullable strings, and numeric bounds", () => {
    expect(requestKey("req-1")).toBe("string:req-1");
    expect(requestKey(7)).toBe("number:7");
    expect(isValidRequestId("abc")).toBe(true);
    expect(isValidRequestId(42)).toBe(true);
    expect(isValidRequestId(3.14)).toBe(false);
    expect(isValidRequestId(null)).toBe(false);

    expect(isStopReason("end_turn")).toBe(true);
    expect(isStopReason("unknown_reason")).toBe(false);
    expect(isStopReason(123)).toBe(false);

    expect(optionalNullableString("hi")).toBe("hi");
    expect(optionalNullableString(null)).toBeNull();
    expect(optionalNullableString(99)).toBeUndefined();

    expect(validatePositiveFinite(10, "timeout")).toBe(10);
    expect(() => validatePositiveFinite(0, "timeout")).toThrow(TypeError);
    expect(() => validatePositiveFinite(-1, "timeout")).toThrow(TypeError);
    expect(() => validatePositiveFinite(Number.NaN, "timeout")).toThrow(TypeError);
    expect(() => validatePositiveFinite(Number.POSITIVE_INFINITY, "timeout")).toThrow(TypeError);
  });

  it("validates connectTokenParam and connectTokenTarget origins and protocols", () => {
    expect(validateConnectTokenParam("session_key")).toBe("session_key");
    expect(() => validateConnectTokenParam("")).toThrow(TypeError);
    expect(() => validateConnectTokenParam(" padded ")).toThrow(TypeError);
    expect(() => validateConnectTokenParam("bad&name")).toThrow(TypeError);
    expect(() => validateConnectTokenParam("token")).toThrow(TypeError);
    expect(() => validateConnectTokenParam("Authorization")).toThrow(TypeError);

    expect(() => validateConnectTokenTarget("wss://user:pass@example.com/acp")).toThrow(/embedded credentials/);
    expect(() => validateConnectTokenTarget("ws://example.com/acp")).toThrow(/requires wss/);
    expect(() => validateConnectTokenTarget("ws://localhost:8080/acp")).toThrow(/requires wss/);

    expect(
      validateConnectTokenTarget("http://127.0.0.1:8080/acp", {
        allowInsecureLoopback: true,
        allowedOrigins: ["ws://127.0.0.1:8080"],
      }),
    ).toBe("ws://127.0.0.1:8080/acp");

    expect(
      validateConnectTokenTarget("https://example.com/acp", {
        allowedOrigins: ["wss://example.com"],
      }),
    ).toBe("wss://example.com/acp");

    expect(() =>
      validateConnectTokenTarget("wss://example.com/acp", {
        allowedOrigins: ["https://other.example.com"],
      }),
    ).toThrow(/not allowed/);

    expect(() =>
      validateConnectTokenTarget("wss://example.com/acp", {
        allowedOrigins: ["ftp://example.com"],
      }),
    ).toThrow(/Invalid origin/);

    Object.defineProperty(globalThis, "location", {
      configurable: true,
      value: { origin: "https://app.example.com", href: "https://app.example.com/page" },
    });
    expect(validateConnectTokenTarget("/acp")).toBe("wss://app.example.com/acp");
    expect(() => validateConnectTokenTarget("wss://evil.example.com/acp")).toThrow(/does not match same-origin/);

    Object.defineProperty(globalThis, "location", {
      configurable: true,
      value: { origin: "null", href: "https://fallback.example.com/app" },
    });
    expect(validateConnectTokenTarget("wss://fallback.example.com/acp")).toBe("wss://fallback.example.com/acp");

    Object.defineProperty(globalThis, "location", {
      configurable: true,
      value: { origin: "null", href: "" },
    });
    expect(() => validateConnectTokenTarget("wss://fallback.example.com/acp")).toThrow(/same-origin location/);

    Reflect.deleteProperty(globalThis, "location");
    expect(appendQueryParameter("https://example.com/acp?a=1", "ticket", "xyz")).toBe(
      "wss://example.com/acp?a=1&ticket=xyz",
    );
  });

  it("decodes socket payloads across string, ArrayBuffer, typed arrays, and unsupported types", () => {
    const bytes = new TextEncoder().encode('{"ok":true}');
    expect(decodeSocketPayload("hello")).toBe("hello");
    expect(decodeSocketPayload(bytes)).toBe('{"ok":true}');
    expect(decodeSocketPayload(bytes.buffer)).toBe('{"ok":true}');
    expect(decodeSocketPayload({ not: "bytes" })).toBeNull();
  });

  it("parses implementation info, capabilities, auth methods, config options, and session modes", () => {
    expect(parseImplementationInfo(null)).toBeUndefined();
    expect(parseImplementationInfo({ version: "1.0" })).toBeUndefined();
    expect(parseImplementationInfo({ name: "agent", version: "2.0", title: null })).toEqual({
      name: "agent",
      version: "2.0",
      title: null,
    });

    expect(parseAgentCapabilities("not-object")).toEqual({});
    expect(
      parseAgentCapabilities({
        loadSession: true,
        promptCapabilities: { image: true, audio: "bad", embeddedContext: false },
        mcpCapabilities: { http: true, sse: false, stdio: 1 },
        sessionCapabilities: { list: {}, fork: null, resume: {}, close: "no" },
      }),
    ).toEqual({
      loadSession: true,
      promptCapabilities: { image: true, audio: undefined, embeddedContext: false },
      mcpCapabilities: { http: true, sse: false, stdio: undefined },
      sessionCapabilities: { list: {}, fork: null, resume: {}, close: null },
    });

    expect(parseAuthMethods("not-array")).toBeUndefined();
    expect(
      parseAuthMethods([
        { id: "oauth", name: "OAuth", description: "Sign in" },
        { id: 123, name: "Invalid" },
      ]),
    ).toEqual([{ id: "oauth", name: "OAuth", description: "Sign in" }]);

    expect(parseConfigOptions(null)).toBeUndefined();
    expect(
      parseConfigOptions([
        { id: "bad", name: "Bad", type: "text", currentValue: "x" },
        {
          id: "model",
          name: "Model",
          type: "select",
          currentValue: "fast",
          category: "runtime",
          description: null,
          options: [{ value: "fast", name: "Fast", description: "Low latency" }, { value: 1 }],
        },
        {
          id: "empty-opts",
          name: "Empty",
          type: "select",
          currentValue: "a",
          options: "not-array",
        },
      ]),
    ).toEqual([
      {
        id: "model",
        name: "Model",
        type: "select",
        currentValue: "fast",
        category: "runtime",
        description: null,
        options: [{ value: "fast", name: "Fast", description: "Low latency" }],
      },
      {
        id: "empty-opts",
        name: "Empty",
        type: "select",
        currentValue: "a",
        category: undefined,
        description: undefined,
        options: [],
      },
    ]);

    expect(parseSessionModes({})).toBeUndefined();
    expect(
      parseSessionModes({
        currentModeId: "code",
        availableModes: [{ id: "code", name: "Code", description: "Edit files" }, { id: "missing-name" }],
      }),
    ).toEqual({
      currentModeId: "code",
      availableModes: [{ id: "code", name: "Code", description: "Edit files" }],
    });
  });

  it("parses session updates across content blocks, tool calls, plans, locations, and commands", () => {
    expect(parseSessionUpdate(null)).toBeNull();
    expect(parseSessionUpdate({ sessionUpdate: "unknown" })).toBeNull();

    const fullUpdate = parseSessionUpdate({
      sessionUpdate: "tool_call_update",
      content: [
        {
          type: "content",
          content: { type: "text", text: "ok", resource: { uri: "file:///a" } },
          path: "a.ts",
          oldText: "old",
          newText: "new",
          terminalId: "term-1",
        },
        { type: "invalid" },
      ],
      toolCallId: "tc-1",
      title: "Edit",
      kind: "edit",
      status: "completed",
      rawInput: { file: "a.ts" },
      rawOutput: "done",
      locations: [{ path: "a.ts", line: 10 }, { path: "b.ts", line: null }, { path: "c.ts", line: 1.5 }, { line: 3 }],
      entries: [
        { content: "step 1", status: "completed", priority: "high" },
        { content: "step 2", status: "bad", priority: "bad" },
        { status: "pending" },
      ],
      availableCommands: [{ name: "/help", description: "Show help", input_hint: "[topic]" }, { name: "/bad" }],
      currentModeId: "code",
      configOptions: [{ id: "mode", name: "Mode", type: "select", currentValue: "auto", options: [] }],
      updatedAt: "2026-01-01T00:00:00Z",
    });

    expect(fullUpdate).toEqual({
      sessionUpdate: "tool_call_update",
      content: [
        {
          type: "content",
          content: {
            type: "text",
            text: "ok",
            data: undefined,
            mimeType: undefined,
            uri: undefined,
            name: undefined,
            title: undefined,
            description: undefined,
            resource: { uri: "file:///a" },
          },
          path: "a.ts",
          oldText: "old",
          newText: "new",
          terminalId: "term-1",
        },
      ],
      toolCallId: "tc-1",
      title: "Edit",
      kind: "edit",
      status: "completed",
      rawInput: { file: "a.ts" },
      rawOutput: "done",
      locations: [
        { path: "a.ts", line: 10 },
        { path: "b.ts", line: null },
        { path: "c.ts", line: undefined },
      ],
      entries: [
        { content: "step 1", status: "completed", priority: "high" },
        { content: "step 2", status: undefined, priority: undefined },
      ],
      availableCommands: [{ name: "/help", description: "Show help", input_hint: "[topic]" }],
      currentModeId: "code",
      configOptions: [
        {
          id: "mode",
          name: "Mode",
          type: "select",
          currentValue: "auto",
          category: undefined,
          description: undefined,
          options: [],
        },
      ],
      updatedAt: "2026-01-01T00:00:00Z",
    });

    const fallbackUpdate = parseSessionUpdate({
      sessionUpdate: "agent_message_chunk",
      content: { type: "unknown-block" },
      status: null,
      rawInput: null,
      locations: "not-array",
      entries: "not-array",
      availableCommands: "not-array",
      configOptions: "not-array",
    });
    expect(fallbackUpdate).toEqual({
      sessionUpdate: "agent_message_chunk",
      content: null,
      status: null,
      rawInput: null,
      locations: null,
      entries: null,
      availableCommands: null,
      configOptions: null,
    });
  });

  it("parses usage, permission requests/outcomes, client capabilities, and RPC errors", () => {
    expect(parseUsage("bad")).toBeUndefined();
    expect(parseUsage({ inputTokens: 12, outputTokens: 3.5 })).toEqual({
      inputTokens: 12,
      outputTokens: 0,
      thoughtTokens: 0,
      cachedReadTokens: 0,
      cachedWriteTokens: 0,
      totalTokens: 0,
    });

    expect(parsePermissionRequest({ sessionId: "", toolCall: {}, options: [] })).toBeNull();
    expect(parsePermissionRequest({ sessionId: "s1", toolCall: null, options: [] })).toBeNull();
    expect(
      parsePermissionRequest({
        sessionId: "s1",
        toolCall: { id: "tc" },
        options: [{ optionId: "o1", name: "Allow", kind: "invalid_kind" }],
      }),
    ).toBeNull();
    expect(
      parsePermissionRequest({
        sessionId: "s1",
        toolCall: { id: "tc" },
        options: [{ optionId: "o1", name: "Allow", kind: "allow_once" }],
      }),
    ).toEqual({
      sessionId: "s1",
      toolCall: { id: "tc" },
      options: [{ optionId: "o1", name: "Allow", kind: "allow_once" }],
    });

    expect(normalizePermissionOutcome(null)).toEqual({ outcome: "cancelled" });
    expect(normalizePermissionOutcome({ outcome: "selected", optionId: "" })).toEqual({ outcome: "cancelled" });
    expect(normalizePermissionOutcome({ outcome: "selected", optionId: "o1" })).toEqual({
      outcome: "selected",
      optionId: "o1",
    });

    const noop = async () => ({}) as never;
    expect(
      buildClientCapabilities(
        { fs: { readTextFile: false, writeTextFile: true }, terminal: true, _meta: { env: "test" } },
        {
          filesystemHandler: { readTextFile: noop, writeTextFile: noop },
          terminalHandler: {
            create: noop,
            output: noop,
            waitForExit: noop,
            kill: noop,
            release: noop,
          },
        },
      ),
    ).toEqual({
      fs: { readTextFile: false, writeTextFile: true },
      terminal: true,
      _meta: { env: "test" },
    });

    expect(extractRpcError("raw-error")).toMatchObject({
      message: "raw-error",
      code: JSONRPC_INTERNAL_ERROR,
    });
    expect(extractRpcError({ code: -32001, message: "", data: { detail: "x" } })).toMatchObject({
      message: "ACP error",
      code: -32001,
      data: { detail: "x" },
    });
    expect(extractRpcError({ code: "not-int", message: "custom", data: 1 })).toMatchObject({
      message: "custom",
      code: JSONRPC_INTERNAL_ERROR,
      data: 1,
    });
  });
});

describe("ACPClient", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("connects with single-use connect token and completes initialize handshake", async () => {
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
    await vi.waitFor(() => expect(sockets[0]?.sentFrames.length).toBe(1));
    const ws = sockets[0];
    expect(ws?.url).toBe("wss://agent.example.com/acp?workspace=main&connect_token=wsct.id123.secret456");
    expect(ws?.lastSent()).toEqual({
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: ACP_PROTOCOL_VERSION,
        clientCapabilities: { fs: { readTextFile: false, writeTextFile: false }, terminal: false },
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

  it("validates protocolVersion, enforces negotiated session capabilities, and clears cache on reconnect (t18)", async () => {
    vi.useFakeTimers();
    const sockets: FakeWebSocket[] = [];
    const client = new ACPClient("wss://agent.example.com/acp", {
      autoReconnect: true,
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        sockets.push(ws);
        return ws;
      },
    });

    const connect1 = client.connect();
    sockets[0]?.simulateOpen();
    await connect1;

    // Mismatched protocolVersion rejects with ACP_UNSUPPORTED_PROTOCOL_VERSION and caches nothing
    const badInit = client.initialize();
    sockets[0]?.simulateMessage({
      jsonrpc: "2.0",
      id: sockets[0]?.lastSent().id,
      result: { protocolVersion: 99, agentCapabilities: { loadSession: true } },
    });
    await expect(badInit).rejects.toMatchObject({ name: "ACPClientError", code: ACP_UNSUPPORTED_PROTOCOL_VERSION });
    expect(client.negotiatedProtocolVersion).toBeUndefined();
    expect(client.agentCapabilities).toBeUndefined();

    // Valid initialize with empty capabilities blocks optional session methods locally without wire traffic
    const goodInit = client.initialize();
    sockets[0]?.simulateMessage({
      jsonrpc: "2.0",
      id: sockets[0]?.lastSent().id,
      result: {
        protocolVersion: ACP_PROTOCOL_VERSION,
        agentCapabilities: {
          loadSession: false,
          sessionCapabilities: { list: null, resume: null, fork: null, close: null },
        },
      },
    });
    await goodInit;

    const sentBefore = sockets[0]?.sentFrames.length ?? 0;
    await expect(client.loadSession("s1", "/ws")).rejects.toMatchObject({ code: -32601 });
    await expect(client.listSessions()).rejects.toMatchObject({ code: -32601 });
    await expect(client.resumeSession("s1", "/ws")).rejects.toMatchObject({ code: -32601 });
    await expect(client.forkSession("s1")).rejects.toMatchObject({ code: -32601 });
    await expect(client.closeSession("s1")).rejects.toMatchObject({ code: -32601 });
    expect(sockets[0]?.sentFrames.length).toBe(sentBefore);

    // newSession remains available
    const newSess = client.newSession("/ws");
    sockets[0]?.simulateMessage({ jsonrpc: "2.0", id: sockets[0]?.lastSent().id, result: { sessionId: "s-base" } });
    expect((await newSess).sessionId).toBe("s-base");

    // Socket close clears cached capabilities
    sockets[0]?.simulateClose(1006, "dropped");
    expect(client.agentCapabilities).toBeUndefined();
    expect(client.negotiatedProtocolVersion).toBeUndefined();

    // Reconnect and initialize with advertised capabilities
    await vi.advanceTimersByTimeAsync(1000);
    sockets[1]?.simulateOpen();
    await flushMicrotasks();
    const reInit = client.initialize();
    sockets[1]?.simulateMessage({
      jsonrpc: "2.0",
      id: sockets[1]?.lastSent().id,
      result: {
        protocolVersion: ACP_PROTOCOL_VERSION,
        agentCapabilities: { loadSession: true, sessionCapabilities: { list: {}, resume: {}, fork: {}, close: {} } },
      },
    });
    await reInit;
    const listP = client.listSessions();
    sockets[1]?.simulateMessage({ jsonrpc: "2.0", id: sockets[1]?.lastSent().id, result: { sessions: [] } });
    expect((await listP).sessions).toEqual([]);
    client.close();
  });

  it("bounds unfinished notifications to 256 and 5000ms, retains timed-out capacity, and clears timers on disconnect (t19)", async () => {
    vi.useFakeTimers();
    const ws = new FakeWebSocket("wss://agent.example.com/acp");
    const errors: ACPClientError[] = [];
    const gates: Array<ReturnType<typeof createDeferred<void>>> = [];
    let invocations = 0;

    const client = new ACPClient("wss://agent.example.com/acp", {
      requestTimeoutMs: 30_000,
      onProtocolError: (err) => errors.push(err),
      onUpdate: async () => {
        invocations += 1;
        const gate = createDeferred<void>();
        gates.push(gate);
        await gate.promise;
      },
      webSocketFactory: () => {
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });

    const conn = client.connect();
    await vi.runAllTicks();
    await conn;

    // Fill all 256 notification slots
    for (let i = 0; i < 256; i++) ws.simulateMessage(updateFrame("s", `u-${i}`));
    expect(invocations).toBe(1);

    // 257th overflows before invoking callback and reports once
    ws.simulateMessage(updateFrame("s", "overflow-1"));
    expect(errors.filter((e) => e.message.includes("limit"))).toHaveLength(1);

    // Deliver response while full
    const promptP = client.prompt("s", "hello");
    const reqId = ws.lastSent().id;
    ws.simulateMessage({ jsonrpc: "2.0", id: reqId, result: { stopReason: "end_turn" } });

    // Advance 5000ms -> handler #1 times out, response completes, dispatcher still full so new notification is refused
    await vi.advanceTimersByTimeAsync(5_000);
    await flushMicrotasks();
    expect((await promptP).stopReason).toBe("end_turn");
    expect(errors.some((e) => e.message.includes("timed out"))).toBe(true);

    const overflowBefore = errors.filter((e) => e.message.includes("limit")).length;
    ws.simulateMessage(updateFrame("s", "still-full"));
    expect(errors.filter((e) => e.message.includes("limit")).length).toBe(overflowBefore + 1);

    // Settle late handler #1 with a rejection (consumed cleanly) -> frees 1 slot for 1 new admission
    gates[0]?.reject(new Error("late boom"));
    await flushMicrotasks();
    const overflowBeforeAdmit = errors.filter((e) => e.message.includes("limit")).length;
    ws.simulateMessage(updateFrame("s", "admitted-1"));
    expect(errors.filter((e) => e.message.includes("limit")).length).toBe(overflowBeforeAdmit);

    // Disconnect clears all pending timers via reverseRpc.reset()
    client.close();
    expect(vi.getTimerCount()).toBe(0);

    // Closing or disconnecting while a response waits on a slow session/update still settles the pending request
    for (const mode of ["close", "disconnect", "abort"] as const) {
      const slowWs = new FakeWebSocket("wss://agent.example.com/acp");
      const slowGate = createDeferred<void>();
      const slowClient = new ACPClient("wss://agent.example.com/acp", {
        onUpdate: () => slowGate.promise,
        webSocketFactory: () => {
          queueMicrotask(() => slowWs.simulateOpen());
          return slowWs;
        },
      });
      const slowConn = slowClient.connect();
      await vi.runAllTicks();
      await slowConn;

      const abortCtrl = new AbortController();
      const pendingPrompt = slowClient.prompt("s", "queued", {
        signal: mode === "abort" ? abortCtrl.signal : undefined,
      });
      const reqId = slowWs.lastSent().id;
      slowWs.simulateMessage(updateFrame("s", "slow-chunk"));
      slowWs.simulateMessage({ jsonrpc: "2.0", id: reqId, result: { stopReason: "end_turn" } });

      if (mode === "close") {
        slowClient.close();
      } else if (mode === "disconnect") {
        slowWs.simulateClose(1006, "dropped");
      } else {
        abortCtrl.abort();
      }
      await expect(pendingPrompt).rejects.toMatchObject({ name: "ACPClientError", code: ACP_REQUEST_CANCELLED });
      slowGate.resolve();
      await flushMicrotasks();
      slowClient.close();
    }
    expect(vi.getTimerCount()).toBe(0);

    // Also verify handleSocketClose clears reverseRpc timers
    const ws2 = new FakeWebSocket("wss://agent.example.com/acp");
    const c2 = new ACPClient("wss://agent.example.com/acp", {
      onUpdate: () => new Promise<void>(() => undefined),
      webSocketFactory: () => {
        queueMicrotask(() => ws2.simulateOpen());
        return ws2;
      },
    });
    const conn2 = c2.connect();
    await vi.runAllTicks();
    await conn2;
    ws2.simulateMessage(updateFrame("s", "hang"));
    expect(vi.getTimerCount()).toBeGreaterThan(0);
    ws2.simulateClose(1006, "dropped");
    expect(vi.getTimerCount()).toBe(0);
  });

  it("delivers sync updates inline, queues async updates and responses in FIFO order, and isolates errors", async () => {
    const { client, errors, chunk } = await connectedClient();
    const order: string[] = [];
    const unsubscribe = client.onUpdate(() => {
      unsubscribe();
      client.onUpdate(() => {
        order.push("added");
      });
      throw new Error("sync failure");
    });
    client.onUpdate((u) => {
      order.push(chunkText(u) ?? "");
    });
    chunk("A");
    chunk("B");
    expect(order).toEqual(["A", "B", "added"]);
    expect(errors).toMatchObject([{ code: -32603, message: "sync failure" }]);
    client.close();

    const { client: c2, ws: ws2, errors: e2, chunk: chunk2 } = await connectedClient();
    const gate = createDeferred<void>();
    const asyncOrder: string[] = [];
    c2.onUpdate((u) => {
      asyncOrder.push(`${chunkText(u)}:h0`);
    });
    c2.onUpdate(async (u) => {
      await gate.promise;
      asyncOrder.push(`${chunkText(u)}:h1`);
      if (chunkText(u) === "A") throw new Error("async failure");
    });
    const prompt = c2
      .prompt("s", "ask", {
        onUpdate: (u) => {
          asyncOrder.push(`${chunkText(u)}:h2`);
        },
      })
      .then(() => {
        asyncOrder.push("done");
      });
    chunk2("A");
    chunk2("B");
    ws2.simulateMessage({ jsonrpc: "2.0", id: ws2.lastSent().id, result: { stopReason: "end_turn" } });
    await flushMicrotasks();
    expect(asyncOrder).toEqual(["A:h0"]);
    gate.resolve();
    await prompt;
    expect(asyncOrder).toEqual(["A:h0", "A:h1", "A:h2", "B:h0", "B:h1", "B:h2", "done"]);
    expect(e2).toMatchObject([{ code: -32603, message: "async failure" }]);
    c2.close();
  });

  it("handles permission requests, session RPCs, protocol errors, and remote errors", async () => {
    const { client, ws, errors } = await connectedClient();
    const received: ACPPermissionRequest[] = [];
    let decision: (() => Promise<ACPPermissionOutcome> | ACPPermissionOutcome) | null = null;
    client.setPermissionHandler(async (req) => {
      received.push(req);
      return decision ? decision() : { outcome: "cancelled" };
    });

    const permFrame = (id: number | string) => ({
      jsonrpc: "2.0",
      id,
      method: "session/request_permission",
      params: {
        sessionId: "acp-s1",
        toolCall: { toolCallId: "tc-1", title: "write_file", kind: "edit", status: "pending" },
        options: [{ optionId: "allow_once", name: "Allow", kind: "allow_once" }],
      },
    });

    for (const [id, fn, expected] of [
      [
        101,
        async () => ({ outcome: "selected" as const, optionId: "allow_once" }),
        { outcome: "selected", optionId: "allow_once" },
      ],
      ["req-102", () => ({ outcome: "cancelled" as const }), { outcome: "cancelled" }],
      [
        103,
        async () => {
          throw new Error("modal crashed");
        },
        { outcome: "cancelled" },
      ],
    ] as const) {
      decision = fn;
      ws.simulateMessage(permFrame(id));
      await flushMicrotasks();
      expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id, result: { outcome: expected } });
    }
    client.setPermissionHandler(null);
    ws.simulateMessage(permFrame(104));
    await flushMicrotasks();
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id: 104, result: { outcome: { outcome: "cancelled" } } });
    expect(received).toHaveLength(3);

    // Protocol errors
    ws.simulateMessage([{ jsonrpc: "2.0", id: 1, method: "x" }]);
    expect(ws.lastSent()).toMatchObject({ id: null, error: { code: -32600 } });
    ws.simulateMessage({ jsonrpc: "2.0", id: null, method: "x" });
    expect(ws.lastSent()).toMatchObject({ id: null, error: { code: -32600 } });
    ws.simulateMessage("{bad");
    expect(ws.lastSent()).toMatchObject({ id: null, error: { code: -32700 } });
    expect(errors.map((e) => e.code)).toEqual([-32600, -32600, -32700]);

    // Session lifecycle RPCs
    const authP = client.authenticate("bearer", { token: "t" });
    ws.simulateMessage({ jsonrpc: "2.0", id: ws.lastSent().id, result: { authenticated: true } });
    expect(await authP).toEqual({ authenticated: true });

    const statusP = client.authStatus();
    ws.simulateMessage({ jsonrpc: "2.0", id: ws.lastSent().id, result: { authenticated: true, userId: "u-1" } });
    expect(await statusP).toEqual({ authenticated: true, userId: "u-1" });

    const loadP = client.loadSession("acp-1", "/ws");
    ws.simulateMessage({
      jsonrpc: "2.0",
      id: ws.lastSent().id,
      error: { code: ACP_RESOURCE_NOT_FOUND, message: "Not found", data: { sessionId: "acp-1" } },
    });
    await expect(loadP).rejects.toMatchObject({ code: ACP_RESOURCE_NOT_FOUND, data: { sessionId: "acp-1" } });

    const modeP = client.setMode("acp-1", "coder");
    ws.simulateMessage({ jsonrpc: "2.0", id: ws.lastSent().id, result: {} });
    await modeP;

    const cfgP = client.setConfigOption("acp-1", "model", "pro");
    ws.simulateMessage({ jsonrpc: "2.0", id: ws.lastSent().id, result: { configOptions: [] } });
    expect((await cfgP).configOptions).toEqual([]);

    await client.cancel("acp-1");
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", method: "session/cancel", params: { sessionId: "acp-1" } });
    client.close();
  });

  it("advertises client capabilities and dispatches stateful fs/* and terminal/* server RPCs", async () => {
    expect(buildClientCapabilities({ fs: { readTextFile: true }, terminal: true })).toEqual({
      fs: { readTextFile: false, writeTextFile: false },
      terminal: false,
    });

    class StatefulFs implements ACPFilesystemHandler {
      private readonly files = new Map([["/a", "hello"]]);
      async readTextFile({ path }: { sessionId: string; path: string }) {
        if (!this.files.has(path)) throw new ACPClientError("Missing", { code: ACP_RESOURCE_NOT_FOUND });
        return { content: this.files.get(path) ?? "" };
      }
      async writeTextFile({ path, content }: { sessionId: string; path: string; content: string }) {
        this.files.set(path, content);
      }
    }
    class StatefulTerm implements ACPTerminalHandler {
      private n = 0;
      async create({ command }: { sessionId: string; command: string }) {
        return { terminalId: `t-${++this.n}:${command}` };
      }
      async output({ terminalId }: { sessionId: string; terminalId: string }) {
        return { output: `out:${terminalId}`, truncated: false };
      }
      async waitForExit() {
        return { exitCode: 0, signal: null };
      }
      async kill() {
        return undefined;
      }
      async release() {
        return undefined;
      }
    }

    const { client, ws } = await connectedClient({
      filesystemHandler: new StatefulFs(),
      terminalHandler: new StatefulTerm(),
    });
    for (const [id, method, params, expected] of [
      [1, "fs/read_text_file", { path: "/a" }, { result: { content: "hello" } }],
      [2, "fs/write_text_file", { path: "/b", content: "world" }, { result: {} }],
      [3, "fs/read_text_file", { path: "/b" }, { result: { content: "world" } }],
      [4, "fs/read_text_file", { path: "/missing" }, { error: { code: ACP_RESOURCE_NOT_FOUND, message: "Missing" } }],
      [5, "terminal/create", { command: "echo" }, { result: { terminalId: "t-1:echo" } }],
      [6, "terminal/output", { terminalId: "t-1:echo" }, { result: { output: "out:t-1:echo", truncated: false } }],
      [7, "terminal/wait_for_exit", { terminalId: "t-1:echo" }, { result: { exitCode: 0, signal: null } }],
      [8, "terminal/kill", { terminalId: "t-1:echo" }, { result: {} }],
      [9, "terminal/release", { terminalId: "t-1:echo" }, { result: {} }],
    ] as const) {
      ws.simulateMessage({ jsonrpc: "2.0", id, method, params });
      await flushMicrotasks();
      expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", id, ...expected });
    }
    client.close();

    const { client: bare, ws: bareWs } = await connectedClient();
    for (const method of ["fs/read_text_file", "terminal/create", "terminal/release"]) {
      bareWs.simulateMessage({ jsonrpc: "2.0", id: 99, method, params: {} });
      await flushMicrotasks();
      expect(bareWs.lastSent()).toMatchObject({ id: 99, error: { code: -32601 } });
    }
    bare.close();
  });

  it("enforces connectToken param, WSS, loopback, origin guards, and binary frame decoding", async () => {
    for (const forbidden of ["token", "access_token", "authorization", "bearer", "jwt"]) {
      expect(() => new ACPClient("wss://a.example/acp", { connectToken: "x", connectTokenParam: forbidden })).toThrow(
        TypeError,
      );
    }
    expect(() => appendQueryParameter("://bad", "connect_token", "t")).toThrow(TypeError);
    expect(
      validateConnectTokenTarget("https://agent.example.com/acp", { allowedOrigins: ["https://agent.example.com"] }),
    ).toBe("wss://agent.example.com/acp");

    const tokenFactory = vi.fn(async () => "wsct.secret");
    for (const badUrl of [
      "ws://agent.example.com/acp",
      "ws://localhost:8000/acp",
      "wss://user:pass@agent.example.com/acp",
    ]) {
      const c = new ACPClient(badUrl, {
        connectToken: tokenFactory,
        webSocketFactory: () => new FakeWebSocket(badUrl),
      });
      await expect(c.connect()).rejects.toThrow(TypeError);
    }
    expect(tokenFactory).not.toHaveBeenCalled();

    const sockets: FakeWebSocket[] = [];
    const local = new ACPClient("ws://localhost:8000/acp", {
      connectToken: "wsct.local",
      allowInsecureLoopback: true,
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        sockets.push(ws);
        queueMicrotask(() => ws.simulateOpen());
        return ws;
      },
    });
    await local.connect();
    expect(sockets[0]?.url).toBe("ws://localhost:8000/acp?connect_token=wsct.local");
    local.close();

    // Binary frames (ArrayBuffer, Uint8Array, Blob) in order
    const seen: string[] = [];
    const { client, ws } = await connectedClient({
      onUpdate: (u) => {
        seen.push(chunkText(u) ?? "");
      },
    });
    expect(ws.binaryType).toBe("arraybuffer");
    const enc = new TextEncoder();
    ws.simulateMessage(enc.encode(JSON.stringify(updateFrame("s", "ab"))).buffer);
    ws.simulateMessage(enc.encode(JSON.stringify(updateFrame("s", "u8"))));
    ws.simulateMessage(new Blob([JSON.stringify(updateFrame("s", "blob"))]));
    await vi.waitFor(() => expect(seen).toEqual(["ab", "u8", "blob"]));
    client.close();
  });

  it("handles abort, request timeout, close during connect, and reconnect exhaustion", async () => {
    vi.useFakeTimers();
    const wsConnect = new FakeWebSocket("wss://agent.example.com/acp");
    const cClose = new ACPClient("wss://agent.example.com/acp", {
      connectTimeoutMs: 30_000,
      webSocketFactory: () => wsConnect,
    });
    const cp = cClose.connect();
    expect(vi.getTimerCount()).toBe(1);
    cClose.close(1000, "Cancelled");
    expect(vi.getTimerCount()).toBe(0);
    await expect(cp).rejects.toMatchObject({ code: ACP_REQUEST_CANCELLED });

    const { client, ws } = await connectedClient({ requestTimeoutMs: 500 });
    const abortCtrl = new AbortController();
    const pAbort = client.prompt("s1", "cancel me", { signal: abortCtrl.signal });
    abortCtrl.abort();
    await expect(pAbort).rejects.toMatchObject({ code: ACP_REQUEST_CANCELLED });
    expect(ws.lastSent()).toEqual({ jsonrpc: "2.0", method: "session/cancel", params: { sessionId: "s1" } });

    const slowP = client.prompt("s1", "slow");
    const slowExpect = expect(slowP).rejects.toMatchObject({ code: ACP_REQUEST_CANCELLED });
    await vi.advanceTimersByTimeAsync(500);
    await slowExpect;

    // Socket error immediately rejects pending outbound requests
    const pendingOnError = client.newSession("/workspace");
    ws.simulateError();
    await expect(pendingOnError).rejects.toMatchObject({
      name: "ACPClientError",
      code: ACP_REQUEST_CANCELLED,
      message: "ACP WebSocket error",
    });
    client.close();

    // Reconnect + exhaustion
    const sockets: FakeWebSocket[] = [];
    const onReconnect = vi.fn();
    const onClose = vi.fn();
    const rc = new ACPClient("wss://agent.example.com/acp", {
      autoReconnect: true,
      maxReconnectAttempts: 1,
      onReconnect,
      onClose,
      webSocketFactory: (url) => {
        const s = new FakeWebSocket(url);
        sockets.push(s);
        return s;
      },
    });
    const p0 = rc.connect();
    sockets[0]?.simulateOpen();
    await p0;
    sockets[0]?.simulateClose(1006, "drop");
    await vi.advanceTimersByTimeAsync(1000);
    sockets[1]?.simulateOpen();
    await flushMicrotasks();
    expect(onReconnect).toHaveBeenCalledTimes(1);
    sockets[1]?.simulateClose(1006, "drop2");
    await vi.advanceTimersByTimeAsync(1000);
    sockets[2]?.simulateClose(1006, "fail");
    await flushMicrotasks();
    expect(rc.isClosed).toBe(true);
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it("supports Streamable HTTP lifecycle, auto fallback, Last-Event-ID reconnect, and HTTP timeouts", async () => {
    vi.useFakeTimers();
    const encoder = new TextEncoder();
    const methods: string[] = [];
    const getHeaders: Array<Record<string, string>> = [];
    let getAttempt = 0;
    const updates: string[] = [];

    const mockFetch: typeof fetch = async (_input, init) => {
      const method = (init?.method ?? "GET").toUpperCase();
      methods.push(method);
      if (method === "DELETE") return new Response(null, { status: 204 });
      if (method === "GET") {
        getHeaders.push(Object.fromEntries(new Headers(init?.headers).entries()));
        getAttempt += 1;
        if (getAttempt === 1) {
          return new Response(
            new ReadableStream<Uint8Array>({
              start(ctrl) {
                ctrl.enqueue(
                  encoder.encode(`id: evt-1\nevent: message\ndata: ${JSON.stringify(updateFrame("s1", "a"))}\n\n`),
                );
                ctrl.close();
              },
            }),
            { status: 200, headers: { "content-type": "text/event-stream", "acp-session-id": "http-s1" } },
          );
        }
        return new Response(
          new ReadableStream<Uint8Array>({
            start(ctrl) {
              ctrl.enqueue(
                encoder.encode(`id: evt-2\nevent: message\ndata: ${JSON.stringify(updateFrame("s1", "b"))}\n\n`),
              );
              init?.signal?.addEventListener("abort", () => {
                try {
                  ctrl.close();
                } catch {
                  // Stream already closed.
                }
              });
            },
          }),
          { status: 200, headers: { "content-type": "text/event-stream" } },
        );
      }
      const rpc = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
      if (rpc.id === undefined) return new Response(null, { status: 202 });
      return Response.json(
        {
          jsonrpc: "2.0",
          id: rpc.id,
          result: rpc.method === "initialize" ? { protocolVersion: 1 } : { stopReason: "end_turn" },
        },
        { headers: { "acp-session-id": "http-s1" } },
      );
    };

    const client = new ACPClient("https://agent.example.com/acp", {
      transport: "auto",
      autoReconnect: true,
      fetch: mockFetch,
      onUpdate: (u) => {
        updates.push(chunkText(u) ?? "");
      },
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        queueMicrotask(() => ws.simulateClose(1006, "Upgrade Required"));
        return ws;
      },
    });
    const initP = client.initialize();
    await vi.runAllTicks();
    await initP;
    await flushMicrotasks();
    expect(updates).toEqual(["a"]);

    await vi.advanceTimersByTimeAsync(1000);
    await flushMicrotasks();
    expect(getHeaders[1]?.["last-event-id"]).toBe("evt-1");
    expect(updates).toEqual(["a", "b"]);
    client.close();
    expect(methods).toContain("DELETE");

    // Non-HTTP wss:// target refuses auto fallback to HTTP
    const refusedFetch = vi.fn<typeof fetch>();
    const wsOnlyClient = new ACPClient("wss://agent.example.com/acp", {
      transport: "auto",
      fetch: refusedFetch,
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        queueMicrotask(() => ws.simulateClose(1006, "WS failed"));
        return ws;
      },
    });
    const wsOnlyConnect = wsOnlyClient.connect();
    const wsOnlyExpect = expect(wsOnlyConnect).rejects.toBeInstanceOf(ACPClientError);
    await vi.runAllTicks();
    await wsOnlyExpect;
    expect(wsOnlyClient.isClosed).toBe(true);
    expect(refusedFetch).not.toHaveBeenCalled();

    // HTTP SSE 200 OK with response.body === null retries on reconnect
    let nullBodyGetAttempt = 0;
    const nullBodyOnReconnect = vi.fn();
    const nullBodyOnClose = vi.fn();
    const nullBodyUpdates: string[] = [];
    const nullBodyClient = new ACPClient("https://agent.example.com/acp", {
      transport: "http",
      autoReconnect: true,
      maxReconnectAttempts: 3,
      onReconnect: nullBodyOnReconnect,
      onClose: nullBodyOnClose,
      onUpdate: (u) => {
        nullBodyUpdates.push(chunkText(u) ?? "");
      },
      fetch: async (_input, init) => {
        const method = (init?.method ?? "GET").toUpperCase();
        if (method === "DELETE") return new Response(null, { status: 204 });
        if (method === "POST") {
          const rpc = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
          return Response.json(
            { jsonrpc: "2.0", id: rpc.id, result: { protocolVersion: 1 } },
            { headers: { "acp-session-id": "http-null-body" } },
          );
        }
        nullBodyGetAttempt += 1;
        if (nullBodyGetAttempt === 1) {
          return new Response(
            new ReadableStream<Uint8Array>({
              start(ctrl) {
                ctrl.close();
              },
            }),
            { status: 200, headers: { "content-type": "text/event-stream" } },
          );
        }
        if (nullBodyGetAttempt === 2) {
          return new Response(null, { status: 200, headers: { "content-type": "text/event-stream" } });
        }
        return new Response(
          new ReadableStream<Uint8Array>({
            start(ctrl) {
              ctrl.enqueue(
                encoder.encode(
                  `id: evt-3\nevent: message\ndata: ${JSON.stringify(updateFrame("s1", "recovered"))}\n\n`,
                ),
              );
              init?.signal?.addEventListener("abort", () => {
                try {
                  ctrl.close();
                } catch {
                  // Stream already closed.
                }
              });
            },
          }),
          { status: 200, headers: { "content-type": "text/event-stream" } },
        );
      },
    });
    await nullBodyClient.initialize();
    await flushMicrotasks();
    await vi.advanceTimersToNextTimerAsync();
    await flushMicrotasks();
    expect(nullBodyGetAttempt).toBe(2);
    expect(nullBodyOnReconnect).not.toHaveBeenCalled();
    await vi.advanceTimersToNextTimerAsync();
    await flushMicrotasks();
    expect(nullBodyGetAttempt).toBe(3);
    expect(nullBodyOnReconnect).toHaveBeenCalledTimes(1);
    expect(nullBodyOnClose).not.toHaveBeenCalled();
    expect(nullBodyUpdates).toEqual(["recovered"]);
    nullBodyClient.close();

    // requestTimeoutMs enforces timeouts on HTTP notifications, reverse-RPC replies, and DELETE cleanup
    const timeoutSignals: Array<{ kind: string; signal: AbortSignal }> = [];
    let pushSseFrame: ((frame: Record<string, unknown>) => void) | undefined;
    const timeoutClient = new ACPClient("https://agent.example.com/acp", {
      transport: "http",
      requestTimeoutMs: 250,
      onPermissionRequest: () => ({ outcome: "cancelled" }),
      fetch: (_input, init) => {
        const method = (init?.method ?? "GET").toUpperCase();
        const body = typeof init?.body === "string" ? init.body : "";
        if (method === "POST" && body.includes('"initialize"')) {
          return Promise.resolve(
            Response.json(
              { jsonrpc: "2.0", id: 1, result: { protocolVersion: 1 } },
              { headers: { "acp-session-id": "sess-timeout" } },
            ),
          );
        }
        if (method === "GET") {
          return Promise.resolve(
            new Response(
              new ReadableStream<Uint8Array>({
                start(ctrl) {
                  pushSseFrame = (frame) => {
                    ctrl.enqueue(encoder.encode(`event: message\ndata: ${JSON.stringify(frame)}\n\n`));
                  };
                  init?.signal?.addEventListener("abort", () => {
                    try {
                      ctrl.close();
                    } catch {
                      // Stream already closed.
                    }
                  });
                },
              }),
              { status: 200, headers: { "content-type": "text/event-stream" } },
            ),
          );
        }
        const kind = method === "DELETE" ? "DELETE" : body.includes('"result"') ? "reply" : "notification";
        if (init?.signal) {
          timeoutSignals.push({ kind, signal: init.signal });
        }
        return new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => reject(new DOMException("Timed out", "AbortError")), {
            once: true,
          });
        });
      },
    });
    await timeoutClient.initialize();
    await flushMicrotasks();

    const cancelP = timeoutClient.cancel("s-1");
    const cancelExpect = expect(cancelP).rejects.toThrow("Timed out");
    expect(timeoutSignals.map((entry) => entry.kind)).toEqual(["notification"]);
    expect(timeoutSignals[0]?.signal.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(250);
    await cancelExpect;
    expect(timeoutSignals[0]?.signal.aborted).toBe(true);

    pushSseFrame?.({
      jsonrpc: "2.0",
      id: 901,
      method: "session/request_permission",
      params: {
        sessionId: "s-1",
        toolCall: { toolCallId: "tc-1", title: "edit", kind: "edit", status: "pending" },
        options: [{ optionId: "allow", name: "Allow", kind: "allow_once" }],
      },
    });
    await flushMicrotasks(12);
    expect(timeoutSignals.map((entry) => entry.kind)).toEqual(["notification", "reply"]);
    expect(timeoutSignals[1]?.signal.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(250);
    expect(timeoutSignals[1]?.signal.aborted).toBe(true);

    timeoutClient.close();
    expect(timeoutSignals.map((entry) => entry.kind)).toEqual(["notification", "reply", "DELETE"]);
    expect(timeoutSignals[2]?.signal.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(250);
    expect(timeoutSignals[2]?.signal.aborted).toBe(true);

    // Pre-aborted SSE open does not assign abort controller
    const transport = new ACPHttpTransport({
      url: "https://agent.example.com/acp",
      fetchImpl: vi.fn(async () =>
        Response.json({ jsonrpc: "2.0", id: 1, result: {} }, { headers: { "acp-session-id": "s" } }),
      ),
      requestTimeoutMs: 5000,
      connectTimeoutMs: 5000,
      isClosedOrManuallyClosed: () => false,
      nextRequestId: () => 1,
      setPending: () => undefined,
      takePending: () => undefined,
      processDecodedPayload: () => undefined,
      processParsedFrame: () => undefined,
      waitForNotificationQueue: async () => undefined,
      reportProtocolError: () => undefined,
      onSseOpened: () => undefined,
      onSseExit: () => undefined,
    });
    await transport.sendHttpNotification("notifications/init", {});
    const preAborted = new AbortController();
    preAborted.abort();
    await expect(transport.openHttpSseConnection(preAborted.signal)).rejects.toMatchObject({
      code: ACP_REQUEST_CANCELLED,
    });
    expect(
      (transport as unknown as { httpSseAbortController: AbortController | null }).httpSseAbortController,
    ).toBeNull();
  });

  it("cancels unused HTTP response bodies and recovers frameDecodeQueue after a failed Blob frame", async () => {
    const cancelled: string[] = [];
    const fetchImpl: typeof fetch = vi.fn(async (_url, init) => {
      const method = (init?.method ?? "GET").toUpperCase();
      return new Response(
        new ReadableStream<Uint8Array>({
          cancel() {
            cancelled.push(method);
          },
        }),
        { status: 200, headers: { "acp-session-id": "s-drain" } },
      );
    });
    const transport = new ACPHttpTransport({
      url: "https://agent.example.com/acp",
      fetchImpl,
      requestTimeoutMs: 5000,
      connectTimeoutMs: 5000,
      isClosedOrManuallyClosed: () => false,
      nextRequestId: () => 1,
      setPending: () => undefined,
      takePending: () => undefined,
      processDecodedPayload: () => undefined,
      processParsedFrame: () => undefined,
      waitForNotificationQueue: async () => undefined,
      reportProtocolError: () => undefined,
      onSseOpened: () => undefined,
      onSseExit: () => undefined,
    });
    await transport.sendHttpNotification("notifications/ping", {});
    await transport.postHttpReply({ jsonrpc: "2.0", id: 1, result: {} });
    await transport.sendHttpDeleteBestEffort("s-drain");
    expect(cancelled).toEqual(["POST", "POST", "DELETE"]);

    const sockets: FakeWebSocket[] = [];
    const updates: string[] = [];
    let protocolErrorCalls = 0;
    const client = new ACPClient("wss://agent.example.com/acp", {
      onUpdate: (u) => {
        updates.push(chunkText(u) ?? "");
      },
      onProtocolError: () => {
        protocolErrorCalls += 1;
        if (protocolErrorCalls === 1) {
          throw new Error("handler boom");
        }
      },
      webSocketFactory: (url) => {
        const s = new FakeWebSocket(url);
        sockets.push(s);
        return s;
      },
    });
    const p = client.connect();
    sockets[0]?.simulateOpen();
    await p;

    const brokenBlob = new Blob(["bad"]);
    vi.spyOn(brokenBlob, "arrayBuffer").mockRejectedValueOnce(new Error("blob read error"));
    const onMessage = sockets[0]?.onmessage;
    onMessage?.call(sockets[0] as unknown as WebSocket, { data: brokenBlob } as MessageEvent);
    sockets[0]?.simulateMessage(updateFrame("s1", "recovered"));
    await flushMicrotasks(12);
    expect(updates).toEqual(["recovered"]);
    client.close();
  });

  it("handles abort during webSocketFactory construction and pre-aborted pending requests without leaking timers", async () => {
    vi.useFakeTimers();
    try {
      const connectAbort = new AbortController();
      const createdSockets: FakeWebSocket[] = [];
      const connectClient = new ACPClient("wss://agent.example.com/acp", {
        connectTimeoutMs: 500,
        webSocketFactory: (url) => {
          const s = new FakeWebSocket(url);
          createdSockets.push(s);
          connectAbort.abort();
          return s;
        },
      });
      await expect(connectClient.connect(connectAbort.signal)).rejects.toThrow(
        new ACPClientError("ACP WebSocket connection aborted", { code: ACP_REQUEST_CANCELLED }),
      );
      expect(createdSockets[0]?.closedWith).toEqual({ code: 1000, reason: "Connection aborted" });
      expect(vi.getTimerCount()).toBe(0);

      const preAborted = new AbortController();
      preAborted.abort();
      const onTimeout = vi.fn();
      const onAbort = vi.fn();
      const scope = startAbortScope(500, { signal: preAborted.signal, onTimeout, onAbort });
      expect(onAbort).toHaveBeenCalledTimes(1);
      expect(vi.getTimerCount()).toBe(0);
      vi.advanceTimersByTime(1000);
      expect(onTimeout).not.toHaveBeenCalled();
      scope.cleanup();

      const setPending = vi.fn();
      const dispatch = vi.fn();
      const onAbortNotify = vi.fn();
      await expect(
        registerPendingRequest("session/prompt", 500, setPending, () => undefined, dispatch, {
          signal: preAborted.signal,
          onAbortNotify,
        }),
      ).rejects.toThrow(new ACPClientError('ACP request "session/prompt" aborted', { code: ACP_REQUEST_CANCELLED }));
      expect(setPending).not.toHaveBeenCalled();
      expect(dispatch).not.toHaveBeenCalled();
      expect(onAbortNotify).toHaveBeenCalledTimes(1);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("ignores stale socket close events after reconnect and does not switch activeTransport when auto HTTP fallback fails", async () => {
    const sockets: FakeWebSocket[] = [];
    const client = new ACPClient({
      url: "wss://acp.example.com/ws",
      httpUrl: "ftp://invalid.example.com/acp",
      transport: "auto",
      autoReconnect: false,
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        sockets.push(ws);
        return ws;
      },
      fetch: vi.fn(),
    });
    const connectP = client.connect();
    const first = sockets[0];
    if (!first) throw new Error("expected FakeWebSocket");
    first.onclose?.call(first as unknown as WebSocket, { code: 1006, reason: "refused" } as CloseEvent);
    await expect(connectP).rejects.toThrow();
    expect(client.isClosed).toBe(true);

    const onClose = vi.fn();
    const wsOnlySockets: FakeWebSocket[] = [];
    const wsClient = new ACPClient({
      url: "wss://acp.example.com/ws",
      transport: "websocket",
      autoReconnect: false,
      onClose,
      webSocketFactory: (url) => {
        const ws = new FakeWebSocket(url);
        wsOnlySockets.push(ws);
        return ws;
      },
    });
    const p1 = wsClient.connect();
    const s1 = wsOnlySockets[0];
    if (!s1) throw new Error("expected s1");
    s1.simulateOpen();
    await p1;
    const staleClose = s1.onclose;
    wsClient.close();
    expect(onClose).toHaveBeenCalledTimes(1);
    staleClose?.call(s1 as unknown as WebSocket, { code: 1006, reason: "late" } as CloseEvent);
    expect(onClose).toHaveBeenCalledTimes(1);
  });
});
