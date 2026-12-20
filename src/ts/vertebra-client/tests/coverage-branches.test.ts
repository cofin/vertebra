import { afterEach, describe, expect, it, vi } from "vitest";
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
  requestKey,
  validateConnectTokenParam,
  validateConnectTokenTarget,
  validatePositiveFinite,
} from "../src/acp/parsers";
import { JSONRPC_INTERNAL_ERROR } from "../src/acp/types";
import { createSequencedRunner, runTrackedMutation, toError } from "../src/internal/async_runner";
import { WASM_MAGIC_BYTES, WASMClient } from "../src/wasm";

function packPtrLen(ptr: number, len: number): bigint {
  return (BigInt(ptr) << 32n) | BigInt(len);
}

describe("internal/async_runner", () => {
  it("normalizes Error and non-Error values via toError", () => {
    const existing = new Error("boom");
    expect(toError(existing)).toBe(existing);
    expect(toError("plain failure").message).toBe("plain failure");
    expect(toError(42).message).toBe("42");
  });

  it("skips execution when createSequencedRunner is disabled", async () => {
    const fetchFn = vi.fn(async () => "ok");
    const onStart = vi.fn();
    const onSuccess = vi.fn();
    const onError = vi.fn();
    const onFinish = vi.fn();

    const run = createSequencedRunner(fetchFn, { onStart, onSuccess, onError, onFinish }, () => false);
    await run();

    expect(fetchFn).not.toHaveBeenCalled();
    expect(onStart).not.toHaveBeenCalled();
    expect(onSuccess).not.toHaveBeenCalled();
    expect(onError).not.toHaveBeenCalled();
    expect(onFinish).not.toHaveBeenCalled();
  });

  it("delivers success, error, and drops stale overlapping completions", async () => {
    const events: string[] = [];
    let resolveFirst!: (value: string) => void;
    let rejectSecond!: (reason: unknown) => void;
    let callCount = 0;

    const run = createSequencedRunner(
      () => {
        callCount += 1;
        if (callCount === 1) {
          return new Promise<string>((resolve) => {
            resolveFirst = resolve;
          });
        }
        if (callCount === 2) {
          return new Promise<string>((_resolve, reject) => {
            rejectSecond = reject;
          });
        }
        return Promise.resolve("latest");
      },
      {
        onStart: () => events.push("start"),
        onSuccess: (val) => events.push(`success:${val}`),
        onError: (err) => events.push(`error:${err.message}`),
        onFinish: () => events.push("finish"),
      },
    );

    const p1 = run();
    const p2 = run();
    const p3 = run();
    await p3;
    resolveFirst("stale-1");
    rejectSecond("stale-2");
    await Promise.all([p1, p2]);

    expect(events).toEqual(["start", "start", "start", "success:latest", "finish"]);

    const errorEvents: string[] = [];
    const failingRun = createSequencedRunner(
      async () => {
        throw "string-rejection";
      },
      {
        onStart: () => errorEvents.push("start"),
        onSuccess: () => errorEvents.push("success"),
        onError: (err) => errorEvents.push(`error:${err.message}`),
        onFinish: () => errorEvents.push("finish"),
      },
    );
    await failingRun();
    expect(errorEvents).toEqual(["start", "error:string-rejection", "finish"]);
  });

  it("tracks loading and error states in runTrackedMutation", async () => {
    const states: Array<[boolean, string | null]> = [];
    const onSuccess = vi.fn();

    const value = await runTrackedMutation(
      async () => 123,
      (loading, err) => states.push([loading, err?.message ?? null]),
      onSuccess,
    );
    expect(value).toBe(123);
    expect(onSuccess).toHaveBeenCalledTimes(1);
    expect(states).toEqual([
      [true, null],
      [false, null],
    ]);

    const errStates: Array<[boolean, string | null]> = [];
    await expect(
      runTrackedMutation(
        async () => {
          throw "mutation failed";
        },
        (loading, err) => errStates.push([loading, err?.message ?? null]),
      ),
    ).rejects.toBe("mutation failed");
    expect(errStates).toEqual([
      [true, null],
      [false, "mutation failed"],
    ]);
  });
});

describe("acp/parsers", () => {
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

    expect(fullUpdate).toMatchObject({
      sessionUpdate: "tool_call_update",
      toolCallId: "tc-1",
      status: "completed",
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

describe("wasm client edge branches", () => {
  it("validates binary headers, streaming fallbacks, and memory limits", async () => {
    expect(WASMClient.isValidBinary(new Uint8Array([0x00, 0x61]))).toBe(false);
    expect(WASMClient.isValidBinary(new Uint8Array([0x00, 0x61, 0x73, 0x6d, 0x02, 0x00, 0x00, 0x00]))).toBe(false);
    expect(WASMClient.isValidBinary(WASM_MAGIC_BYTES)).toBe(true);

    const client = new WASMClient({ maxMemoryPages: 1 });
    expect(client.memoryLimitBytes).toBe(65536);

    await expect(client.instantiateBytes(new Uint8Array([1, 2, 3]))).rejects.toThrow(/Invalid WebAssembly binary/);

    await expect(client.instantiateStreaming(new Response(WASM_MAGIC_BYTES, { status: 500 }))).rejects.toThrow(
      /WebAssembly request failed: 500/,
    );

    const fallbackResult = await client.instantiateStreaming(
      new Response(WASM_MAGIC_BYTES, { status: 200, headers: { "content-type": "application/octet-stream" } }),
    );
    expect(fallbackResult.instance).toBeInstanceOf(WebAssembly.Instance);

    const oversizedMemory = new WebAssembly.Memory({ initial: 2 });
    const limitedClient = new WASMClient({
      maxMemoryPages: 1,
      imports: { env: { mem: oversizedMemory } },
    });
    await expect(limitedClient.instantiateBytes(WASM_MAGIC_BYTES)).rejects.toThrow(RangeError);
  });

  it("handles borrowed, owned-v1, and non-linear-memory callJson / callMsgpack edge cases", () => {
    const borrowedClient = new WASMClient();
    const emptyInstance = { exports: {} } as unknown as WebAssembly.Instance;

    expect(() => borrowedClient.callJson(emptyInstance, "missing", {})).toThrow(/not a callable/);
    expect(() => borrowedClient.callMsgpack(emptyInstance, "missing", new Uint8Array([1]))).toThrow(/not a callable/);

    const directInstance = {
      exports: {
        fromBytes: (input: Uint8Array) => input,
        fromString: () => '{"ok":true}',
        fromObject: () => ({ raw: 1 }),
        badMsgpack: () => "not-bytes",
      },
    } as unknown as WebAssembly.Instance;

    expect(borrowedClient.callJson(directInstance, "fromBytes", { a: 1 })).toEqual({ a: 1 });
    expect(borrowedClient.callJson(directInstance, "fromString", {})).toEqual({ ok: true });
    expect(borrowedClient.callJson(directInstance, "fromObject", {})).toEqual({ raw: 1 });
    expect(borrowedClient.callMsgpack(directInstance, "fromBytes", new Uint8Array([7, 8]))).toEqual(
      new Uint8Array([7, 8]),
    );
    expect(() => borrowedClient.callMsgpack(directInstance, "badMsgpack", new Uint8Array([1]))).toThrow(
      /did not return a Uint8Array/,
    );

    const ownedClient = new WASMClient({ memoryAbi: "owned-v1", maxMemoryPages: 1 });
    expect(() => ownedClient.callJson(directInstance, "fromBytes", {})).toThrow(/owned-v1 ABI requires/);

    const memory = new WebAssembly.Memory({ initial: 1 });
    const freed: Array<[number, number]> = [];
    const ownedInstance = {
      exports: {
        memory,
        alloc: (_size: number) => 64,
        free: (ptr: number, size: number) => {
          freed.push([ptr, size]);
        },
        badReturn: () => "not-a-pointer",
        outOfBounds: () => packPtrLen(65530, 100),
        partialOverlap: (_inPtr: number, inLen: number) => packPtrLen(66, inLen),
        aliasInput: (inPtr: number, inLen: number) => packPtrLen(inPtr, inLen),
        emptyOut: () => packPtrLen(0, 0),
        distinctOut: () => {
          const outBytes = new Uint8Array([9, 10]);
          new Uint8Array(memory.buffer, 256, outBytes.length).set(outBytes);
          return packPtrLen(256, outBytes.length);
        },
      },
    } as unknown as WebAssembly.Instance;

    expect(() => ownedClient.callMsgpack(ownedInstance, "badReturn", new Uint8Array([1, 2]))).toThrow(TypeError);
    expect(() => ownedClient.callMsgpack(ownedInstance, "outOfBounds", new Uint8Array([1, 2]))).toThrow(RangeError);
    expect(() => ownedClient.callMsgpack(ownedInstance, "partialOverlap", new Uint8Array([1, 2, 3, 4]))).toThrow(
      /partially intersects/,
    );

    freed.length = 0;
    const aliased = ownedClient.callMsgpack(ownedInstance, "aliasInput", new Uint8Array([5, 6]));
    expect(aliased).toEqual(new Uint8Array([5, 6]));
    expect(freed).toEqual([[64, 2]]);

    freed.length = 0;
    const distinct = ownedClient.callMsgpack(ownedInstance, "distinctOut", new Uint8Array([1, 2]));
    expect(distinct).toEqual(new Uint8Array([9, 10]));
    expect(freed).toEqual([
      [256, 2],
      [64, 2],
    ]);

    freed.length = 0;
    const empty = ownedClient.callMsgpack(ownedInstance, "emptyOut", new Uint8Array(0));
    expect(empty).toEqual(new Uint8Array(0));
    expect(freed).toEqual([]);
  });
});
