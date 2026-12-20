import { afterEach, describe, expect, it, vi } from "vitest";
import { WASM_MAGIC_BYTES, WASMClient } from "../src/wasm";

describe("WASMClient", () => {
  afterEach(() => vi.restoreAllMocks());

  it("validates canonical WebAssembly binary magic header", () => {
    expect(WASMClient.isValidBinary(WASM_MAGIC_BYTES)).toBe(true);
    expect(WASMClient.isValidBinary(new Uint8Array([1, 2, 3]))).toBe(false);
  });

  it("computes memory limit bytes and rejects invalid headers on instantiate", async () => {
    const client = new WASMClient({ maxMemoryPages: 64 });
    expect(client.memoryLimitBytes).toBe(64 * 65536);
    await expect(client.instantiateBytes(new Uint8Array([0, 0, 0, 0]))).rejects.toThrow(
      "Invalid WebAssembly binary magic header",
    );
  });

  it("instantiateBytes returns module and instance on valid binary", async () => {
    const client = new WASMClient();
    const result = await client.instantiateBytes(WASM_MAGIC_BYTES);
    expect(result.module).toBeInstanceOf(WebAssembly.Module);
    expect(result.instance).toBeInstanceOf(WebAssembly.Instance);
  });

  it("rejects imported memory exceeding memoryLimitBytes", async () => {
    const client = new WASMClient({
      maxMemoryPages: 2,
      imports: {
        env: {
          memory: new WebAssembly.Memory({ initial: 4 }),
        },
      },
    });
    await expect(client.instantiateBytes(WASM_MAGIC_BYTES)).rejects.toThrow(
      /WebAssembly memory exceeds configured maxMemoryPages/,
    );
  });

  it("streams a successful Wasm response with the registered MIME type", async () => {
    const stream = vi.spyOn(WebAssembly, "instantiateStreaming");
    const response = new Response(WASM_MAGIC_BYTES, {
      headers: { "Content-Type": "application/wasm" },
    });
    const read = vi.spyOn(response, "arrayBuffer");

    const result = await new WASMClient().instantiateStreaming(Promise.resolve(response));

    expect(result.instance).toBeInstanceOf(WebAssembly.Instance);
    expect(stream).toHaveBeenCalledOnce();
    expect(read).not.toHaveBeenCalled();
  });

  it("reads the existing body once when the server sends another MIME type", async () => {
    const stream = vi.spyOn(WebAssembly, "instantiateStreaming");
    const response = new Response(WASM_MAGIC_BYTES, {
      headers: { "Content-Type": "application/octet-stream" },
    });
    const read = vi.spyOn(response, "arrayBuffer");

    expect((await new WASMClient().instantiateStreaming(response)).module).toBeInstanceOf(WebAssembly.Module);
    expect(stream).not.toHaveBeenCalled();
    expect(read).toHaveBeenCalledOnce();
  });

  it("falls back to bytes on a runtime without streaming support", async () => {
    const original = WebAssembly.instantiateStreaming;
    Reflect.set(WebAssembly, "instantiateStreaming", undefined);
    try {
      const response = new Response(WASM_MAGIC_BYTES, { headers: { "Content-Type": "application/wasm" } });
      expect((await new WASMClient().instantiateStreaming(response)).instance).toBeInstanceOf(WebAssembly.Instance);
    } finally {
      Reflect.set(WebAssembly, "instantiateStreaming", original);
    }
  });

  it("propagates failed fetches and streaming compilation without a byte fallback", async () => {
    const client = new WASMClient();
    const missing = new Response("Not found", { status: 404 });
    await expect(client.instantiateStreaming(missing)).rejects.toThrow("404");
    expect(missing.bodyUsed).toBe(false);
    const networkError = new TypeError("network connection closed");
    await expect(client.instantiateStreaming(Promise.reject(networkError))).rejects.toBe(networkError);

    const invalid = new Response(new Uint8Array([1, 2, 3]), { headers: { "Content-Type": "application/wasm" } });
    const read = vi.spyOn(invalid, "arrayBuffer");
    await expect(client.instantiateStreaming(invalid)).rejects.toBeInstanceOf(WebAssembly.CompileError);
    expect(read).not.toHaveBeenCalled();
  });

  it("preserves the WebAssembly link error from a mismatched import", async () => {
    const needsFunction = new Uint8Array([
      ...WASM_MAGIC_BYTES,
      1,
      4,
      1,
      0x60,
      0,
      0,
      2,
      9,
      1,
      3,
      0x65,
      0x6e,
      0x76,
      1,
      0x66,
      0,
      0,
    ]);
    const response = new Response(needsFunction, { headers: { "Content-Type": "application/wasm" } });
    const client = new WASMClient({ imports: { env: {} } });
    await expect(client.instantiateStreaming(response)).rejects.toBeInstanceOf(WebAssembly.LinkError);
  });

  it("enforces supplied and exported memory limits during streaming", async () => {
    const options = { headers: { "Content-Type": "application/wasm" } };
    const oversizedImports = new WASMClient({
      maxMemoryPages: 2,
      imports: { env: { memory: new WebAssembly.Memory({ initial: 4 }) } },
    });
    await expect(oversizedImports.instantiateStreaming(new Response(WASM_MAGIC_BYTES, options))).rejects.toBeInstanceOf(
      RangeError,
    );
    const withMemory = new Uint8Array([
      ...WASM_MAGIC_BYTES,
      5,
      3,
      1,
      0,
      4,
      7,
      10,
      1,
      6,
      0x6d,
      0x65,
      0x6d,
      0x6f,
      0x72,
      0x79,
      2,
      0,
    ]);
    await expect(
      new WASMClient({ maxMemoryPages: 2 }).instantiateStreaming(new Response(withMemory, options)),
    ).rejects.toBeInstanceOf(RangeError);
  });

  it("copies results in owned-v1 mode, frees distinct output and input once each, and guards 0-byte and invalid ranges", () => {
    const memory = new WebAssembly.Memory({ initial: 1, maximum: 4 });
    let nextPtr = 64;
    const freed: Array<[number, number]> = [];
    const alloc = vi.fn((size: number) => {
      const ptr = nextPtr;
      nextPtr += Math.max(size, 16);
      return ptr;
    });
    const free = vi.fn((ptr: number, size: number) => {
      freed.push([ptr, size]);
      if (size > 0) {
        new Uint8Array(memory.buffer, ptr, size).fill(0xfe);
      }
    });

    const echoMsgpack = (inPtr: number, inLen: number): bigint => {
      memory.grow(1);
      const outPtr = alloc(inLen);
      const view = new Uint8Array(memory.buffer);
      view.set(view.slice(inPtr, inPtr + inLen), outPtr);
      return (BigInt(outPtr) << 32n) | BigInt(inLen);
    };

    const aliasInPlace = (inPtr: number, inLen: number): bigint => {
      return (BigInt(inPtr) << 32n) | BigInt(inLen);
    };

    const partialOverlap = (inPtr: number, inLen: number): bigint => {
      return (BigInt(inPtr + 1) << 32n) | BigInt(inLen);
    };

    const emptyOutput = (): bigint => {
      return (BigInt(999) << 32n) | 0n;
    };

    const badJson = (): bigint => {
      const bytes = new TextEncoder().encode("{bad");
      const outPtr = alloc(bytes.byteLength);
      new Uint8Array(memory.buffer, outPtr, bytes.byteLength).set(bytes);
      return (BigInt(outPtr) << 32n) | BigInt(bytes.byteLength);
    };

    const trapFn = (): bigint => {
      throw new WebAssembly.RuntimeError("unreachable");
    };

    const instance = {
      exports: { memory, alloc, free, echoMsgpack, aliasInPlace, partialOverlap, emptyOutput, badJson, trapFn },
    } as unknown as WebAssembly.Instance;

    const owned = new WASMClient({ memoryAbi: "owned-v1", maxMemoryPages: 4 });
    const result = owned.callMsgpack(instance, "echoMsgpack", new Uint8Array([1, 2, 3, 4]));
    expect(Array.from(result)).toEqual([1, 2, 3, 4]);
    expect(freed).toHaveLength(2);

    freed.length = 0;
    const aliased = owned.callMsgpack(instance, "aliasInPlace", new Uint8Array([5, 6]));
    expect(Array.from(aliased)).toEqual([5, 6]);
    expect(freed).toHaveLength(1);

    freed.length = 0;
    expect(() => owned.callMsgpack(instance, "partialOverlap", new Uint8Array([1, 2, 3]))).toThrow(RangeError);
    expect(freed).toHaveLength(1);

    freed.length = 0;
    const empty = owned.callMsgpack(instance, "emptyOutput", new Uint8Array([7, 8]));
    expect(empty.byteLength).toBe(0);
    expect(freed).toHaveLength(1);

    freed.length = 0;
    expect(() => owned.callJson(instance, "badJson", { a: 1 })).toThrow(SyntaxError);
    expect(freed).toHaveLength(2);

    freed.length = 0;
    expect(() => owned.callMsgpack(instance, "trapFn", new Uint8Array([9]))).toThrow(WebAssembly.RuntimeError);
    expect(freed).toHaveLength(1);

    freed.length = 0;
    const borrowed = new WASMClient();
    const borrowedRes = borrowed.callMsgpack(instance, "echoMsgpack", new Uint8Array([10, 11]));
    expect(Array.from(borrowedRes)).toEqual([10, 11]);
    expect(freed).toHaveLength(1);

    const missingExports = { exports: { memory, alloc, echoMsgpack } } as unknown as WebAssembly.Instance;
    expect(() => owned.callMsgpack(missingExports, "echoMsgpack", new Uint8Array([1]))).toThrow(TypeError);
  });

  it("frees input allocation in owned-v1 even when free(outPtr, outLen) throws and streams parameterized MIME", async () => {
    const memory = new WebAssembly.Memory({ initial: 1, maximum: 4 });
    let nextPtr = 64;
    const freedPtrs: number[] = [];
    const alloc = (size: number) => {
      const ptr = nextPtr;
      nextPtr += Math.max(size, 16);
      return ptr;
    };
    const throwingFree = (ptr: number, _size: number) => {
      freedPtrs.push(ptr);
      if (freedPtrs.length === 1) {
        throw new Error("out-free boom");
      }
    };
    const echo = (inPtr: number, inLen: number): bigint => {
      const outPtr = alloc(inLen);
      const view = new Uint8Array(memory.buffer);
      view.set(view.slice(inPtr, inPtr + inLen), outPtr);
      return (BigInt(outPtr) << 32n) | BigInt(inLen);
    };
    const instance = {
      exports: { memory, alloc, free: throwingFree, echo },
    } as unknown as WebAssembly.Instance;

    const owned = new WASMClient({ memoryAbi: "owned-v1", maxMemoryPages: 4 });
    expect(() => owned.callMsgpack(instance, "echo", new Uint8Array([1, 2, 3]))).toThrow("out-free boom");
    expect(freedPtrs).toHaveLength(2);

    const streamSpy = vi.spyOn(WebAssembly, "instantiateStreaming");
    const paramResp = new Response(WASM_MAGIC_BYTES, {
      headers: { "Content-Type": "Application/Wasm; charset=utf-8" },
    });
    const result = await new WASMClient().instantiateStreaming(paramResp);
    expect(result.instance).toBeInstanceOf(WebAssembly.Instance);
    expect(streamSpy).toHaveBeenCalledOnce();
  });
});
