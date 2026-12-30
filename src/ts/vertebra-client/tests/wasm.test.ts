import { afterEach, describe, expect, it, vi } from "vitest";
import { WASM_MAGIC_BYTES, WASMClient } from "../src/wasm";

function packPtrLen(ptr: number, len: number): bigint {
  return (BigInt(ptr) << 32n) | BigInt(len);
}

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
    expect(freed).toHaveLength(0);
    expect(borrowed.callJson(instance, "echoMsgpack", { ok: true })).toEqual({ ok: true });
    expect(freed).toHaveLength(0);
    expect(() => borrowed.callMsgpack(instance, "trapFn", new Uint8Array([12]))).toThrow(WebAssembly.RuntimeError);
    expect(freed).toHaveLength(0);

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

  it.each(["borrowed", "owned-v1"] as const)(
    "normalizes signed 32-bit alloc pointers to unsigned offsets and rejects invalid returns (%s)",
    (memoryAbi) => {
      const memory = new WebAssembly.Memory({ initial: 1 });
      new Uint8Array(memory.buffer, 0, 2).set([0xaa, 0xaa]);
      let nextAlloc: unknown = 0;
      const free = vi.fn();
      const echo = vi.fn((inPtr: number, inLen: number) => packPtrLen(inPtr, inLen));
      const instance = {
        exports: {
          memory,
          alloc: () => nextAlloc,
          free,
          echo,
        },
      } as unknown as WebAssembly.Instance;
      const client = new WASMClient({ memoryAbi, maxMemoryPages: 1 });

      nextAlloc = -0x8000_0000;
      expect(() => client.callMsgpack(instance, "echo", new Uint8Array([1, 2]))).toThrow(
        new RangeError("Invalid WebAssembly input memory range (2147483648, 2)"),
      );

      nextAlloc = -1;
      expect(() => client.callMsgpack(instance, "echo", new Uint8Array([1, 2]))).toThrow(
        new RangeError("Invalid WebAssembly input memory range (4294967295, 2)"),
      );

      for (const invalid of [Number.NaN, undefined, null, 1.5, Number.POSITIVE_INFINITY, 0x1_0000_0000, -0x8000_0001]) {
        nextAlloc = invalid;
        expect(() => client.callMsgpack(instance, "echo", new Uint8Array([1, 2]))).toThrow(RangeError);
      }
      expect(echo).not.toHaveBeenCalled();
      expect(free).not.toHaveBeenCalled();
      expect(Array.from(new Uint8Array(memory.buffer, 0, 2))).toEqual([0xaa, 0xaa]);

      nextAlloc = 64n;
      expect(Array.from(client.callMsgpack(instance, "echo", new Uint8Array([3, 4])))).toEqual([3, 4]);
      expect(echo).toHaveBeenCalledWith(64, 2);
      if (memoryAbi === "owned-v1") {
        expect(free).toHaveBeenCalledExactlyOnceWith(64, 2);
      } else {
        expect(free).not.toHaveBeenCalled();
      }
    },
  );

  it.each([-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1])(
    "rejects invalid maxMemoryPages=%s",
    (maxMemoryPages) => {
      expect(() => new WASMClient({ maxMemoryPages })).toThrow(RangeError);
    },
  );

  it("rejects unsafe integer packed pointers and preserves primary error when free() throws", () => {
    const memory = new WebAssembly.Memory({ initial: 1 });
    const owned = new WASMClient({ memoryAbi: "owned-v1", maxMemoryPages: 1 });
    const unsafeInstance = {
      exports: {
        memory,
        alloc: () => 64,
        free: vi.fn(),
        unsafe: () => Number.MAX_SAFE_INTEGER + 1,
        trap: () => {
          throw new WebAssembly.RuntimeError("primary trap");
        },
        throwingFree: undefined,
      },
    } as unknown as WebAssembly.Instance;
    expect(() => owned.callMsgpack(unsafeInstance, "unsafe", new Uint8Array([1]))).toThrow(TypeError);

    const free = vi.fn(() => {
      throw new Error("secondary free boom");
    });
    const trapInstance = {
      exports: {
        memory,
        alloc: () => 64,
        free,
        trap: () => {
          throw new WebAssembly.RuntimeError("primary trap");
        },
      },
    } as unknown as WebAssembly.Instance;
    expect(() => owned.callMsgpack(trapInstance, "trap", new Uint8Array([1]))).toThrow("primary trap");
    expect(free).toHaveBeenCalledTimes(1);
  });
});
