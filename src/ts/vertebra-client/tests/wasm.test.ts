import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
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

  it("ensures every subpath in package.json exports has matching dist artifacts", () => {
    const pkgPath = path.resolve(__dirname, "../package.json");
    const pkg = JSON.parse(readFileSync(pkgPath, "utf-8"));
    const exportsMap = pkg.exports as Record<string, { types: string; import: string }>;

    for (const [subpath, paths] of Object.entries(exportsMap)) {
      const jsPath = path.resolve(__dirname, "..", paths.import);
      const dtsPath = path.resolve(__dirname, "..", paths.types);
      expect(existsSync(jsPath), `Missing JS for export ${subpath}: ${jsPath}`).toBe(true);
      expect(existsSync(dtsPath), `Missing DTS for export ${subpath}: ${dtsPath}`).toBe(true);
    }
  });
});
