/**
 * Browser and Worker WebAssembly execution bridge (`@vertebra/client/wasm`).
 */

export const WASM_MAGIC_BYTES = new Uint8Array([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00]);

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export type WasmMemoryAbi = "borrowed" | "owned-v1";

export interface WASMClientOptions {
  readonly maxMemoryPages?: number;
  readonly imports?: WebAssembly.Imports;
  /** Guest memory ownership ABI. Defaults to `"borrowed"`; `"owned-v1"` copies results and frees distinct guest allocations. */
  readonly memoryAbi?: WasmMemoryAbi;
}

export class WASMClient {
  private readonly maxMemoryPages: number;
  private readonly baseImports: WebAssembly.Imports;
  private readonly memoryAbi: WasmMemoryAbi;

  public constructor(options: WASMClientOptions = {}) {
    this.maxMemoryPages = options.maxMemoryPages ?? 256;
    this.baseImports = options.imports ?? {};
    this.memoryAbi = options.memoryAbi ?? "borrowed";
  }

  public static isValidBinary(bytes: Uint8Array): boolean {
    if (bytes.byteLength < 8) {
      return false;
    }
    for (let i = 0; i < 8; i += 1) {
      if (bytes[i] !== WASM_MAGIC_BYTES[i]) {
        return false;
      }
    }
    return true;
  }

  public get memoryLimitBytes(): number {
    return this.maxMemoryPages * 65536;
  }

  public async instantiateBytes(bytes: Uint8Array): Promise<WebAssembly.WebAssemblyInstantiatedSource> {
    if (!WASMClient.isValidBinary(bytes)) {
      throw new Error("Invalid WebAssembly binary magic header");
    }
    const module = await WebAssembly.compile(bytes as unknown as BufferSource);
    this.validateImportedMemories(module);
    const instance = await WebAssembly.instantiate(module, this.baseImports);
    this.validateMemories(Object.values(instance.exports));
    return { module, instance };
  }

  /**
   * Instantiate a successful response, streaming compilation when the runtime
   * and the response media type support it.
   */
  public async instantiateStreaming(
    source: Response | PromiseLike<Response>,
  ): Promise<WebAssembly.WebAssemblyInstantiatedSource> {
    const response = await source;
    if (!response.ok) {
      throw new TypeError(`WebAssembly request failed: ${response.status}`);
    }
    const rawContentType = response.headers.get("content-type");
    const mediaType = rawContentType?.split(";", 1)[0]?.trim().toLowerCase() ?? "";
    if (typeof WebAssembly.instantiateStreaming !== "function" || mediaType !== "application/wasm") {
      return this.instantiateBytes(new Uint8Array(await response.arrayBuffer()));
    }
    this.validateImportedMemories();
    const streamSource =
      rawContentType === "application/wasm"
        ? response
        : new Response(response.body, {
            status: response.status,
            statusText: response.statusText,
            headers: { "content-type": "application/wasm" },
          });
    const result = await WebAssembly.instantiateStreaming(streamSource, this.baseImports);
    this.validateMemories(Object.values(result.instance.exports));
    return result;
  }

  private validateImportedMemories(module?: WebAssembly.Module): void {
    if (module && typeof WebAssembly.Module.imports === "function") {
      for (const desc of WebAssembly.Module.imports(module)) {
        if (desc.kind !== "memory") continue;
        const modImports = this.baseImports[desc.module];
        if (typeof modImports === "object" && modImports !== null) {
          const imported = (modImports as Record<string, unknown>)[desc.name];
          if (imported instanceof WebAssembly.Memory && imported.buffer.byteLength > this.memoryLimitBytes) {
            throw new RangeError("WebAssembly memory exceeds configured maxMemoryPages");
          }
        }
      }
    }
    for (const modImports of Object.values(this.baseImports)) {
      if (typeof modImports === "object" && modImports !== null) {
        this.validateMemories(Object.values(modImports));
      }
    }
  }

  private validateMemories(values: readonly unknown[]): void {
    for (const value of values) {
      if (value instanceof WebAssembly.Memory && value.buffer.byteLength > this.memoryLimitBytes) {
        throw new RangeError("WebAssembly memory exceeds configured maxMemoryPages");
      }
    }
  }

  private assertMemoryRange(memory: WebAssembly.Memory, ptr: number, len: number, label: string): ArrayBuffer {
    const buffer = memory.buffer;
    if (buffer.byteLength > this.memoryLimitBytes) {
      throw new RangeError("WebAssembly memory exceeds configured maxMemoryPages");
    }
    if (
      !Number.isSafeInteger(ptr) ||
      !Number.isSafeInteger(len) ||
      ptr < 0 ||
      len < 0 ||
      ptr + len > buffer.byteLength
    ) {
      throw new RangeError(`Invalid WebAssembly ${label} memory range (${ptr}, ${len})`);
    }
    return buffer;
  }

  private unpackResultPointer(rawResult: unknown, exportName: string): { readonly ptr: number; readonly len: number } {
    if (typeof rawResult !== "bigint" && (typeof rawResult !== "number" || !Number.isInteger(rawResult))) {
      throw new TypeError(`Export ${exportName} must return a packed i64 pointer/length`);
    }
    const packed = BigInt(rawResult);
    const ptr = Number((packed >> 32n) & 0xffff_ffffn);
    const len = Number(packed & 0xffff_ffffn);
    return { ptr, len };
  }

  private callLinearMemoryOwned(
    instance: WebAssembly.Instance,
    exportName: string,
    fn: (...args: unknown[]) => unknown,
    inputBytes: Uint8Array,
  ): Uint8Array {
    const memory = instance.exports.memory;
    const allocFn = instance.exports.alloc;
    const freeFn = instance.exports.free;
    if (!(memory instanceof WebAssembly.Memory) || typeof allocFn !== "function" || typeof freeFn !== "function") {
      throw new TypeError("WASM owned-v1 ABI requires exported memory, alloc(size), and free(ptr, size)");
    }

    const inLen = inputBytes.byteLength;
    let inPtr = 0;
    let inputAllocated = false;
    let outPtr = 0;
    let outLen = 0;
    let shouldFreeOut = false;

    try {
      if (inLen > 0) {
        inPtr = Number(allocFn(inLen));
        const inBuffer = this.assertMemoryRange(memory, inPtr, inLen, "input");
        inputAllocated = true;
        new Uint8Array(inBuffer, inPtr, inLen).set(inputBytes);
      }

      const rawResult = fn(inPtr, inLen);
      const unpacked = this.unpackResultPointer(rawResult, exportName);
      outPtr = unpacked.ptr;
      outLen = unpacked.len;

      const outBuffer = this.assertMemoryRange(memory, outPtr, outLen, "output");
      let aliasesInput = false;
      if (inputAllocated && outLen > 0) {
        const inEnd = inPtr + inLen;
        const outEnd = outPtr + outLen;
        const overlaps = outPtr < inEnd && inPtr < outEnd;
        if (overlaps) {
          if (outPtr === inPtr && outLen <= inLen) {
            aliasesInput = true;
          } else {
            throw new RangeError(
              `WebAssembly output range (${outPtr}, ${outLen}) partially intersects input range (${inPtr}, ${inLen})`,
            );
          }
        }
      }

      if (outLen > 0 && !aliasesInput) {
        shouldFreeOut = true;
      }

      return outLen === 0 ? new Uint8Array(0) : new Uint8Array(outBuffer, outPtr, outLen).slice();
    } finally {
      try {
        if (shouldFreeOut) {
          freeFn(outPtr, outLen);
        }
      } finally {
        if (inputAllocated) {
          freeFn(inPtr, inLen);
        }
      }
    }
  }

  private callLinearMemoryBorrowed(
    memory: WebAssembly.Memory,
    allocFn: (...args: unknown[]) => unknown,
    freeFn: ((...args: unknown[]) => unknown) | undefined,
    exportName: string,
    fn: (...args: unknown[]) => unknown,
    inputBytes: Uint8Array,
  ): Uint8Array {
    const inLen = inputBytes.byteLength;
    let inPtr = 0;
    let inputAllocated = false;
    try {
      if (inLen > 0) {
        inPtr = Number(allocFn(inLen));
        const inBuffer = this.assertMemoryRange(memory, inPtr, inLen, "input");
        inputAllocated = true;
        new Uint8Array(inBuffer, inPtr, inLen).set(inputBytes);
      }
      const rawResult = fn(inPtr, inLen);
      const { ptr: outPtr, len: outLen } = this.unpackResultPointer(rawResult, exportName);
      const outBuffer = this.assertMemoryRange(memory, outPtr, outLen, "output");
      return outLen === 0 ? new Uint8Array(0) : new Uint8Array(outBuffer, outPtr, outLen).slice();
    } finally {
      if (inputAllocated && freeFn) {
        freeFn(inPtr, inLen);
      }
    }
  }

  public callJson<TInput = unknown, TOutput = unknown>(
    instance: WebAssembly.Instance,
    exportName: string,
    payload: TInput,
  ): TOutput {
    const fn = instance.exports[exportName];
    if (typeof fn !== "function") {
      throw new Error(`Export ${exportName} is not a callable WebAssembly function`);
    }
    const jsonStr = JSON.stringify(payload);
    const encoded = textEncoder.encode(jsonStr);

    if (this.memoryAbi === "owned-v1") {
      const outputBytes = this.callLinearMemoryOwned(
        instance,
        exportName,
        fn as (...args: unknown[]) => unknown,
        encoded,
      );
      return JSON.parse(textDecoder.decode(outputBytes)) as TOutput;
    }

    const allocFn = instance.exports.alloc ?? instance.exports.malloc;
    const freeFn =
      typeof instance.exports.free === "function"
        ? (instance.exports.free as (...args: unknown[]) => unknown)
        : undefined;
    const memory = instance.exports.memory;
    if (typeof allocFn === "function" && memory instanceof WebAssembly.Memory) {
      const outputBytes = this.callLinearMemoryBorrowed(
        memory,
        allocFn as (...args: unknown[]) => unknown,
        freeFn,
        exportName,
        fn as (...args: unknown[]) => unknown,
        encoded,
      );
      return JSON.parse(textDecoder.decode(outputBytes)) as TOutput;
    }
    const rawResult = fn(encoded);
    if (rawResult instanceof Uint8Array) {
      return JSON.parse(textDecoder.decode(rawResult.slice())) as TOutput;
    }
    if (typeof rawResult === "string") {
      return JSON.parse(rawResult) as TOutput;
    }
    return rawResult as TOutput;
  }

  public callMsgpack(instance: WebAssembly.Instance, exportName: string, payloadBytes: Uint8Array): Uint8Array {
    const fn = instance.exports[exportName];
    if (typeof fn !== "function") {
      throw new Error(`Export ${exportName} is not a callable WebAssembly function`);
    }
    if (this.memoryAbi === "owned-v1") {
      return this.callLinearMemoryOwned(instance, exportName, fn as (...args: unknown[]) => unknown, payloadBytes);
    }

    const allocFn = instance.exports.alloc ?? instance.exports.malloc;
    const freeFn =
      typeof instance.exports.free === "function"
        ? (instance.exports.free as (...args: unknown[]) => unknown)
        : undefined;
    const memory = instance.exports.memory;
    if (typeof allocFn === "function" && memory instanceof WebAssembly.Memory) {
      return this.callLinearMemoryBorrowed(
        memory,
        allocFn as (...args: unknown[]) => unknown,
        freeFn,
        exportName,
        fn as (...args: unknown[]) => unknown,
        payloadBytes,
      );
    }
    const res = fn(payloadBytes);
    if (res instanceof Uint8Array) {
      return res.slice();
    }
    throw new TypeError(`Export ${exportName} did not return a Uint8Array`);
  }
}
