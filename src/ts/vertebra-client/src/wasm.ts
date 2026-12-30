/**
 * Browser and Worker WebAssembly execution bridge (`@vertebra/client/wasm`).
 */

import { UTF8_DECODER, UTF8_ENCODER } from "./internal/text";

export const WASM_MAGIC_BYTES = new Uint8Array([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00]);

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
    const maxMemoryPages = options.maxMemoryPages ?? 256;
    if (!Number.isSafeInteger(maxMemoryPages) || maxMemoryPages < 0) {
      throw new RangeError("WASMClient maxMemoryPages must be a non-negative safe integer");
    }
    this.maxMemoryPages = maxMemoryPages;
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
    const source =
      bytes.buffer instanceof ArrayBuffer
        ? new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength)
        : bytes.slice();
    const module = await WebAssembly.compile(source);
    this.validateImportedMemories();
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

  private validateImportedMemories(): void {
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

  private assertMemoryRange(memory: WebAssembly.Memory, ptr: number, len: number, label: string): ArrayBufferLike {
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

  private normalizeInputPointer(raw: unknown): number {
    if (typeof raw !== "number" && typeof raw !== "bigint") {
      return Number.NaN;
    }
    const ptr = Number(raw);
    if (!Number.isInteger(ptr) || ptr < -0x8000_0000 || ptr > 0xffff_ffff) {
      return ptr;
    }
    // Wasm32 returns i32 pointers as signed values, so offsets >= 2 GiB arrive negative.
    return ptr >>> 0;
  }

  private unpackResultPointer(rawResult: unknown, exportName: string): { readonly ptr: number; readonly len: number } {
    if (typeof rawResult !== "bigint" && (typeof rawResult !== "number" || !Number.isSafeInteger(rawResult))) {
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

    let result: Uint8Array | undefined;
    let primaryError: unknown;
    let hasPrimaryError = false;
    try {
      if (inLen > 0) {
        inPtr = this.normalizeInputPointer(allocFn(inLen));
        const inBuffer = this.assertMemoryRange(memory, inPtr, inLen, "input");
        inputAllocated = true;
        new Uint8Array(inBuffer, inPtr, inLen).set(inputBytes);
      }

      const unpacked = this.unpackResultPointer(fn(inPtr, inLen), exportName);
      outPtr = unpacked.ptr;
      outLen = unpacked.len;

      const outBuffer = this.assertMemoryRange(memory, outPtr, outLen, "output");
      const aliasesInput = inputAllocated && checkOutputAliasesInput(inPtr, inLen, outPtr, outLen);
      shouldFreeOut = outLen > 0 && !aliasesInput;
      result = outLen === 0 ? new Uint8Array(0) : new Uint8Array(outBuffer, outPtr, outLen).slice();
    } catch (err) {
      primaryError = err;
      hasPrimaryError = true;
    }

    const freeFailure = releaseOwnedAllocations(
      freeFn as (ptr: number, size: number) => unknown,
      shouldFreeOut ? [outPtr, outLen] : null,
      inputAllocated ? [inPtr, inLen] : null,
    );
    if (hasPrimaryError) throw primaryError;
    if (freeFailure.hasError) throw freeFailure.error;
    return result ?? new Uint8Array(0);
  }

  private callLinearMemoryBorrowed(
    memory: WebAssembly.Memory,
    allocFn: (...args: unknown[]) => unknown,
    exportName: string,
    fn: (...args: unknown[]) => unknown,
    inputBytes: Uint8Array,
  ): Uint8Array {
    const inLen = inputBytes.byteLength;
    let inPtr = 0;
    if (inLen > 0) {
      inPtr = this.normalizeInputPointer(allocFn(inLen));
      const inBuffer = this.assertMemoryRange(memory, inPtr, inLen, "input");
      new Uint8Array(inBuffer, inPtr, inLen).set(inputBytes);
    }
    const rawResult = fn(inPtr, inLen);
    const { ptr: outPtr, len: outLen } = this.unpackResultPointer(rawResult, exportName);
    const outBuffer = this.assertMemoryRange(memory, outPtr, outLen, "output");
    return outLen === 0 ? new Uint8Array(0) : new Uint8Array(outBuffer, outPtr, outLen).slice();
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
    const encoded = UTF8_ENCODER.encode(jsonStr);

    if (this.memoryAbi === "owned-v1") {
      const outputBytes = this.callLinearMemoryOwned(
        instance,
        exportName,
        fn as (...args: unknown[]) => unknown,
        encoded,
      );
      return JSON.parse(UTF8_DECODER.decode(outputBytes)) as TOutput;
    }

    const allocFn = instance.exports.alloc ?? instance.exports.malloc;
    const memory = instance.exports.memory;
    if (typeof allocFn === "function" && memory instanceof WebAssembly.Memory) {
      const outputBytes = this.callLinearMemoryBorrowed(
        memory,
        allocFn as (...args: unknown[]) => unknown,
        exportName,
        fn as (...args: unknown[]) => unknown,
        encoded,
      );
      return JSON.parse(UTF8_DECODER.decode(outputBytes)) as TOutput;
    }
    const rawResult = fn(encoded);
    if (rawResult instanceof Uint8Array) {
      return JSON.parse(UTF8_DECODER.decode(rawResult.slice())) as TOutput;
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
    const memory = instance.exports.memory;
    if (typeof allocFn === "function" && memory instanceof WebAssembly.Memory) {
      return this.callLinearMemoryBorrowed(
        memory,
        allocFn as (...args: unknown[]) => unknown,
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

function checkOutputAliasesInput(inPtr: number, inLen: number, outPtr: number, outLen: number): boolean {
  if (outLen <= 0 || outPtr >= inPtr + inLen || inPtr >= outPtr + outLen) {
    return false;
  }
  if (outPtr === inPtr && outLen <= inLen) {
    return true;
  }
  throw new RangeError(
    `WebAssembly output range (${outPtr}, ${outLen}) partially intersects input range (${inPtr}, ${inLen})`,
  );
}

function releaseOwnedAllocations(
  freeFn: (ptr: number, size: number) => unknown,
  output: readonly [number, number] | null,
  input: readonly [number, number] | null,
): { hasError: boolean; error?: unknown } {
  let hasError = false;
  let error: unknown;
  for (const range of [output, input]) {
    if (range === null) continue;
    try {
      freeFn(range[0], range[1]);
    } catch (err) {
      if (!hasError) {
        hasError = true;
        error = err;
      }
    }
  }
  return { hasError, error };
}
