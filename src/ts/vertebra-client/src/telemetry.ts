const HEX_32_RE = /^[0-9a-f]{32}$/i;
const HEX_16_RE = /^[0-9a-f]{16}$/i;
const HEX_2_RE = /^[0-9a-f]{2}$/i;
const ZERO_TRACE_ID = "0".repeat(32);
const ZERO_SPAN_ID = "0".repeat(16);
const BYTE_HEX: readonly string[] = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, "0"));

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i += 1) {
    out += BYTE_HEX[bytes[i] ?? 0] ?? "00";
  }
  return out;
}

function randomHex(byteLength: number): string {
  const cryptoObj = globalThis.crypto;
  if (typeof cryptoObj?.getRandomValues !== "function") {
    throw new Error("crypto.getRandomValues is required for TraceContext ID generation");
  }
  const bytes = new Uint8Array(byteLength);
  for (let attempt = 0; attempt < 8; attempt += 1) {
    cryptoObj.getRandomValues(bytes);
    for (let i = 0; i < byteLength; i += 1) {
      if (bytes[i] !== 0) {
        return bytesToHex(bytes);
      }
    }
  }
  bytes[byteLength - 1] = 1;
  return bytesToHex(bytes);
}

export class TraceContext {
  readonly version: string;
  readonly traceId: string;
  readonly spanId: string;
  readonly traceFlags: number;
  readonly traceState?: string;

  constructor(version: string | number, traceId: string, spanId: string, traceFlags = 1, traceState?: string) {
    this.version =
      typeof version === "number"
        ? (BYTE_HEX[version & 0xff] ?? "00")
        : version.length === 2
          ? version.toLowerCase()
          : version.toLowerCase().padStart(2, "0").slice(0, 2);
    this.traceId = traceId.toLowerCase();
    this.spanId = spanId.toLowerCase();
    this.traceFlags = traceFlags;
    if (traceState !== undefined && traceState.trim() !== "") {
      this.traceState = traceState.trim();
    }
  }

  static parse(header: string, traceState?: string): TraceContext | null {
    const trimmed = header.trim();
    const parts = trimmed.split("-");
    if (parts.length < 4) {
      return null;
    }
    const [verHex, traceId, spanId, flagsHex, ...extensions] = parts;
    if (
      !verHex ||
      !traceId ||
      !spanId ||
      !flagsHex ||
      !HEX_2_RE.test(verHex) ||
      !HEX_32_RE.test(traceId) ||
      !HEX_16_RE.test(spanId) ||
      !HEX_2_RE.test(flagsHex)
    ) {
      return null;
    }
    const version = Number.parseInt(verHex, 16);
    if (version === 0xff || traceId === ZERO_TRACE_ID || spanId === ZERO_SPAN_ID) {
      return null;
    }
    if (version === 0 && parts.length !== 4) {
      return null;
    }
    if (extensions.some((seg) => seg.length === 0)) {
      return null;
    }
    const traceFlags = Number.parseInt(flagsHex, 16);
    return new TraceContext(verHex.toLowerCase(), traceId.toLowerCase(), spanId.toLowerCase(), traceFlags, traceState);
  }

  format(): string {
    return `${this.version}-${this.traceId}-${this.spanId}-${BYTE_HEX[this.traceFlags & 0xff] ?? "00"}`;
  }

  static format(ctx: TraceContext): string {
    return ctx.format();
  }

  private static createChild(ctx?: TraceContext | null): TraceContext {
    const validCtx =
      ctx &&
      HEX_32_RE.test(ctx.traceId) &&
      ctx.traceId !== ZERO_TRACE_ID &&
      HEX_16_RE.test(ctx.spanId) &&
      ctx.spanId !== ZERO_SPAN_ID &&
      ctx.version.toLowerCase() !== "ff"
        ? ctx
        : null;

    return validCtx
      ? new TraceContext("00", validCtx.traceId, randomHex(8), validCtx.traceFlags, validCtx.traceState)
      : new TraceContext("00", randomHex(16), randomHex(8), 1);
  }

  static formatChild(ctx?: TraceContext | null): string {
    return TraceContext.createChild(ctx).format();
  }

  static injectHeader(
    headers: Record<string, string> | Headers = {},
    ctx?: TraceContext | null,
  ): Record<string, string> {
    const normalized: Record<string, string> = {};
    let existingTraceState: string | undefined;
    const copyEntry = (key: string, value: string): void => {
      const lower = key.toLowerCase();
      if (lower === "traceparent") {
        return;
      }
      if (lower === "tracestate") {
        existingTraceState = value;
        return;
      }
      normalized[key] = value;
    };

    if (typeof Headers !== "undefined" && headers instanceof Headers) {
      headers.forEach((value, key) => {
        copyEntry(key, value);
      });
    } else {
      const record = headers as Record<string, string>;
      for (const key in record) {
        if (Object.hasOwn(record, key)) {
          const value = record[key];
          if (value !== undefined) {
            copyEntry(key, value);
          }
        }
      }
    }

    const child = TraceContext.createChild(ctx);
    normalized.traceparent = child.format();
    const traceState = child.traceState ?? existingTraceState;
    if (traceState !== undefined && traceState !== "") {
      normalized.tracestate = traceState;
    }
    return normalized;
  }
}
