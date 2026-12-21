const HEX_32_RE = /^[0-9a-f]{32}$/i;
const HEX_16_RE = /^[0-9a-f]{16}$/i;
const HEX_2_RE = /^[0-9a-f]{2}$/i;

function randomHex(byteLength: number): string {
  const getRandomValues = globalThis.crypto?.getRandomValues?.bind(globalThis.crypto);
  if (typeof getRandomValues !== "function") {
    throw new Error("crypto.getRandomValues is required for TraceContext ID generation");
  }
  const bytes = new Uint8Array(byteLength);
  for (let attempt = 0; attempt < 8; attempt += 1) {
    getRandomValues(bytes);
    if (bytes.some((b) => b !== 0)) {
      return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
    }
  }
  bytes[byteLength - 1] = 1;
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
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
        ? (version & 0xff).toString(16).padStart(2, "0")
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
    if (version === 0xff || /^0+$/.test(traceId) || /^0+$/.test(spanId)) {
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
    const ver = this.version.toLowerCase().padStart(2, "0").slice(0, 2);
    const flags = (this.traceFlags & 0xff).toString(16).padStart(2, "0");
    return `${ver}-${this.traceId.toLowerCase()}-${this.spanId.toLowerCase()}-${flags}`;
  }

  static format(ctx: TraceContext): string {
    return ctx.format();
  }

  private static createChild(ctx?: TraceContext | null): TraceContext {
    const validCtx =
      ctx &&
      HEX_32_RE.test(ctx.traceId) &&
      !/^0+$/.test(ctx.traceId) &&
      HEX_16_RE.test(ctx.spanId) &&
      !/^0+$/.test(ctx.spanId) &&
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
      for (const [key, value] of Object.entries(headers)) {
        copyEntry(key, value);
      }
    }

    const child = TraceContext.createChild(ctx);

    const out: Record<string, string> = {
      ...normalized,
      traceparent: child.format(),
    };
    const traceState = child.traceState ?? existingTraceState;
    if (traceState !== undefined && traceState !== "") {
      out.tracestate = traceState;
    }
    return out;
  }
}
