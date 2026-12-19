/**
 * Zero-copy Apache Arrow IPC stream client (`@vertebra/client/arrow`).
 */

export const ARROW_STREAM_MIME = "application/vnd.apache.arrow.stream";
export const ARROW_FILE_MIME = "application/vnd.apache.arrow.file";
export const ARROW_FILE_MAGIC = new Uint8Array([0x41, 0x52, 0x52, 0x4f, 0x57, 0x31]);
export const ARROW_CONTINUATION_MARKER = 0xffffffff;

export interface ArrowStreamOptions {
  readonly endpoint: string;
  readonly headers?: HeadersInit;
}

function appendNormalizedHeaders(target: Headers, source: HeadersInit | undefined): void {
  if (source === undefined) {
    return;
  }
  const normalized = new Headers(source);
  normalized.forEach((value, key) => {
    target.set(key, value);
  });
}

function buildHeadersRecord(base: HeadersInit | undefined, override?: HeadersInit): Record<string, string> {
  const merged = new Headers();
  merged.set("Accept", ARROW_STREAM_MIME);
  appendNormalizedHeaders(merged, base);
  appendNormalizedHeaders(merged, override);
  const record: Record<string, string> = {};
  merged.forEach((value, key) => {
    if (key === "accept") {
      record.Accept = value;
    } else {
      record[key] = value;
    }
  });
  return record;
}

function validateArrowResponse(response: Response): void {
  if (!response.ok) {
    throw new Error(`Failed to fetch Arrow IPC stream: HTTP ${response.status}`);
  }
  const contentType = response.headers.get("content-type");
  if (contentType !== null && contentType.trim() !== "") {
    const mediaType = contentType.split(";")[0]?.trim().toLowerCase() ?? "";
    if (mediaType !== ARROW_STREAM_MIME && mediaType !== ARROW_FILE_MIME) {
      throw new Error(`Unexpected Arrow IPC content-type: ${contentType}`);
    }
  }
}

function concatUint8Arrays(left: Uint8Array, right: Uint8Array): Uint8Array {
  const merged = new Uint8Array(left.byteLength + right.byteLength);
  merged.set(left, 0);
  merged.set(right, left.byteLength);
  return merged;
}

export class ArrowStreamClient {
  private readonly endpoint: string;
  private readonly baseHeaders: Record<string, string>;

  public constructor(options: ArrowStreamOptions) {
    this.endpoint = options.endpoint;
    this.baseHeaders = buildHeadersRecord(options.headers);
  }

  public static hasIpcHeader(bytes: Uint8Array): boolean {
    if (bytes.byteLength < 8) {
      return false;
    }
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    if (view.getUint32(0, true) === ARROW_CONTINUATION_MARKER) {
      return view.getInt32(4, true) >= 0;
    }
    for (let i = 0; i < ARROW_FILE_MAGIC.byteLength; i += 1) {
      if (bytes[i] !== ARROW_FILE_MAGIC[i]) {
        return false;
      }
    }
    return bytes[6] === 0x00 && bytes[7] === 0x00;
  }

  public get url(): string {
    return this.endpoint;
  }

  public get headers(): Record<string, string> {
    return { ...this.baseHeaders };
  }

  public async fetchBytes(init?: RequestInit): Promise<Uint8Array> {
    const response = await fetch(this.endpoint, {
      ...init,
      headers:
        init?.headers !== undefined ? buildHeadersRecord(this.baseHeaders, init.headers) : { ...this.baseHeaders },
    });
    validateArrowResponse(response);
    const buffer = await response.arrayBuffer();
    const bytes = new Uint8Array(buffer);
    if (!ArrowStreamClient.hasIpcHeader(bytes)) {
      throw new Error("Invalid Arrow IPC payload");
    }
    return bytes;
  }

  public async *streamChunks(init?: RequestInit): AsyncGenerator<Uint8Array> {
    const response = await fetch(this.endpoint, {
      ...init,
      headers:
        init?.headers !== undefined ? buildHeadersRecord(this.baseHeaders, init.headers) : { ...this.baseHeaders },
    });
    validateArrowResponse(response);
    if (response.body === null) {
      throw new Error("Arrow IPC response has no readable body");
    }

    const reader = response.body.getReader();
    let headerValidated = false;
    let prefix: Uint8Array | null = null;
    let completed = false;

    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) {
          if (!headerValidated) {
            throw new Error("Invalid Arrow IPC payload");
          }
          completed = true;
          break;
        }
        if (value.byteLength === 0) {
          continue;
        }
        if (headerValidated) {
          yield value;
          continue;
        }
        const candidate: Uint8Array = prefix === null ? value : concatUint8Arrays(prefix, value);
        if (candidate.byteLength < 8) {
          prefix = candidate;
          continue;
        }
        if (!ArrowStreamClient.hasIpcHeader(candidate)) {
          throw new Error("Invalid Arrow IPC payload");
        }
        headerValidated = true;
        prefix = null;
        yield candidate;
      }
    } finally {
      if (!completed) {
        await reader.cancel().catch(() => undefined);
      }
      reader.releaseLock();
    }
  }
}
