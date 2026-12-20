/**
 * Zero-copy Apache Arrow IPC stream client (`@vertebra/client/arrow`).
 */

import { computeBackoffDelay } from "./client/retry";
import { type CsrfFetchOptions, csrfFetch } from "./csrf";
import { abortableDelay, forwardAbort } from "./internal/abort";

export const ARROW_STREAM_MIME = "application/vnd.apache.arrow.stream";
export const ARROW_FILE_MIME = "application/vnd.apache.arrow.file";
export const ARROW_FILE_MAGIC = new Uint8Array([0x41, 0x52, 0x52, 0x4f, 0x57, 0x31]);
export const ARROW_CONTINUATION_MARKER = 0xffffffff;

const DEFAULT_RETRYABLE_STATUSES: readonly number[] = [408, 429, 500, 502, 503, 504];

export interface ArrowStreamRetryOptions {
  readonly maxAttempts?: number;
  readonly initialDelay?: number;
  readonly retryableStatuses?: readonly number[];
}

export interface ArrowStreamOptions {
  readonly endpoint: string;
  readonly headers?: HeadersInit;
  readonly fetchImpl?: typeof fetch;
  readonly timeoutMs?: number;
  readonly retry?: ArrowStreamRetryOptions | false;
  readonly tokenProvider?: () => string | null | undefined | Promise<string | null | undefined>;
  readonly csrf?: CsrfFetchOptions | boolean;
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

function cancelUnusedBody(response: Response): void {
  if (response.body && !response.body.locked) {
    void response.body.cancel().catch(() => undefined);
  }
}

function validateArrowResponse(response: Response): void {
  if (!response.ok) {
    cancelUnusedBody(response);
    throw new Error(`Failed to fetch Arrow IPC stream: HTTP ${response.status}`);
  }
  const contentType = response.headers.get("content-type");
  if (contentType !== null && contentType.trim() !== "") {
    const mediaType = contentType.split(";")[0]?.trim().toLowerCase() ?? "";
    if (mediaType !== ARROW_STREAM_MIME && mediaType !== ARROW_FILE_MIME) {
      cancelUnusedBody(response);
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
  private readonly fetchImpl?: typeof fetch;
  private readonly timeoutMs?: number;
  private readonly retryConfig: {
    readonly maxAttempts: number;
    readonly initialDelay: number;
    readonly retryableStatuses: readonly number[];
  } | null;
  private readonly tokenProvider?: ArrowStreamOptions["tokenProvider"];
  private readonly csrfConfig: CsrfFetchOptions | null;

  public constructor(options: ArrowStreamOptions) {
    this.endpoint = options.endpoint;
    this.baseHeaders = buildHeadersRecord(options.headers);
    this.fetchImpl = options.fetchImpl;
    if (options.timeoutMs !== undefined && (!Number.isFinite(options.timeoutMs) || options.timeoutMs < 0)) {
      throw new TypeError("ArrowStreamClient timeoutMs must be a finite non-negative number");
    }
    this.timeoutMs = options.timeoutMs;
    if (options.retry && typeof options.retry === "object") {
      const maxAttempts = options.retry.maxAttempts ?? 3;
      const initialDelay = options.retry.initialDelay ?? 1000;
      if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 0) {
        throw new TypeError("ArrowStreamClient retry.maxAttempts must be a non-negative safe integer");
      }
      if (!Number.isFinite(initialDelay) || initialDelay < 0) {
        throw new TypeError("ArrowStreamClient retry.initialDelay must be a finite non-negative number");
      }
      this.retryConfig = {
        maxAttempts,
        initialDelay,
        retryableStatuses: options.retry.retryableStatuses ?? DEFAULT_RETRYABLE_STATUSES,
      };
    } else {
      this.retryConfig = null;
    }
    this.tokenProvider = options.tokenProvider;
    this.csrfConfig =
      options.csrf === true ? {} : options.csrf && typeof options.csrf === "object" ? options.csrf : null;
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

  private async buildAttemptHeaders(
    init: RequestInit | undefined,
    callerSignal: AbortSignal | undefined,
  ): Promise<Record<string, string>> {
    const headers =
      init?.headers !== undefined ? buildHeadersRecord(this.baseHeaders, init.headers) : { ...this.baseHeaders };
    if (this.tokenProvider) {
      const token = await this.tokenProvider();
      callerSignal?.throwIfAborted();
      if (token) {
        headers.authorization = `Bearer ${token}`;
      }
    }
    return headers;
  }

  private async fetchAttempt(
    fetchFn: typeof fetch,
    headers: Record<string, string>,
    init: RequestInit | undefined,
    callerSignal: AbortSignal | undefined,
  ): Promise<Response> {
    let controller: AbortController | undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let detach: (() => void) | undefined;
    let requestSignal = callerSignal;
    if (this.timeoutMs !== undefined && this.timeoutMs > 0) {
      controller = new AbortController();
      timer = setTimeout(() => {
        controller?.abort(
          typeof DOMException !== "undefined"
            ? new DOMException("Arrow IPC request timed out", "TimeoutError")
            : new Error("Arrow IPC request timed out"),
        );
      }, this.timeoutMs);
      if (callerSignal) {
        detach = forwardAbort(callerSignal, controller);
      }
      requestSignal = controller.signal;
    }

    try {
      const requestInit: RequestInit = {
        ...init,
        headers,
        ...(requestSignal !== undefined ? { signal: requestSignal } : {}),
      };
      if (this.csrfConfig !== null) {
        return await csrfFetch(this.endpoint, {
          ...this.csrfConfig,
          fetch: this.csrfConfig.fetch ?? fetchFn,
          ...requestInit,
        });
      }
      return await fetchFn(this.endpoint, requestInit);
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
      detach?.();
    }
  }

  private async executeFetch(init?: RequestInit): Promise<Response> {
    const fetchFn = this.fetchImpl ?? fetch;
    const maxAttempts = this.retryConfig ? this.retryConfig.maxAttempts : 0;
    const initialDelay = this.retryConfig ? this.retryConfig.initialDelay : 1000;
    const retryableStatuses = this.retryConfig ? this.retryConfig.retryableStatuses : DEFAULT_RETRYABLE_STATUSES;
    const callerSignal = init?.signal ?? undefined;

    for (let attempt = 0; attempt <= maxAttempts; attempt += 1) {
      callerSignal?.throwIfAborted();
      const headers = await this.buildAttemptHeaders(init, callerSignal);
      try {
        const response = await this.fetchAttempt(fetchFn, headers, init, callerSignal);
        if (!response.ok && attempt < maxAttempts && retryableStatuses.includes(response.status)) {
          cancelUnusedBody(response);
          await abortableDelay(computeBackoffDelay(attempt, initialDelay), callerSignal);
          continue;
        }
        return response;
      } catch (error: unknown) {
        if (callerSignal?.aborted || attempt >= maxAttempts) {
          throw error;
        }
        await abortableDelay(computeBackoffDelay(attempt, initialDelay), callerSignal);
      }
    }

    throw new Error("Arrow IPC request failed after retries");
  }

  public async fetchBytes(init?: RequestInit): Promise<Uint8Array> {
    const response = await this.executeFetch(init);
    validateArrowResponse(response);
    const buffer = await response.arrayBuffer();
    const bytes = new Uint8Array(buffer);
    if (!ArrowStreamClient.hasIpcHeader(bytes)) {
      throw new Error("Invalid Arrow IPC payload");
    }
    return bytes;
  }

  public async *streamChunks(init?: RequestInit): AsyncGenerator<Uint8Array> {
    const response = await this.executeFetch(init);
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
