/**
 * Event-stream reader for `fetch` responses, following the WHATWG line and field rules.
 */

export interface SseEventMeta {
  id?: string;
  retry?: number;
}

export interface SseEventReadOptions {
  signal?: AbortSignal;
  /** Dispatch an event the stream ends inside instead of discarding it. */
  flushAtEnd?: boolean;
  /** Maximum UTF-8 byte length of a single line, excluding line endings. Defaults to 4 MiB. */
  maxLineBytes?: number;
  /** Maximum UTF-8 byte length of an event's joined `data` payload. Defaults to 16 MiB. */
  maxEventBytes?: number;
  onLastEventId?: (id: string) => void;
  onRetry?: (retryMs: number) => void;
}

const DEFAULT_MAX_LINE_BYTES = 4 * 1024 * 1024;
const DEFAULT_MAX_EVENT_BYTES = 16 * 1024 * 1024;
const RETRY_DIGITS = /^[0-9]+$/;

function assertSignalNotAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw signal.reason ?? new Error("The operation was aborted");
  }
}

function cancelUnlockedBody(response: Response): void {
  if (response.body && !response.body.locked) {
    void response.body.cancel().catch(() => undefined);
  }
}

function hasEventStreamMediaType(contentType: string | null): boolean {
  if (contentType === null) {
    return false;
  }
  const mediaType = (contentType.split(";", 1)[0] ?? "").trim().toLowerCase();
  return mediaType === "text/event-stream";
}

function acquireEventStreamReader(response: Response): ReadableStreamDefaultReader<Uint8Array> {
  if (!response.ok) {
    cancelUnlockedBody(response);
    throw new TypeError(`Event stream request failed with status ${response.status}`);
  }
  if (!hasEventStreamMediaType(response.headers.get("content-type"))) {
    cancelUnlockedBody(response);
    throw new TypeError("Event stream response must have content-type text/event-stream");
  }
  if (!response.body) {
    throw new TypeError("Event stream has no response body");
  }
  return response.body.getReader();
}

interface SseParseState {
  eventName: string;
  data: string[];
  dataBytes: number;
  lastEventId: string | undefined;
  retryMs: number | undefined;
}

interface SseCarry {
  text: string;
  bytes: number;
}

interface SseReadLimits {
  maxLineBytes: number;
  maxEventBytes: number;
}

function resolveByteLimit(value: number | undefined, fallback: number, name: string, response: Response): number {
  if (value === undefined) return fallback;
  if (!Number.isSafeInteger(value) || value < 1) {
    cancelUnlockedBody(response);
    throw new RangeError(`Event stream ${name} must be a positive safe integer`);
  }
  return value;
}

function utf8ByteLength(text: string): number {
  let bytes = 0;
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    if (code < 0x80) {
      bytes += 1;
    } else if (code < 0x800) {
      bytes += 2;
    } else if (code >= 0xd800 && code <= 0xdbff) {
      // TextDecoder always emits well-formed UTF-16 surrogate pairs.
      bytes += 4;
      i += 1;
    } else {
      bytes += 3;
    }
  }
  return bytes;
}

function appendLineBytes(currentBytes: number, segment: string, maxLineBytes: number): number {
  if (currentBytes + segment.length > maxLineBytes) {
    throw new RangeError(`Event stream line exceeds maxLineBytes (${maxLineBytes})`);
  }
  const nextBytes = currentBytes + utf8ByteLength(segment);
  if (nextBytes > maxLineBytes) {
    throw new RangeError(`Event stream line exceeds maxLineBytes (${maxLineBytes})`);
  }
  return nextBytes;
}

function applySseField(
  line: string,
  lineBytes: number,
  state: SseParseState,
  maxEventBytes: number,
  onLastEventId?: (id: string) => void,
  onRetry?: (retryMs: number) => void,
): void {
  if (line.startsWith(":")) return;
  const colon = line.indexOf(":");
  const name = colon < 0 ? line : line.slice(0, colon);
  const raw = colon < 0 ? "" : line.slice(colon + 1);
  const value = raw.startsWith(" ") ? raw.slice(1) : raw;
  if (name === "data") {
    // Field name, colon, and optional single leading space are ASCII (1 byte per code unit).
    const valueBytes = lineBytes - (line.length - value.length);
    const nextBytes = state.dataBytes + (state.data.length > 0 ? 1 : 0) + valueBytes;
    if (nextBytes > maxEventBytes) {
      throw new RangeError(`Event stream event exceeds maxEventBytes (${maxEventBytes})`);
    }
    state.dataBytes = nextBytes;
    state.data.push(value);
  } else if (name === "event") {
    state.eventName = value;
  } else if (name === "id") {
    if (!value.includes("\0")) {
      state.lastEventId = value;
      onLastEventId?.(value);
    }
  } else if (name === "retry" && RETRY_DIGITS.test(value)) {
    const parsed = Number.parseInt(value, 10);
    if (Number.isSafeInteger(parsed)) {
      state.retryMs = parsed;
      onRetry?.(parsed);
    }
  }
}

async function dispatchSseEvent(
  state: SseParseState,
  onEvent: (data: string, eventName: string, meta: SseEventMeta) => boolean | undefined | Promise<boolean | undefined>,
  signal?: AbortSignal,
): Promise<{ dispatched: boolean; stop: boolean }> {
  const payload = state.data;
  const name = state.eventName;
  state.data = [];
  state.dataBytes = 0;
  state.eventName = "";
  if (!payload.length) return { dispatched: false, stop: false };
  const meta: SseEventMeta = {};
  if (state.lastEventId !== undefined) meta.id = state.lastEventId;
  if (state.retryMs !== undefined) meta.retry = state.retryMs;
  const stop = await onEvent(payload.join("\n"), name, meta);
  assertSignalNotAborted(signal);
  return { dispatched: true, stop: stop === true };
}

async function processChunkText(
  text: string,
  carry: SseCarry,
  state: SseParseState,
  limits: SseReadLimits,
  onEvent: (data: string, eventName: string, meta: SseEventMeta) => boolean | undefined | Promise<boolean | undefined>,
  options: SseEventReadOptions,
): Promise<{ dispatched: number; stopped: boolean }> {
  let start = 0;
  let dispatched = 0;
  const breaks = /\r\n?|\n/g;
  let match: RegExpExecArray | null = breaks.exec(text);
  while (match) {
    const segment = text.slice(start, match.index);
    const lineBytes = appendLineBytes(carry.bytes, segment, limits.maxLineBytes);
    const line = carry.text ? carry.text + segment : segment;
    carry.text = "";
    carry.bytes = 0;
    start = breaks.lastIndex;
    if (line !== "") {
      applySseField(line, lineBytes, state, limits.maxEventBytes, options.onLastEventId, options.onRetry);
    } else {
      const outcome = await dispatchSseEvent(state, onEvent, options.signal);
      if (outcome.dispatched) dispatched += 1;
      if (outcome.stop) return { dispatched, stopped: true };
    }
    match = breaks.exec(text);
  }
  if (start < text.length) {
    const tail = text.slice(start);
    carry.bytes = appendLineBytes(carry.bytes, tail, limits.maxLineBytes);
    carry.text = carry.text ? carry.text + tail : tail;
  }
  return { dispatched, stopped: false };
}

/**
 * Read `text/event-stream` events from a response body.
 *
 * `onEvent` receives the joined `data` lines, the `event` name, and parsed stream metadata (`id`, `retry`) of each
 * event; returning `true` stops reading.
 * The reader is cancelled and released on every exit. An abort rejects with `signal.reason`.
 *
 * @returns The number of events dispatched.
 */
export async function readSseEvents(
  response: Response,
  onEvent: (data: string, eventName: string, meta: SseEventMeta) => boolean | undefined | Promise<boolean | undefined>,
  options: SseEventReadOptions = {},
): Promise<number> {
  const { signal, flushAtEnd, maxLineBytes, maxEventBytes, onLastEventId, onRetry } = options;
  if (signal?.aborted) {
    cancelUnlockedBody(response);
    throw signal.reason ?? new Error("The operation was aborted");
  }
  const limits: SseReadLimits = {
    maxLineBytes: resolveByteLimit(maxLineBytes, DEFAULT_MAX_LINE_BYTES, "maxLineBytes", response),
    maxEventBytes: resolveByteLimit(maxEventBytes, DEFAULT_MAX_EVENT_BYTES, "maxEventBytes", response),
  };
  const reader = acquireEventStreamReader(response);
  const decoder = new TextDecoder();
  const carry: SseCarry = { text: "", bytes: 0 };
  let heldCr = false;
  const state: SseParseState = { eventName: "", data: [], dataBytes: 0, lastEventId: undefined, retryMs: undefined };
  let dispatched = 0;

  const abort = () => {
    void reader.cancel(signal?.reason).catch(() => undefined);
  };
  signal?.addEventListener("abort", abort, { once: true });
  try {
    assertSignalNotAborted(signal);
    for (;;) {
      const { done, value } = await reader.read();
      assertSignalNotAborted(signal);
      const chunk: string = (heldCr ? "\r" : "") + (done ? decoder.decode() : decoder.decode(value, { stream: true }));
      heldCr = !done && chunk.endsWith("\r");
      const text = heldCr ? chunk.slice(0, -1) : chunk;
      const step = await processChunkText(text, carry, state, limits, onEvent, options);
      dispatched += step.dispatched;
      if (step.stopped) return dispatched;
      if (done) break;
    }
    if (carry.text !== "") {
      applySseField(carry.text, carry.bytes, state, limits.maxEventBytes, onLastEventId, onRetry);
    }
    if (flushAtEnd) {
      const outcome = await dispatchSseEvent(state, onEvent, signal);
      if (outcome.dispatched) dispatched += 1;
    }
    return dispatched;
  } finally {
    signal?.removeEventListener("abort", abort);
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}
