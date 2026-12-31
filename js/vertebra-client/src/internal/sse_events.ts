import { abortReason, assertNotAborted } from "./abort";
import { cancelUnusedBody, hasEventStreamMediaType } from "./http";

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

export type SseEventCallback = (
  data: string,
  eventName: string,
  meta: SseEventMeta,
) => boolean | undefined | Promise<boolean | undefined>;

const DEFAULT_MAX_LINE_BYTES = 4 * 1024 * 1024;
const DEFAULT_MAX_EVENT_BYTES = 16 * 1024 * 1024;
const RETRY_DIGITS = /^[0-9]+$/;

function acquireEventStreamReader(response: Response): ReadableStreamDefaultReader<Uint8Array> {
  if (!response.ok) {
    cancelUnusedBody(response);
    throw new TypeError(`Event stream request failed with status ${response.status}`);
  }
  if (!hasEventStreamMediaType(response.headers.get("content-type"))) {
    cancelUnusedBody(response);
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
  parts: string[];
  text: string;
  bytes: number;
}

function resolveByteLimit(value: number | undefined, fallback: number, name: string, response: Response): number {
  if (value === undefined) return fallback;
  if (!Number.isSafeInteger(value) || value < 1) {
    cancelUnusedBody(response);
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

function flushCarry(carry: SseCarry, segment: string): string {
  if (carry.parts.length > 0) {
    carry.parts.push(segment);
    const joined = carry.parts.join("");
    carry.parts.length = 0;
    carry.text = "";
    carry.bytes = 0;
    return joined;
  }
  const line = carry.text ? carry.text + segment : segment;
  carry.text = "";
  carry.bytes = 0;
  return line;
}

function pushCarry(carry: SseCarry, tail: string): void {
  if (carry.parts.length > 0) {
    carry.parts.push(tail);
  } else if (carry.text) {
    carry.parts.push(carry.text, tail);
    carry.text = "";
  } else {
    carry.text = tail;
  }
}

function applySseField(
  line: string,
  lineBytes: number,
  state: SseParseState,
  maxEventBytes: number,
  onLastEventId?: (id: string) => void,
  onRetry?: (retryMs: number) => void,
): void {
  if (line.charCodeAt(0) === 0x3a) return;
  const colon = line.indexOf(":");
  const name = colon < 0 ? line : line.slice(0, colon);
  let valueStart = colon < 0 ? line.length : colon + 1;
  if (valueStart < line.length && line.charCodeAt(valueStart) === 0x20) {
    valueStart += 1;
  }
  const value = valueStart === line.length ? "" : line.slice(valueStart);
  if (name === "data") {
    const valueBytes = lineBytes - valueStart;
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
  onEvent: SseEventCallback,
  signal?: AbortSignal,
): Promise<number> {
  const payload = state.data;
  const name = state.eventName;
  state.data = [];
  state.dataBytes = 0;
  state.eventName = "";
  if (payload.length === 0) return 0;
  const meta: SseEventMeta = {};
  if (state.lastEventId !== undefined) meta.id = state.lastEventId;
  if (state.retryMs !== undefined) meta.retry = state.retryMs;
  const data = payload.length === 1 ? (payload[0] ?? "") : payload.join("\n");
  const stop = await onEvent(data, name, meta);
  assertNotAborted(signal);
  return stop === true ? 2 : 1;
}

function findLineBreak(text: string, from: number): number {
  const lf = text.indexOf("\n", from);
  const cr = text.indexOf("\r", from);
  if (cr === -1) return lf;
  if (lf === -1) return cr;
  return Math.min(cr, lf);
}

async function processChunkText(
  text: string,
  carry: SseCarry,
  state: SseParseState,
  maxLineBytes: number,
  maxEventBytes: number,
  onEvent: SseEventCallback,
  options: SseEventReadOptions,
  counts: { dispatched: number; stopped: boolean },
): Promise<void> {
  let start = 0;
  const len = text.length;
  while (start < len) {
    const br = findLineBreak(text, start);
    if (br === -1) {
      const tail = start === 0 ? text : text.slice(start);
      carry.bytes = appendLineBytes(carry.bytes, tail, maxLineBytes);
      pushCarry(carry, tail);
      return;
    }
    const segment = text.slice(start, br);
    const lineBytes = appendLineBytes(carry.bytes, segment, maxLineBytes);
    const line = flushCarry(carry, segment);
    start = text.charCodeAt(br) === 0x0d && br + 1 < len && text.charCodeAt(br + 1) === 0x0a ? br + 2 : br + 1;
    if (line !== "") {
      applySseField(line, lineBytes, state, maxEventBytes, options.onLastEventId, options.onRetry);
    } else if (state.data.length > 0 || state.eventName !== "") {
      const outcome = await dispatchSseEvent(state, onEvent, options.signal);
      if (outcome > 0) counts.dispatched += 1;
      if (outcome === 2) {
        counts.stopped = true;
        return;
      }
    }
  }
}

/**
 * Read `text/event-stream` events from a response body.
 *
 * `onEvent` receives the joined `data` lines, the `event` name, and parsed stream metadata (`id`, `retry`) of each
 * event; returning `true` stops reading.
 * The reader is cancelled (unless cleanly exhausted) and released on every exit. An abort rejects with `signal.reason`.
 *
 * @returns The number of events dispatched.
 */
export async function readSseEvents(
  response: Response,
  onEvent: SseEventCallback,
  options: SseEventReadOptions = {},
): Promise<number> {
  const { signal, flushAtEnd, onLastEventId, onRetry } = options;
  if (signal?.aborted) {
    cancelUnusedBody(response);
    throw abortReason(signal);
  }
  const maxLineBytes = resolveByteLimit(options.maxLineBytes, DEFAULT_MAX_LINE_BYTES, "maxLineBytes", response);
  const maxEventBytes = resolveByteLimit(options.maxEventBytes, DEFAULT_MAX_EVENT_BYTES, "maxEventBytes", response);
  const reader = acquireEventStreamReader(response);
  const decoder = new TextDecoder();
  const carry: SseCarry = { parts: [], text: "", bytes: 0 };
  let heldCr = false;
  let completed = false;
  const state: SseParseState = { eventName: "", data: [], dataBytes: 0, lastEventId: undefined, retryMs: undefined };
  const counts = { dispatched: 0, stopped: false };

  const abort = () => {
    void reader.cancel(signal?.reason).catch(() => undefined);
  };
  signal?.addEventListener("abort", abort, { once: true });
  try {
    assertNotAborted(signal);
    for (;;) {
      const { done, value } = await reader.read();
      assertNotAborted(signal);
      const decoded = done ? decoder.decode() : decoder.decode(value, { stream: true });
      const chunk: string = heldCr ? `\r${decoded}` : decoded;
      heldCr = !done && chunk.length > 0 && chunk.charCodeAt(chunk.length - 1) === 0x0d;
      const text = heldCr ? chunk.slice(0, -1) : chunk;
      await processChunkText(text, carry, state, maxLineBytes, maxEventBytes, onEvent, options, counts);
      if (counts.stopped) return counts.dispatched;
      if (done) {
        completed = true;
        break;
      }
    }
    if (carry.text !== "" || carry.parts.length > 0) {
      const remainingBytes = carry.bytes;
      const remaining = flushCarry(carry, "");
      applySseField(remaining, remainingBytes, state, maxEventBytes, onLastEventId, onRetry);
    }
    if (flushAtEnd && (await dispatchSseEvent(state, onEvent, signal)) > 0) {
      counts.dispatched += 1;
    }
    return counts.dispatched;
  } finally {
    signal?.removeEventListener("abort", abort);
    if (!completed) {
      await reader.cancel().catch(() => undefined);
    }
    reader.releaseLock();
  }
}
