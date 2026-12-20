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
  onLastEventId?: (id: string) => void;
  onRetry?: (retryMs: number) => void;
}

const RETRY_DIGITS = /^[0-9]+$/;

function assertSignalNotAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw signal.reason ?? new Error("The operation was aborted");
  }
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

function acquireEventStreamReader(response: Response, signal?: AbortSignal): ReadableStreamDefaultReader<Uint8Array> {
  if (signal?.aborted) {
    cancelUnlockedBody(response);
    throw signal.reason ?? new Error("The operation was aborted");
  }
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

function nextLineBreak(text: string, start: number): { end: number; nextStart: number } | null {
  const lf = text.indexOf("\n", start);
  const cr = text.indexOf("\r", start);
  if (cr !== -1 && (lf === -1 || cr < lf)) {
    return { end: cr, nextStart: cr + (text.charCodeAt(cr + 1) === 10 ? 2 : 1) };
  }
  if (lf !== -1) {
    return { end: lf, nextStart: lf + 1 };
  }
  return null;
}

interface SseParseState {
  eventName: string;
  data: string[];
  lastEventId: string | undefined;
  retryMs: number | undefined;
}

function applySseField(
  line: string,
  state: SseParseState,
  onLastEventId?: (id: string) => void,
  onRetry?: (retryMs: number) => void,
): void {
  if (line.startsWith(":")) return;
  const colon = line.indexOf(":");
  const name = colon < 0 ? line : line.slice(0, colon);
  const raw = colon < 0 ? "" : line.slice(colon + 1);
  const value = raw.startsWith(" ") ? raw.slice(1) : raw;
  if (name === "data") {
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
  carry: string,
  state: SseParseState,
  onEvent: (data: string, eventName: string, meta: SseEventMeta) => boolean | undefined | Promise<boolean | undefined>,
  options: SseEventReadOptions,
): Promise<{ carry: string; dispatched: number; stopped: boolean }> {
  let start = 0;
  let nextCarry = carry;
  let dispatched = 0;
  let br = nextLineBreak(text, start);
  while (br !== null) {
    const segment = text.slice(start, br.end);
    const line = nextCarry ? nextCarry + segment : segment;
    nextCarry = "";
    start = br.nextStart;
    if (line !== "") {
      applySseField(line, state, options.onLastEventId, options.onRetry);
    } else {
      const outcome = await dispatchSseEvent(state, onEvent, options.signal);
      if (outcome.dispatched) dispatched += 1;
      if (outcome.stop) return { carry: nextCarry, dispatched, stopped: true };
    }
    br = nextLineBreak(text, start);
  }
  if (start < text.length) {
    const tail = text.slice(start);
    nextCarry = nextCarry ? nextCarry + tail : tail;
  }
  return { carry: nextCarry, dispatched, stopped: false };
}

export async function readSseEvents(
  response: Response,
  onEvent: (data: string, eventName: string, meta: SseEventMeta) => boolean | undefined | Promise<boolean | undefined>,
  options: SseEventReadOptions = {},
): Promise<number> {
  const { signal, flushAtEnd, onLastEventId, onRetry } = options;
  const reader = acquireEventStreamReader(response, signal);
  const decoder = new TextDecoder();
  let carry = "";
  let heldCr = false;
  const state: SseParseState = { eventName: "", data: [], lastEventId: undefined, retryMs: undefined };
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
      const step = await processChunkText(text, carry, state, onEvent, options);
      carry = step.carry;
      dispatched += step.dispatched;
      if (step.stopped) return dispatched;
      if (done) break;
    }
    if (carry !== "") applySseField(carry, state, onLastEventId, onRetry);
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
