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

const LINE_END = /\r\n|\r|\n/g;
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
export async function readSseEvents(
  response: Response,
  onEvent: (data: string, eventName: string, meta: SseEventMeta) => boolean | undefined | Promise<boolean | undefined>,
  options: SseEventReadOptions = {},
): Promise<number> {
  const reader = response.body?.getReader();
  if (!reader) throw new Error("Event stream has no response body");
  const { signal, flushAtEnd, onLastEventId, onRetry } = options;
  const decoder = new TextDecoder();
  let lineParts: string[] = [];
  let heldCr = false;
  let eventName = "";
  let data: string[] = [];
  let lastEventId: string | undefined;
  let retryMs: number | undefined;
  let dispatched = 0;

  const field = (line: string): void => {
    if (line.startsWith(":")) return;
    const colon = line.indexOf(":");
    const name = colon < 0 ? line : line.slice(0, colon);
    const raw = colon < 0 ? "" : line.slice(colon + 1);
    const value = raw.startsWith(" ") ? raw.slice(1) : raw;
    if (name === "data") {
      data.push(value);
    } else if (name === "event") {
      eventName = value;
    } else if (name === "id") {
      if (!value.includes("\0")) {
        lastEventId = value;
        onLastEventId?.(value);
      }
    } else if (name === "retry" && RETRY_DIGITS.test(value)) {
      const parsed = Number.parseInt(value, 10);
      if (Number.isSafeInteger(parsed)) {
        retryMs = parsed;
        onRetry?.(parsed);
      }
    }
  };

  const dispatch = async (): Promise<boolean> => {
    const payload = data;
    const name = eventName;
    data = [];
    eventName = "";
    if (!payload.length) return false;
    dispatched += 1;
    const meta: SseEventMeta = {};
    if (lastEventId !== undefined) meta.id = lastEventId;
    if (retryMs !== undefined) meta.retry = retryMs;
    const stop = await onEvent(payload.join("\n"), name, meta);
    assertSignalNotAborted(signal);
    return stop === true;
  };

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
      let start = 0;
      for (const delimiter of text.matchAll(LINE_END)) {
        lineParts.push(text.slice(start, delimiter.index));
        start = delimiter.index + delimiter[0].length;
        const line = lineParts.join("");
        lineParts = [];
        if (line !== "") field(line);
        else if (await dispatch()) return dispatched;
      }
      if (start < text.length) lineParts.push(text.slice(start));
      if (done) break;
    }
    const last = lineParts.join("");
    if (last !== "") field(last);
    if (flushAtEnd) await dispatch();
    return dispatched;
  } finally {
    signal?.removeEventListener("abort", abort);
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}
