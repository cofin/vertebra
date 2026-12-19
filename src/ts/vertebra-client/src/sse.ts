import { BoundedKeySet } from "./internal/lru_set";
import { ReconnectScheduler } from "./internal/reconnect";

export interface SseClientOptions {
  withCredentials?: boolean;
  initialLastEventId?: string | null;
  lastEventIdQueryParam?: string;
  maxReconnectAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  /** Time a stream must stay open before reconnect attempts reset. Defaults to 5 seconds; 0 resets on open. */
  stableConnectionMs?: number;
  /** Optional AbortSignal that permanently closes the stream and prevents reopening. */
  signal?: AbortSignal;
  /** Parse string event data as JSON when valid, falling back to raw text. Defaults to true. */
  parseJson?: boolean;
  onError?: (error: unknown) => void;
  onConnectionChange?: (connected: boolean) => void;
  onReconnectExhausted?: () => void;
}

export interface SseMessageMeta {
  event: string;
  lastEventId: string | null;
  raw: MessageEvent;
}

export type SseEventHandler<T = unknown> = (data: T, meta: SseMessageMeta) => void;

const DEFAULT_MAX_RECONNECT_ATTEMPTS = 20;
const DEFAULT_BASE_DELAY_MS = 500;
const DEFAULT_MAX_DELAY_MS = 30_000;
const MAX_IDEMPOTENCY_KEYS = 1024;

export class SseClient {
  private readonly baseUrl: string;
  private readonly withCredentials: boolean;
  private readonly lastEventIdParam: string;
  private readonly parseJson: boolean;
  private readonly signal?: AbortSignal;
  private readonly onSignalAbort?: () => void;
  private readonly reconnect: ReconnectScheduler;
  private readonly onError?: (error: unknown) => void;
  private readonly onConnectionChange?: (connected: boolean) => void;
  private readonly onReconnectExhausted?: () => void;

  private es: EventSource | null = null;
  private connected = false;
  private lastEventId: string | null;
  private seenNonEmptyIdOnConnection = false;
  private manuallyClosed = false;
  private aborted = false;
  private handlers = new Map<string, Set<SseEventHandler<unknown>>>();
  private boundDomListeners = new Map<string, (ev: Event) => void>();
  private seenIdempotencyKeys = new BoundedKeySet(MAX_IDEMPOTENCY_KEYS);

  constructor(url: string, options: SseClientOptions = {}) {
    this.baseUrl = url;
    this.withCredentials = options.withCredentials ?? false;
    this.lastEventId = options.initialLastEventId ?? null;
    this.lastEventIdParam = options.lastEventIdQueryParam ?? "lastEventId";
    this.parseJson = options.parseJson ?? true;
    this.signal = options.signal;
    this.onError = options.onError;
    this.onConnectionChange = options.onConnectionChange;
    this.onReconnectExhausted = options.onReconnectExhausted;
    this.reconnect = new ReconnectScheduler(
      options.maxReconnectAttempts ?? DEFAULT_MAX_RECONNECT_ATTEMPTS,
      options.baseDelayMs ?? DEFAULT_BASE_DELAY_MS,
      options.maxDelayMs ?? DEFAULT_MAX_DELAY_MS,
      options.stableConnectionMs,
    );
    if (this.signal) {
      if (this.signal.aborted) {
        this.aborted = true;
        this.manuallyClosed = true;
      } else {
        this.onSignalAbort = () => {
          this.aborted = true;
          this.close();
        };
        this.signal.addEventListener("abort", this.onSignalAbort, { once: true });
      }
    }
  }

  /** Return the most recently observed SSE `Last-Event-ID`. */
  getLastEventId(): string | null {
    return this.lastEventId;
  }

  /** Return `true` when the underlying `EventSource` is open. */
  isConnected(): boolean {
    return this.es !== null && this.es.readyState === 1;
  }

  /** Register a typed handler for `event` (use `"message"` for default unnamed events). */
  on<T = unknown>(event: string, handler: SseEventHandler<T>): () => void {
    let set = this.handlers.get(event);
    if (!set) {
      set = new Set();
      this.handlers.set(event, set);
      if (this.es) {
        this.attachEventListener(this.es, event);
      }
    }
    const wrapped: SseEventHandler<unknown> = (data, meta) => {
      handler(data as T, meta);
    };
    set.add(wrapped);

    return () => {
      const current = this.handlers.get(event);
      if (!current) return;
      current.delete(wrapped);
      if (current.size === 0) {
        this.handlers.delete(event);
        const domListener = this.boundDomListeners.get(event);
        if (domListener && this.es) {
          this.es.removeEventListener(event, domListener as EventListener);
        }
        this.boundDomListeners.delete(event);
      }
    };
  }

  /** Open the `EventSource` stream, appending `lastEventId` when resuming. */
  connect(): void {
    if (this.aborted || this.signal?.aborted) {
      this.aborted = true;
      return;
    }
    if (typeof EventSource === "undefined") return;
    if (this.es && this.es.readyState !== 2) return;
    if (this.es) {
      this.cleanupEventSource();
    }

    this.manuallyClosed = false;
    this.seenNonEmptyIdOnConnection = false;
    const targetUrl = this.buildConnectionUrl();
    const es = new EventSource(targetUrl, {
      withCredentials: this.withCredentials,
    });
    this.es = es;

    es.onopen = () => {
      if (this.es !== es) return;
      this.reconnect.opened();
      if (!this.connected) {
        this.connected = true;
        this.onConnectionChange?.(true);
      }
    };

    es.onerror = (event) => {
      if (this.es !== es || this.manuallyClosed || this.aborted) return;
      this.cleanupEventSource();
      this.onError?.(event);
      if (this.manuallyClosed || this.aborted) return;
      if (!this.reconnect.schedule(() => this.connect())) {
        this.onReconnectExhausted?.();
      }
    };

    for (const eventName of this.handlers.keys()) {
      this.attachEventListener(es, eventName);
    }
  }

  /** Detach the active source and suspend retries while retaining handlers, cursor, and attempt count. */
  pause(): void {
    this.manuallyClosed = true;
    this.reconnect.pause();
    this.cleanupEventSource();
  }

  /** Clear reconnect backoff state and attempt count without opening a new connection. */
  resetReconnect(): void {
    this.reconnect.cancel();
  }

  /** Permanently close the SSE stream and cancel pending reconnect timers. */
  close(): void {
    this.manuallyClosed = true;
    if (this.signal && this.onSignalAbort) {
      this.signal.removeEventListener("abort", this.onSignalAbort);
    }
    this.reconnect.cancel();
    this.cleanupEventSource();
  }

  private buildConnectionUrl(): string {
    if (!this.lastEventId) {
      return this.baseUrl;
    }
    try {
      const parsed = new URL(this.baseUrl);
      parsed.searchParams.set(this.lastEventIdParam, this.lastEventId);
      return parsed.toString();
    } catch {
      const hashIndex = this.baseUrl.indexOf("#");
      const beforeHash = hashIndex >= 0 ? this.baseUrl.slice(0, hashIndex) : this.baseUrl;
      const hash = hashIndex >= 0 ? this.baseUrl.slice(hashIndex) : "";
      const queryIndex = beforeHash.indexOf("?");
      const path = queryIndex >= 0 ? beforeHash.slice(0, queryIndex) : beforeHash;
      const params = new URLSearchParams(queryIndex >= 0 ? beforeHash.slice(queryIndex + 1) : "");
      params.set(this.lastEventIdParam, this.lastEventId);
      const query = params.toString();
      return query ? `${path}?${query}${hash}` : `${path}${hash}`;
    }
  }

  private attachEventListener(es: EventSource, eventName: string): void {
    if (this.boundDomListeners.has(eventName)) return;
    const listener = (rawEvent: Event) => {
      if (this.es !== es || this.aborted) return;
      this.dispatchMessageEvent(eventName, rawEvent as MessageEvent);
    };
    this.boundDomListeners.set(eventName, listener);
    es.addEventListener(eventName, listener as EventListener);
  }

  private dispatchMessageEvent(eventName: string, msgEvent: MessageEvent): void {
    if (typeof msgEvent.lastEventId === "string") {
      if (msgEvent.lastEventId !== "") {
        this.seenNonEmptyIdOnConnection = true;
        this.lastEventId = msgEvent.lastEventId;
      } else if (this.seenNonEmptyIdOnConnection) {
        this.lastEventId = null;
      }
    }
    const parsed = this.decodeMessageData(msgEvent.data);
    if (this.isDuplicatePayload(parsed)) {
      return;
    }
    const meta: SseMessageMeta = {
      event: eventName,
      lastEventId: this.lastEventId,
      raw: msgEvent,
    };
    const set = this.handlers.get(eventName);
    if (!set) return;
    for (const handler of set) {
      try {
        handler(parsed, meta);
      } catch (error) {
        this.onError?.(error);
      }
    }
  }

  private decodeMessageData(raw: unknown): unknown {
    if (!this.parseJson || typeof raw !== "string") {
      return raw;
    }
    try {
      return JSON.parse(raw) as unknown;
    } catch {
      return raw;
    }
  }

  private isDuplicatePayload(parsed: unknown): boolean {
    if (parsed === null || typeof parsed !== "object" || !("idempotencyKey" in parsed)) {
      return false;
    }
    const key = (parsed as Record<string, unknown>).idempotencyKey;
    return typeof key === "string" && key.trim().length > 0 && !this.seenIdempotencyKeys.add(key);
  }

  private cleanupEventSource(): void {
    if (!this.es) return;
    this.reconnect.closed();
    for (const [eventName, listener] of this.boundDomListeners.entries()) {
      this.es.removeEventListener(eventName, listener as EventListener);
    }
    this.boundDomListeners.clear();
    this.es.onopen = null;
    this.es.onerror = null;
    this.es.close();
    this.es = null;
    if (this.connected) {
      this.connected = false;
      this.onConnectionChange?.(false);
    }
  }
}
