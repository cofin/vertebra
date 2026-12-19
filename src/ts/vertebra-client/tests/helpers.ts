import type { RouteRegistry } from "../src/router";

export interface Deferred<T> {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (reason?: unknown) => void;
}

export function createDeferred<T>(): Deferred<T> {
  let resolveFn: ((value: T) => void) | undefined;
  let rejectFn: ((reason?: unknown) => void) | undefined;
  const promise = new Promise<T>((resolve, reject) => {
    resolveFn = resolve;
    rejectFn = reject;
  });
  if (!resolveFn || !rejectFn) {
    throw new Error("Promise executor did not initialize deferred handlers");
  }
  return { promise, resolve: resolveFn, reject: rejectFn };
}

export function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

export const routes = {
  "users.get": { method: "GET", path: "/users/{id}" },
  "users.create": { method: "POST", path: "/users" },
} as const satisfies RouteRegistry;

export function createSyntheticAbortController(): {
  signal: AbortSignal;
  abort: (reason?: unknown) => void;
  activeListeners: () => number;
} {
  const target = new EventTarget();
  let aborted = false;
  let reason: unknown;
  let listeners = 0;
  const wrapped = new Map<EventListenerOrEventListenerObject, EventListener>();

  const signal = {
    get aborted() {
      return aborted;
    },
    get reason() {
      return reason;
    },
    addEventListener(
      type: string,
      listener: EventListenerOrEventListenerObject | null,
      options?: boolean | AddEventListenerOptions,
    ) {
      if (!listener) return;
      const once = typeof options === "object" && options !== null && options.once === true;
      const fn: EventListener = (event) => {
        if (once && wrapped.delete(listener)) {
          listeners -= 1;
        }
        if (typeof listener === "function") {
          listener(event);
        } else {
          listener.handleEvent(event);
        }
      };
      wrapped.set(listener, fn);
      listeners += 1;
      target.addEventListener(type, fn, options);
    },
    removeEventListener(
      type: string,
      listener: EventListenerOrEventListenerObject | null,
      options?: boolean | EventListenerOptions,
    ) {
      if (!listener) return;
      const fn = wrapped.get(listener);
      if (fn) {
        wrapped.delete(listener);
        listeners -= 1;
        target.removeEventListener(type, fn, options);
      }
    },
    dispatchEvent(event: Event) {
      return target.dispatchEvent(event);
    },
  } as unknown as AbortSignal;

  return {
    signal,
    abort(abortReason?: unknown) {
      if (aborted) return;
      aborted = true;
      reason = abortReason;
      target.dispatchEvent(new Event("abort"));
    },
    activeListeners: () => listeners,
  };
}

export function createRealtimeMocks() {
  const wsListeners = new Map<string, Set<(data: unknown, frame: unknown) => void>>();
  const wsSubscribeOptions: Array<unknown> = [];
  let wsCloseCount = 0;
  let wsConnectCount = 0;

  const wsClient = {
    subscribe<T>(
      topic: string,
      cb: (data: T, frame: unknown) => void,
      options?: { autoConnect?: boolean; autoClose?: boolean },
    ) {
      wsSubscribeOptions.push(options);
      let set = wsListeners.get(topic);
      if (!set) {
        set = new Set();
        wsListeners.set(topic, set);
      }
      const wrapped = cb as (data: unknown, frame: unknown) => void;
      set.add(wrapped);
      return () => {
        const cur = wsListeners.get(topic);
        if (!cur) return;
        cur.delete(wrapped);
        if (cur.size === 0) wsListeners.delete(topic);
      };
    },
    connect() {
      wsConnectCount += 1;
    },
    close() {
      wsCloseCount += 1;
    },
    emit(topic: string, data: unknown, frame: unknown) {
      const set = wsListeners.get(topic);
      if (!set) return;
      for (const cb of [...set]) cb(data, frame);
    },
    listenerCount(topic?: string) {
      if (topic !== undefined) return wsListeners.get(topic)?.size ?? 0;
      let total = 0;
      for (const s of wsListeners.values()) total += s.size;
      return total;
    },
    get closeCount() {
      return wsCloseCount;
    },
    get connectCount() {
      return wsConnectCount;
    },
    subscribeOptions: wsSubscribeOptions,
  };

  const sseListeners = new Map<string, Set<(data: unknown, meta: { id: string | null; event: string }) => void>>();
  let sseCloseCount = 0;
  let sseConnectCount = 0;

  const sseClient = {
    on<T>(event: string, cb: (data: T, meta: { id: string | null; event: string }) => void) {
      let set = sseListeners.get(event);
      if (!set) {
        set = new Set();
        sseListeners.set(event, set);
      }
      const wrapped = cb as (data: unknown, meta: { id: string | null; event: string }) => void;
      set.add(wrapped);
      return () => {
        const cur = sseListeners.get(event);
        if (!cur) return;
        cur.delete(wrapped);
        if (cur.size === 0) sseListeners.delete(event);
      };
    },
    connect() {
      sseConnectCount += 1;
    },
    close() {
      sseCloseCount += 1;
    },
    emit(event: string, data: unknown, id: string | null = null) {
      const set = sseListeners.get(event);
      if (!set) return;
      for (const cb of [...set]) cb(data, { id, event });
    },
    listenerCount(event?: string) {
      if (event !== undefined) return sseListeners.get(event)?.size ?? 0;
      let total = 0;
      for (const s of sseListeners.values()) total += s.size;
      return total;
    },
    get closeCount() {
      return sseCloseCount;
    },
    get connectCount() {
      return sseConnectCount;
    },
  };

  const liveListeners = new Set<(state: Readonly<{ count: number }>) => void>();
  let liveState: Readonly<{ count: number }> = { count: 1 };
  let liveCloseCount = 0;

  const liveClient = {
    getSnapshot() {
      return liveState;
    },
    subscribe(cb: (state: Readonly<{ count: number }>) => void) {
      liveListeners.add(cb);
      return () => {
        liveListeners.delete(cb);
      };
    },
    emit(next: { count: number }) {
      liveState = next;
      for (const cb of [...liveListeners]) cb(liveState);
    },
    close() {
      liveCloseCount += 1;
    },
    listenerCount() {
      return liveListeners.size;
    },
    get closeCount() {
      return liveCloseCount;
    },
  };

  const acpListeners = new Set<(update: unknown, sessionId: string) => void>();
  let acpCloseCount = 0;

  const acpClient = {
    onUpdate(cb: (update: unknown, sessionId: string) => void) {
      acpListeners.add(cb);
      return () => {
        acpListeners.delete(cb);
      };
    },
    emit(update: unknown, sessionId: string) {
      for (const cb of [...acpListeners]) cb(update, sessionId);
    },
    close() {
      acpCloseCount += 1;
    },
    listenerCount() {
      return acpListeners.size;
    },
    get closeCount() {
      return acpCloseCount;
    },
  };

  return { wsClient, sseClient, liveClient, acpClient };
}
