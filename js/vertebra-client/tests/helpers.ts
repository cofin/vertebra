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

function createListenerBus<TArgs extends unknown[]>() {
  const listeners = new Map<string, Set<(...args: TArgs) => void>>();
  let closeCount = 0;
  let connectCount = 0;

  return {
    add(key: string, cb: (...args: TArgs) => void) {
      let set = listeners.get(key);
      if (!set) {
        set = new Set();
        listeners.set(key, set);
      }
      set.add(cb);
      return () => {
        const cur = listeners.get(key);
        if (!cur) return;
        cur.delete(cb);
        if (cur.size === 0) listeners.delete(key);
      };
    },
    connect() {
      connectCount += 1;
    },
    close() {
      closeCount += 1;
    },
    emit(key: string, ...args: TArgs) {
      const set = listeners.get(key);
      if (!set) return;
      for (const cb of [...set]) cb(...args);
    },
    listenerCount(key?: string) {
      if (key !== undefined) return listeners.get(key)?.size ?? 0;
      let total = 0;
      for (const s of listeners.values()) total += s.size;
      return total;
    },
    get closeCount() {
      return closeCount;
    },
    get connectCount() {
      return connectCount;
    },
  };
}

export function createRealtimeMocks() {
  const wsBus = createListenerBus<[data: unknown, frame: unknown]>();
  const wsSubscribeOptions: Array<unknown> = [];

  const wsClient = {
    subscribe<T>(
      topic: string,
      cb: (data: T, frame: unknown) => void,
      options?: { autoConnect?: boolean; autoClose?: boolean },
    ) {
      wsSubscribeOptions.push(options);
      return wsBus.add(topic, cb as (data: unknown, frame: unknown) => void);
    },
    connect() {
      wsBus.connect();
    },
    close() {
      wsBus.close();
    },
    emit(topic: string, data: unknown, frame: unknown) {
      wsBus.emit(topic, data, frame);
    },
    listenerCount(topic?: string) {
      return wsBus.listenerCount(topic);
    },
    get closeCount() {
      return wsBus.closeCount;
    },
    get connectCount() {
      return wsBus.connectCount;
    },
    subscribeOptions: wsSubscribeOptions,
  };

  const sseBus = createListenerBus<[data: unknown, meta: { id: string | null; event: string }]>();

  const sseClient = {
    on<T>(event: string, cb: (data: T, meta: { id: string | null; event: string }) => void) {
      return sseBus.add(event, cb as (data: unknown, meta: { id: string | null; event: string }) => void);
    },
    connect() {
      sseBus.connect();
    },
    close() {
      sseBus.close();
    },
    emit(event: string, data: unknown, id: string | null = null) {
      sseBus.emit(event, data, { id, event });
    },
    listenerCount(event?: string) {
      return sseBus.listenerCount(event);
    },
    get closeCount() {
      return sseBus.closeCount;
    },
    get connectCount() {
      return sseBus.connectCount;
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
