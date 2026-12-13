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
