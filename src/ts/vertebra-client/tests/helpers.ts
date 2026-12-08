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
