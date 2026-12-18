import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { HttpClient } from "../src/client/client";
import { routeUrl } from "../src/router";
import { createDeferred, jsonResponse, routes } from "./helpers";

type MockReadonlySignal<T> = () => T;

interface MockWritableSignal<T> {
  (): T;
  set: (value: T) => void;
  update: (updater: (current: T) => T) => void;
  asReadonly: () => MockReadonlySignal<T>;
}

const angularRuntime = vi.hoisted(() => {
  class MockInjectionToken<T> {
    readonly _desc: string;
    readonly _brand?: T;

    constructor(desc: string) {
      this._desc = desc;
    }
  }

  class MockDestroyRef {
    private readonly callbacks: Array<() => void> = [];

    onDestroy(cb: () => void): () => void {
      this.callbacks.push(cb);
      return () => {
        const index = this.callbacks.indexOf(cb);
        if (index !== -1) {
          this.callbacks.splice(index, 1);
        }
      };
    }

    triggerDestroy(): void {
      for (const cb of [...this.callbacks]) {
        cb();
      }
      this.callbacks.length = 0;
    }
  }

  let serviceInstance: unknown = null;
  let activeEffect: (() => void) | null = null;
  let trackingEnabled = true;
  const providers = new Map<unknown, unknown>();
  let destroyRef: MockDestroyRef = new MockDestroyRef();

  return {
    InjectionToken: MockInjectionToken,
    DestroyRef: MockDestroyRef,
    reset() {
      serviceInstance = null;
      activeEffect = null;
      trackingEnabled = true;
      providers.clear();
      destroyRef = new MockDestroyRef();
    },
    setService(instance: unknown) {
      serviceInstance = instance;
    },
    registerProvider(provider: { provide: unknown; useValue: unknown }) {
      providers.set(provider.provide, provider.useValue);
    },
    destroyScope() {
      destroyRef.triggerDestroy();
    },
    Injectable(options: unknown) {
      return (ctor: unknown) => {
        angularRuntime.decorated = { options, ctor };
      };
    },
    decorated: null as { options: unknown; ctor: unknown } | null,
    inject<T>(token: unknown, options?: { optional?: boolean }): T | null {
      if (token === MockDestroyRef) {
        return destroyRef as unknown as T;
      }
      if (token instanceof MockInjectionToken) {
        if (providers.has(token)) {
          return providers.get(token) as T;
        }
        if (options?.optional) {
          return null;
        }
        throw new Error(`No provider for ${token._desc}`);
      }
      if (providers.has(token)) {
        return providers.get(token) as T;
      }
      if (!serviceInstance) {
        const Ctor = token as new () => T;
        serviceInstance = new Ctor();
      }
      return serviceInstance as T;
    },
    signal<T>(initialValue: T): MockWritableSignal<T> {
      let value = initialValue;
      const subscribers = new Set<() => void>();

      const read = (() => {
        if (trackingEnabled && activeEffect) {
          subscribers.add(activeEffect);
        }
        return value;
      }) as MockWritableSignal<T>;

      read.set = (nextValue: T) => {
        value = nextValue;
        for (const sub of [...subscribers]) {
          sub();
        }
      };

      read.update = (updater: (current: T) => T) => {
        read.set(updater(value));
      };

      read.asReadonly = (): MockReadonlySignal<T> => () => read();

      return read;
    },
    effect(fn: (onCleanup: (cleanupFn: () => void) => void) => void) {
      let cleanups: Array<() => void> = [];
      let destroyed = false;
      const runCleanups = () => {
        for (const cleanup of cleanups) {
          cleanup();
        }
        cleanups = [];
      };
      const runner = () => {
        if (destroyed) return;
        runCleanups();
        const prevEffect = activeEffect;
        activeEffect = runner;
        try {
          fn((cleanupFn) => {
            cleanups.push(cleanupFn);
          });
        } finally {
          activeEffect = prevEffect;
        }
      };
      runner();
      return {
        destroy: () => {
          destroyed = true;
          runCleanups();
        },
      };
    },
    untracked<T>(fn: () => T): T {
      const prev = trackingEnabled;
      trackingEnabled = false;
      try {
        return fn();
      } finally {
        trackingEnabled = prev;
      }
    },
  };
});

vi.mock("@angular/core", () => ({
  Injectable: angularRuntime.Injectable,
  InjectionToken: angularRuntime.InjectionToken,
  DestroyRef: angularRuntime.DestroyRef,
  inject: angularRuntime.inject,
  signal: angularRuntime.signal,
  effect: angularRuntime.effect,
  untracked: angularRuntime.untracked,
}));

import { ClientService, injectMutation, injectQuery, provideVertebra, VERTEBRA_CLIENT } from "../src/angular/index";

describe("Angular adapter", () => {
  it("registers ClientService as a root provider", () => {
    expect(angularRuntime.decorated?.options).toEqual({ providedIn: "root" });
    expect(angularRuntime.decorated?.ctor).toBe(ClientService);
  });

  beforeEach(() => {
    angularRuntime.reset();
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    angularRuntime.reset();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("manages ClientService lifecycle, injectQuery signals, reactive reloads, and injectMutation", async () => {
    const service = new ClientService();
    expect(() => service.getClient()).toThrow("ClientService must be initialized with init()");

    service.init({ baseURL: "http://api.test", retry: { maxAttempts: 0 } });
    angularRuntime.setService(service);
    expect(service.getClient()).toBeDefined();

    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ id: 1, name: "Alice" }))
      .mockResolvedValueOnce(jsonResponse({ id: 2, name: "Bob" }))
      .mockResolvedValueOnce(jsonResponse({ message: "Query failed" }, 500))
      .mockResolvedValueOnce(jsonResponse({ id: 3, name: "Created" }, 201))
      .mockResolvedValueOnce(jsonResponse({ message: "Bad payload" }, 400));

    const userId = angularRuntime.signal(1);
    const enabled = angularRuntime.signal(true);

    const query = injectQuery<{ id: number }, { id: number; name: string }>(
      routes["users.get"].method,
      routeUrl(routes, "users.get", { id: 1 }),
      () => ({ id: userId() }),
      { enabled },
    );

    await vi.waitFor(() => expect(query.loading()).toBe(false));
    expect(query.data()).toEqual({ id: 1, name: "Alice" });
    expect(query.error()).toBeNull();

    userId.set(2);
    await vi.waitFor(() => expect(query.loading()).toBe(false));
    expect(query.data()).toEqual({ id: 2, name: "Bob" });
    expect(mockFetch).toHaveBeenCalledTimes(2);

    await query.refresh();
    expect(query.loading()).toBe(false);
    expect(query.error()).toBeInstanceOf(Error);
    expect(query.error()?.message).toContain("Query failed");

    enabled.set(false);
    await query.refresh();
    expect(mockFetch).toHaveBeenCalledTimes(3);

    const mutation = injectMutation<{ name: string }, { id: number; name: string }>(
      routes["users.create"].method,
      routeUrl(routes, "users.create"),
    );
    const created = await mutation.mutate({ name: "Created" });
    expect(created).toEqual({ id: 3, name: "Created" });
    expect(mutation.loading()).toBe(false);
    expect(mutation.error()).toBeNull();
    expect(mockFetch).toHaveBeenLastCalledWith(
      "http://api.test/users",
      expect.objectContaining({
        method: "POST",
        body: JSON.stringify({ name: "Created" }),
      }),
    );

    await expect(mutation.mutate({ name: "" })).rejects.toThrow("Bad payload");
    expect(mutation.loading()).toBe(false);
    expect(mutation.error()).toBeInstanceOf(Error);
  });

  it("supports provideVertebra(), optional input, enabled() signal transitions, AbortSignal cleanup, and injectMutation data/reset", async () => {
    const mockFetch = vi.mocked(fetch);
    const customClient = new HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const provider = provideVertebra(customClient);
    expect(provider.provide).toBe(VERTEBRA_CLIENT);
    expect(provider.useValue).toBe(customClient);
    angularRuntime.registerProvider(provider);

    mockFetch
      .mockResolvedValueOnce(jsonResponse({ items: ["a"] }))
      .mockResolvedValueOnce(jsonResponse({ items: ["b"] }));

    const enabled = angularRuntime.signal(false);
    const optionalQuery = injectQuery<undefined, { items: string[] }>("GET", "/items", undefined, {
      enabled,
      headers: { "X-Angular": "1" },
    });

    expect(mockFetch).not.toHaveBeenCalled();
    expect(optionalQuery.loading()).toBe(false);

    enabled.set(true);
    await vi.waitFor(() => expect(optionalQuery.data()).toEqual({ items: ["a"] }));
    expect(mockFetch).toHaveBeenLastCalledWith(
      "http://api.test/items",
      expect.objectContaining({
        headers: expect.objectContaining({ "x-angular": "1" }),
      }),
    );

    await optionalQuery.refresh();
    expect(optionalQuery.data()).toEqual({ items: ["b"] });

    mockFetch.mockReset();
    const firstPending = createDeferred<Response>();
    const secondPending = createDeferred<Response>();
    const signals: AbortSignal[] = [];
    mockFetch
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return firstPending.promise;
      })
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return secondPending.promise;
      });

    const page = angularRuntime.signal(1);
    const queryWithAbort = injectQuery<{ page: number }, { page: number }>("GET", "/pages", () => ({ page: page() }), {
      enabled,
    });

    await vi.waitFor(() => expect(signals).toHaveLength(1));
    expect(signals[0]?.aborted).toBe(false);

    page.set(2);
    await vi.waitFor(() => expect(signals).toHaveLength(2));
    expect(signals[0]?.aborted).toBe(true);
    expect(signals[1]?.aborted).toBe(false);
    firstPending.reject(new DOMException("Aborted", "AbortError"));

    angularRuntime.destroyScope();
    expect(signals[1]?.aborted).toBe(true);
    secondPending.reject(new DOMException("Aborted", "AbortError"));
    await vi.waitFor(() => expect(queryWithAbort.loading()).toBe(false));
    expect(queryWithAbort.error()).toBeNull();

    mockFetch.mockReset();
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ id: 44, name: "Ng" }, 201))
      .mockResolvedValueOnce(jsonResponse({ message: "Denied" }, 403));

    const onSuccess = vi.fn();
    const onError = vi.fn();
    const mutation = injectMutation<{ name: string }, { id: number; name: string }>(
      routes["users.create"].method,
      routeUrl(routes, "users.create"),
      { onSuccess, onError },
    );
    expect(mutation.data()).toBeNull();

    const created = await mutation.mutate({ name: "Ng" });
    expect(created).toEqual({ id: 44, name: "Ng" });
    expect(mutation.data()).toEqual({ id: 44, name: "Ng" });
    expect(onSuccess).toHaveBeenCalledWith({ id: 44, name: "Ng" });

    mutation.reset();
    expect(mutation.data()).toBeNull();
    expect(mutation.error()).toBeNull();
    expect(mutation.loading()).toBe(false);

    await expect(mutation.mutate({ name: "Bad" })).rejects.toThrow("Denied");
    expect(onError).toHaveBeenCalledWith(expect.any(Error));
    mutation.reset();
    expect(mutation.error()).toBeNull();
  });

  it("closes internally-owned HttpClient on ClientService.init overwrite and guards injectMutation via DestroyRef", async () => {
    const service = new ClientService();
    service.init({ baseURL: "http://api-one.test" });
    const firstInternal = service.getClient();
    const closeInternalSpy = vi.spyOn(firstInternal, "close");

    const externalClient = new HttpClient({ baseURL: "http://api-ext.test" });
    const closeExternalSpy = vi.spyOn(externalClient, "close");
    service.init(externalClient);
    expect(closeInternalSpy).toHaveBeenCalledTimes(1);

    service.init({ baseURL: "http://api-two.test" });
    expect(closeExternalSpy).not.toHaveBeenCalled();

    angularRuntime.setService(service);
    const mockFetch = vi.mocked(fetch);
    const pending = createDeferred<Response>();
    const signals: AbortSignal[] = [];
    mockFetch.mockImplementationOnce((_url, init) => {
      if (init?.signal) signals.push(init.signal);
      return pending.promise;
    });

    const mutation = injectMutation<{ name: string }, { id: number }>("POST", "/items");
    const promise = mutation.mutate({ name: "late" });
    await vi.waitFor(() => expect(signals).toHaveLength(1));
    expect(mutation.loading()).toBe(true);
    expect(signals[0]?.aborted).toBe(false);

    angularRuntime.destroyScope();
    expect(signals[0]?.aborted).toBe(true);

    pending.resolve(jsonResponse({ id: 99 }));
    await promise;
    expect(mutation.data()).toBeNull();
    expect(mutation.loading()).toBe(true);
  });
});
