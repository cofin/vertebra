import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { HttpClient } from "../src/client/client";
import { routeUrl } from "../src/router";
import { createDeferred, createRealtimeMocks, createSyntheticAbortController, jsonResponse, routes } from "./helpers";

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

    get callbackCount(): number {
      return this.callbacks.length;
    }
  }

  class MockEnvironmentInjector {
    readonly destroyRef: MockDestroyRef;

    constructor(ref = new MockDestroyRef()) {
      this.destroyRef = ref;
    }

    get<T>(token: unknown, notFoundValue?: T): T {
      if (token === MockDestroyRef) {
        return this.destroyRef as unknown as T;
      }
      return notFoundValue as T;
    }

    destroy(): void {
      this.destroyRef.triggerDestroy();
    }
  }

  let serviceInstance: unknown = null;
  let activeEffect: (() => void) | null = null;
  let trackingEnabled = true;
  const providers = new Map<unknown, unknown>();
  let destroyRef: MockDestroyRef = new MockDestroyRef();
  let envInjector: MockEnvironmentInjector | null = new MockEnvironmentInjector(destroyRef);
  let lastInjectOptions: Array<{ token: unknown; options?: Record<string, unknown> }> = [];
  let inInjectionContext = true;

  return {
    InjectionToken: MockInjectionToken,
    DestroyRef: MockDestroyRef,
    EnvironmentInjector: MockEnvironmentInjector,
    reset() {
      serviceInstance = null;
      activeEffect = null;
      trackingEnabled = true;
      providers.clear();
      destroyRef = new MockDestroyRef();
      envInjector = new MockEnvironmentInjector(destroyRef);
      lastInjectOptions = [];
      inInjectionContext = true;
    },
    setInjectionContext(active: boolean) {
      inInjectionContext = active;
    },
    setService(instance: unknown) {
      serviceInstance = instance;
    },
    registerProvider(provider: { provide: unknown; useValue: unknown }) {
      providers.set(provider.provide, provider.useValue);
    },
    clearProviders() {
      providers.clear();
    },
    setEnvironmentInjector(next: MockEnvironmentInjector | null) {
      envInjector = next;
      if (next) {
        destroyRef = next.destroyRef;
      }
    },
    createEnvironmentInjector() {
      return new MockEnvironmentInjector();
    },
    getDestroyCallbackCount() {
      return destroyRef.callbackCount;
    },
    getInjectCalls() {
      return lastInjectOptions;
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
    inject<T>(token: unknown, options?: { optional?: boolean; self?: boolean }): T | null {
      if (!inInjectionContext) {
        throw new Error("NG0203: inject() must be called from an injection context");
      }
      lastInjectOptions.push({ token, options });
      if (token === MockDestroyRef) {
        return destroyRef as unknown as T;
      }
      if (token === MockEnvironmentInjector) {
        if (envInjector) {
          return envInjector as unknown as T;
        }
        if (options?.optional) {
          return null;
        }
        throw new Error("No EnvironmentInjector");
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
  EnvironmentInjector: angularRuntime.EnvironmentInjector,
  inject: angularRuntime.inject,
  signal: angularRuntime.signal,
  effect: angularRuntime.effect,
  untracked: angularRuntime.untracked,
}));

import {
  ClientService,
  createQueryCache,
  dehydrate,
  hydrate,
  injectACP,
  injectInvalidateQueries,
  injectLiveState,
  injectMutation,
  injectQuery,
  injectQueryCache,
  injectSse,
  injectSubscription,
  provideQueryCache,
  provideVertebra,
  QueryCache,
  VERTEBRA_CLIENT,
  VERTEBRA_QUERY_CACHE,
} from "../src/angular/index";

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

    service.ngOnDestroy();
  });

  it("scopes Angular queries via EnvironmentInjector, inherits VERTEBRA_QUERY_CACHE without self, closes owned client, and hydrates (t09)", async () => {
    const mockFetch = vi.mocked(fetch);

    // Without provideQueryCache or EnvironmentInjector, injectQueryCache throws
    angularRuntime.setEnvironmentInjector(null);
    expect(() => injectQueryCache()).toThrow("Vertebra query cache requires");

    // Two distinct EnvironmentInjectors isolate equal keys and clear owned caches on destroy
    const envA = angularRuntime.createEnvironmentInjector();
    const envB = angularRuntime.createEnvironmentInjector();

    const providerA = provideVertebra({ baseURL: "http://owner-a.test", retry: { maxAttempts: 0 } });
    const ownedClientA = providerA.useValue as HttpClient;
    const closeOwnedASpy = vi.spyOn(ownedClientA, "close");

    mockFetch
      .mockResolvedValueOnce(jsonResponse({ owner: "A", v: 1 }))
      .mockResolvedValueOnce(jsonResponse({ owner: "B", v: 1 }))
      .mockResolvedValueOnce(jsonResponse({ owner: "A", v: 2 }));

    angularRuntime.setEnvironmentInjector(envA);
    angularRuntime.registerProvider(providerA);
    const cacheA = injectQueryCache();

    // Verify VERTEBRA_QUERY_CACHE lookup did NOT pass { self: true }
    const cacheInjectCall = angularRuntime.getInjectCalls().find((c) => c.token === VERTEBRA_QUERY_CACHE);
    expect(cacheInjectCall?.options).toEqual({ optional: true });

    const readerA1 = injectQuery<undefined, { owner: string; v: number }>("GET", "/items");
    const readerA2 = injectQuery<undefined, { owner: string; v: number }>("GET", "/items");
    await vi.waitFor(() => expect(readerA1.data()).toEqual({ owner: "A", v: 1 }));
    await vi.waitFor(() => expect(readerA2.data()).toEqual({ owner: "A", v: 1 }));
    expect(mockFetch).toHaveBeenCalledTimes(1);

    // Owner B in separate EnvironmentInjector
    angularRuntime.clearProviders();
    angularRuntime.setEnvironmentInjector(envB);
    angularRuntime.registerProvider(provideVertebra({ baseURL: "http://owner-b.test", retry: { maxAttempts: 0 } }));
    const cacheB = injectQueryCache();
    expect(cacheB).not.toBe(cacheA);
    const readerB = injectQuery<undefined, { owner: string; v: number }>("GET", "/items");
    await vi.waitFor(() => expect(readerB.data()).toEqual({ owner: "B", v: 1 }));
    expect(mockFetch).toHaveBeenCalledTimes(2);

    // Shared refresh in owner A triggers 1 request and updates both local readers
    await readerA1.refresh();
    expect(mockFetch).toHaveBeenCalledTimes(3);
    expect(readerA1.data()).toEqual({ owner: "A", v: 2 });
    await vi.waitFor(() => expect(readerA2.data()).toEqual({ owner: "A", v: 2 }));
    expect(readerB.data()).toEqual({ owner: "B", v: 1 });

    // Dehydrate before destroying envA
    const payload = dehydrate(cacheA, ["/items"]);

    // Destroying envA clears owned cacheA AND closes owned HttpClient A
    envA.destroy();
    expect(closeOwnedASpy).toHaveBeenCalledTimes(1);
    expect(cacheA.get(QueryCache.stableKey("GET", "/items", undefined), 0)).toBeUndefined();
    expect(cacheB.get(QueryCache.stableKey("GET", "/items", undefined), 0)?.data).toEqual({ owner: "B", v: 1 });
    envB.destroy();

    // Borrowed cache via provideQueryCache survives destroy and SSR hydration avoids first fetch
    mockFetch.mockReset();
    const envC = angularRuntime.createEnvironmentInjector();
    const borrowedCache = createQueryCache();
    expect(() => hydrate(borrowedCache, '{"version":2,"entries":[]}', ["/items"])).toThrow(TypeError);
    hydrate(borrowedCache, payload, ["/items"]);

    angularRuntime.clearProviders();
    angularRuntime.setEnvironmentInjector(envC);
    angularRuntime.registerProvider(provideVertebra(new HttpClient({ baseURL: "http://owner-c.test" })));
    angularRuntime.registerProvider(provideQueryCache(borrowedCache));

    expect(injectQueryCache()).toBe(borrowedCache);
    const hydratedQ = injectQuery<undefined, { owner: string; v: number }>("GET", "/items");
    expect(hydratedQ.data()).toEqual({ owner: "A", v: 2 });
    expect(mockFetch).not.toHaveBeenCalled();

    envC.destroy();
    expect(borrowedCache.get(QueryCache.stableKey("GET", "/items", undefined), 0)?.data).toEqual({
      owner: "A",
      v: 2,
    });
  });

  it("binds Angular realtime helpers with SSR no-op, abort, DestroyRef unregistration on manual stop (t13)", () => {
    const mocks = createRealtimeMocks();
    const wsClient = mocks.wsClient as unknown as Parameters<typeof injectSubscription>[0];
    const sseClient = mocks.sseClient as unknown as Parameters<typeof injectSse>[0];
    const liveClient = mocks.liveClient as unknown as Parameters<typeof injectLiveState<{ count: number }>>[0];
    const acpClient = mocks.acpClient as unknown as Parameters<typeof injectACP>[0];

    // SSR skips attaching
    const ssrStop = injectSubscription(wsClient, "chat", vi.fn());
    expect(mocks.wsClient.listenerCount()).toBe(0);
    ssrStop();

    vi.stubGlobal("window", {});
    vi.stubGlobal("document", {});

    const preAborted = new AbortController();
    preAborted.abort();
    const preStop = injectSse(sseClient, "tick", vi.fn(), preAborted.signal);
    expect(mocks.sseClient.listenerCount()).toBe(0);
    preStop();
    expect(angularRuntime.getDestroyCallbackCount()).toBe(0);

    const wsEvents: Array<[unknown, unknown]> = [];
    const sseEvents: Array<[unknown, unknown]> = [];
    const liveEvents: Array<Readonly<{ count: number }>> = [];
    const acpEvents: Array<[unknown, string]> = [];
    const synthAbort = createSyntheticAbortController();

    const countBefore = angularRuntime.getDestroyCallbackCount();
    const stopWs = injectSubscription(wsClient, "room:1", (d, f) => wsEvents.push([d, f]));
    const stopSse = injectSse(sseClient, "message", (d, m) => sseEvents.push([d, m]), synthAbort.signal);
    injectLiveState(liveClient, (s) => liveEvents.push(s));
    injectACP(acpClient, (u, id) => {
      acpEvents.push([u, id]);
    });

    expect(angularRuntime.getDestroyCallbackCount()).toBe(countBefore + 4);
    expect(mocks.wsClient.subscribeOptions[0]).toEqual({ autoConnect: false, autoClose: false });
    expect(liveEvents).toEqual([{ count: 1 }]);

    const frame = { type: "event", topic: "room:1", data: "ng-msg" };
    mocks.wsClient.emit("room:1", "ng-msg", frame);
    mocks.sseClient.emit("message", "n1", "ng-id");
    mocks.sseClient.emit("message", "n2", "ng-id");
    mocks.liveClient.emit({ count: 7 });
    mocks.acpClient.emit({ sessionUpdate: "plan" }, "sess-ng");

    expect(wsEvents).toEqual([["ng-msg", frame]]);
    expect(sseEvents).toEqual([
      ["n1", { id: "ng-id", event: "message" }],
      ["n2", { id: "ng-id", event: "message" }],
    ]);
    expect(liveEvents).toEqual([{ count: 1 }, { count: 7 }]);
    expect(acpEvents).toEqual([[{ sessionUpdate: "plan" }, "sess-ng"]]);

    // Manual stop unregisters the DestroyRef hook!
    stopWs();
    stopWs();
    expect(angularRuntime.getDestroyCallbackCount()).toBe(countBefore + 3);
    mocks.wsClient.emit("room:1", "late", frame);
    expect(wsEvents).toHaveLength(1);

    // Abort stops SSE, cleans up listeners, and unregisters DestroyRef immediately without manual stopSse()
    synthAbort.abort();
    expect(synthAbort.activeListeners()).toBe(0);
    expect(angularRuntime.getDestroyCallbackCount()).toBe(countBefore + 2);
    stopSse();
    expect(angularRuntime.getDestroyCallbackCount()).toBe(countBefore + 2);
    mocks.sseClient.emit("message", "late", "ng-id");
    expect(sseEvents).toHaveLength(2);

    // Scope destroy cleans up remaining live & ACP bindings idempotently
    angularRuntime.destroyScope();
    angularRuntime.destroyScope();
    mocks.liveClient.emit({ count: 8 });
    mocks.acpClient.emit({ sessionUpdate: "late" }, "sess-ng");
    expect(liveEvents).toHaveLength(2);
    expect(acpEvents).toHaveLength(1);
    expect(mocks.wsClient.listenerCount()).toBe(0);
    expect(mocks.sseClient.listenerCount()).toBe(0);
    expect(mocks.liveClient.listenerCount()).toBe(0);
    expect(mocks.acpClient.listenerCount()).toBe(0);
    expect(mocks.wsClient.closeCount).toBe(0);
    expect(mocks.sseClient.closeCount).toBe(0);
    expect(mocks.liveClient.closeCount).toBe(0);
    expect(mocks.acpClient.closeCount).toBe(0);
  });

  it("leaks zero listeners when inject(DestroyRef) throws NG0203 and avoids double fetch on key-change refresh", async () => {
    vi.stubGlobal("window", {});
    vi.stubGlobal("document", {});
    const mocks = createRealtimeMocks();
    const synthAbort = createSyntheticAbortController();
    angularRuntime.setInjectionContext(false);

    expect(() =>
      injectSubscription(
        mocks.wsClient as unknown as Parameters<typeof injectSubscription>[0],
        "room:1",
        vi.fn(),
        synthAbort.signal,
      ),
    ).toThrow("NG0203");
    expect(() =>
      injectSse(mocks.sseClient as unknown as Parameters<typeof injectSse>[0], "tick", vi.fn(), synthAbort.signal),
    ).toThrow("NG0203");
    expect(() =>
      injectLiveState(
        mocks.liveClient as unknown as Parameters<typeof injectLiveState<{ count: number }>>[0],
        vi.fn(),
        synthAbort.signal,
      ),
    ).toThrow("NG0203");
    expect(() =>
      injectACP(mocks.acpClient as unknown as Parameters<typeof injectACP>[0], vi.fn(), synthAbort.signal),
    ).toThrow("NG0203");

    expect(mocks.wsClient.listenerCount()).toBe(0);
    expect(mocks.sseClient.listenerCount()).toBe(0);
    expect(mocks.liveClient.listenerCount()).toBe(0);
    expect(mocks.acpClient.listenerCount()).toBe(0);
    expect(synthAbort.activeListeners()).toBe(0);

    angularRuntime.setInjectionContext(true);
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(jsonResponse({ page: 1 })).mockResolvedValueOnce(jsonResponse({ page: 2 }));
    angularRuntime.registerProvider(provideVertebra({ baseURL: "http://api.test", retry: { maxAttempts: 0 } }));

    let page = 1;
    const query = injectQuery<{ page: number }, { page: number }>("GET", "/pages", () => ({ page }));
    await vi.waitFor(() => expect(query.data()).toEqual({ page: 1 }));
    expect(mockFetch).toHaveBeenCalledTimes(1);

    page = 2;
    await query.refresh();
    expect(query.data()).toEqual({ page: 2 });
    expect(mockFetch).toHaveBeenCalledTimes(2);
  });

  it("tracks and aborts all overlapping injectMutation calls on destroyRef and reset without stale writes", async () => {
    const mockFetch = vi.mocked(fetch);
    angularRuntime.registerProvider(provideVertebra({ baseURL: "http://api.test", retry: { maxAttempts: 0 } }));

    const pending1 = createDeferred<Response>();
    const pending2 = createDeferred<Response>();
    const signals: AbortSignal[] = [];
    mockFetch
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return pending1.promise;
      })
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return pending2.promise;
      });

    const onSuccess = vi.fn();
    const onError = vi.fn();
    const mutation = injectMutation<{ n: number }, { n: number }>("POST", "/overlap", { onSuccess, onError });

    const call1 = mutation.mutate({ n: 1 });
    const call2 = mutation.mutate({ n: 2 });
    await vi.waitFor(() => expect(signals).toHaveLength(2));
    expect(signals[0]?.aborted).toBe(false);
    expect(signals[1]?.aborted).toBe(false);

    // reset() aborts every in-flight controller and prevents stale writes
    mutation.reset();
    expect(signals[0]?.aborted).toBe(true);
    expect(signals[1]?.aborted).toBe(true);
    expect(mutation.data()).toBeNull();
    expect(mutation.loading()).toBe(false);
    expect(mutation.error()).toBeNull();

    pending1.resolve(jsonResponse({ n: 1 }));
    pending2.reject(new DOMException("Aborted", "AbortError"));
    await Promise.allSettled([call1, call2]);
    expect(mutation.data()).toBeNull();
    expect(mutation.error()).toBeNull();
    expect(onSuccess).not.toHaveBeenCalled();
    expect(onError).not.toHaveBeenCalled();

    // Launching two overlapping calls then destroying injector aborts both and suppresses callbacks
    const pending3 = createDeferred<Response>();
    const pending4 = createDeferred<Response>();
    const destroySignals: AbortSignal[] = [];
    mockFetch
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) destroySignals.push(init.signal);
        return pending3.promise;
      })
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) destroySignals.push(init.signal);
        return pending4.promise;
      });

    onSuccess.mockClear();
    onError.mockClear();
    const call3 = mutation.mutate({ n: 3 });
    const call4 = mutation.mutate({ n: 4 });
    await vi.waitFor(() => expect(destroySignals).toHaveLength(2));
    expect(destroySignals[0]?.aborted).toBe(false);
    expect(destroySignals[1]?.aborted).toBe(false);

    angularRuntime.destroyScope();
    expect(destroySignals[0]?.aborted).toBe(true);
    expect(destroySignals[1]?.aborted).toBe(true);

    pending3.resolve(jsonResponse({ n: 3 }));
    pending4.reject(new DOMException("Aborted", "AbortError"));
    await Promise.allSettled([call3, call4]);
    expect(mutation.data()).toBeNull();
    expect(mutation.error()).toBeNull();
    expect(onSuccess).not.toHaveBeenCalled();
    expect(onError).not.toHaveBeenCalled();
  });

  it("supports opt-in invalidatePattern, injectInvalidateQueries, and keeps in-flight query alive on equal-key signal updates", async () => {
    const mockFetch = vi.mocked(fetch);
    const first = createDeferred<Response>();
    const signals: AbortSignal[] = [];
    mockFetch
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return first.promise;
      })
      .mockResolvedValueOnce(jsonResponse({ ok: true }))
      .mockResolvedValueOnce(jsonResponse({ count: 2 }))
      .mockResolvedValueOnce(jsonResponse({ count: 3 }));

    angularRuntime.registerProvider(provideVertebra({ baseURL: "http://api.test", retry: { maxAttempts: 0 } }));
    const filter = angularRuntime.signal({ page: 1 });
    const query = injectQuery<{ page: number }, { count: number }>("GET", "/items", () => filter());
    await vi.waitFor(() => expect(signals).toHaveLength(1));

    filter.set({ page: 1 });
    expect(signals[0]?.aborted).toBe(false);
    first.resolve(jsonResponse({ count: 1 }));
    await vi.waitFor(() => expect(query.data()).toEqual({ count: 1 }));

    const mutation = injectMutation<{ name: string }, { ok: boolean }>("POST", "/items", {
      invalidatePattern: "/items",
    });
    const invalidate = injectInvalidateQueries();
    await mutation.mutate({ name: "a" });
    await vi.waitFor(() => expect(query.data()).toEqual({ count: 2 }));
    invalidate("/items");
    await vi.waitFor(() => expect(query.data()).toEqual({ count: 3 }));
  });
});
