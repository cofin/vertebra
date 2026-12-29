import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { routeUrl } from "../src/router";
import { createDeferred, createRealtimeMocks, createSyntheticAbortController, jsonResponse, routes } from "./helpers";

interface MockContext<T> {
  _currentValue: T;
  Provider: {
    _context: MockContext<T>;
  };
}

interface HookSlot {
  value: unknown;
  deps?: readonly unknown[];
  cleanup?: () => void;
}

interface PromiseState {
  status: "pending" | "fulfilled" | "rejected";
  value?: unknown;
  reason?: unknown;
}

interface HookInstance {
  slots: HookSlot[];
  syncNotifications: number;
  reset(): void;
  run<T>(fn: () => T): T;
  renderWithSuspense<T>(fn: () => T): Promise<{ result: T; renderCount: number }>;
}

const reactRuntime = vi.hoisted(() => {
  const instances = new Set<HookInstance>();
  const promiseStates = new WeakMap<Promise<unknown>, PromiseState>();
  const syncListeners = new Set<() => void>();
  let activeSlots: HookSlot[] = [];
  let activeInstance: HookInstance | null = null;
  let hookIndex = 0;
  let skipEffects = false;

  function depsChanged(prev: readonly unknown[] | undefined, next: readonly unknown[] | undefined): boolean {
    if (!prev || !next || prev.length !== next.length) {
      return true;
    }
    for (let i = 0; i < prev.length; i++) {
      if (!Object.is(prev[i], next[i])) {
        return true;
      }
    }
    return false;
  }

  return {
    createInstance(): HookInstance {
      const slots: HookSlot[] = [];
      const instance: HookInstance = {
        slots,
        syncNotifications: 0,
        reset() {
          instance.syncNotifications = 0;
          for (const slot of slots) {
            slot?.cleanup?.();
          }
          slots.length = 0;
        },
        run<T>(fn: () => T): T {
          const prevInstance = activeInstance;
          activeInstance = instance;
          const prevSlots = activeSlots;
          const prevIndex = hookIndex;
          activeSlots = slots;
          hookIndex = 0;
          try {
            return fn();
          } finally {
            activeInstance = prevInstance;
            activeSlots = prevSlots;
            hookIndex = prevIndex;
          }
        },
        async renderWithSuspense<T>(fn: () => T): Promise<{ result: T; renderCount: number }> {
          let renderCount = 0;
          for (let attempt = 0; attempt < 15; attempt++) {
            renderCount++;
            try {
              const result = instance.run(fn);
              return { result, renderCount };
            } catch (thrown: unknown) {
              if (thrown instanceof Promise) {
                await thrown.catch(() => undefined);
                continue;
              }
              throw thrown;
            }
          }
          throw new Error("Exceeded maximum Suspense render attempts");
        },
      };
      instances.add(instance);
      return instance;
    },
    resetAll() {
      for (const instance of instances) {
        instance.reset();
      }
      instances.clear();
      syncListeners.clear();
      activeSlots = [];
      hookIndex = 0;
      skipEffects = false;
    },
    setSkipEffects(skip: boolean) {
      skipEffects = skip;
    },
    onSyncStoreChange(listener: () => void): () => void {
      syncListeners.add(listener);
      return () => {
        syncListeners.delete(listener);
      };
    },
    createContext<T>(defaultValue: T): MockContext<T> {
      const ctx: MockContext<T> = {
        _currentValue: defaultValue,
        Provider: null as unknown as MockContext<T>["Provider"],
      };
      ctx.Provider = { _context: ctx };
      return ctx;
    },
    useContext<T>(ctx: MockContext<T>): T {
      return ctx._currentValue;
    },
    useRef<T>(initial: T): { current: T } {
      const idx = hookIndex++;
      activeSlots[idx] ??= { value: { current: initial } };
      const slot = activeSlots[idx];
      return slot.value as { current: T };
    },
    useMemo<T>(factory: () => T, deps: readonly unknown[]): T {
      const idx = hookIndex++;
      const existing = activeSlots[idx];
      if (!existing || depsChanged(existing.deps, deps)) {
        const value = factory();
        activeSlots[idx] = { value, deps };
        return value;
      }
      return existing.value as T;
    },
    useCallback<T extends (...args: never[]) => unknown>(fn: T, deps: readonly unknown[]): T {
      const idx = hookIndex++;
      const existing = activeSlots[idx];
      if (!existing || depsChanged(existing.deps, deps)) {
        activeSlots[idx] = { value: fn, deps };
        return fn;
      }
      return existing.value as T;
    },
    useState<T>(initial: T | (() => T)): [T, (next: T | ((prev: T) => T)) => void] {
      const idx = hookIndex++;
      let existing = activeSlots[idx];
      if (!existing) {
        const initialValue = typeof initial === "function" ? (initial as () => T)() : initial;
        existing = { value: initialValue };
        activeSlots[idx] = existing;
      }
      const slot = existing;
      const setter = (next: T | ((prev: T) => T)) => {
        slot.value = typeof next === "function" ? (next as (prev: T) => T)(slot.value as T) : next;
      };
      return [slot.value as T, setter];
    },
    useEffect(effect: () => (() => void) | undefined, deps?: readonly unknown[]): void {
      const idx = hookIndex++;
      if (skipEffects) return;
      const existing = activeSlots[idx];
      if (!existing || !deps || depsChanged(existing.deps, deps)) {
        existing?.cleanup?.();
        const cleanup = effect();
        activeSlots[idx] = { value: effect, deps, cleanup: typeof cleanup === "function" ? cleanup : undefined };
      }
    },
    useSyncExternalStore<T>(
      subscribe: (onStoreChange: () => void) => () => void,
      getSnapshot: () => T,
      _getServerSnapshot?: () => T,
    ): T {
      const idx = hookIndex++;
      const existing = activeSlots[idx];
      if (!existing || existing.value !== subscribe) {
        existing?.cleanup?.();
        const owner = activeInstance;
        const unsub = subscribe(() => {
          if (owner) owner.syncNotifications += 1;
          for (const listener of syncListeners) {
            listener();
          }
        });
        activeSlots[idx] = { value: subscribe, cleanup: unsub };
      }
      return getSnapshot();
    },
    use<T>(promise: Promise<T>): T {
      let state = promiseStates.get(promise);
      if (!state) {
        const nextState: PromiseState = { status: "pending" };
        state = nextState;
        promiseStates.set(promise, nextState);
        promise.then(
          (val) => {
            nextState.status = "fulfilled";
            nextState.value = val;
          },
          (err: unknown) => {
            nextState.status = "rejected";
            nextState.reason = err;
          },
        );
      }
      if (state.status === "fulfilled") {
        return state.value as T;
      }
      if (state.status === "rejected") {
        throw state.reason;
      }
      throw promise;
    },
  };
});

vi.mock("react", () => ({
  createContext: reactRuntime.createContext,
  useContext: reactRuntime.useContext,
  useMemo: reactRuntime.useMemo,
  useRef: reactRuntime.useRef,
  useCallback: reactRuntime.useCallback,
  useState: reactRuntime.useState,
  useEffect: reactRuntime.useEffect,
  useSyncExternalStore: reactRuntime.useSyncExternalStore,
  use: reactRuntime.use,
}));

import * as reactAdapter from "../src/react/index";

function withReactContext<T>(ctx: MockContext<T>, value: T, fn: () => Promise<void> | void): Promise<void> | void {
  const prev = ctx._currentValue;
  ctx._currentValue = value;
  try {
    const result = fn();
    if (result instanceof Promise) {
      return result.finally(() => {
        ctx._currentValue = prev;
      });
    }
    ctx._currentValue = prev;
    return result;
  } catch (err) {
    ctx._currentValue = prev;
    throw err;
  }
}

describe("React adapter", () => {
  beforeEach(() => {
    reactRuntime.resetAll();
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    reactRuntime.resetAll();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("notifies only the mounted key on settlement, writes and prefix invalidation", async () => {
    const client = new (await import("../src/client/client")).HttpClient({ baseURL: "http://api.test" });
    const cache = new reactAdapter.QueryCache();
    const first = reactRuntime.createInstance();
    const second = reactRuntime.createInstance();
    const ctx = reactAdapter.ClientContext as unknown as MockContext<typeof client | null>;
    const cacheCtx = reactAdapter.QueryCacheContext as unknown as MockContext<reactAdapter.QueryCache>;
    const one = reactAdapter.QueryCache.stableKey("GET", "/users/1", undefined);
    const two = reactAdapter.QueryCache.stableKey("GET", "/users/2", undefined);
    const pending = createDeferred<Response>();
    vi.mocked(fetch)
      .mockReturnValueOnce(pending.promise)
      .mockResolvedValueOnce(jsonResponse({ id: 1 }));
    await withReactContext(ctx, client, async () => {
      await withReactContext(cacheCtx, cache, async () => {
        const secondRender = second.renderWithSuspense(() => reactAdapter.useQuery("GET", "/users/2"));
        const secondVersion = cache.versionOf(two);
        await first.renderWithSuspense(() => reactAdapter.useQuery("GET", "/users/1"));
        expect(first.syncNotifications).toBe(0);
        const initial = cache.versionOf(one);
        cache.set(one, { id: 1 });
        expect(cache.versionOf(one)).toBeGreaterThan(initial);
        expect(first.syncNotifications).toBe(1);
        cache.invalidate("GET:/users/1");
        cache.invalidate("GET:/users/1");
        expect(first.syncNotifications).toBe(3);
        expect(second.syncNotifications).toBe(0);
        expect(cache.versionOf(two)).toBe(secondVersion);
        pending.resolve(jsonResponse({ id: 2 }));
        await secondRender;
        expect(second.syncNotifications).toBe(0);
        const oldVersion = cache.versionOf(one);
        cache.invalidate();
        expect(cache.versionOf(one)).toBeGreaterThan(oldVersion);
        expect(first.syncNotifications).toBe(4);
        expect(second.syncNotifications).toBe(1);
      });
    });
  });

  it.each(["global", "key", "all keys"])("notifies %s listeners once even when they resubscribe", (scope) => {
    const cache = new reactAdapter.QueryCache();
    const key = "GET:/users:";
    const subscribe = (fn: () => void) => (scope === "global" ? cache.onChange(fn) : cache.onKeyChange(key, fn));
    if (scope === "key") subscribe(vi.fn());
    let calls = 0;
    let unsubscribe = subscribe(rebind);
    function rebind() {
      calls += 1;
      unsubscribe();
      if (calls < 4) unsubscribe = subscribe(rebind);
    }
    if (scope === "all keys") cache.invalidate();
    else cache.set(key, 1);
    expect(calls).toBe(1);
    cache.invalidate(key);
    expect(calls).toBe(2);
  });

  it("keys nested Date inputs by the same JSON representation sent by HttpClient", () => {
    const key = (when: Date | string) => reactAdapter.QueryCache.stableKey("POST", "/history", { when });
    expect(key(new Date(1))).toBe(key(new Date(1).toISOString()));
    expect(key(new Date(1))).not.toBe(key(new Date(2)));
  });

  it("wakes observers on same-key refetch and ignores invalidated requests that settle late", async () => {
    const cache = new reactAdapter.QueryCache();
    const key = "GET:/refresh:";
    const updates = vi.fn();
    const global = vi.fn();
    const unsubscribe = cache.onKeyChange(key, updates);
    cache.onChange(global);
    const clock = vi.spyOn(Date, "now").mockReturnValue(100);
    await cache.getOrCreate(key, 5, async () => 1);
    const version = cache.versionOf(key);
    clock.mockReturnValue(110);
    await cache.getOrCreate(key, 5, async () => 2);
    expect(cache.versionOf(key)).toBe(version);
    expect(updates).toHaveBeenCalledTimes(0);
    clock.mockReturnValue(120);
    const delayed = createDeferred<number>();
    const pending = cache.getOrCreate(key, 5, () => delayed.promise);
    cache.invalidate(key);
    const invalidated = cache.versionOf(key);
    delayed.resolve(3);
    expect(await pending).toBe(3);
    expect(cache.get(key, 0)).toBeUndefined();
    expect(cache.versionOf(key)).toBe(invalidated);
    unsubscribe();
    cache.set(key, 4);
    expect(updates).toHaveBeenCalledTimes(1);
    expect(global).toHaveBeenCalledTimes(4);
    const fetcher = vi.fn(async () => 5);
    expect(cache.getOrCreate(key, 0, fetcher)).toBe(cache.getOrCreate(key, 0, fetcher));
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("preserves canonical query results and mutation callbacks across re-renders", async () => {
    const client = new (await import("../src/client/client")).HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const cache = new reactAdapter.QueryCache();
    const query = reactRuntime.createInstance();
    const mutation = reactRuntime.createInstance();
    const ctx = reactAdapter.ClientContext as unknown as MockContext<typeof client | null>;
    const cacheCtx = reactAdapter.QueryCacheContext as unknown as MockContext<reactAdapter.QueryCache>;
    const failed = createDeferred<Response>();
    vi.mocked(fetch)
      .mockResolvedValueOnce(jsonResponse({ id: 1 }))
      .mockReturnValueOnce(failed.promise);
    await withReactContext(ctx, client, async () => {
      await withReactContext(cacheCtx, cache, async () => {
        const read = () => reactAdapter.useQuery("GET", "/users", { page: 1 });
        const first = await query.renderWithSuspense(read);
        expect(query.run(read)).toBe(first.result);
        expect(fetch).toHaveBeenCalledTimes(1);
        const disabled = () => reactAdapter.useQuery("GET", "/users", undefined, { enabled: false });
        const idle = query.run(disabled);
        expect(query.run(disabled)).toBe(idle);
        expect(idle.data).toBeNull();
        const before = query.syncNotifications;
        cache.invalidate();
        expect(query.syncNotifications).toBe(before);
        const write = () => reactAdapter.useMutation("POST", "/users");
        const initial = mutation.run(write);
        expect(mutation.run(write)).toBe(initial);
        const pending = initial.mutate();
        const loading = mutation.run(write);
        expect(loading.loading).toBe(true);
        expect(loading.mutate).toBe(initial.mutate);
        failed.resolve(jsonResponse({ message: "failed" }, 422));
        await expect(pending).rejects.toThrow("failed");
        const error = mutation.run(write);
        expect(error.error).toBeInstanceOf(Error);
        expect(error.mutate).toBe(initial.mutate);
        expect(mutation.run(write)).toBe(error);
      });
    });
  });

  it("throws outside ClientProvider and fetches once at staleTime=0 without looping", async () => {
    expect(() => reactAdapter.useClient()).toThrow("useClient must be used within a ClientProvider");

    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValue(jsonResponse({ id: 1, name: "Ada" }));

    const client = new (await import("../src/client/client")).HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const cache = new reactAdapter.QueryCache();
    let syncNotifications = 0;
    const unsub = reactRuntime.onSyncStoreChange(() => {
      syncNotifications++;
    });

    const userPath = routeUrl(routes, "users.get", { id: 1 });
    const ctx = reactAdapter.ClientContext as unknown as MockContext<typeof client | null>;
    const cacheCtx = reactAdapter.QueryCacheContext as unknown as MockContext<reactAdapter.QueryCache>;
    const queryComponent = reactRuntime.createInstance();

    await withReactContext(ctx, client, async () => {
      await withReactContext(cacheCtx, cache, async () => {
        const first = await queryComponent.renderWithSuspense(() =>
          reactAdapter.useQuery<undefined, { id: number; name: string }>(
            routes["users.get"].method,
            userPath,
            undefined,
            { staleTime: 0 },
          ),
        );
        expect(first.result.data).toEqual({ id: 1, name: "Ada" });
        expect(first.renderCount).toBe(2);
        expect(mockFetch).toHaveBeenCalledTimes(1);
        expect(mockFetch).toHaveBeenCalledWith("http://api.test/users/1", expect.objectContaining({ method: "GET" }));

        const reRendered = await queryComponent.renderWithSuspense(() =>
          reactAdapter.useQuery<undefined, { id: number; name: string }>(
            routes["users.get"].method,
            userPath,
            undefined,
            { staleTime: 0 },
          ),
        );
        expect(reRendered.result.data).toEqual({ id: 1, name: "Ada" });
        expect(reRendered.renderCount).toBe(1);
        expect(mockFetch).toHaveBeenCalledTimes(1);
        expect(syncNotifications).toBe(0);
      });
    });

    unsub();
  });

  it("deduplicates concurrent QueryCache requests and invalidates on useMutation and useInvalidateQueries", async () => {
    const deferred = createDeferred<Response>();
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockReturnValueOnce(deferred.promise);

    const client = new (await import("../src/client/client")).HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const cache = new reactAdapter.QueryCache();
    const ctx = reactAdapter.ClientContext as unknown as MockContext<typeof client | null>;
    const cacheCtx = reactAdapter.QueryCacheContext as unknown as MockContext<reactAdapter.QueryCache>;

    const getUserPath = routeUrl(routes, "users.get", { id: 2 });
    const cacheKey = reactAdapter.QueryCache.stableKey(routes["users.get"].method, getUserPath, undefined);

    const p1 = cache.getOrCreate<{ id: number }>(cacheKey, 5000, () =>
      client.call(routes["users.get"].method, getUserPath),
    );
    const p2 = cache.getOrCreate<{ id: number }>(cacheKey, 5000, () =>
      client.call(routes["users.get"].method, getUserPath),
    );
    expect(mockFetch).toHaveBeenCalledTimes(1);

    deferred.resolve(jsonResponse({ id: 2 }));
    await expect(Promise.all([p1, p2])).resolves.toEqual([{ id: 2 }, { id: 2 }]);

    mockFetch
      .mockResolvedValueOnce(jsonResponse({ id: 3, created: true }, 201))
      .mockResolvedValueOnce(jsonResponse({ id: 2, updated: true }))
      .mockResolvedValueOnce(jsonResponse({ id: 2, refreshed: true }));

    const queryComponent = reactRuntime.createInstance();
    const mutationComponent = reactRuntime.createInstance();
    const invalidateComponent = reactRuntime.createInstance();

    await withReactContext(ctx, client, async () => {
      await withReactContext(cacheCtx, cache, async () => {
        const mutation = mutationComponent.run(() =>
          reactAdapter.useMutation<{ name: string }, { id: number; created: boolean }>(
            routes["users.create"].method,
            routeUrl(routes, "users.create"),
          ),
        );
        const created = await mutation.mutate({ name: "Grace" });
        expect(created).toEqual({ id: 3, created: true });
        expect(mockFetch).toHaveBeenNthCalledWith(
          2,
          "http://api.test/users",
          expect.objectContaining({
            method: "POST",
            body: JSON.stringify({ name: "Grace" }),
          }),
        );

        const afterMutation = await queryComponent.renderWithSuspense(() =>
          reactAdapter.useQuery<undefined, { id: number; updated: boolean }>(routes["users.get"].method, getUserPath),
        );
        expect(afterMutation.result.data).toEqual({ id: 2, updated: true });
        expect(mockFetch).toHaveBeenCalledTimes(3);

        const invalidate = invalidateComponent.run(() => reactAdapter.useInvalidateQueries());
        invalidate("GET:/users/2");

        const afterInvalidate = await queryComponent.renderWithSuspense(() =>
          reactAdapter.useQuery<undefined, { id: number; refreshed: boolean }>(routes["users.get"].method, getUserPath),
        );
        expect(afterInvalidate.result.data).toEqual({ id: 2, refreshed: true });
        expect(mockFetch).toHaveBeenCalledTimes(4);
      });
    });
  });

  it("evicts oldest unused QueryCache entries beyond maxEntries and falls back to oldest active entry", () => {
    expect(() => new reactAdapter.QueryCache({ maxEntries: 0 })).toThrow(RangeError);

    const cache = new reactAdapter.QueryCache({ maxEntries: 2 });
    const k1 = reactAdapter.QueryCache.stableKey("GET", "/one", undefined);
    const k2 = reactAdapter.QueryCache.stableKey("GET", "/two", undefined);
    const k3 = reactAdapter.QueryCache.stableKey("GET", "/three", undefined);
    const k4 = reactAdapter.QueryCache.stableKey("GET", "/four", undefined);

    cache.set(k1, 1);
    cache.set(k2, 2);
    expect(cache.get(k1, 5000)?.data).toBe(1);
    cache.set(k3, 3);
    expect(cache.get(k2, 5000)).toBeUndefined();
    expect(cache.get(k1, 5000)?.data).toBe(1);
    expect(cache.get(k3, 5000)?.data).toBe(3);

    const unsub1 = cache.onKeyChange(k1, vi.fn());
    cache.set(k4, 4);
    expect(cache.get(k1, 5000)?.data).toBe(1);
    expect(cache.get(k3, 5000)).toBeUndefined();
    expect(cache.get(k4, 5000)?.data).toBe(4);

    const unsub4 = cache.onKeyChange(k4, vi.fn());
    cache.set(k2, 22);
    expect(cache.get(k1, 5000)).toBeUndefined();
    expect(cache.get(k4, 5000)?.data).toBe(4);
    expect(cache.get(k2, 5000)?.data).toBe(22);

    unsub1();
    unsub4();
  });

  it("canonicalizes circular references, shared DAG objects, Maps, and Sets in stableKey", () => {
    const circular: Record<string, unknown> = { a: 1 };
    circular.self = circular;
    const keyCircular = reactAdapter.QueryCache.stableKey("POST", "/graph", circular);
    expect(keyCircular).toContain('"[Circular]"');

    const shared = { x: 42 };
    const dagKey1 = reactAdapter.QueryCache.stableKey("POST", "/dag", { left: shared, right: shared });
    const dagKey2 = reactAdapter.QueryCache.stableKey("POST", "/dag", { right: { x: 42 }, left: { x: 42 } });
    expect(dagKey1).toBe(dagKey2);

    const m1 = new Map<string, unknown>([
      ["b", new Set([3, 1, 2])],
      ["a", { z: 2, y: 1 }],
    ]);
    const m2 = new Map<string, unknown>([
      ["a", { y: 1, z: 2 }],
      ["b", new Set([2, 3, 1])],
    ]);
    expect(reactAdapter.QueryCache.stableKey("POST", "/collections", m1)).toBe(
      reactAdapter.QueryCache.stableKey("POST", "/collections", m2),
    );
    expect(reactAdapter.QueryCache.stableKey("POST", "/collections", m1)).not.toBe("POST:/collections:{}");
  });

  it("retains failed Suspense fetch until invalidate so rejecting fetcher does not loop", async () => {
    const client = new (await import("../src/client/client")).HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const cache = new reactAdapter.QueryCache();
    const ctx = reactAdapter.ClientContext as unknown as MockContext<typeof client | null>;
    const cacheCtx = reactAdapter.QueryCacheContext as unknown as MockContext<reactAdapter.QueryCache>;
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ message: "server error" }, 500))
      .mockResolvedValueOnce(jsonResponse({ ok: true }));

    await withReactContext(ctx, client, async () => {
      await withReactContext(cacheCtx, cache, async () => {
        const firstRender = reactRuntime.createInstance();
        let thrownPromise: Promise<unknown> | null = null;
        try {
          firstRender.run(() => reactAdapter.useQuery("GET", "/unstable"));
        } catch (thrown: unknown) {
          thrownPromise = thrown as Promise<unknown>;
        }
        expect(thrownPromise).toBeInstanceOf(Promise);
        await thrownPromise?.catch(() => undefined);

        const retryRender = reactRuntime.createInstance();
        await expect(retryRender.renderWithSuspense(() => reactAdapter.useQuery("GET", "/unstable"))).rejects.toThrow(
          "server error",
        );
        expect(mockFetch).toHaveBeenCalledTimes(1);

        cache.invalidate("GET:/unstable");
        const recovered = await retryRender.renderWithSuspense(() =>
          reactAdapter.useQuery<undefined, { ok: boolean }>("GET", "/unstable"),
        );
        expect(recovered.result.data).toEqual({ ok: true });
        expect(mockFetch).toHaveBeenCalledTimes(2);
      });
    });
  });

  it("stabilizes ClientProvider across inline config literals and closes HttpClient on replace and unmount", async () => {
    const provider = reactRuntime.createInstance();
    const element1 = provider.run(() =>
      reactAdapter.ClientProvider({
        config: { baseURL: "http://api.test", headers: { "X-Env": "dev", "X-Role": "admin" } },
        children: null,
      }),
    ) as unknown as { props: { value: { close: () => void } } };
    const client1 = element1.props.value;
    const closeSpy1 = vi.spyOn(client1, "close");

    const element2 = provider.run(() =>
      reactAdapter.ClientProvider({
        config: { headers: { "X-Role": "admin", "X-Env": "dev" }, baseURL: "http://api.test" },
        children: null,
      }),
    ) as unknown as { props: { value: { close: () => void } } };
    expect(element2.props.value).toBe(client1);
    expect(closeSpy1).not.toHaveBeenCalled();

    const element3 = provider.run(() =>
      reactAdapter.ClientProvider({
        config: { baseURL: "http://api2.test" },
        children: null,
      }),
    ) as unknown as { props: { value: { close: () => void } } };
    const client2 = element3.props.value;
    expect(client2).not.toBe(client1);
    expect(closeSpy1).toHaveBeenCalledTimes(1);

    const closeSpy2 = vi.spyOn(client2, "close");
    provider.reset();
    expect(closeSpy2).toHaveBeenCalledTimes(1);
  });

  it("forwards ClientCallOptions in useQuery and aborts in-flight requests on unmount, key change, and external signal", async () => {
    const client = new (await import("../src/client/client")).HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const cache = new reactAdapter.QueryCache();
    const ctx = reactAdapter.ClientContext as unknown as MockContext<typeof client | null>;
    const cacheCtx = reactAdapter.QueryCacheContext as unknown as MockContext<reactAdapter.QueryCache>;
    const callSpy = vi.spyOn(client, "call");

    await withReactContext(ctx, client, async () => {
      await withReactContext(cacheCtx, cache, async () => {
        const externalController = new AbortController();
        const deferred1 = createDeferred<Response>();
        const deferred2 = createDeferred<Response>();
        const deferred3 = createDeferred<Response>();
        vi.mocked(fetch)
          .mockReturnValueOnce(deferred1.promise)
          .mockReturnValueOnce(deferred2.promise)
          .mockReturnValueOnce(deferred3.promise);

        const instance = reactRuntime.createInstance();
        expect(() =>
          instance.run(() =>
            reactAdapter.useQuery(
              "GET",
              "/items",
              { page: 1 },
              {
                headers: { "X-Trace": "abc" },
                timeout: 2500,
                signal: externalController.signal,
                requireBearer: false,
                retry: false,
                retryUnauthorized: false,
              },
            ),
          ),
        ).toThrow();

        expect(callSpy).toHaveBeenLastCalledWith(
          "GET",
          "/items",
          { page: 1 },
          expect.objectContaining({
            headers: { "X-Trace": "abc" },
            timeout: 2500,
            requireBearer: false,
            retry: false,
            retryUnauthorized: false,
            signal: expect.any(AbortSignal),
          }),
        );
        const signal1 = vi.mocked(fetch).mock.calls[0]?.[1]?.signal as AbortSignal;
        expect(signal1.aborted).toBe(false);

        externalController.abort("caller-cancelled");
        expect(signal1.aborted).toBe(true);

        expect(() => instance.run(() => reactAdapter.useQuery("GET", "/items", { page: 2 }))).toThrow();
        const signal2 = vi.mocked(fetch).mock.calls[1]?.[1]?.signal as AbortSignal;
        expect(signal2.aborted).toBe(false);

        expect(() => instance.run(() => reactAdapter.useQuery("GET", "/items", { page: 3 }))).toThrow();
        expect(signal2.aborted).toBe(true);

        const signal3 = vi.mocked(fetch).mock.calls[2]?.[1]?.signal as AbortSignal;
        expect(signal3.aborted).toBe(false);
        instance.reset();
        expect(signal3.aborted).toBe(true);
      });
    });
  });

  it("supports data, reset(), invalidatePattern, callbacks, and unmount safety in useMutation", async () => {
    const client = new (await import("../src/client/client")).HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const cache = new reactAdapter.QueryCache();
    const invalidateSpy = vi.spyOn(cache, "invalidate");
    const ctx = reactAdapter.ClientContext as unknown as MockContext<typeof client | null>;
    const cacheCtx = reactAdapter.QueryCacheContext as unknown as MockContext<reactAdapter.QueryCache>;

    await withReactContext(ctx, client, async () => {
      await withReactContext(cacheCtx, cache, async () => {
        const onSuccess = vi.fn();
        const onError = vi.fn();
        const mutInstance = reactRuntime.createInstance();

        vi.mocked(fetch)
          .mockResolvedValueOnce(jsonResponse({ id: 10, ok: true }))
          .mockResolvedValueOnce(jsonResponse({ message: "bad request" }, 400))
          .mockResolvedValueOnce(jsonResponse({ id: 11 }));

        const renderHook = (invalidatePattern: string | false = false) =>
          mutInstance.run(() =>
            reactAdapter.useMutation<{ name: string }, { id: number; ok?: boolean }>("POST", "/widgets", {
              invalidatePattern,
              headers: { "X-Mut": "1" },
              onSuccess,
              onError,
            }),
          );

        const initial = renderHook(false);
        expect(initial.data).toBeNull();
        const created = await initial.mutate({ name: "Gear" });
        expect(created).toEqual({ id: 10, ok: true });
        expect(onSuccess).toHaveBeenCalledWith({ id: 10, ok: true });
        expect(invalidateSpy).not.toHaveBeenCalled();
        expect(vi.mocked(fetch).mock.calls[0]?.[1]).toEqual(
          expect.objectContaining({
            headers: expect.objectContaining({ "x-mut": "1" }),
          }),
        );

        const afterSuccess = renderHook(false);
        expect(afterSuccess.data).toEqual({ id: 10, ok: true });
        afterSuccess.reset();
        const afterReset = renderHook("GET:/widgets");
        expect(afterReset.data).toBeNull();
        expect(afterReset.error).toBeNull();

        await expect(afterReset.mutate({ name: "Broken" })).rejects.toThrow("bad request");
        expect(onError).toHaveBeenCalledTimes(1);
        const afterError = renderHook("GET:/widgets");
        expect(afterError.error).toBeInstanceOf(Error);

        const deferred = createDeferred<Response>();
        vi.mocked(fetch).mockReset().mockReturnValueOnce(deferred.promise);
        const unmountedInstance = reactRuntime.createInstance();
        const hook = unmountedInstance.run(() =>
          reactAdapter.useMutation<{ name: string }, { id: number }>("POST", "/widgets", {
            invalidatePattern: "GET:/widgets",
          }),
        );
        const inFlight = hook.mutate({ name: "Late" });
        unmountedInstance.reset();
        deferred.resolve(jsonResponse({ id: 99 }));
        await expect(inFlight).resolves.toEqual({ id: 99 });
        expect(invalidateSpy).toHaveBeenCalledWith("GET:/widgets");

        invalidateSpy.mockClear();
        const afterResetDeferred = createDeferred<Response>();
        const stalePathDeferred = createDeferred<Response>();
        const freshPathDeferred = createDeferred<Response>();
        vi.mocked(fetch)
          .mockReset()
          .mockReturnValueOnce(afterResetDeferred.promise)
          .mockReturnValueOnce(stalePathDeferred.promise)
          .mockReturnValueOnce(freshPathDeferred.promise);

        const raceInstance = reactRuntime.createInstance();
        const renderForPath = (targetPath: string) =>
          raceInstance.run(() =>
            reactAdapter.useMutation<{ name: string }, { from: string }>("POST", targetPath, {
              invalidatePattern: "GET:/items",
            }),
          );

        const first = renderForPath("/a");
        const pendingReset = first.mutate({ name: "one" });
        first.reset();
        afterResetDeferred.resolve(jsonResponse({ from: "reset" }));
        await expect(pendingReset).resolves.toEqual({ from: "reset" });
        expect(invalidateSpy).toHaveBeenCalledWith("GET:/items");
        expect(renderForPath("/a").data).toBeNull();

        const pathA = renderForPath("/a");
        const pendingA = pathA.mutate({ name: "a" });
        const pathB = renderForPath("/b");
        const pendingB = pathB.mutate({ name: "b" });
        freshPathDeferred.resolve(jsonResponse({ from: "b" }));
        await expect(pendingB).resolves.toEqual({ from: "b" });
        stalePathDeferred.resolve(jsonResponse({ from: "a" }));
        await expect(pendingA).resolves.toEqual({ from: "a" });
        const finalState = renderForPath("/b");
        expect(finalState.data).toEqual({ from: "b" });
        expect(finalState.loading).toBe(false);
        expect(finalState.error).toBeNull();
      });
    });
  });

  it("clears settledPromise when recording settledError on failed revalidation", async () => {
    const cache = new reactAdapter.QueryCache({ retainError: true });
    const key = reactAdapter.QueryCache.stableKey("GET", "/items", undefined);

    const initial = await cache.getOrCreate(key, 60_000, async () => ({ items: [1] }));
    expect(initial).toEqual({ items: [1] });
    expect(cache.get(key, 60_000)?.data).toEqual({ items: [1] });

    cache.invalidate(key);
    await expect(
      cache.getOrCreate(key, 60_000, async () => {
        throw new Error("revalidation failed");
      }),
    ).rejects.toThrow("revalidation failed");

    expect(cache.get(key, 60_000)).toBeUndefined();
    await expect(cache.getOrCreate(key, 60_000, async () => ({ items: [2] }))).rejects.toThrow("revalidation failed");
  });

  it("keeps shared in-flight QueryCache fetch alive when one subscriber unmounts and aborts only when all unmount", async () => {
    const client = new (await import("../src/client/client")).HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const cache = new reactAdapter.QueryCache();
    const ctx = reactAdapter.ClientContext as unknown as MockContext<typeof client | null>;
    const cacheCtx = reactAdapter.QueryCacheContext as unknown as MockContext<reactAdapter.QueryCache>;

    const deferred1 = createDeferred<Response>();
    const deferred2 = createDeferred<Response>();
    const signals: AbortSignal[] = [];
    vi.mocked(fetch)
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return deferred1.promise;
      })
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return deferred2.promise;
      });

    await withReactContext(ctx, client, async () => {
      await withReactContext(cacheCtx, cache, async () => {
        const subA = reactRuntime.createInstance();
        const subB = reactRuntime.createInstance();

        const renderA = subA.renderWithSuspense(() =>
          reactAdapter.useQuery<undefined, { shared: boolean }>("GET", "/shared"),
        );
        const renderB = subB.renderWithSuspense(() =>
          reactAdapter.useQuery<undefined, { shared: boolean }>("GET", "/shared"),
        );

        expect(signals).toHaveLength(1);
        expect(signals[0]?.aborted).toBe(false);

        subA.reset();
        expect(signals[0]?.aborted).toBe(false);

        deferred1.resolve(jsonResponse({ shared: true }));
        const [resB] = await Promise.all([renderB, renderA.catch(() => undefined)]);
        expect(resB.result.data).toEqual({ shared: true });
        expect(signals[0]?.aborted).toBe(false);

        cache.invalidate("GET:/shared");
        const subC = reactRuntime.createInstance();
        const subD = reactRuntime.createInstance();
        const renderC = subC.renderWithSuspense(() =>
          reactAdapter.useQuery<undefined, { shared: boolean }>("GET", "/shared"),
        );
        const renderD = subD.renderWithSuspense(() =>
          reactAdapter.useQuery<undefined, { shared: boolean }>("GET", "/shared"),
        );
        expect(signals).toHaveLength(2);
        expect(signals[1]?.aborted).toBe(false);

        subC.reset();
        expect(signals[1]?.aborted).toBe(false);
        subD.reset();
        expect(signals[1]?.aborted).toBe(true);
        deferred2.reject(new DOMException("Aborted", "AbortError"));
        await Promise.allSettled([renderC, renderD]);
      });
    });
  });

  it("bounds epochs and keyVersions metadata maps in QueryCache beyond maxEntries", () => {
    const cache = new reactAdapter.QueryCache({ maxEntries: 3 });
    for (let i = 0; i < 20; i++) {
      const k = reactAdapter.QueryCache.stableKey("GET", `/item/${i}`, undefined);
      cache.set(k, i);
      cache.invalidate(`GET:/item/${i}`);
    }
    const internal = cache as unknown as {
      entries: Map<string, unknown>;
      epochs: Map<string, number>;
      keyVersions: Map<string, number>;
    };
    expect(internal.entries.size).toBeLessThanOrEqual(3);
    expect(internal.epochs.size).toBeLessThanOrEqual(3);
    expect(internal.keyVersions.size).toBeLessThanOrEqual(3);
  });

  it("isolates concurrent owners, supports pre-built HttpClient, shared refresh, hydration, and borrowed cache survival (t06)", async () => {
    expect(() => reactAdapter.useQueryCache()).toThrow("ClientProvider required");

    const { HttpClient } = await import("../src/client/client");
    const prebuiltClient = new HttpClient({ baseURL: "http://api.test", retry: { maxAttempts: 0 } });
    const prebuiltCloseSpy = vi.spyOn(prebuiltClient, "close");
    const borrowedCache = reactAdapter.createQueryCache();
    borrowedCache.set(reactAdapter.QueryCache.stableKey("GET", "/kept", undefined), { kept: true });

    const provider = reactRuntime.createInstance();
    const tree = provider.run(() =>
      reactAdapter.ClientProvider({ config: prebuiltClient, cache: borrowedCache, children: null }),
    ) as unknown as { props: { value: unknown } };
    expect(tree.props.value).toBe(prebuiltClient);
    provider.reset();
    expect(prebuiltCloseSpy).not.toHaveBeenCalled();
    expect(borrowedCache.get(reactAdapter.QueryCache.stableKey("GET", "/kept", undefined), 0)?.data).toEqual({
      kept: true,
    });

    // Two concurrent owners with equal keys stay isolated
    const cacheA = reactAdapter.createQueryCache();
    const cacheB = reactAdapter.createQueryCache();
    const clientA = new HttpClient({ baseURL: "http://owner-a.test", retry: { maxAttempts: 0 } });
    const clientB = new HttpClient({ baseURL: "http://owner-b.test", retry: { maxAttempts: 0 } });
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockImplementation(async (url) => {
      const target = String(url);
      if (target.startsWith("http://owner-a.test")) return jsonResponse({ owner: "A", n: mockFetch.mock.calls.length });
      return jsonResponse({ owner: "B", n: mockFetch.mock.calls.length });
    });

    const ctx = reactAdapter.ClientContext as unknown as MockContext<typeof clientA | null>;
    const cacheCtx = reactAdapter.QueryCacheContext as unknown as MockContext<reactAdapter.QueryCache | null>;

    const readerA1 = reactRuntime.createInstance();
    const readerA2 = reactRuntime.createInstance();
    const readerB = reactRuntime.createInstance();

    let resA1Data: unknown;
    let refreshA1!: () => Promise<void>;
    await withReactContext(ctx, clientA, async () => {
      await withReactContext(cacheCtx, cacheA, async () => {
        const r1 = await readerA1.renderWithSuspense(() => reactAdapter.useQuery("GET", "/items"));
        const r2 = await readerA2.renderWithSuspense(() => reactAdapter.useQuery("GET", "/items"));
        resA1Data = r1.result.data;
        refreshA1 = r1.result.refresh;
        expect(r2.result.data).toEqual(r1.result.data);
      });
    });

    await withReactContext(ctx, clientB, async () => {
      await withReactContext(cacheCtx, cacheB, async () => {
        const rB = await readerB.renderWithSuspense(() => reactAdapter.useQuery("GET", "/items"));
        expect(rB.result.data).toEqual({ owner: "B", n: 2 });
      });
    });
    expect(resA1Data).toEqual({ owner: "A", n: 1 });
    expect(mockFetch).toHaveBeenCalledTimes(2);

    // Refresh triggers one single fetch for owner A without affecting owner B
    await withReactContext(ctx, clientA, async () => {
      await withReactContext(cacheCtx, cacheA, async () => {
        await refreshA1();
      });
    });
    expect(mockFetch).toHaveBeenCalledTimes(3);
    expect(cacheB.get(reactAdapter.QueryCache.stableKey("GET", "/items", undefined), 0)?.data).toEqual({
      owner: "B",
      n: 2,
    });

    // Hydrated fresh owner avoids first fetch; version 2 rejected
    const payload = reactAdapter.dehydrate(cacheA, ["/items"]);
    const hydratedCache = reactAdapter.createQueryCache();
    expect(() => reactAdapter.hydrate(hydratedCache, '{"version":2,"entries":[]}', ["/items"])).toThrow(TypeError);
    reactAdapter.hydrate(hydratedCache, payload, ["/items"]);

    const fetchCountBeforeHydrated = mockFetch.mock.calls.length;
    const hydratedReader = reactRuntime.createInstance();
    await withReactContext(ctx, clientA, async () => {
      await withReactContext(cacheCtx, hydratedCache, async () => {
        const res = await hydratedReader.renderWithSuspense(() => reactAdapter.useQuery("GET", "/items"));
        expect(res.result.data).toEqual({ owner: "A", n: 3 });
      });
    });
    expect(mockFetch).toHaveBeenCalledTimes(fetchCountBeforeHydrated);
  });

  it("binds React realtime helpers with ref-backed handlers, SSR no-op, abort, and idempotent teardown (t10)", () => {
    const mocks = createRealtimeMocks();
    const wsClient = mocks.wsClient as unknown as Parameters<typeof reactAdapter.useSubscription>[0];
    const sseClient = mocks.sseClient as unknown as Parameters<typeof reactAdapter.useSse>[0];
    const liveClient = mocks.liveClient as unknown as Parameters<
      typeof reactAdapter.useLiveState<{ count: number }>
    >[0];
    const acpClient = mocks.acpClient as unknown as Parameters<typeof reactAdapter.useACP>[0];

    // Server rendering (window/document undefined) skips attaching
    const ssrInstance = reactRuntime.createInstance();
    const ssrEvents: unknown[] = [];
    const ssrDispose = ssrInstance.run(() => reactAdapter.useSubscription(wsClient, "chat", (d) => ssrEvents.push(d)));
    expect(mocks.wsClient.listenerCount()).toBe(0);
    ssrDispose();
    ssrInstance.reset();

    // Browser environment
    vi.stubGlobal("window", {});
    vi.stubGlobal("document", {});

    // Pre-aborted signal skips attaching
    const preAborted = new AbortController();
    preAborted.abort();
    const preInstance = reactRuntime.createInstance();
    preInstance.run(() => reactAdapter.useSse(sseClient, "tick", vi.fn(), preAborted.signal));
    expect(mocks.sseClient.listenerCount()).toBe(0);
    preInstance.reset();

    // Active bindings across all 4 helpers
    const wsReceived: Array<[unknown, unknown]> = [];
    const sseReceived: Array<[unknown, unknown]> = [];
    const liveReceived: Array<[number, Readonly<{ count: number }>]> = [];
    const acpReceived: Array<[number, unknown, string]> = [];

    const synthAbort = createSyntheticAbortController();
    const comp = reactRuntime.createInstance();
    let handlerVersion = 1;
    const renderAll = () => {
      const currentVersion = handlerVersion;
      const stopWs = reactAdapter.useSubscription(wsClient, "room:1", (data, frame) => {
        wsReceived.push([`${currentVersion}:${String(data)}`, frame]);
      });
      const stopSse = reactAdapter.useSse(
        sseClient,
        "message",
        (data, meta) => {
          sseReceived.push([`${currentVersion}:${String(data)}`, meta]);
        },
        synthAbort.signal,
      );
      const stopLive = reactAdapter.useLiveState(liveClient, (state) => {
        liveReceived.push([currentVersion, state]);
      });
      const stopAcp = reactAdapter.useACP(acpClient, (update, sessionId) => {
        acpReceived.push([currentVersion, update, sessionId]);
      });
      return { stopWs, stopSse, stopLive, stopAcp };
    };

    const stops = comp.run(renderAll);
    expect(mocks.wsClient.subscribeOptions[0]).toEqual({ autoConnect: false, autoClose: false });
    expect(liveReceived).toEqual([[1, { count: 1 }]]);

    // Re-render with a new handler closure does NOT re-subscribe
    handlerVersion = 2;
    comp.run(renderAll);
    expect(mocks.wsClient.listenerCount("room:1")).toBe(1);
    expect(liveReceived).toEqual([[1, { count: 1 }]]);

    // A discarded render whose effects do not commit keeps the committed handler.
    reactRuntime.setSkipEffects(true);
    handlerVersion = 3;
    comp.run(renderAll);
    reactRuntime.setSkipEffects(false);

    // Deliver events
    const frame = { type: "event", topic: "room:1", data: "hi" };
    mocks.wsClient.emit("room:1", "hi", frame);
    mocks.sseClient.emit("message", "m1", "evt-1");
    mocks.sseClient.emit("message", "m2", "evt-1");
    mocks.liveClient.emit({ count: 2 });
    mocks.acpClient.emit({ sessionUpdate: "agent_message_chunk" }, "sess-9");

    expect(wsReceived).toEqual([["2:hi", frame]]);
    expect(sseReceived).toEqual([
      ["2:m1", { id: "evt-1", event: "message" }],
      ["2:m2", { id: "evt-1", event: "message" }],
    ]);
    expect(liveReceived).toEqual([
      [1, { count: 1 }],
      [2, { count: 2 }],
    ]);
    expect(acpReceived).toEqual([[2, { sessionUpdate: "agent_message_chunk" }, "sess-9"]]);

    // Dispose one consumer, abort another, teardown twice
    stops.stopWs();
    stops.stopWs();
    mocks.wsClient.emit("room:1", "late", frame);
    expect(wsReceived).toHaveLength(1);
    expect(mocks.wsClient.listenerCount()).toBe(0);

    synthAbort.abort();
    expect(synthAbort.activeListeners()).toBe(0);
    mocks.sseClient.emit("message", "late", "evt-2");
    expect(sseReceived).toHaveLength(2);

    comp.reset();
    comp.reset();
    mocks.liveClient.emit({ count: 3 });
    mocks.acpClient.emit({ sessionUpdate: "late" }, "sess-9");
    expect(liveReceived).toHaveLength(2);
    expect(acpReceived).toHaveLength(1);
    expect(mocks.wsClient.listenerCount()).toBe(0);
    expect(mocks.sseClient.listenerCount()).toBe(0);
    expect(mocks.liveClient.listenerCount()).toBe(0);
    expect(mocks.acpClient.listenerCount()).toBe(0);
    expect(mocks.wsClient.closeCount).toBe(0);
    expect(mocks.wsClient.connectCount).toBe(0);
    expect(mocks.sseClient.closeCount).toBe(0);
    expect(mocks.sseClient.connectCount).toBe(0);
    expect(mocks.liveClient.closeCount).toBe(0);
    expect(mocks.acpClient.closeCount).toBe(0);
  });

  it("keeps useQuery render pure under StrictMode double-render, avoids leaked abort listeners, and aborts on unmount", async () => {
    const client = new (await import("../src/client/client")).HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    const cache = new reactAdapter.QueryCache();
    const ctx = reactAdapter.ClientContext as unknown as MockContext<typeof client | null>;
    const cacheCtx = reactAdapter.QueryCacheContext as unknown as MockContext<reactAdapter.QueryCache>;

    const deferred1 = createDeferred<Response>();
    const deferred2 = createDeferred<Response>();
    const deferred3 = createDeferred<Response>();
    const signals: AbortSignal[] = [];
    const flushMicrotasks = () => new Promise<void>((resolve) => queueMicrotask(resolve));
    vi.mocked(fetch)
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return deferred1.promise;
      })
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return deferred2.promise;
      })
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return deferred3.promise;
      });

    await withReactContext(ctx, client, async () => {
      await withReactContext(cacheCtx, cache, async () => {
        const synthAbort = createSyntheticAbortController();

        // Simulate a discarded concurrent render where useEffect never commits.
        reactRuntime.setSkipEffects(true);
        const discarded = reactRuntime.createInstance();
        let suspendedPromise: unknown;
        expect(() => {
          try {
            discarded.run(() =>
              reactAdapter.useQuery<undefined, { ok: boolean }>("GET", "/strict", undefined, {
                signal: synthAbort.signal,
              }),
            );
          } catch (thrown: unknown) {
            suspendedPromise = thrown;
            throw thrown;
          }
        }).toThrow();
        expect(suspendedPromise).toBeInstanceOf(Promise);
        // Listener attachment is deferred out of render onto a microtask.
        expect(synthAbort.activeListeners()).toBe(0);
        await flushMicrotasks();
        expect(synthAbort.activeListeners()).toBe(1);
        expect(signals).toHaveLength(1);
        expect(signals[0]?.aborted).toBe(false);

        // Second render (StrictMode double-render) reuses the same consumer and single abort listener.
        const committed = reactRuntime.createInstance();
        expect(() =>
          committed.run(() =>
            reactAdapter.useQuery<undefined, { ok: boolean }>("GET", "/strict", undefined, {
              signal: synthAbort.signal,
            }),
          ),
        ).toThrow();
        await flushMicrotasks();
        expect(synthAbort.activeListeners()).toBe(1);
        expect(signals).toHaveLength(1);

        // Settlement detaches the deferred listener even before any effect commits.
        deferred1.resolve(jsonResponse({ ok: true }));
        await (suspendedPromise as Promise<unknown>);
        await flushMicrotasks();
        expect(synthAbort.activeListeners()).toBe(0);
        reactRuntime.setSkipEffects(false);

        // Simulate StrictMode mount -> cleanup -> remount effect cycle on the settled query.
        const settled = await committed.renderWithSuspense(() =>
          reactAdapter.useQuery<undefined, { ok: boolean }>("GET", "/strict", undefined, {
            signal: synthAbort.signal,
          }),
        );
        expect(settled.result.data).toEqual({ ok: true });
        expect(signals[0]?.aborted).toBe(false);
        expect(synthAbort.activeListeners()).toBe(0);

        // Simulate StrictMode effect cleanup + re-run on already-settled query: cache stays intact.
        for (const slot of committed.slots) {
          slot.cleanup?.();
        }
        const afterStrictRemount = committed.run(() =>
          reactAdapter.useQuery<undefined, { ok: boolean }>("GET", "/strict", undefined, {
            signal: synthAbort.signal,
          }),
        );
        expect(afterStrictRemount.data).toEqual({ ok: true });
        expect(vi.mocked(fetch)).toHaveBeenCalledTimes(1);

        // Unmount while a new fetch is in-flight aborts it and prevents the queued microtask from re-attaching.
        const inFlightAbort = createSyntheticAbortController();
        const inFlightInstance = reactRuntime.createInstance();
        expect(() =>
          inFlightInstance.run(() =>
            reactAdapter.useQuery<undefined, { ok: boolean }>("GET", "/strict-unmount", undefined, {
              signal: inFlightAbort.signal,
            }),
          ),
        ).toThrow();
        expect(signals).toHaveLength(2);
        expect(signals[1]?.aborted).toBe(false);
        expect(inFlightAbort.activeListeners()).toBe(1);

        inFlightInstance.reset();
        await flushMicrotasks();
        expect(signals[1]?.aborted).toBe(true);
        expect(inFlightAbort.activeListeners()).toBe(0);

        // Aborting the caller signal on an uncommitted render cancels the fetch and detaches the listener.
        reactRuntime.setSkipEffects(true);
        const abandonedAbort = createSyntheticAbortController();
        const abandoned = reactRuntime.createInstance();
        let abandonedPromise: unknown;
        expect(() => {
          try {
            abandoned.run(() =>
              reactAdapter.useQuery<undefined, { ok: boolean }>("GET", "/strict-aborted", undefined, {
                signal: abandonedAbort.signal,
              }),
            );
          } catch (thrown: unknown) {
            abandonedPromise = thrown;
            throw thrown;
          }
        }).toThrow();
        expect(abandonedAbort.activeListeners()).toBe(0);
        await flushMicrotasks();
        expect(abandonedAbort.activeListeners()).toBe(1);
        expect(signals).toHaveLength(3);

        abandonedAbort.abort(new DOMException("Cancelled", "AbortError"));
        await (abandonedPromise as Promise<unknown>).catch(() => undefined);
        await flushMicrotasks();
        expect(signals[2]?.aborted).toBe(true);
        expect(abandonedAbort.activeListeners()).toBe(0);
        expect(cache.has(reactAdapter.QueryCache.stableKey("GET", "/strict-aborted", undefined))).toBe(false);
        reactRuntime.setSkipEffects(false);
      });
    });
  });
});
