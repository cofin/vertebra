import { derived, get, writable } from "svelte/store";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { HttpClient } from "../src/client/client";
import { routeUrl } from "../src/router";
import { createDeferred, createRealtimeMocks, createSyntheticAbortController, jsonResponse, routes } from "./helpers";

const svelteRuntime = vi.hoisted(() => ({
  context: new Map<symbol, unknown>(),
  destroyCallbacks: [] as Array<() => void>,
  allowLifecycle: true,
  reset() {
    this.context.clear();
    this.destroyCallbacks.length = 0;
    this.allowLifecycle = true;
  },
}));

vi.mock("svelte", () => ({
  setContext: (key: symbol, value: unknown) => {
    svelteRuntime.context.set(key, value);
  },
  getContext: <T>(key: symbol): T | undefined => svelteRuntime.context.get(key) as T | undefined,
  onDestroy: (fn: () => void) => {
    if (!svelteRuntime.allowLifecycle) {
      throw new Error("Function called outside component initialization");
    }
    svelteRuntime.destroyCallbacks.push(fn);
  },
}));

import * as svelteAdapter from "../src/svelte/index";

describe("Svelte adapter", () => {
  beforeEach(() => {
    svelteRuntime.reset();
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    svelteRuntime.reset();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("drives svelte/store streams across loading -> data, error capture, and sequence cancellation without runes", async () => {
    expect(() => svelteAdapter.getClient()).toThrow("getClient must be used after setClient");

    const deferredInitial = createDeferred<Response>();
    const deferredFirst = createDeferred<Response>();
    const deferredSecond = createDeferred<Response>();
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockReturnValueOnce(deferredInitial.promise)
      .mockReturnValueOnce(deferredFirst.promise)
      .mockReturnValueOnce(deferredSecond.promise)
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ message: "Server down" }), {
          status: 500,
          headers: { "Content-Type": "application/json" },
        }),
      );

    const client = svelteAdapter.setClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    expect(svelteAdapter.getClient()).toBe(client);

    const query = svelteAdapter.createQuery<undefined, { id: number; version: string }>(
      routes["users.get"].method,
      routeUrl(routes, "users.get", { id: 7 }),
    );

    const emissions: Array<svelteAdapter.SvelteQueryState<{ id: number; version: string }>> = [];
    const unsub = query.subscribe((state) => {
      emissions.push({ ...state });
    });

    const snapshots: unknown[] = [];
    const combined = derived([query.loading, query.data], ([loading, data]) => ({ loading, data }));
    const stopCombined = combined.subscribe((value) => snapshots.push(value));
    const values: unknown[] = [];
    const stop = query.data.subscribe((value) => values.push(value));
    expect(get(query.loading)).toBe(true);
    expect(get(query.data)).toBeNull();

    deferredInitial.resolve(jsonResponse({ id: 7, version: "v1" }));
    await vi.waitFor(() => expect(get(query.loading)).toBe(false));
    expect(get(query.data)).toEqual({ id: 7, version: "v1" });
    expect(get(query.error)).toBeNull();
    expect(emissions).toEqual([
      { data: null, loading: true, error: null },
      { data: { id: 7, version: "v1" }, loading: false, error: null },
    ]);

    expect(snapshots).toEqual([
      { loading: true, data: null },
      { loading: false, data: { id: 7, version: "v1" } },
    ]);
    stopCombined();

    const firstRefresh = query.refresh();
    const secondRefresh = query.refresh();

    deferredSecond.resolve(jsonResponse({ id: 7, version: "v3-fresh" }));
    await secondRefresh;
    expect(get(query.data)).toEqual({ id: 7, version: "v3-fresh" });

    deferredFirst.resolve(jsonResponse({ id: 7, version: "v2-stale" }));
    await firstRefresh;
    expect(get(query.data)).toEqual({ id: 7, version: "v3-fresh" });

    await query.refresh();
    expect(get(query.loading)).toBe(false);
    expect(get(query.error)).toBeInstanceOf(Error);
    expect(get(query.error)?.message).toContain("Server down");
    expect(values).toEqual([null, { id: 7, version: "v1" }, { id: 7, version: "v3-fresh" }]);
    mockFetch.mockResolvedValueOnce(jsonResponse({ id: 7, version: "v4" }));
    await query.refresh();
    expect(values).toHaveLength(4);
    expect(values.at(-1)).toEqual({ id: 7, version: "v4" });
    stop();

    unsub();
  });

  it("updates loading and error stores on createMutation", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ id: 9, name: "Svelte" }, 201))
      .mockResolvedValueOnce(jsonResponse({ message: "Forbidden" }, 403));

    svelteAdapter.setClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });

    const mutation = svelteAdapter.createMutation<{ name: string }, { id: number; name: string }>(
      routes["users.create"].method,
      routeUrl(routes, "users.create"),
    );
    const loadingStates: boolean[] = [];
    const unsub = mutation.loading.subscribe((val) => loadingStates.push(val));

    const created = await mutation.mutate({ name: "Svelte" });
    expect(created).toEqual({ id: 9, name: "Svelte" });
    expect(loadingStates).toEqual([false, true, false]);
    expect(get(mutation.error)).toBeNull();

    const snapshots: unknown[] = [];
    const combined = derived([mutation.loading, mutation.error], ([loading, error]) => ({ loading, error }));
    const stopCombined = combined.subscribe((value) => snapshots.push(value));
    await expect(mutation.mutate({ name: "Denied" })).rejects.toThrow("Forbidden");
    expect(get(mutation.loading)).toBe(false);
    expect(get(mutation.error)).toBeInstanceOf(Error);
    expect(snapshots).toEqual([
      { loading: false, error: null },
      { loading: true, error: null },
      { loading: false, error: expect.any(Error) },
    ]);
    stopCombined();

    unsub();
  });

  it("tracks Readable input and enabled stores, aborts on re-fetch/destroy/onDestroy, and exposes data/reset on createMutation", async () => {
    const mockFetch = vi.mocked(fetch);
    const customClient = new HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    expect(svelteAdapter.setClient(customClient)).toBe(customClient);
    expect(svelteAdapter.getClient()).toBe(customClient);

    mockFetch
      .mockResolvedValueOnce(jsonResponse({ id: 1, page: 1 }))
      .mockResolvedValueOnce(jsonResponse({ id: 1, page: 2 }));

    const inputStore = writable({ page: 1 });
    const enabledStore = writable(false);
    const query = svelteAdapter.createQuery<{ page: number }, { id: number; page: number }>(
      "GET",
      "/items",
      inputStore,
      {
        enabled: enabledStore,
        headers: { "X-Svelte": "1" },
      },
    );

    expect(mockFetch).not.toHaveBeenCalled();

    enabledStore.set(true);
    await vi.waitFor(() => expect(get(query.data)).toEqual({ id: 1, page: 1 }));
    expect(mockFetch).toHaveBeenLastCalledWith(
      "http://api.test/items?page=1",
      expect.objectContaining({
        headers: expect.objectContaining({ "x-svelte": "1" }),
      }),
    );

    inputStore.set({ page: 2 });
    await vi.waitFor(() => expect(get(query.data)).toEqual({ id: 1, page: 2 }));
    expect(mockFetch).toHaveBeenCalledTimes(2);

    enabledStore.set(false);
    inputStore.set({ page: 3 });
    expect(mockFetch).toHaveBeenCalledTimes(2);

    query.destroy();
    enabledStore.set(true);
    inputStore.set({ page: 4 });
    expect(mockFetch).toHaveBeenCalledTimes(2);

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

    svelteRuntime.allowLifecycle = false;
    const manualQuery = svelteAdapter.createQuery<undefined, { ok: boolean }>("GET", "/live");
    await vi.waitFor(() => expect(signals).toHaveLength(1));
    expect(signals[0]?.aborted).toBe(false);

    const nextRefresh = manualQuery.refresh();
    await vi.waitFor(() => expect(signals).toHaveLength(2));
    expect(signals[0]?.aborted).toBe(true);
    expect(signals[1]?.aborted).toBe(false);

    manualQuery.destroy();
    expect(signals[1]?.aborted).toBe(true);
    expect(get(manualQuery.loading)).toBe(false);
    firstPending.reject(new DOMException("Aborted", "AbortError"));
    secondPending.reject(new DOMException("Aborted", "AbortError"));
    await nextRefresh;

    mockFetch.mockReset();
    const thirdPending = createDeferred<Response>();
    const componentSignals: AbortSignal[] = [];
    mockFetch.mockImplementationOnce((_url, init) => {
      if (init?.signal) componentSignals.push(init.signal);
      return thirdPending.promise;
    });

    svelteRuntime.allowLifecycle = true;
    const componentQuery = svelteAdapter.createQuery<undefined, { ok: boolean }>("GET", "/component");
    await vi.waitFor(() => expect(componentSignals).toHaveLength(1));
    for (const cb of svelteRuntime.destroyCallbacks) {
      cb();
    }
    expect(componentSignals[0]?.aborted).toBe(true);
    expect(get(componentQuery.loading)).toBe(false);
    thirdPending.reject(new DOMException("Aborted", "AbortError"));

    mockFetch.mockReset();
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ id: 55, name: "Created" }, 201))
      .mockResolvedValueOnce(jsonResponse({ message: "Boom" }, 500));

    const onSuccess = vi.fn();
    const onError = vi.fn();
    const mutation = svelteAdapter.createMutation<{ name: string }, { id: number; name: string }>(
      routes["users.create"].method,
      routeUrl(routes, "users.create"),
      { onSuccess, onError },
    );

    expect(get(mutation.data)).toBeNull();
    await mutation.mutate({ name: "Created" });
    expect(get(mutation.data)).toEqual({ id: 55, name: "Created" });
    expect(onSuccess).toHaveBeenCalledWith({ id: 55, name: "Created" });

    mutation.reset();
    expect(get(mutation.data)).toBeNull();
    expect(get(mutation.error)).toBeNull();
    expect(get(mutation.loading)).toBe(false);

    await expect(mutation.mutate({ name: "Fail" })).rejects.toThrow("Boom");
    expect(onError).toHaveBeenCalledWith(expect.any(Error));
    mutation.reset();
    expect(get(mutation.error)).toBeNull();
  });

  it("delivers current data/loading/error values after unsubscribe followed by resubscribe on selectField stores", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ id: 1, label: "first" }))
      .mockResolvedValueOnce(jsonResponse({ id: 2, label: "second" }))
      .mockResolvedValueOnce(jsonResponse({ message: "fail" }, 500));

    svelteAdapter.setClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });

    const query = svelteAdapter.createQuery<undefined, { id: number; label: string }>("GET", "/item");
    await vi.waitFor(() => expect(get(query.loading)).toBe(false));

    const firstData: Array<{ id: number; label: string } | null> = [];
    const unsub1 = query.data.subscribe((val) => firstData.push(val));
    expect(firstData).toEqual([{ id: 1, label: "first" }]);
    unsub1();

    await query.refresh();
    const secondData: Array<{ id: number; label: string } | null> = [];
    const unsub2 = query.data.subscribe((val) => secondData.push(val));
    expect(secondData).toEqual([{ id: 2, label: "second" }]);
    unsub2();

    const thirdData: Array<{ id: number; label: string } | null> = [];
    const unsub3 = query.data.subscribe((val) => thirdData.push(val));
    expect(thirdData).toEqual([{ id: 2, label: "second" }]);
    unsub3();

    await query.refresh();
    const firstErr: Array<Error | null> = [];
    const unsubErr1 = query.error.subscribe((val) => firstErr.push(val));
    expect(firstErr[0]).toBeInstanceOf(Error);
    unsubErr1();

    const secondErr: Array<Error | null> = [];
    const unsubErr2 = query.error.subscribe((val) => secondErr.push(val));
    expect(secondErr[0]).toBeInstanceOf(Error);
    expect(get(query.loading)).toBe(false);
    unsubErr2();
  });

  it("scopes Svelte queries, closes owned HttpClient, guards createMutation on destroy, preserves get() reads, and hydrates (t08)", async () => {
    expect(() => svelteAdapter.getQueryCache()).toThrow("getQueryCache must be used after setClient");

    const mockFetch = vi.mocked(fetch);

    // Owned HttpClient closes on teardown, borrowed cache survives
    const borrowedCache = svelteAdapter.createQueryCache();
    borrowedCache.set(svelteAdapter.QueryCache.stableKey("GET", "/kept", undefined), { kept: true });
    const ownedClient = svelteAdapter.setClient(
      { baseURL: "http://owner-a.test", retry: { maxAttempts: 0 } },
      borrowedCache,
    );
    const closeOwnedSpy = vi.spyOn(ownedClient, "close");

    // createQuery + get() during in-flight fetch must NOT abort the fetch
    const inFlight = createDeferred<Response>();
    let inFlightSignal: AbortSignal | undefined;
    mockFetch.mockImplementationOnce((_u, init) => {
      inFlightSignal = init?.signal ?? undefined;
      return inFlight.promise;
    });
    const qInFlight = svelteAdapter.createQuery<undefined, { ok: boolean }>("GET", "/inflight");
    expect(get(qInFlight.loading)).toBe(true);
    expect(get(qInFlight.data)).toBeNull();
    expect(inFlightSignal?.aborted).toBe(false);
    inFlight.resolve(jsonResponse({ ok: true }));
    await vi.waitFor(() => expect(get(qInFlight.data)).toEqual({ ok: true }));

    // Two local readers share one refresh
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ owner: "A", v: 1 }))
      .mockResolvedValueOnce(jsonResponse({ owner: "A", v: 2 }));
    const reader1 = svelteAdapter.createQuery<undefined, { owner: string; v: number }>("GET", "/items");
    const reader2 = svelteAdapter.createQuery<undefined, { owner: string; v: number }>("GET", "/items");
    const unsub1 = reader1.subscribe(() => undefined);
    const unsub2 = reader2.subscribe(() => undefined);
    await vi.waitFor(() => expect(get(reader1.data)).toEqual({ owner: "A", v: 1 }));
    await vi.waitFor(() => expect(get(reader2.data)).toEqual({ owner: "A", v: 1 }));
    expect(mockFetch).toHaveBeenCalledTimes(2);

    await reader1.refresh();
    expect(mockFetch).toHaveBeenCalledTimes(3);
    expect(get(reader1.data)).toEqual({ owner: "A", v: 2 });
    await vi.waitFor(() => expect(get(reader2.data)).toEqual({ owner: "A", v: 2 }));
    unsub1();
    unsub2();

    // createMutation destroyed guard skips state updates after destroy
    const mutDeferred = createDeferred<Response>();
    mockFetch.mockReturnValueOnce(mutDeferred.promise);
    const mutation = svelteAdapter.createMutation<{ name: string }, { id: number }>("POST", "/items");
    const mutPromise = mutation.mutate({ name: "late" });

    // Trigger component destroy
    for (const cb of [...svelteRuntime.destroyCallbacks]) cb();
    expect(closeOwnedSpy).toHaveBeenCalledTimes(1);
    expect(borrowedCache.get(svelteAdapter.QueryCache.stableKey("GET", "/kept", undefined), 0)?.data).toEqual({
      kept: true,
    });

    mutDeferred.resolve(jsonResponse({ id: 99 }));
    expect(await mutPromise).toEqual({ id: 99 });
    expect(get(mutation.data)).toBeNull();

    // Hydrated fresh owner avoids first fetch; version 2 rejected
    svelteRuntime.reset();
    mockFetch.mockReset();
    const payload = svelteAdapter.dehydrate(borrowedCache, ["/items"]);
    const hydratedCache = svelteAdapter.createQueryCache();
    expect(() => svelteAdapter.hydrate(hydratedCache, '{"version":2,"entries":[]}', ["/items"])).toThrow(TypeError);
    svelteAdapter.hydrate(hydratedCache, payload, ["/items"]);

    svelteAdapter.setClient(
      new HttpClient({ baseURL: "http://owner-b.test", retry: { maxAttempts: 0 } }),
      hydratedCache,
    );
    const hydratedQ = svelteAdapter.createQuery<undefined, { owner: string; v: number }>("GET", "/items");
    expect(get(hydratedQ.data)).toEqual({ owner: "A", v: 2 });
    expect(mockFetch).not.toHaveBeenCalled();
  });

  it("binds Svelte realtime helpers with SSR no-op, abort, and onDestroy cleanup (t12)", () => {
    const mocks = createRealtimeMocks();
    const wsClient = mocks.wsClient as unknown as Parameters<typeof svelteAdapter.createSubscription>[0];
    const sseClient = mocks.sseClient as unknown as Parameters<typeof svelteAdapter.createSse>[0];
    const liveClient = mocks.liveClient as unknown as Parameters<
      typeof svelteAdapter.createLiveState<{ count: number }>
    >[0];
    const acpClient = mocks.acpClient as unknown as Parameters<typeof svelteAdapter.createACP>[0];

    // SSR skips attaching
    const ssrStop = svelteAdapter.createSubscription(wsClient, "chat", vi.fn());
    expect(mocks.wsClient.listenerCount()).toBe(0);
    ssrStop();

    vi.stubGlobal("window", {});
    vi.stubGlobal("document", {});

    const preAborted = new AbortController();
    preAborted.abort();
    svelteAdapter.createSse(sseClient, "tick", vi.fn(), preAborted.signal);
    expect(mocks.sseClient.listenerCount()).toBe(0);

    const wsEvents: Array<[unknown, unknown]> = [];
    const sseEvents: Array<[unknown, unknown]> = [];
    const liveEvents: Array<Readonly<{ count: number }>> = [];
    const acpEvents: Array<[unknown, string]> = [];
    const synthAbort = createSyntheticAbortController();

    const stopWs = svelteAdapter.createSubscription(wsClient, "room:1", (d, f) => wsEvents.push([d, f]));
    svelteAdapter.createSse(sseClient, "message", (d, m) => sseEvents.push([d, m]), synthAbort.signal);
    svelteAdapter.createLiveState(liveClient, (s) => liveEvents.push(s));
    svelteAdapter.createACP(acpClient, (u, id) => {
      acpEvents.push([u, id]);
    });

    expect(mocks.wsClient.subscribeOptions[0]).toEqual({ autoConnect: false, autoClose: false });
    expect(liveEvents).toEqual([{ count: 1 }]);

    const frame = { type: "event", topic: "room:1", data: "svelte-msg" };
    mocks.wsClient.emit("room:1", "svelte-msg", frame);
    mocks.sseClient.emit("message", "s1", "same-id");
    mocks.sseClient.emit("message", "s2", "same-id");
    mocks.liveClient.emit({ count: 5 });
    mocks.acpClient.emit({ sessionUpdate: "agent_thought_chunk" }, "sess-svelte");

    expect(wsEvents).toEqual([["svelte-msg", frame]]);
    expect(sseEvents).toEqual([
      ["s1", { id: "same-id", event: "message" }],
      ["s2", { id: "same-id", event: "message" }],
    ]);
    expect(liveEvents).toEqual([{ count: 1 }, { count: 5 }]);
    expect(acpEvents).toEqual([[{ sessionUpdate: "agent_thought_chunk" }, "sess-svelte"]]);

    stopWs();
    stopWs();
    mocks.wsClient.emit("room:1", "late", frame);
    expect(wsEvents).toHaveLength(1);

    synthAbort.abort();
    expect(synthAbort.activeListeners()).toBe(0);
    mocks.sseClient.emit("message", "late", "same-id");
    expect(sseEvents).toHaveLength(2);

    for (const cb of [...svelteRuntime.destroyCallbacks]) cb();
    for (const cb of [...svelteRuntime.destroyCallbacks]) cb();
    mocks.liveClient.emit({ count: 6 });
    mocks.acpClient.emit({ sessionUpdate: "late" }, "sess-svelte");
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

  it("does not re-attach a QueryCache key listener on input updates when store has zero subscribers", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(jsonResponse({ page: 1 })).mockResolvedValueOnce(jsonResponse({ page: 2 }));

    const cache = svelteAdapter.createQueryCache();
    svelteAdapter.setClient({ baseURL: "http://api.test", retry: { maxAttempts: 0 } }, cache);
    const inputStore = writable({ page: 1 });
    const query = svelteAdapter.createQuery<{ page: number }, { page: number }>("GET", "/items", inputStore);
    const unsub = query.subscribe(() => undefined);
    await vi.waitFor(() => expect(get(query.data)).toEqual({ page: 1 }));
    unsub();

    const onKeyChangeSpy = vi.spyOn(cache, "onKeyChange");
    inputStore.set({ page: 2 });
    await vi.waitFor(() => expect(mockFetch).toHaveBeenCalledTimes(2));
    expect(onKeyChangeSpy).not.toHaveBeenCalled();

    cache.invalidateKey(svelteAdapter.QueryCache.stableKey("GET", "/items", { page: 2 }));
    await Promise.resolve();
    expect(mockFetch).toHaveBeenCalledTimes(2);
    query.destroy();
  });

  it("defers QueryCache listener until subscribed and supports invalidatePattern and createInvalidateQueries", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ count: 1 }))
      .mockResolvedValueOnce(jsonResponse({ ok: true }))
      .mockResolvedValueOnce(jsonResponse({ count: 2 }))
      .mockResolvedValueOnce(jsonResponse({ count: 3 }));

    const cache = svelteAdapter.createQueryCache();
    const onKeyChangeSpy = vi.spyOn(cache, "onKeyChange");
    svelteAdapter.setClient({ baseURL: "http://api.test", retry: { maxAttempts: 0 } }, cache);
    const query = svelteAdapter.createQuery<undefined, { count: number }>("GET", "/items");
    expect(onKeyChangeSpy).not.toHaveBeenCalled();

    const unsub = query.subscribe(() => undefined);
    await vi.waitFor(() => expect(get(query.data)).toEqual({ count: 1 }));

    const mutation = svelteAdapter.createMutation<{ name: string }, { ok: boolean }>("POST", "/items", {
      invalidatePattern: "/items",
    });
    const invalidate = svelteAdapter.createInvalidateQueries();
    await mutation.mutate({ name: "a" });
    await vi.waitFor(() => expect(get(query.data)).toEqual({ count: 2 }));
    invalidate("/items");
    await vi.waitFor(() => expect(get(query.data)).toEqual({ count: 3 }));
    unsub();
    query.destroy();
  });
});
