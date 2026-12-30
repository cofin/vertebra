import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { effectScope, isReactive, nextTick, reactive, ref, watch } from "vue";
import { HttpClient } from "../src/client/client";
import { routeUrl } from "../src/router";
import { createDeferred, createRealtimeMocks, createSyntheticAbortController, jsonResponse, routes } from "./helpers";

const vueContext = vi.hoisted(() => new Map<symbol, unknown>());

vi.mock("vue", async (importOriginal) => {
  const actual = await importOriginal<typeof import("vue")>();
  return {
    ...actual,
    provide: (key: symbol, value: unknown) => {
      vueContext.set(key, value);
    },
    inject: <T>(key: symbol): T | undefined => vueContext.get(key) as T | undefined,
  };
});

import * as vueAdapter from "../src/vue/index";

describe("Vue adapter", () => {
  beforeEach(() => {
    vueContext.clear();
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    vueContext.clear();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("manages client injection, useQuery lifecycle/refresh, and useMutation errors", async () => {
    expect(() => vueAdapter.useClient()).toThrow("useClient must be used after provideClient");

    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ id: 10, name: "Lin" }))
      .mockResolvedValueOnce(jsonResponse({ id: 10, name: "Lin v2" }))
      .mockResolvedValueOnce(jsonResponse({ id: 11, name: "Created" }, 201))
      .mockResolvedValueOnce(jsonResponse({ message: "Validation failed" }, 422));

    const client = vueAdapter.provideClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    expect(vueAdapter.useClient()).toBe(client);

    const enabled = ref(false);
    const userId = ref(10);
    const query = vueAdapter.useQuery<{ page: number }, { id: number; name: string }>(
      routes["users.get"].method,
      routeUrl(routes, "users.get", { id: userId.value }),
      () => ({ page: 1 }),
      { enabled },
    );

    expect(query.loading.value).toBe(false);
    expect(query.data.value).toBeNull();
    expect(mockFetch).not.toHaveBeenCalled();

    enabled.value = true;
    await nextTick();
    await vi.waitFor(() => expect(query.loading.value).toBe(false));
    expect(query.data.value).toEqual({ id: 10, name: "Lin" });
    expect(query.error.value).toBeNull();
    expect(mockFetch).toHaveBeenCalledWith(
      "http://api.test/users/10?page=1",
      expect.objectContaining({ method: "GET" }),
    );

    expect(isReactive(query.data.value)).toBe(false);
    const changed = vi.fn();
    const stop = watch(query.data, changed);
    await query.refresh();
    await nextTick();
    expect(changed).toHaveBeenCalledTimes(1);
    expect(changed.mock.calls[0]?.[0]).toBe(query.data.value);
    expect(isReactive(query.data.value)).toBe(false);
    stop();
    expect(query.data.value).toEqual({ id: 10, name: "Lin v2" });
    expect(mockFetch).toHaveBeenCalledTimes(2);

    const mutation = vueAdapter.useMutation<{ name: string }, { id: number; name: string }>(
      routes["users.create"].method,
      routeUrl(routes, "users.create"),
    );
    const created = await mutation.mutate({ name: "Created" });
    expect(created).toEqual({ id: 11, name: "Created" });
    expect(mutation.loading.value).toBe(false);
    expect(mutation.error.value).toBeNull();

    await expect(mutation.mutate({ name: "" })).rejects.toThrow("Validation failed");
    expect(mutation.loading.value).toBe(false);
    expect(mutation.error.value).toBeInstanceOf(Error);
    expect(isReactive(mutation.error.value)).toBe(false);
    expect(mutation.error.value?.message).toContain("Validation failed");
    mockFetch.mockResolvedValueOnce(jsonResponse({ message: "Unavailable" }, 500));
    await query.refresh();
    expect(query.error.value).toBeInstanceOf(Error);
    expect(isReactive(query.error.value)).toBe(false);
  });

  it("supports HttpClient instance injection, deep reactive input, falsy payloads, AbortSignal, and useMutation data/reset/callbacks", async () => {
    const mockFetch = vi.mocked(fetch);
    const customClient = new HttpClient({
      baseURL: "http://api.test",
      retry: { maxAttempts: 0 },
    });
    expect(vueAdapter.provideClient(customClient)).toBe(customClient);
    expect(vueAdapter.useClient()).toBe(customClient);

    mockFetch.mockResolvedValueOnce(jsonResponse({ count: 1 })).mockResolvedValueOnce(jsonResponse({ count: 2 }));

    const reactiveInput = reactive({ filter: { page: 1 } });
    const scope = effectScope();
    const deepQuery = scope.run(() =>
      vueAdapter.useQuery<typeof reactiveInput, { count: number }>("POST", "/search", reactiveInput, {
        headers: { "X-Trace": "vue-1" },
      }),
    );
    expect(deepQuery).toBeDefined();
    await vi.waitFor(() => expect(deepQuery?.data.value).toEqual({ count: 1 }));
    expect(mockFetch).toHaveBeenLastCalledWith(
      "http://api.test/search",
      expect.objectContaining({
        method: "POST",
        headers: expect.objectContaining({ "x-trace": "vue-1" }),
        body: JSON.stringify({ filter: { page: 1 } }),
      }),
    );

    reactiveInput.filter.page = 2;
    await nextTick();
    await vi.waitFor(() => expect(deepQuery?.data.value).toEqual({ count: 2 }));
    expect(mockFetch).toHaveBeenCalledTimes(2);
    scope.stop();

    for (const falsyPayload of [0, "", false] as const) {
      vueAdapter.useQueryCache().invalidate("/status");
      mockFetch.mockReset();
      mockFetch.mockResolvedValueOnce(jsonResponse(falsyPayload));
      const enabled = ref(true);
      const falsyScope = effectScope();
      const falsyQuery = falsyScope.run(() =>
        vueAdapter.useQuery<undefined, number | string | boolean>("GET", "/status", undefined, { enabled }),
      );
      await vi.waitFor(() => expect(falsyQuery?.data.value).toBe(falsyPayload));
      expect(mockFetch).toHaveBeenCalledTimes(1);

      enabled.value = false;
      await nextTick();
      enabled.value = true;
      await nextTick();
      expect(mockFetch).toHaveBeenCalledTimes(1);
      expect(falsyQuery?.data.value).toBe(falsyPayload);
      falsyScope.stop();
    }

    mockFetch.mockReset();
    const firstPending = createDeferred<Response>();
    const secondPending = createDeferred<Response>();
    const thirdPending = createDeferred<Response>();
    const signals: AbortSignal[] = [];
    mockFetch
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return firstPending.promise;
      })
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return secondPending.promise;
      })
      .mockImplementationOnce((_url, init) => {
        if (init?.signal) signals.push(init.signal);
        return thirdPending.promise;
      });

    const userSignalController = new AbortController();
    const abortScope = effectScope();
    const abortQuery = abortScope.run(() =>
      vueAdapter.useQuery<undefined, { ok: boolean }>("GET", "/stream", undefined, {
        signal: userSignalController.signal,
      }),
    );
    await vi.waitFor(() => expect(signals).toHaveLength(1));
    expect(signals[0]?.aborted).toBe(false);

    const refreshPromise = abortQuery?.refresh();
    await vi.waitFor(() => expect(signals).toHaveLength(2));
    expect(signals[0]?.aborted).toBe(true);
    expect(signals[1]?.aborted).toBe(false);

    secondPending.resolve(jsonResponse({ ok: true }));
    firstPending.reject(new DOMException("Aborted", "AbortError"));
    await refreshPromise;
    expect(abortQuery?.data.value).toEqual({ ok: true });

    void abortQuery?.refresh();
    await vi.waitFor(() => expect(signals).toHaveLength(3));
    expect(signals[2]?.aborted).toBe(false);
    abortScope.stop();
    expect(signals[2]?.aborted).toBe(true);
    thirdPending.reject(new DOMException("Aborted", "AbortError"));
    await nextTick();
    expect(abortQuery?.error.value).toBeNull();

    mockFetch.mockReset();
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ id: 20, name: "Saved" }, 201))
      .mockResolvedValueOnce(jsonResponse({ message: "Conflict" }, 409));

    const onSuccess = vi.fn();
    const onError = vi.fn();
    const mutation = vueAdapter.useMutation<{ name: string }, { id: number; name: string }>(
      routes["users.create"].method,
      routeUrl(routes, "users.create"),
      {
        headers: { "X-Mutation": "true" },
        onSuccess,
        onError,
      },
    );
    const saved = await mutation.mutate({ name: "Saved" });
    expect(saved).toEqual({ id: 20, name: "Saved" });
    expect(mutation.data.value).toEqual({ id: 20, name: "Saved" });
    expect(onSuccess).toHaveBeenCalledWith({ id: 20, name: "Saved" });
    expect(mockFetch).toHaveBeenLastCalledWith(
      "http://api.test/users",
      expect.objectContaining({
        headers: expect.objectContaining({ "x-mutation": "true" }),
      }),
    );

    mutation.reset();
    expect(mutation.data.value).toBeNull();
    expect(mutation.error.value).toBeNull();
    expect(mutation.loading.value).toBe(false);

    await expect(mutation.mutate({ name: "Dup" })).rejects.toThrow("Conflict");
    expect(onError).toHaveBeenCalledWith(expect.any(Error));
    mutation.reset();
    expect(mutation.error.value).toBeNull();
  });

  it("suppresses useMutation callbacks for calls settled after reset while keeping overlapping callbacks", async () => {
    const mockFetch = vi.mocked(fetch);
    const scope = effectScope();
    const pendingOk = createDeferred<Response>();
    const pendingErr = createDeferred<Response>();
    const pendingFirst = createDeferred<Response>();
    const pendingSecond = createDeferred<Response>();
    mockFetch
      .mockImplementationOnce(() => pendingOk.promise)
      .mockImplementationOnce(() => pendingErr.promise)
      .mockImplementationOnce(() => pendingFirst.promise)
      .mockImplementationOnce(() => pendingSecond.promise);

    const onSuccess = vi.fn();
    const onError = vi.fn();
    const mutation = scope.run(() => {
      vueAdapter.provideClient({ baseURL: "http://api.test", retry: { maxAttempts: 0 } });
      return vueAdapter.useMutation<{ n: number }, { n: number }>("POST", "/items", { onSuccess, onError });
    });
    if (!mutation) throw new Error("expected mutation");

    const staleOk = mutation.mutate({ n: 1 });
    const staleErr = mutation.mutate({ n: 2 });
    mutation.reset();

    pendingOk.resolve(jsonResponse({ n: 1 }));
    pendingErr.resolve(jsonResponse({ message: "Conflict" }, 409));
    await Promise.allSettled([staleOk, staleErr]);
    expect(mutation.data.value).toBeNull();
    expect(mutation.error.value).toBeNull();
    expect(onSuccess).not.toHaveBeenCalled();
    expect(onError).not.toHaveBeenCalled();

    const first = mutation.mutate({ n: 3 });
    const second = mutation.mutate({ n: 4 });
    pendingSecond.resolve(jsonResponse({ n: 4 }));
    await second;
    pendingFirst.resolve(jsonResponse({ n: 3 }));
    await first;
    expect(mutation.data.value).toEqual({ n: 4 });
    expect(onSuccess).toHaveBeenCalledTimes(2);
    expect(onSuccess).toHaveBeenNthCalledWith(1, { n: 4 });
    expect(onSuccess).toHaveBeenNthCalledWith(2, { n: 3 });

    scope.stop();
  });

  it("closes internally-created HttpClient on scope dispose without closing caller-supplied instances", () => {
    const ownedScope = effectScope();
    const ownedClient = ownedScope.run(() => vueAdapter.provideClient({ baseURL: "http://api.test" }));
    expect(ownedClient).toBeInstanceOf(HttpClient);
    if (!ownedClient) throw new Error("expected ownedClient");
    const closeOwnedSpy = vi.spyOn(ownedClient, "close");

    ownedScope.stop();
    expect(closeOwnedSpy).toHaveBeenCalledTimes(1);

    const externalClient = new HttpClient({ baseURL: "http://api.test" });
    const closeExternalSpy = vi.spyOn(externalClient, "close");
    const externalScope = effectScope();
    externalScope.run(() => vueAdapter.provideClient(externalClient));
    externalScope.stop();
    expect(closeExternalSpy).not.toHaveBeenCalled();
  });

  it("scopes Vue queries per owner, deduplicates shared refresh/cancellation, and supports SSR hydration (t07)", async () => {
    expect(() => vueAdapter.useQueryCache()).toThrow("useQueryCache must be used after provideClient");

    const mockFetch = vi.mocked(fetch);
    const cacheA = vueAdapter.createQueryCache();
    const cacheB = vueAdapter.createQueryCache();

    // Owner A with two local readers sharing one refresh
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ owner: "A", v: 1 }))
      .mockResolvedValueOnce(jsonResponse({ owner: "B", v: 1 }))
      .mockResolvedValueOnce(jsonResponse({ owner: "A", v: 2 }));

    const scopeA = effectScope();
    const qA = scopeA.run(() => {
      vueAdapter.provideClient({ baseURL: "http://owner-a.test", retry: { maxAttempts: 0 } }, cacheA);
      const r1 = vueAdapter.useQuery<undefined, { owner: string; v: number }>("GET", "/items");
      const r2 = vueAdapter.useQuery<undefined, { owner: string; v: number }>("GET", "/items");
      return { r1, r2 };
    });
    if (!qA) throw new Error("expected qA");
    await vi.waitFor(() => expect(qA.r1.data.value).toEqual({ owner: "A", v: 1 }));
    await vi.waitFor(() => expect(qA.r2.data.value).toEqual({ owner: "A", v: 1 }));
    expect(mockFetch).toHaveBeenCalledTimes(1);

    // Owner B with equal key gets isolated response
    const scopeB = effectScope();
    const qB = scopeB.run(() => {
      vueAdapter.provideClient({ baseURL: "http://owner-b.test", retry: { maxAttempts: 0 } }, cacheB);
      return vueAdapter.useQuery<undefined, { owner: string; v: number }>("GET", "/items");
    });
    if (!qB) throw new Error("expected qB");
    await vi.waitFor(() => expect(qB.data.value).toEqual({ owner: "B", v: 1 }));
    expect(mockFetch).toHaveBeenCalledTimes(2);

    // Refresh on r1 shares ONE replacement fetch across r1 and r2
    await qA.r1.refresh();
    expect(mockFetch).toHaveBeenCalledTimes(3);
    expect(qA.r1.data.value).toEqual({ owner: "A", v: 2 });
    await vi.waitFor(() => expect(qA.r2.data.value).toEqual({ owner: "A", v: 2 }));
    expect(qB.data.value).toEqual({ owner: "B", v: 1 });

    // Stopping scopeA does NOT clear borrowed cacheA
    scopeA.stop();
    expect(cacheA.get(vueAdapter.QueryCache.stableKey("GET", "/items", undefined), 0)?.data).toEqual({
      owner: "A",
      v: 2,
    });
    scopeB.stop();

    // Two readers cancelling one then both
    mockFetch.mockReset();
    const pending = createDeferred<Response>();
    const signals: AbortSignal[] = [];
    mockFetch.mockImplementationOnce((_u, init) => {
      if (init?.signal) signals.push(init.signal);
      return pending.promise;
    });

    const cancelCache = vueAdapter.createQueryCache();
    const c1 = new AbortController();
    const c2 = new AbortController();
    const cancelScope = effectScope();
    cancelScope.run(() => {
      vueAdapter.provideClient({ baseURL: "http://api.test", retry: { maxAttempts: 0 } }, cancelCache);
      vueAdapter.useQuery("GET", "/shared", undefined, { signal: c1.signal });
      vueAdapter.useQuery("GET", "/shared", undefined, { signal: c2.signal });
    });
    expect(signals).toHaveLength(1);
    c1.abort();
    expect(signals[0]?.aborted).toBe(false);
    c2.abort();
    expect(signals[0]?.aborted).toBe(true);
    cancelScope.stop();

    // Hydrated fresh owner avoids first fetch; version 2 rejected
    mockFetch.mockReset();
    const payload = vueAdapter.dehydrate(cacheA, ["/items"]);
    const hydratedCache = vueAdapter.createQueryCache();
    expect(() => vueAdapter.hydrate(hydratedCache, '{"version":2,"entries":[]}', ["/items"])).toThrow(TypeError);
    vueAdapter.hydrate(hydratedCache, payload, ["/items"]);

    const hydratedScope = effectScope();
    const hydratedQ = hydratedScope.run(() => {
      vueAdapter.provideClient({ baseURL: "http://owner-a.test", retry: { maxAttempts: 0 } }, hydratedCache);
      return vueAdapter.useQuery<undefined, { owner: string; v: number }>("GET", "/items");
    });
    expect(hydratedQ?.data.value).toEqual({ owner: "A", v: 2 });
    expect(mockFetch).not.toHaveBeenCalled();
    hydratedScope.stop();
  });

  it("binds Vue realtime composables with SSR no-op, abort, and onScopeDispose cleanup (t11)", () => {
    const mocks = createRealtimeMocks();
    const wsClient = mocks.wsClient as unknown as Parameters<typeof vueAdapter.useSubscription>[0];
    const sseClient = mocks.sseClient as unknown as Parameters<typeof vueAdapter.useSse>[0];
    const liveClient = mocks.liveClient as unknown as Parameters<typeof vueAdapter.useLiveState<{ count: number }>>[0];
    const acpClient = mocks.acpClient as unknown as Parameters<typeof vueAdapter.useACP>[0];

    // SSR skips attaching
    const ssrStop = vueAdapter.useSubscription(wsClient, "chat", vi.fn());
    expect(mocks.wsClient.listenerCount()).toBe(0);
    ssrStop();

    vi.stubGlobal("window", {});
    vi.stubGlobal("document", {});

    const preAborted = new AbortController();
    preAborted.abort();
    vueAdapter.useSse(sseClient, "tick", vi.fn(), preAborted.signal);
    expect(mocks.sseClient.listenerCount()).toBe(0);

    const wsEvents: Array<[unknown, unknown]> = [];
    const sseEvents: Array<[unknown, unknown]> = [];
    const liveEvents: Array<Readonly<{ count: number }>> = [];
    const acpEvents: Array<[unknown, string]> = [];
    const synthAbort = createSyntheticAbortController();

    const scope = effectScope();
    const stops = scope.run(() => ({
      stopWs: vueAdapter.useSubscription(wsClient, "room:1", (d, f) => wsEvents.push([d, f])),
      stopSse: vueAdapter.useSse(sseClient, "message", (d, m) => sseEvents.push([d, m]), synthAbort.signal),
      stopLive: vueAdapter.useLiveState(liveClient, (s) => liveEvents.push(s)),
      stopAcp: vueAdapter.useACP(acpClient, (u, id) => {
        acpEvents.push([u, id]);
      }),
    }));
    if (!stops) throw new Error("expected stops");

    expect(mocks.wsClient.subscribeOptions[0]).toEqual({ autoConnect: false, autoClose: false });
    expect(liveEvents).toEqual([{ count: 1 }]);

    const frame = { type: "event", topic: "room:1", data: "vue-msg" };
    mocks.wsClient.emit("room:1", "vue-msg", frame);
    mocks.sseClient.emit("message", "a", "dup-id");
    mocks.sseClient.emit("message", "b", "dup-id");
    mocks.liveClient.emit({ count: 9 });
    mocks.acpClient.emit({ sessionUpdate: "tool_call" }, "sess-vue");

    expect(wsEvents).toEqual([["vue-msg", frame]]);
    expect(sseEvents).toEqual([
      ["a", { id: "dup-id", event: "message" }],
      ["b", { id: "dup-id", event: "message" }],
    ]);
    expect(liveEvents).toEqual([{ count: 1 }, { count: 9 }]);
    expect(acpEvents).toEqual([[{ sessionUpdate: "tool_call" }, "sess-vue"]]);

    stops.stopWs();
    stops.stopWs();
    mocks.wsClient.emit("room:1", "late", frame);
    expect(wsEvents).toHaveLength(1);

    synthAbort.abort();
    expect(synthAbort.activeListeners()).toBe(0);
    mocks.sseClient.emit("message", "late", "dup-id");
    expect(sseEvents).toHaveLength(2);

    scope.stop();
    scope.stop();
    mocks.liveClient.emit({ count: 10 });
    mocks.acpClient.emit({ sessionUpdate: "late" }, "sess-vue");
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

  it("avoids wasted fetch when refresh() runs after a synchronous input change before watcher flush", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch.mockResolvedValueOnce(jsonResponse({ page: 1 })).mockResolvedValueOnce(jsonResponse({ page: 2 }));

    const page = ref(1);
    const scope = effectScope();
    const query = scope.run(() => {
      vueAdapter.provideClient({ baseURL: "http://api.test", retry: { maxAttempts: 0 } });
      return vueAdapter.useQuery<{ page: number }, { page: number }>("GET", "/pages", () => ({ page: page.value }));
    });
    if (!query) throw new Error("expected query");
    await vi.waitFor(() => expect(query.data.value).toEqual({ page: 1 }));
    expect(mockFetch).toHaveBeenCalledTimes(1);

    page.value = 2;
    await query.refresh();
    await nextTick();
    expect(query.data.value).toEqual({ page: 2 });
    expect(mockFetch).toHaveBeenCalledTimes(2);
    scope.stop();
  });

  it("supports opt-in invalidatePattern on useMutation and exposes useInvalidateQueries", async () => {
    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ count: 1 }))
      .mockResolvedValueOnce(jsonResponse({ ok: true }))
      .mockResolvedValueOnce(jsonResponse({ count: 2 }))
      .mockResolvedValueOnce(jsonResponse({ count: 3 }));

    const scope = effectScope();
    const result = scope.run(() => {
      vueAdapter.provideClient({ baseURL: "http://api.test", retry: { maxAttempts: 0 } });
      const query = vueAdapter.useQuery<undefined, { count: number }>("GET", "/items");
      const mutation = vueAdapter.useMutation<{ name: string }, { ok: boolean }>("POST", "/items", {
        invalidatePattern: "/items",
      });
      const invalidate = vueAdapter.useInvalidateQueries();
      return { query, mutation, invalidate };
    });
    if (!result) throw new Error("expected result");
    await vi.waitFor(() => expect(result.query.data.value).toEqual({ count: 1 }));
    await result.mutation.mutate({ name: "a" });
    await vi.waitFor(() => expect(result.query.data.value).toEqual({ count: 2 }));
    result.invalidate("/items");
    await vi.waitFor(() => expect(result.query.data.value).toEqual({ count: 3 }));
    scope.stop();
  });
});
