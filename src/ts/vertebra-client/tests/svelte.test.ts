import { derived, get, writable } from "svelte/store";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { HttpClient } from "../src/client/client";
import { routeUrl } from "../src/router";
import { createDeferred, jsonResponse, routes } from "./helpers";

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
});
