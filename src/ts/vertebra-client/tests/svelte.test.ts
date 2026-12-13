import { derived, get } from "svelte/store";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { routeUrl } from "../src/router";
import { createDeferred, jsonResponse, routes } from "./helpers";

const svelteContext = vi.hoisted(() => new Map<symbol, unknown>());

vi.mock("svelte", () => ({
  setContext: (key: symbol, value: unknown) => {
    svelteContext.set(key, value);
  },
  getContext: <T>(key: symbol): T | undefined => svelteContext.get(key) as T | undefined,
}));

import * as svelteAdapter from "../src/svelte/index";

describe("Svelte adapter", () => {
  beforeEach(() => {
    svelteContext.clear();
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    svelteContext.clear();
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
});
