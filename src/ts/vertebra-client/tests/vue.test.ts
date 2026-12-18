import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { effectScope, isReactive, nextTick, reactive, ref, watch } from "vue";
import { HttpClient } from "../src/client/client";
import { routeUrl } from "../src/router";
import { createDeferred, jsonResponse, routes } from "./helpers";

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
});
