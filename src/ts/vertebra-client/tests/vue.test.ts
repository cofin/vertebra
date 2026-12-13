import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { isReactive, nextTick, ref, watch } from "vue";
import { routeUrl } from "../src/router";
import { jsonResponse, routes } from "./helpers";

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
});
