import { describe, expect, it, vi } from "vitest";
import { QueryCache } from "../src/react/cache";

describe("QueryCache", () => {
  it("returns undefined from get() when entry is stale", () => {
    const cache = new QueryCache();
    const key = QueryCache.stableKey("GET", "/items", undefined);
    cache.set(key, ["a"]);

    expect(cache.get(key, 5000)?.data).toEqual(["a"]);

    vi.spyOn(Date, "now").mockReturnValue(Date.now() + 10_000);
    expect(cache.get(key, 5000)).toBeUndefined();
    vi.restoreAllMocks();
  });

  it("clears pending promise on rejection so subsequent getOrCreate retries", async () => {
    const cache = new QueryCache();
    const key = QueryCache.stableKey("GET", "/items", undefined);
    let calls = 0;

    await expect(
      cache.getOrCreate(key, 5000, async () => {
        calls++;
        throw new Error("boom");
      }),
    ).rejects.toThrow("boom");

    const data = await cache.getOrCreate(key, 5000, async () => {
      calls++;
      return { ok: true };
    });

    expect(data).toEqual({ ok: true });
    expect(calls).toBe(2);
  });

  it("canonicalizes object key order in stableKey", () => {
    const k1 = QueryCache.stableKey("GET", "/items", { a: 1, b: 2 });
    const k2 = QueryCache.stableKey("GET", "/items", { b: 2, a: 1 });
    expect(k1).toBe(k2);

    const kNested1 = QueryCache.stableKey("POST", "/items", { z: { b: 1, a: 2 }, y: [1, 2] });
    const kNested2 = QueryCache.stableKey("POST", "/items", { y: [1, 2], z: { a: 2, b: 1 } });
    expect(kNested1).toBe(kNested2);
  });

  it("does not refetch on re-entry at staleTime=0 until invalidate bumps epoch", async () => {
    const cache = new QueryCache();
    const key = QueryCache.stableKey("GET", "/items", undefined);
    let calls = 0;
    const fetcher = async () => {
      calls += 1;
      return { count: calls };
    };

    const first = await cache.getOrCreate(key, 0, fetcher);
    expect(first).toEqual({ count: 1 });
    expect(calls).toBe(1);

    const cached = await cache.getOrCreate(key, 0, fetcher);
    expect(cached).toEqual({ count: 1 });
    expect(calls).toBe(1);

    cache.invalidate();
    const refetched = await cache.getOrCreate(key, 0, fetcher);
    expect(refetched).toEqual({ count: 2 });
    expect(calls).toBe(2);
  });
});
