import { existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createQueryCache, QueryCache } from "../src/internal/query_cache";
import { dehydrate, hydrate } from "../src/internal/query_transfer";
import * as reactExports from "../src/react/index";
import { createDeferred } from "./helpers";

const srcDir = fileURLToPath(new URL("../src", import.meta.url));

describe("QueryCache", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("isolates factory instances and omits the legacy React singleton export (t01/t02)", () => {
    expect(existsSync(path.join(srcDir, "internal/query_cache.ts"))).toBe(true);
    expect(existsSync(path.join(srcDir, "react/cache.ts"))).toBe(false);
    expect("queryCache" in reactExports).toBe(false);

    const cacheA = createQueryCache();
    const cacheB = createQueryCache();
    const key = QueryCache.stableKey("GET", "/items", undefined);

    cacheA.set(key, ["from-a"]);
    cacheB.set(key, ["from-b"]);

    const listenerB = vi.fn();
    cacheB.onKeyChange(key, listenerB);

    cacheA.invalidate(key);
    expect(cacheA.get(key, 0)).toBeUndefined();
    expect(cacheB.get(key, 0)?.data).toEqual(["from-b"]);
    expect(listenerB).not.toHaveBeenCalled();
  });

  it("returns undefined from get() when entry is stale", () => {
    const cache = createQueryCache();
    const key = QueryCache.stableKey("GET", "/items", undefined);
    cache.set(key, ["a"]);

    expect(cache.get(key, 5000)?.data).toEqual(["a"]);

    vi.spyOn(Date, "now").mockReturnValue(Date.now() + 10_000);
    expect(cache.get(key, 5000)).toBeUndefined();
  });

  it("clears pending promise on rejection so subsequent getOrCreate retries", async () => {
    const cache = createQueryCache();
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

  it("canonicalizes object key order and Set order in stableKey", () => {
    const k1 = QueryCache.stableKey("GET", "/items", { a: 1, b: 2 });
    const k2 = QueryCache.stableKey("GET", "/items", { b: 2, a: 1 });
    expect(k1).toBe(k2);

    const kNested1 = QueryCache.stableKey("POST", "/items", { z: { b: 1, a: 2 }, y: new Set(["b", "a"]) });
    const kNested2 = QueryCache.stableKey("POST", "/items", { y: new Set(["a", "b"]), z: { a: 2, b: 1 } });
    expect(kNested1).toBe(kNested2);
  });

  it("does not refetch on re-entry at staleTime=0 until invalidate bumps epoch", async () => {
    const cache = createQueryCache();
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

  it("filters invalidations by verb, leading slash, glob, punctuation, predicate, and exact key (t03)", () => {
    const cache = createQueryCache();
    const kGetUser1 = QueryCache.stableKey("GET", "/users/1", undefined);
    const kPostUser1 = QueryCache.stableKey("POST", "/users/1", undefined);
    const kUsersArchive = QueryCache.stableKey("GET", "/users-archive", undefined);
    const kApiDot = QueryCache.stableKey("GET", "/api/v1.0/config", undefined);
    const kApiOther = QueryCache.stableKey("GET", "/api/v1X0/config", undefined);
    const kPrivate = QueryCache.requestKey("GET", "/items", undefined, {
      headers: { "X-Tenant": "acme" },
    });

    cache.set(kGetUser1, "g1");
    cache.set(kPostUser1, "p1");
    cache.set(kUsersArchive, "arch");
    cache.set(kApiDot, "dot");
    cache.set(kApiOther, "other");
    cache.set(kPrivate, "secret-items");

    const user1Listener = vi.fn();
    const archiveListener = vi.fn();
    cache.onKeyChange(kGetUser1, user1Listener);
    cache.onKeyChange(kUsersArchive, archiveListener);

    const vArchiveBefore = cache.versionOf(kUsersArchive);
    cache.invalidate("/users/*");
    expect(cache.get(kGetUser1, 0)).toBeUndefined();
    expect(cache.get(kPostUser1, 0)).toBeUndefined();
    expect(cache.get(kUsersArchive, 0)?.data).toBe("arch");
    expect(user1Listener).toHaveBeenCalledTimes(1);
    expect(archiveListener).not.toHaveBeenCalled();
    expect(cache.versionOf(kUsersArchive)).toBe(vArchiveBefore);

    // Literal punctuation: '.' does not act as a regex wildcard
    cache.invalidate("/api/v1.0/*");
    expect(cache.get(kApiDot, 0)).toBeUndefined();
    expect(cache.get(kApiOther, 0)?.data).toBe("other");

    // Verb-scoped prefix
    cache.set(kGetUser1, "g1-v2");
    cache.set(kPostUser1, "p1-v2");
    cache.invalidate("GET:/users/1");
    expect(cache.get(kGetUser1, 0)).toBeUndefined();
    expect(cache.get(kPostUser1, 0)?.data).toBe("p1-v2");

    // Private entries are hit by path invalidation while excluded from publicData
    expect(cache.publicData("/items")).toBeUndefined();
    cache.invalidate("/items");
    expect(cache.get(kPrivate, 0)).toBeUndefined();

    // Throwing predicate propagates without mutating any entries or versions
    const versionBeforeThrow = cache.version;
    expect(() =>
      cache.invalidate((k) => {
        if (k.includes("users-archive")) throw new Error("predicate-boom");
        return true;
      }),
    ).toThrow("predicate-boom");
    expect(cache.version).toBe(versionBeforeThrow);
    expect(cache.get(kPostUser1, 0)?.data).toBe("p1-v2");
    expect(cache.get(kUsersArchive, 0)?.data).toBe("arch");

    // No-match filter is a no-op
    const noMatchVersion = cache.version;
    cache.invalidate("/does-not-exist/*");
    expect(cache.version).toBe(noMatchVersion);

    // Exact key invalidation
    cache.invalidateKey(kUsersArchive);
    expect(cache.get(kUsersArchive, 0)).toBeUndefined();
    expect(archiveListener).toHaveBeenCalledTimes(1);
    expect(cache.get(kPostUser1, 0)?.data).toBe("p1-v2");
  });

  it("cancels abandoned query work only on final consumer and rejects stale completions (t04)", async () => {
    const cache = createQueryCache();
    const key = QueryCache.stableKey("GET", "/work", undefined);

    // Pre-aborted consumer rejects with AbortError before dispatching fetcher
    const preAborted = new AbortController();
    preAborted.abort();
    const preFetcher = vi.fn(async () => "never");
    await expect(cache.getOrCreate(key, 0, preFetcher, { signal: preAborted.signal })).rejects.toMatchObject({
      name: "AbortError",
    });
    expect(preFetcher).not.toHaveBeenCalled();

    // Unsignalled consumers share exact promise identity until settlement
    const unsignalledDeferred = createDeferred<string>();
    const p1 = cache.getOrCreate(key, 0, () => unsignalledDeferred.promise);
    const p2 = cache.getOrCreate(key, 0, () => Promise.resolve("other"));
    expect(p1).toBe(p2);
    unsignalledDeferred.resolve("shared-ok");
    expect(await p1).toBe("shared-ok");

    // Two signalled consumers: aborting one leaves HTTP active, aborting second aborts HTTP once
    cache.invalidateKey(key);
    const fetchDeferred = createDeferred<string>();
    let fetchAborts = 0;
    let capturedSignal: AbortSignal | undefined;
    const c1 = new AbortController();
    const c2 = new AbortController();

    const r1 = cache.getOrCreate(
      key,
      0,
      (sig) => {
        capturedSignal = sig;
        sig?.addEventListener("abort", () => {
          fetchAborts += 1;
        });
        return fetchDeferred.promise;
      },
      { signal: c1.signal },
    );
    const r2 = cache.getOrCreate(key, 0, () => Promise.resolve("unused"), { signal: c2.signal });

    c1.abort();
    await expect(r1).rejects.toMatchObject({ name: "AbortError" });
    expect(capturedSignal?.aborted).toBe(false);
    expect(fetchAborts).toBe(0);

    c2.abort();
    await expect(r2).rejects.toMatchObject({ name: "AbortError" });
    expect(capturedSignal?.aborted).toBe(true);
    expect(fetchAborts).toBe(1);

    // Late completion from an aborted fetch that ignores abort cannot pollute cache
    fetchDeferred.resolve("late-zombie");
    await Promise.resolve();
    expect(cache.get(key, 0)).toBeUndefined();

    // Replacement via set() aborts in-flight work and blocks late write
    const replaceDeferred = createDeferred<string>();
    let replaceAborted = false;
    const pendingReplace = cache.getOrCreate(key, 0, (sig) => {
      sig?.addEventListener("abort", () => {
        replaceAborted = true;
      });
      return replaceDeferred.promise;
    });
    cache.set(key, "fresh-set");
    expect(replaceAborted).toBe(true);
    replaceDeferred.resolve("stale-after-set");
    await pendingReplace;
    expect(cache.get(key, 0)?.data).toBe("fresh-set");

    // Capacity 1 eviction aborts old in-flight work and ignores late completion
    const tiny = createQueryCache({ maxEntries: 1 });
    const kA = QueryCache.stableKey("GET", "/a", undefined);
    const kB = QueryCache.stableKey("GET", "/b", undefined);
    const deferredA = createDeferred<string>();
    let abortedA = false;
    const reqA = tiny.getOrCreate(kA, 0, (sig) => {
      sig?.addEventListener("abort", () => {
        abortedA = true;
      });
      return deferredA.promise;
    });
    tiny.set(kB, "value-b");
    expect(abortedA).toBe(true);
    deferredA.resolve("stale-a");
    await reqA;
    expect(tiny.get(kA, 0)).toBeUndefined();
    expect(tiny.get(kB, 0)?.data).toBe("value-b");

    // clear() aborts in-flight work and invalidates all entries
    const clearDeferred = createDeferred<string>();
    let clearAborted = false;
    const reqClear = tiny.getOrCreate(kA, 0, (sig) => {
      sig?.addEventListener("abort", () => {
        clearAborted = true;
      });
      return clearDeferred.promise;
    });
    tiny.clear();
    expect(clearAborted).toBe(true);
    clearDeferred.resolve("stale-after-clear");
    await reqClear;
    expect(tiny.get(kA, 0)).toBeUndefined();
    expect(tiny.get(kB, 0)).toBeUndefined();
  });

  it("evicts the oldest unlistened entry without reordering listened entries and retains version on fallback eviction", () => {
    const k1 = QueryCache.stableKey("GET", "/1", undefined);
    const k2 = QueryCache.stableKey("GET", "/2", undefined);
    const k3 = QueryCache.stableKey("GET", "/3", undefined);
    const k4 = QueryCache.stableKey("GET", "/4", undefined);
    const k5 = QueryCache.stableKey("GET", "/5", undefined);

    const cache = createQueryCache({ maxEntries: 3 });
    cache.set(k1, 1);
    cache.set(k2, 2);
    cache.set(k3, 3);
    const unsub1 = cache.onKeyChange(k1, vi.fn());

    cache.set(k4, 4);
    expect(cache.has(k2)).toBe(false);
    expect(cache.versionOf(k2)).toBe(0);
    expect(cache.has(k1)).toBe(true);
    expect(cache.has(k3)).toBe(true);
    expect(cache.has(k4)).toBe(true);

    unsub1();
    cache.set(k5, 5);
    expect(cache.has(k1)).toBe(false);
    expect(cache.has(k3)).toBe(true);
    expect(cache.has(k4)).toBe(true);
    expect(cache.has(k5)).toBe(true);

    const allListened = createQueryCache({ maxEntries: 2 });
    allListened.set(k1, 1);
    allListened.set(k2, 2);
    allListened.onKeyChange(k1, vi.fn());
    allListened.onKeyChange(k2, vi.fn());
    const v1 = allListened.versionOf(k1);
    expect(v1).toBeGreaterThan(0);

    allListened.set(k3, 3);
    expect(allListened.has(k1)).toBe(false);
    expect(allListened.versionOf(k1)).toBe(v1);
    expect(allListened.has(k2)).toBe(true);
    expect(allListened.has(k3)).toBe(true);
  });
});

describe("query_transfer (t05)", () => {
  it("transfers approved fulfilled public GET entries safely and avoids first fetch on hydration", async () => {
    const serverCache = createQueryCache();
    serverCache.set(QueryCache.stableKey("GET", "/api/v1.0/config", undefined), {
      flag: false,
      empty: null,
      html: "</script><img src=x>&\u2028\u2029",
      usage: { input_tokens: 120, output_tokens: 45 },
    });
    serverCache.set(QueryCache.stableKey("GET", "/denied", undefined), { ok: true });
    serverCache.set(QueryCache.requestKey("GET", "/private", undefined, { headers: { "X-Custom": "1" } }), {
      ok: true,
    });

    // Empty allowlist transfers nothing
    expect(dehydrate(serverCache, [])).toBe('{"version":1,"entries":[]}');

    const payload = dehydrate(serverCache, ["/api/v1.0/config", "/denied", "/private"]);
    expect(payload).not.toContain("</script>");
    expect(payload).toContain("\\u003c/script\\u003e");
    expect(payload).not.toContain("/private");

    const clientCache = createQueryCache();
    hydrate(clientCache, payload, ["/api/v1.0/config", "/denied"]);

    const fetcher = vi.fn(async () => ({ shouldNotRun: true }));
    const data = await clientCache.getOrCreate(QueryCache.stableKey("GET", "/api/v1.0/config", undefined), 0, fetcher);
    expect(fetcher).not.toHaveBeenCalled();
    expect(data).toEqual({
      flag: false,
      empty: null,
      html: "</script><img src=x>&\u2028\u2029",
      usage: { input_tokens: 120, output_tokens: 45 },
    });
  });

  it("omits unsafe values, credentials, pending, and failed entries on dehydrate", async () => {
    const cache = createQueryCache({ retainError: true });
    const pendingDeferred = createDeferred<string>();
    void cache.getOrCreate(QueryCache.stableKey("GET", "/pending", undefined), 0, () => pendingDeferred.promise);
    await expect(
      cache.getOrCreate(QueryCache.stableKey("GET", "/failed", undefined), 0, async () => {
        throw new Error("fail");
      }),
    ).rejects.toThrow("fail");

    const cyclic: Record<string, unknown> = { a: 1 };
    cyclic.self = cyclic;

    const withGetter = {};
    Object.defineProperty(withGetter, "x", { get: () => 1, enumerable: true });

    cache.set(QueryCache.stableKey("GET", "/date", undefined), new Date());
    cache.set(QueryCache.stableKey("GET", "/cycle", undefined), cyclic);
    cache.set(QueryCache.stableKey("GET", "/bigint", undefined), { n: 1n });
    cache.set(QueryCache.stableKey("GET", "/getter", undefined), withGetter);
    cache.set(QueryCache.stableKey("GET", "/cred-nested", undefined), {
      user: { access_token: "secret-jwt" },
    });
    cache.set(QueryCache.stableKey("GET", "/cred-camel", undefined), { apiKey: "k-123" });
    cache.set(QueryCache.stableKey("GET", "/safe", undefined), { count: 3 });

    const payload = dehydrate(cache, [
      "/pending",
      "/failed",
      "/date",
      "/cycle",
      "/bigint",
      "/getter",
      "/cred-nested",
      "/cred-camel",
      "/safe",
      "/api/../escape",
      "/api//double",
    ]);

    expect(JSON.parse(payload)).toEqual({
      version: 1,
      entries: [{ path: "/safe", data: { count: 3 } }],
    });
    cache.clear();
  });

  it("rejects malformed, duplicate, disallowed, and unknown-version payloads atomically and preserves active work", async () => {
    const cache = createQueryCache();
    const okPath = "/ok";
    const keyOk = QueryCache.stableKey("GET", okPath, undefined);

    // Unknown version
    expect(() => hydrate(cache, JSON.stringify({ version: 2, entries: [] }), [okPath])).toThrow(TypeError);

    // Malformed JSON
    expect(() => hydrate(cache, "{not-json", [okPath])).toThrow(TypeError);

    // Duplicate path: atomic rejection means zero writes even for the first valid entry
    expect(() =>
      hydrate(
        cache,
        JSON.stringify({
          version: 1,
          entries: [
            { path: okPath, data: 1 },
            { path: okPath, data: 2 },
          ],
        }),
        [okPath],
      ),
    ).toThrow(TypeError);
    expect(cache.get(keyOk, 0)).toBeUndefined();

    // Disallowed path in second entry: atomic rejection means first entry is not written
    expect(() =>
      hydrate(
        cache,
        JSON.stringify({
          version: 1,
          entries: [
            { path: okPath, data: 1 },
            { path: "/not-allowed", data: 2 },
          ],
        }),
        [okPath],
      ),
    ).toThrow(TypeError);
    expect(cache.get(keyOk, 0)).toBeUndefined();

    // Nested credential in payload rejected atomically
    expect(() =>
      hydrate(
        cache,
        JSON.stringify({
          version: 1,
          entries: [{ path: okPath, data: { nested: { password: "pw" } } }],
        }),
        [okPath],
      ),
    ).toThrow(TypeError);
    expect(cache.get(keyOk, 0)).toBeUndefined();

    // Preserve active client work (pending request is not overwritten by hydrate)
    const activeDeferred = createDeferred<{ from: string }>();
    const activePromise = cache.getOrCreate(keyOk, 0, () => activeDeferred.promise);
    hydrate(cache, JSON.stringify({ version: 1, entries: [{ path: okPath, data: { from: "ssr" } }] }), [okPath]);
    activeDeferred.resolve({ from: "client" });
    expect(await activePromise).toEqual({ from: "client" });
    expect(cache.get(keyOk, 0)?.data).toEqual({ from: "client" });
  });

  it("treats negative staleTime identically to 0 in get() and getOrCreate()", async () => {
    const cache = createQueryCache();
    const key = QueryCache.stableKey("GET", "/items", undefined);
    cache.set(key, { count: 1 });
    expect(cache.get(key, -100)?.data).toEqual({ count: 1 });
    const fetcher = vi.fn(async () => ({ count: 2 }));
    await expect(cache.getOrCreate(key, -100, fetcher)).resolves.toEqual({ count: 1 });
    expect(fetcher).not.toHaveBeenCalled();
  });
});
