// @vitest-environment jsdom
import { act, Suspense } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import { HttpClient } from "../src/client/client";
import { ClientProvider, QueryCache, useQuery } from "../src/react";

function Reader({ signal }: { signal?: AbortSignal }) {
  return useQuery<undefined, string>("GET", "/items", undefined, { signal }).data;
}

it.each([false, true])("cancels a suspended consumer before effects commit (shared %s)", async (shared) => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  const node = document.createElement("div");
  const root = createRoot(node);
  const client = new HttpClient({ baseURL: "https://api.test" });
  const cache = new QueryCache();
  const external = new AbortController();
  const other = new AbortController();
  let fetchSignal: AbortSignal | undefined;
  const fetcher = vi.fn((_url: string, init: RequestInit) => {
    fetchSignal = init.signal ?? undefined;
    return new Promise<Response>((_resolve, reject) => {
      fetchSignal?.addEventListener("abort", () => reject(fetchSignal?.reason));
    });
  });
  vi.stubGlobal("fetch", fetcher);
  const tree = (first: boolean) => (
    <ClientProvider config={client} cache={cache}>
      {first && (
        <Suspense fallback="one">
          <Reader signal={external.signal} />
        </Suspense>
      )}
      {shared && (
        <Suspense fallback="two">
          <Reader signal={other.signal} />
        </Suspense>
      )}
    </ClientProvider>
  );
  try {
    await act(async () => root.render(tree(true)));
    expect(node.textContent).toBe(shared ? "onetwo" : "one");
    expect(fetcher).toHaveBeenCalledTimes(1);
    await act(async () => {
      root.render(tree(false));
      external.abort();
    });
    expect(fetchSignal?.aborted).toBe(!shared);
    if (shared) {
      await act(async () => {
        root.render(null);
        other.abort();
      });
      expect(fetchSignal?.aborted).toBe(true);
    }
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(cache.has(QueryCache.stableKey("GET", "/items", undefined))).toBe(false);
  } finally {
    await act(async () => root.unmount());
    cache.clear();
    client.close();
    vi.unstubAllGlobals();
  }
});

it("leaves a non-React cache subscriber active when the suspended caller aborts", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  const node = document.createElement("div");
  const root = createRoot(node);
  const client = new HttpClient({ baseURL: "https://api.test" });
  const cache = new QueryCache();
  const external = new AbortController();
  const key = QueryCache.stableKey("GET", "/items", undefined);
  let resolve!: (data: string) => void;
  let signal: AbortSignal | undefined;
  const shared = cache.getOrCreate<string>(key, 0, (current) => {
    signal = current;
    return new Promise((accept) => {
      resolve = accept;
    });
  });
  const tree = (first: boolean) => (
    <ClientProvider config={client} cache={cache}>
      <Suspense fallback="loading">
        <Reader signal={first ? external.signal : undefined} />
      </Suspense>
    </ClientProvider>
  );
  try {
    await act(async () => root.render(tree(true)));
    expect(node.textContent).toBe("loading");
    await act(async () => {
      root.render(tree(false));
      external.abort();
    });
    expect(signal?.aborted).toBe(false);
    await act(async () => {
      resolve("ready");
      await shared;
    });
    expect(node.textContent).toBe("ready");
    expect(cache.publicData("/items")).toBe("ready");
  } finally {
    await act(async () => root.unmount());
    cache.clear();
    client.close();
    vi.unstubAllGlobals();
  }
});
