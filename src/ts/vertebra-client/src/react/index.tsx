import type React from "react";
import { createContext, use, useCallback, useContext, useMemo, useRef, useState, useSyncExternalStore } from "react";
import { HttpClient } from "../client/client";
import type { ClientConfig } from "../client/types";
import { runTrackedMutation } from "../internal/async_runner";
import { QueryCache, queryCache } from "./cache";

const noopUnsubscribe = (): void => undefined;

export const ClientContext = createContext<HttpClient | null>(null);
export const QueryCacheContext = createContext<QueryCache>(queryCache);

export interface ClientProviderProps {
  config: ClientConfig;
  cache?: QueryCache;
  children: React.ReactNode;
}

export function ClientProvider({ config, cache, children }: ClientProviderProps) {
  const client = useMemo(() => new HttpClient(config), [config]);
  const activeCache = useMemo(() => cache ?? new QueryCache(), [cache]);
  return (
    <ClientContext.Provider value={client}>
      <QueryCacheContext.Provider value={activeCache}>{children}</QueryCacheContext.Provider>
    </ClientContext.Provider>
  );
}

export function useClient(): HttpClient {
  const client = useContext(ClientContext);
  if (!client) {
    throw new Error("useClient must be used within a ClientProvider");
  }
  return client;
}

export function useQueryCache(): QueryCache {
  return useContext(QueryCacheContext);
}

/**
 * React 19 compatible query hook with cache support.
 *
 * Uses Suspense-ready `use()` for data fetching. Cached results avoid
 * redundant fetches for the same key. In-flight requests are deduplicated.
 */
export function useQuery<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  input?: TInput,
  options?: { timeout?: number; enabled?: boolean; staleTime?: number },
) {
  const client = useClient();
  const cache = useQueryCache();
  const enabled = options?.enabled ?? true;
  const staleTime = options?.staleTime ?? 0;
  const timeout = options?.timeout;

  const key = enabled ? QueryCache.stableKey(method, path, input) : "";
  const inputRef = useRef(input);
  inputRef.current = input;
  const subscribe = useCallback(
    (onStoreChange: () => void) => (enabled ? cache.onKeyChange(key, onStoreChange) : noopUnsubscribe),
    [cache, enabled, key],
  );
  const getSnapshot = useCallback(() => (enabled ? cache.versionOf(key) : 0), [cache, enabled, key]);
  const version = useSyncExternalStore(subscribe, getSnapshot, getSnapshot);
  const promise = useMemo(() => {
    if (!enabled) return null;
    const callOptions = timeout !== undefined ? { timeout } : undefined;
    return cache.getOrCreate<TOutput>(key, staleTime, () =>
      client.call<TInput, TOutput>(method, path, inputRef.current, callOptions),
    );
  }, [client, cache, method, path, enabled, staleTime, timeout, key, version]);
  const data = promise ? use(promise) : null;
  return useMemo(() => ({ data }), [data]);
}

/**
 * Mutation hook for data modifications.
 *
 * After a successful mutation, invalidates all query cache entries
 * to ensure fresh data on next render.
 */
export function useMutation<TInput = unknown, TOutput = unknown>(method: string, path: string) {
  const client = useClient();
  const cache = useQueryCache();
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<Error | null>(null);

  const mutate = useCallback(
    (input?: TInput) =>
      runTrackedMutation(
        () => client.call<TInput, TOutput>(method, path, input),
        (isLoading, err) => {
          setLoading(isLoading);
          setError(err);
        },
        () => cache.invalidate(),
      ),
    [client, cache, method, path],
  );

  return useMemo(() => ({ mutate, loading, error }), [mutate, loading, error]);
}

/**
 * Hook to manually invalidate query cache entries.
 *
 * @param pattern Optional prefix pattern — only matching keys are invalidated.
 *                Omit to invalidate all entries.
 */
export function useInvalidateQueries() {
  const cache = useQueryCache();
  return useCallback(
    (pattern?: string) => {
      cache.invalidate(pattern);
    },
    [cache],
  );
}

export { QueryCache, queryCache };
