import type React from "react";
import {
  createContext,
  use,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";
import { HttpClient } from "../client/client";
import type { ClientCallOptions, ClientConfig } from "../client/types";
import { toError } from "../internal/async_runner";
import { type CacheEntry, type GetOrCreateOptions, QueryCache, type QueryCacheOptions, queryCache } from "./cache";

const noopUnsubscribe = (): void => undefined;

function pickCallOptions(options?: ClientCallOptions, signalOverride?: AbortSignal): ClientCallOptions | undefined {
  const result: ClientCallOptions = {};
  if (signalOverride !== undefined) {
    result.signal = signalOverride;
  } else if (options?.signal !== undefined) {
    result.signal = options.signal;
  }
  if (options?.headers !== undefined) result.headers = options.headers;
  if (options?.timeout !== undefined) result.timeout = options.timeout;
  if (options?.retry !== undefined) result.retry = options.retry;
  if (options?.retryUnauthorized !== undefined) result.retryUnauthorized = options.retryUnauthorized;
  if (options?.requireBearer !== undefined) result.requireBearer = options.requireBearer;
  return Object.keys(result).length > 0 ? result : undefined;
}

export const ClientContext = createContext<HttpClient | null>(null);
export const QueryCacheContext = createContext<QueryCache>(queryCache);

export interface ClientProviderProps {
  config: ClientConfig;
  cache?: QueryCache;
  children: React.ReactNode;
}

export interface UseQueryOptions extends ClientCallOptions {
  enabled?: boolean;
  staleTime?: number;
}

export interface UseMutationOptions<TOutput = unknown> extends ClientCallOptions {
  invalidatePattern?: string | false;
  onSuccess?: (data: TOutput) => void;
  onError?: (err: Error) => void;
}

export function ClientProvider({ config, cache, children }: ClientProviderProps) {
  const configKey = QueryCache.stableKey("CLIENT", "", config);
  const client = useMemo(
    () => new HttpClient(config),
    [
      configKey,
      config.getAccessToken,
      config.onUnauthorized,
      config.wsOptions?.getAuthTicket,
      config.wsOptions?.getAccessToken,
      config.wsOptions?.connectSocket,
      config.wsOptions?.onConnectionChange,
      config.wsOptions?.onError,
      config.wsOptions?.onClose,
      config.wsOptions?.onReconnectExhausted,
      config.wsOptions?.onBinaryMessage,
      config.wsOptions?.binaryHeartbeat,
    ],
  );
  const activeCache = useMemo(() => cache ?? new QueryCache(), [cache]);
  useEffect(() => {
    return () => {
      client.close?.();
    };
  }, [client]);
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
  options?: UseQueryOptions,
) {
  const client = useClient();
  const cache = useQueryCache();
  const enabled = options?.enabled ?? true;
  const staleTime = options?.staleTime ?? 0;
  const timeout = options?.timeout;
  const headers = options?.headers;
  const signal = options?.signal;
  const retry = options?.retry;
  const retryUnauthorized = options?.retryUnauthorized;
  const requireBearer = options?.requireBearer;
  const headersKey = headers ? QueryCache.stableKey("HEADERS", "", headers) : "";

  const key = enabled ? QueryCache.stableKey(method, path, input) : "";
  const subscribe = useCallback(
    (onStoreChange: () => void) => (enabled ? cache.onKeyChange(key, onStoreChange) : noopUnsubscribe),
    [cache, enabled, key],
  );
  const getSnapshot = useCallback(() => (enabled ? cache.versionOf(key) : 0), [cache, enabled, key]);
  const version = useSyncExternalStore(subscribe, getSnapshot, getSnapshot);
  const queryFetch = useMemo(() => {
    if (!enabled) return null;
    const controller = new AbortController();
    let removeAbortListener: (() => void) | undefined;
    if (signal) {
      if (signal.aborted) {
        controller.abort(signal.reason);
      } else {
        const onAbort = () => controller.abort(signal.reason);
        signal.addEventListener("abort", onAbort, { once: true });
        removeAbortListener = () => signal.removeEventListener("abort", onAbort);
      }
    }

    const callOptions = pickCallOptions(
      { headers, timeout, retry, retryUnauthorized, requireBearer },
      controller.signal,
    );

    let settled = false;
    let cleanedUp = false;
    const promise = cache.getOrCreate<TOutput>(
      key,
      staleTime,
      (fetchSignal) =>
        client.call<TInput, TOutput>(method, path, input, {
          ...callOptions,
          signal: fetchSignal ?? controller.signal,
        }),
      { signal: controller.signal, retainError: true },
    );

    promise.then(
      () => {
        settled = true;
        if (!cleanedUp) {
          removeAbortListener?.();
        }
      },
      () => {
        settled = true;
        if (!cleanedUp) {
          removeAbortListener?.();
        }
      },
    );

    const cleanup = () => {
      cleanedUp = true;
      removeAbortListener?.();
      if (!settled) {
        controller.abort();
      }
    };

    return { promise, cleanup };
  }, [
    client,
    cache,
    method,
    path,
    enabled,
    staleTime,
    timeout,
    signal,
    retry,
    retryUnauthorized,
    requireBearer,
    headersKey,
    key,
    version,
  ]);

  useEffect(() => {
    return () => {
      queryFetch?.cleanup();
    };
  }, [queryFetch]);

  const data = queryFetch ? use(queryFetch.promise) : null;
  return useMemo(() => ({ data }), [data]);
}

/**
 * Mutation hook for data modifications.
 *
 * After a successful mutation, invalidates matching query cache entries
 * (or all entries by default) unless `invalidatePattern: false` is set.
 */
export function useMutation<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  options?: UseMutationOptions<TOutput>,
) {
  const client = useClient();
  const cache = useQueryCache();
  const [data, setData] = useState<TOutput | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<Error | null>(null);
  const mountedRef = useRef(true);
  const mutationSeqRef = useRef(0);
  const optionsRef = useRef(options);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  useEffect(() => {
    optionsRef.current = options;
  });

  const reset = useCallback(() => {
    mutationSeqRef.current += 1;
    if (mountedRef.current) {
      setData(null);
      setError(null);
      setLoading(false);
    }
  }, []);

  const mutate = useCallback(
    async (input?: TInput): Promise<TOutput> => {
      const seq = ++mutationSeqRef.current;
      const opts = optionsRef.current;
      const callOptions = pickCallOptions(opts);

      if (mountedRef.current) {
        setLoading(true);
        setError(null);
      }
      try {
        const result = await client.call<TInput, TOutput>(method, path, input, callOptions);
        if (opts?.invalidatePattern !== false) {
          cache.invalidate(opts?.invalidatePattern);
        }
        if (mountedRef.current && seq === mutationSeqRef.current) {
          setData(result);
          setLoading(false);
          setError(null);
        }
        opts?.onSuccess?.(result);
        return result;
      } catch (err: unknown) {
        const normalized = toError(err);
        if (mountedRef.current && seq === mutationSeqRef.current) {
          setLoading(false);
          setError(normalized);
        }
        opts?.onError?.(normalized);
        throw err;
      }
    },
    [client, cache, method, path],
  );

  return useMemo(() => ({ mutate, data, loading, error, reset }), [mutate, data, loading, error, reset]);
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

export { type CacheEntry, type GetOrCreateOptions, QueryCache, type QueryCacheOptions, queryCache };
