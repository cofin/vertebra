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
import type { ACPClient } from "../acp/client";
import type { ACPUpdateHandler } from "../acp/types";
import { HttpClient } from "../client/client";
import type { ClientCallOptions, ClientConfig } from "../client/types";
import { toError } from "../internal/async_runner";
import { pickCallOptions } from "../internal/call_options";
import {
  type CacheEntry,
  createQueryCache,
  type GetOrCreateOptions,
  QueryCache,
  type QueryCacheOptions,
  type QueryFilter,
} from "../internal/query_cache";
import { dehydrate, hydrate } from "../internal/query_transfer";
import { bindACP, bindLiveState, bindSse, bindSubscription, type RealtimeDisposer } from "../internal/realtime_binding";
import type { LiveStateClient } from "../live/index";
import type { SseClient, SseEventHandler } from "../sse";
import type { PubSubWireFrame, WebSocketClient } from "../websocket";

const noopUnsubscribe = (): void => undefined;

interface QueryFetchState {
  subscribers: number;
  settled: boolean;
}

const inFlightQueryStates = new WeakMap<Promise<unknown>, QueryFetchState>();

export const ClientContext = createContext<HttpClient | null>(null);
export const QueryCacheContext = createContext<QueryCache | null>(null);

export interface ClientProviderProps {
  config: ClientConfig | HttpClient;
  cache?: QueryCache;
  children: React.ReactNode;
}

export interface UseQueryOptions extends ClientCallOptions {
  enabled?: boolean;
  staleTime?: number;
}

export interface UseMutationOptions<TOutput = unknown> extends ClientCallOptions {
  invalidatePattern?: QueryFilter | false;
  onSuccess?: (data: TOutput) => void;
  onError?: (err: Error) => void;
}

export function ClientProvider({ config, cache, children }: ClientProviderProps) {
  const isExternalClient = config instanceof HttpClient;
  const configObj = isExternalClient ? undefined : config;
  const configKey = configObj ? QueryCache.stableKey("CLIENT", "", configObj) : "";
  const client = useMemo(
    () => (isExternalClient ? config : new HttpClient(config)),
    [
      isExternalClient,
      isExternalClient ? config : null,
      configKey,
      configObj?.getAccessToken,
      configObj?.onUnauthorized,
      typeof configObj?.csrf === "object" ? configObj.csrf.fetch : undefined,
      configObj?.wsOptions?.getAuthTicket,
      configObj?.wsOptions?.getAccessToken,
      configObj?.wsOptions?.connectSocket,
      configObj?.wsOptions?.onConnectionChange,
      configObj?.wsOptions?.onError,
      configObj?.wsOptions?.onClose,
      configObj?.wsOptions?.onReconnectExhausted,
      configObj?.wsOptions?.onBinaryMessage,
      configObj?.wsOptions?.binaryHeartbeat,
    ],
  );
  const ownedCache = useMemo(() => (cache ? null : createQueryCache()), [cache, client]);
  const activeCache = cache ?? ownedCache ?? createQueryCache();

  useEffect(() => {
    return () => {
      ownedCache?.clear();
      if (!isExternalClient) {
        client.close?.();
      }
    };
  }, [client, isExternalClient, ownedCache]);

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
  const cache = useContext(QueryCacheContext);
  if (!cache) {
    throw new Error("ClientProvider required");
  }
  return cache;
}

/**
 * React 19 compatible query hook with scoped cache support.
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

  const key = enabled ? QueryCache.requestKey(method, path, input, { headers, requireBearer }) : "";
  const subscribe = useCallback(
    (onStoreChange: () => void) => (enabled ? cache.onKeyChange(key, onStoreChange) : noopUnsubscribe),
    [cache, enabled, key],
  );
  const getSnapshot = useCallback(() => (enabled ? cache.versionOf(key) : 0), [cache, enabled, key]);
  const version = useSyncExternalStore(subscribe, getSnapshot, getSnapshot);

  const inputRef = useRef(input);
  const callMetaRef = useRef({ headers, timeout, retry, retryUnauthorized, requireBearer, signal });

  useEffect(() => {
    inputRef.current = input;
    callMetaRef.current = { headers, timeout, retry, retryUnauthorized, requireBearer, signal };
  });

  const signalAborted = Boolean(signal?.aborted);

  const queryPromise = useMemo(() => {
    if (!enabled) return null;
    const callOptions = pickCallOptions({ headers, timeout, retry, retryUnauthorized, requireBearer });
    let createdState: QueryFetchState | undefined;
    const promise = cache.getOrCreate<TOutput>(
      key,
      staleTime,
      (fetchSignal) => {
        const state: QueryFetchState = { subscribers: 0, settled: false };
        createdState = state;
        return client
          .call<TInput, TOutput>(method, path, input, {
            ...callOptions,
            signal: fetchSignal,
          })
          .finally(() => {
            state.settled = true;
          });
      },
      signalAborted ? { signal, retainError: true } : { retainError: true },
    );
    if (createdState) {
      inFlightQueryStates.set(promise, createdState);
    }
    return promise;
  }, [
    client,
    cache,
    method,
    path,
    enabled,
    staleTime,
    timeout,
    signalAborted,
    retry,
    retryUnauthorized,
    requireBearer,
    headersKey,
    key,
    version,
  ]);

  useEffect(() => {
    if (!enabled || !queryPromise || !key) return;
    const state = inFlightQueryStates.get(queryPromise);
    if (!state || state.settled) return;

    state.subscribers += 1;
    let released = false;
    let removeExternalAbort: (() => void) | undefined;

    const release = () => {
      if (released) return;
      released = true;
      removeExternalAbort?.();
      state.subscribers -= 1;
      if (state.subscribers === 0 && !state.settled) {
        cache.invalidateKey(key);
      }
    };

    if (signal) {
      if (signal.aborted) {
        release();
        return;
      }
      signal.addEventListener("abort", release, { once: true });
      removeExternalAbort = () => signal.removeEventListener("abort", release);
      void queryPromise.then(removeExternalAbort, removeExternalAbort);
    }

    return release;
  }, [cache, enabled, key, queryPromise, signal]);

  const refresh = useCallback(async (): Promise<void> => {
    if (!enabled || !key) return;
    cache.invalidateKey(key);
    const meta = callMetaRef.current;
    const callOptions = pickCallOptions({
      headers: meta.headers,
      timeout: meta.timeout,
      retry: meta.retry,
      retryUnauthorized: meta.retryUnauthorized,
      requireBearer: meta.requireBearer,
    });
    await cache.getOrCreate<TOutput>(
      key,
      staleTime,
      (fetchSignal) =>
        client.call<TInput, TOutput>(method, path, inputRef.current, {
          ...callOptions,
          signal: fetchSignal,
        }),
      { signal: meta.signal, retainError: true },
    );
  }, [cache, client, enabled, key, method, path, staleTime]);

  const data = queryPromise ? use(queryPromise) : null;
  return useMemo(() => ({ data, refresh }), [data, refresh]);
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
 */
export function useInvalidateQueries() {
  const cache = useQueryCache();
  return useCallback(
    (filter?: QueryFilter) => {
      cache.invalidate(filter);
    },
    [cache],
  );
}

export function useSubscription<T = unknown>(
  client: WebSocketClient,
  topic: string,
  handler: (data: T, frame: PubSubWireFrame<T>) => void,
  signal?: AbortSignal,
): RealtimeDisposer {
  const handlerRef = useRef(handler);
  handlerRef.current = handler;
  const disposeRef = useRef<RealtimeDisposer | null>(null);

  useEffect(() => {
    const dispose = bindSubscription<T>(client, topic, () => handlerRef.current, signal);
    disposeRef.current = dispose;
    return () => {
      dispose();
      if (disposeRef.current === dispose) {
        disposeRef.current = null;
      }
    };
  }, [client, topic, signal]);

  return useCallback(() => {
    disposeRef.current?.();
  }, []);
}

export function useSse<T = unknown>(
  client: SseClient,
  event: string,
  handler: SseEventHandler<T>,
  signal?: AbortSignal,
): RealtimeDisposer {
  const handlerRef = useRef(handler);
  handlerRef.current = handler;
  const disposeRef = useRef<RealtimeDisposer | null>(null);

  useEffect(() => {
    const dispose = bindSse<T>(client, event, () => handlerRef.current, signal);
    disposeRef.current = dispose;
    return () => {
      dispose();
      if (disposeRef.current === dispose) {
        disposeRef.current = null;
      }
    };
  }, [client, event, signal]);

  return useCallback(() => {
    disposeRef.current?.();
  }, []);
}

export function useLiveState<S extends Record<string, unknown>>(
  client: LiveStateClient<S>,
  handler: (state: Readonly<S>) => void,
  signal?: AbortSignal,
): RealtimeDisposer {
  const handlerRef = useRef(handler);
  handlerRef.current = handler;
  const disposeRef = useRef<RealtimeDisposer | null>(null);

  useEffect(() => {
    const dispose = bindLiveState<S>(client, () => handlerRef.current, signal);
    disposeRef.current = dispose;
    return () => {
      dispose();
      if (disposeRef.current === dispose) {
        disposeRef.current = null;
      }
    };
  }, [client, signal]);

  return useCallback(() => {
    disposeRef.current?.();
  }, []);
}

export function useACP(client: ACPClient, handler: ACPUpdateHandler, signal?: AbortSignal): RealtimeDisposer {
  const handlerRef = useRef(handler);
  handlerRef.current = handler;
  const disposeRef = useRef<RealtimeDisposer | null>(null);

  useEffect(() => {
    const dispose = bindACP(client, () => handlerRef.current, signal);
    disposeRef.current = dispose;
    return () => {
      dispose();
      if (disposeRef.current === dispose) {
        disposeRef.current = null;
      }
    };
  }, [client, signal]);

  return useCallback(() => {
    disposeRef.current?.();
  }, []);
}

export {
  type CacheEntry,
  createQueryCache,
  dehydrate,
  type GetOrCreateOptions,
  hydrate,
  QueryCache,
  type QueryCacheOptions,
  type QueryFilter,
};
