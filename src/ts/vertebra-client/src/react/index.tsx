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
import { abortError, forwardAbort } from "../internal/abort";
import { pickCallOptions } from "../internal/call_options";
import { createQueryCache, QueryCache, type QueryFilter } from "../internal/query_cache";
import { createMutationController, type MutationController } from "../internal/query_controller";
import { bindACP, bindLiveState, bindSse, bindSubscription, type RealtimeDisposer } from "../internal/realtime_binding";
import type { LiveStateClient } from "../live/index";
import type { SseClient, SseEventHandler } from "../sse";
import type { PubSubWireFrame, WebSocketClient } from "../websocket";

const noopUnsubscribe = (): void => undefined;

interface QueryConsumer {
  promise: Promise<unknown>;
  subscribe(): () => void;
}

// React discards memoized values when the initial render suspends. Reuse
// one cache subscription per signal for all retries of the same request.
const queryConsumers = new WeakMap<Promise<unknown>, Map<AbortSignal | undefined, QueryConsumer>>();

function suspenseConsumer(
  cache: QueryCache,
  key: string,
  staleTime: number,
  signal: AbortSignal | undefined,
  load: (signal: AbortSignal) => Promise<unknown>,
): QueryConsumer {
  if (signal?.aborted) throw signal.reason ?? abortError();
  const cached = cache.get(key, staleTime);
  if (cached?.settledPromise) {
    return { promise: cached.settledPromise, subscribe: () => noopUnsubscribe };
  }
  const pending = cache.pendingPromise(key);
  const existing = pending && queryConsumers.get(pending)?.get(signal);
  if (existing) return existing;

  const controller = new AbortController();
  const promise = load(controller.signal);
  const request = cache.pendingPromise(key);
  if (!request) return { promise, subscribe: () => noopUnsubscribe };
  const consumers = queryConsumers.get(request) ?? new Map<AbortSignal | undefined, QueryConsumer>();
  queryConsumers.set(request, consumers);
  let subscribers = 0;
  let released = false;
  let detach: (() => void) | undefined;
  const attach = () => {
    if (signal && !released && !detach) detach = forwardAbort(signal, controller);
  };
  const release = () => {
    released = true;
    detach?.();
    consumers.delete(signal);
  };
  const consumer = {
    promise,
    subscribe() {
      subscribers += 1;
      attach();
      return () => {
        if (--subscribers === 0 && !released) {
          release();
          controller.abort();
        }
      };
    },
  };
  consumers.set(signal, consumer);
  // Suspense can prevent effects from ever committing. Register outside
  // render and detach even if the component never mounts. Without a caller
  // signal, an abandoned render stays pending until settlement, timeout,
  // eviction, or invalidation because a grace timer could cancel slow renders.
  if (signal) queueMicrotask(attach);
  void promise.then(release, release);
  return consumer;
}

export const ClientContext = createContext<HttpClient | null>(null);
export const QueryCacheContext = createContext<QueryCache | null>(null);

export interface ClientProviderProps {
  config: ClientConfig | HttpClient;
  cache?: QueryCache;
  children: React.ReactNode;
}

export interface UseQueryOptions extends ClientCallOptions {
  enabled?: boolean;
  /** Milliseconds before a settled entry is considered stale. Values `<= 0` stay epoch-stable until invalidated. */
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
  const configKeyRef = useRef<{ config: ClientConfig | undefined; key: string }>({ config: undefined, key: "" });
  if (configObj !== configKeyRef.current.config) {
    configKeyRef.current = {
      config: configObj,
      key: configObj ? QueryCache.stableKey("CLIENT", "", configObj) : "",
    };
  }
  const configKey = configKeyRef.current.key;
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
  const { activeCache, ownedCache } = useMemo(() => {
    if (cache) {
      return { activeCache: cache, ownedCache: null as QueryCache | null };
    }
    const created = createQueryCache();
    return { activeCache: created, ownedCache: created as QueryCache | null };
  }, [cache, client]);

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
 *
 * When React discards a suspended render before effects commit, a request
 * without `options.signal` is not aborted and remains pending in the
 * `QueryCache` until it settles, times out, is evicted, or is invalidated.
 * Pass `options.signal` or configure `options.timeout` (or the `HttpClient`
 * timeout) on Suspense routes to bound abandoned requests.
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

  const key = enabled
    ? QueryCache.requestKey(
        method,
        path,
        input,
        headers !== undefined || requireBearer ? { headers, requireBearer } : undefined,
      )
    : "";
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

  const consumer = useMemo(() => {
    if (!enabled) return null;
    const callOptions = pickCallOptions({ headers, timeout, retry, retryUnauthorized, requireBearer });
    return suspenseConsumer(cache, key, staleTime, signal, (consumerSignal) =>
      cache.getOrCreate<TOutput>(
        key,
        staleTime,
        (fetchSignal) => client.call<TInput, TOutput>(method, path, input, { ...callOptions, signal: fetchSignal }),
        { signal: consumerSignal, retainError: true },
      ),
    );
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
    key,
    version,
  ]);

  useEffect(() => consumer?.subscribe(), [consumer]);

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

  const data = consumer ? use(consumer.promise as Promise<TOutput>) : null;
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

  const controller = useMemo(() => {
    const isActive = (): boolean => mountedRef.current && activeControllerRef.current === created;
    const created: MutationController<TInput, TOutput> = createMutationController<TInput, TOutput>({
      client,
      method,
      path,
      options: {},
      getOptions: () => {
        const opts = optionsRef.current;
        return {
          ...pickCallOptions(opts),
          onCommitSuccess: () => {
            if (opts?.invalidatePattern !== false) {
              cache.invalidate(opts?.invalidatePattern);
            }
          },
          onSuccess: (result) => {
            opts?.onSuccess?.(result);
          },
          onError: (err) => {
            opts?.onError?.(err);
          },
        };
      },
      sink: {
        onLoading: () => {
          if (!isActive()) return;
          setLoading(true);
          setError(null);
        },
        onSuccess: (result) => {
          if (!isActive()) return;
          setData(result);
          setLoading(false);
          setError(null);
        },
        onError: (err) => {
          if (!isActive()) return;
          setLoading(false);
          setError(err);
        },
        onReset: () => {
          if (!isActive()) return;
          setData(null);
          setError(null);
          setLoading(false);
        },
      },
    });
    return created;
  }, [client, cache, method, path]);
  const activeControllerRef = useRef(controller);

  useEffect(() => {
    activeControllerRef.current = controller;
  }, [controller]);

  return useMemo(
    () => ({ mutate: controller.mutate, data, loading, error, reset: controller.reset }),
    [controller, data, loading, error],
  );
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

function useLatestHandler<T>(handler: T) {
  const handlerRef = useRef(handler);
  useEffect(() => {
    handlerRef.current = handler;
  });
  return handlerRef;
}

function useRealtimeBinding<THandler>(
  client: unknown,
  key: string | undefined,
  handler: THandler,
  signal: AbortSignal | undefined,
  bind: (getHandler: () => THandler) => RealtimeDisposer,
): RealtimeDisposer {
  const handlerRef = useLatestHandler(handler);
  const disposeRef = useRef<RealtimeDisposer | null>(null);

  useEffect(() => {
    const dispose = bind(() => handlerRef.current);
    disposeRef.current = dispose;
    return () => {
      dispose();
      if (disposeRef.current === dispose) {
        disposeRef.current = null;
      }
    };
  }, [client, key, signal]);

  return useCallback(() => {
    disposeRef.current?.();
  }, []);
}

export function useSubscription<T = unknown>(
  client: WebSocketClient,
  topic: string,
  handler: (data: T, frame: PubSubWireFrame<T>) => void,
  signal?: AbortSignal,
): RealtimeDisposer {
  return useRealtimeBinding(client, topic, handler, signal, (getHandler) =>
    bindSubscription<T>(client, topic, getHandler, signal),
  );
}

export function useSse<T = unknown>(
  client: SseClient,
  event: string,
  handler: SseEventHandler<T>,
  signal?: AbortSignal,
): RealtimeDisposer {
  return useRealtimeBinding(client, event, handler, signal, (getHandler) =>
    bindSse<T>(client, event, getHandler, signal),
  );
}

export function useLiveState<S extends Record<string, unknown>>(
  client: LiveStateClient<S>,
  handler: (state: Readonly<S>) => void,
  signal?: AbortSignal,
): RealtimeDisposer {
  return useRealtimeBinding(client, undefined, handler, signal, (getHandler) =>
    bindLiveState<S>(client, getHandler, signal),
  );
}

export function useACP(client: ACPClient, handler: ACPUpdateHandler, signal?: AbortSignal): RealtimeDisposer {
  return useRealtimeBinding(client, undefined, handler, signal, (getHandler) => bindACP(client, getHandler, signal));
}

export * from "../internal/query_exports";
