import {
  getCurrentScope,
  inject,
  type MaybeRefOrGetter,
  onScopeDispose,
  provide,
  ref,
  shallowRef,
  toValue,
  watch,
} from "vue";
import type { ACPClient } from "../acp/client";
import type { ACPUpdateHandler } from "../acp/types";
import { HttpClient } from "../client/client";
import type { ClientCallOptions, ClientConfig } from "../client/types";
import { combineSignals } from "../internal/abort";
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

const VERTEBRA_SYMBOL = Symbol("vertebra");
const VERTEBRA_CACHE_SYMBOL = Symbol("vertebra-cache");

export interface VueQueryOptions extends ClientCallOptions {
  enabled?: MaybeRefOrGetter<boolean>;
  staleTime?: number;
}

export interface VueMutationOptions<TOutput = unknown> extends ClientCallOptions {
  onSuccess?: (data: TOutput) => void;
  onError?: (err: Error) => void;
}

export function provideClient(configOrClient: ClientConfig | HttpClient, cache?: QueryCache): HttpClient {
  const isExternalClient = configOrClient instanceof HttpClient;
  const client = isExternalClient ? configOrClient : new HttpClient(configOrClient);
  const ownedCache = cache ? null : createQueryCache();
  const activeCache = cache ?? ownedCache ?? createQueryCache();
  provide(VERTEBRA_SYMBOL, client);
  provide(VERTEBRA_CACHE_SYMBOL, activeCache);
  if (getCurrentScope()) {
    onScopeDispose(() => {
      ownedCache?.clear();
      if (!isExternalClient) {
        client.close();
      }
    });
  }
  return client;
}

export function useClient(): HttpClient {
  const client = inject<HttpClient>(VERTEBRA_SYMBOL);
  if (!client) {
    throw new Error("useClient must be used after provideClient");
  }
  return client;
}

export function useQueryCache(): QueryCache {
  const cache = inject<QueryCache>(VERTEBRA_CACHE_SYMBOL);
  if (!cache) {
    throw new Error("useQueryCache must be used after provideClient");
  }
  return cache;
}

/**
 * Vue 3.5 composable for data fetching backed by the scoped QueryCache.
 * Supports reactive input via Ref or Getter.
 */
export function useQuery<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  input?: MaybeRefOrGetter<TInput>,
  options: VueQueryOptions = {},
) {
  const client = useClient();
  const cache = useQueryCache();
  const staleTime = options.staleTime ?? 0;
  const data = shallowRef<TOutput | null>(null);
  const loading = ref(false);
  const error = shallowRef<Error | null>(null);

  let activeController: AbortController | null = null;
  let activeKey: string | null = null;
  let unsubscribeKey: (() => void) | null = null;
  let activeReadPromise: Promise<void> | null = null;
  let readSeq = 0;
  let disposed = false;

  const isEnabled = (): boolean => !disposed && Boolean(toValue(options.enabled ?? true));

  const buildKey = (currentInput: TInput | undefined): string =>
    QueryCache.requestKey(method, path, currentInput, {
      headers: options.headers,
      requireBearer: options.requireBearer,
    });

  const detachKeyListener = (): void => {
    unsubscribeKey?.();
    unsubscribeKey = null;
    activeKey = null;
  };

  const abortActive = (): void => {
    activeController?.abort();
    activeController = null;
  };

  const runRead = (currentInput: TInput | undefined, key: string): Promise<void> => {
    if (!isEnabled()) return Promise.resolve();
    const cached = cache.get(key, staleTime);
    if (cached !== undefined) {
      readSeq += 1;
      abortActive();
      data.value = cached.data as TOutput;
      error.value = null;
      loading.value = false;
      return Promise.resolve();
    }

    abortActive();
    const seq = ++readSeq;
    const controller = new AbortController();
    activeController = controller;
    const { signal: consumerSignal, cleanup } = combineSignals(controller.signal, options.signal);
    loading.value = true;
    error.value = null;

    const readPromise = cache
      .getOrCreate<TOutput>(
        key,
        staleTime,
        (fetchSignal) =>
          client.call<TInput, TOutput>(method, path, currentInput, pickCallOptions(options, fetchSignal)),
        { signal: consumerSignal },
      )
      .then((result) => {
        if (disposed || seq !== readSeq || controller.signal.aborted) return;
        data.value = result;
        error.value = null;
        loading.value = false;
      })
      .catch((err: unknown) => {
        if (disposed || seq !== readSeq || controller.signal.aborted) return;
        error.value = toError(err);
        loading.value = false;
      })
      .finally(() => {
        cleanup?.();
        if (activeController === controller) {
          activeController = null;
        }
        if (activeReadPromise === readPromise) {
          activeReadPromise = null;
        }
        if (seq === readSeq && loading.value) {
          loading.value = false;
        }
      });

    activeReadPromise = readPromise;
    return readPromise;
  };

  const attachKeyListener = (key: string): void => {
    if (disposed || (activeKey === key && unsubscribeKey !== null)) return;
    detachKeyListener();
    activeKey = key;
    unsubscribeKey = cache.onKeyChange(key, () => {
      if (!isEnabled() || activeKey !== key) return;
      void runRead(toValue(input), key);
    });
  };

  const bindKey = (currentInput: TInput | undefined): void => {
    if (!isEnabled()) {
      detachKeyListener();
      abortActive();
      loading.value = false;
      return;
    }
    const key = buildKey(currentInput);
    const keyChanged = activeKey !== key || unsubscribeKey === null;
    attachKeyListener(key);
    if (!keyChanged && activeController !== null) {
      return;
    }
    void runRead(currentInput, key);
  };

  const stopWatch = watch(
    () => [toValue(input), Boolean(toValue(options.enabled ?? true))] as const,
    ([currentInput, enabled]) => {
      if (!enabled) {
        detachKeyListener();
        abortActive();
        loading.value = false;
        return;
      }
      bindKey(currentInput);
    },
    { immediate: true, deep: true },
  );

  const refresh = async (): Promise<void> => {
    if (!isEnabled()) return;
    const currentInput = toValue(input);
    const key = buildKey(currentInput);
    if (activeKey !== key || unsubscribeKey === null) {
      attachKeyListener(key);
    }
    cache.invalidateKey(key);
    if (activeReadPromise) {
      await activeReadPromise;
    } else {
      await runRead(currentInput, key);
    }
  };

  if (getCurrentScope()) {
    onScopeDispose(() => {
      disposed = true;
      stopWatch();
      detachKeyListener();
      abortActive();
      loading.value = false;
    });
  }

  return { data, loading, error, refresh };
}

/**
 * Vue 3.5 mutation composable.
 */
export function useMutation<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  options: VueMutationOptions<TOutput> = {},
) {
  const client = useClient();
  const data = shallowRef<TOutput | null>(null);
  const loading = ref(false);
  const error = shallowRef<Error | null>(null);
  let mutationSeq = 0;
  let disposed = false;

  if (getCurrentScope()) {
    onScopeDispose(() => {
      disposed = true;
    });
  }

  const reset = () => {
    mutationSeq += 1;
    data.value = null;
    error.value = null;
    loading.value = false;
  };

  const callOptions = pickCallOptions(options);

  const mutate = async (input?: TInput): Promise<TOutput> => {
    const seq = ++mutationSeq;
    if (!disposed) {
      loading.value = true;
      error.value = null;
    }
    try {
      const result = await client.call<TInput, TOutput>(method, path, input, callOptions);
      if (!disposed && seq === mutationSeq) {
        data.value = result;
        loading.value = false;
        error.value = null;
      }
      options.onSuccess?.(result);
      return result;
    } catch (err: unknown) {
      const normalized = toError(err);
      if (!disposed && seq === mutationSeq) {
        loading.value = false;
        error.value = normalized;
      }
      options.onError?.(normalized);
      throw err;
    }
  };

  return { mutate, data, loading, error, reset };
}

function registerScopeDispose(dispose: RealtimeDisposer): RealtimeDisposer {
  if (getCurrentScope()) {
    onScopeDispose(dispose);
  }
  return dispose;
}

export function useSubscription<T = unknown>(
  client: WebSocketClient,
  topic: string,
  handler: (data: T, frame: PubSubWireFrame<T>) => void,
  signal?: AbortSignal,
): RealtimeDisposer {
  return registerScopeDispose(bindSubscription<T>(client, topic, () => handler, signal));
}

export function useSse<T = unknown>(
  client: SseClient,
  event: string,
  handler: SseEventHandler<T>,
  signal?: AbortSignal,
): RealtimeDisposer {
  return registerScopeDispose(bindSse<T>(client, event, () => handler, signal));
}

export function useLiveState<S extends Record<string, unknown>>(
  client: LiveStateClient<S>,
  handler: (state: Readonly<S>) => void,
  signal?: AbortSignal,
): RealtimeDisposer {
  return registerScopeDispose(bindLiveState<S>(client, () => handler, signal));
}

export function useACP(client: ACPClient, handler: ACPUpdateHandler, signal?: AbortSignal): RealtimeDisposer {
  return registerScopeDispose(bindACP(client, () => handler, signal));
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
