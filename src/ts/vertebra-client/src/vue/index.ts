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
import {
  type CacheEntry,
  createQueryCache,
  type GetOrCreateOptions,
  QueryCache,
  type QueryCacheOptions,
  type QueryFilter,
} from "../internal/query_cache";
import { createMutationController, createQueryController } from "../internal/query_controller";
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
  const data = shallowRef<TOutput | null>(null);
  const loading = ref(false);
  const error = shallowRef<Error | null>(null);

  const controller = createQueryController<TInput, TOutput>({
    client,
    cache,
    method,
    path,
    options,
    getInput: () => toValue(input),
    isEnabled: () => Boolean(toValue(options.enabled ?? true)),
    sink: {
      onLoading: () => {
        loading.value = true;
        error.value = null;
      },
      onSuccess: (result) => {
        data.value = result;
        error.value = null;
        loading.value = false;
      },
      onError: (err) => {
        error.value = err;
        loading.value = false;
      },
      onIdle: () => {
        if (loading.value) {
          loading.value = false;
        }
      },
    },
  });

  const stopWatch = watch(
    () => [toValue(input), Boolean(toValue(options.enabled ?? true))] as const,
    ([currentInput, enabled]) => {
      controller.sync(currentInput, enabled);
    },
    { immediate: true, deep: true },
  );

  if (getCurrentScope()) {
    onScopeDispose(() => {
      stopWatch();
      controller.dispose();
    });
  }

  return { data, loading, error, refresh: controller.refresh };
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

  const controller = createMutationController<TInput, TOutput>({
    client,
    method,
    path,
    options,
    sink: {
      onLoading: () => {
        loading.value = true;
        error.value = null;
      },
      onSuccess: (result) => {
        data.value = result;
        loading.value = false;
        error.value = null;
      },
      onError: (err) => {
        loading.value = false;
        error.value = err;
      },
      onReset: () => {
        data.value = null;
        error.value = null;
        loading.value = false;
      },
    },
  });

  if (getCurrentScope()) {
    onScopeDispose(controller.dispose);
  }

  return { mutate: controller.mutate, data, loading, error, reset: controller.reset };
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
