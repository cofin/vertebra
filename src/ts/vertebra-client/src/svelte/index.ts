import { getContext, onDestroy, setContext } from "svelte";
import { derived, get, type Readable, writable } from "svelte/store";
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

const VERTEBRA_KEY = Symbol("vertebra");
const VERTEBRA_CACHE_KEY = Symbol("vertebra-cache");

export interface SvelteQueryState<TOutput> {
  data: TOutput | null;
  loading: boolean;
  error: Error | null;
}

export interface SvelteQueryOptions extends ClientCallOptions {
  enabled?: boolean | (() => boolean) | Readable<boolean>;
  staleTime?: number;
}

export interface SvelteQueryResult<TOutput> extends Readable<SvelteQueryState<TOutput>> {
  data: Readable<TOutput | null>;
  loading: Readable<boolean>;
  error: Readable<Error | null>;
  refresh: () => Promise<void>;
  destroy: () => void;
}

export interface SvelteMutationState<TOutput = unknown> {
  data: TOutput | null;
  loading: boolean;
  error: Error | null;
}

export interface SvelteMutationOptions<TOutput = unknown> extends ClientCallOptions {
  onSuccess?: (data: TOutput) => void;
  onError?: (err: Error) => void;
}

export interface SvelteMutationResult<TInput, TOutput> extends Readable<SvelteMutationState<TOutput>> {
  data: Readable<TOutput | null>;
  loading: Readable<boolean>;
  error: Readable<Error | null>;
  mutate: (input?: TInput) => Promise<TOutput>;
  reset: () => void;
}

function isReadable<T>(value: unknown): value is Readable<T> {
  return (
    typeof value === "object" &&
    value !== null &&
    "subscribe" in value &&
    typeof (value as Readable<T>).subscribe === "function"
  );
}

function selectField<TState, TValue>(source: Readable<TState>, selector: (state: TState) => TValue): Readable<TValue> {
  let activeSubscribers = 0;
  let hasValue = false;
  let current: TValue;
  const store = derived(
    source,
    (state, set) => {
      const next = selector(state);
      if (!hasValue || !Object.is(current, next)) {
        hasValue = true;
        current = next;
        set(next);
      }
    },
    selector(get(source)),
  );
  return {
    subscribe(run, invalidate) {
      activeSubscribers += 1;
      let active = true;
      let unsub: () => void;
      try {
        unsub = store.subscribe(run, invalidate);
      } catch (err) {
        activeSubscribers -= 1;
        throw err;
      }
      return () => {
        if (!active) return;
        active = false;
        unsub();
        activeSubscribers -= 1;
        if (activeSubscribers === 0) {
          hasValue = false;
          current = undefined as TValue;
        }
      };
    },
  };
}

function registerDestroy(fn: () => void): void {
  try {
    onDestroy(fn);
  } catch {
    // Outside component initialization, callers invoke destroy/dispose manually.
  }
}

export function setClient(configOrClient: ClientConfig | HttpClient, cache?: QueryCache): HttpClient {
  const isExternalClient = configOrClient instanceof HttpClient;
  const client = isExternalClient ? configOrClient : new HttpClient(configOrClient);
  const ownedCache = cache ? null : createQueryCache();
  const activeCache = cache ?? ownedCache ?? createQueryCache();
  setContext(VERTEBRA_KEY, client);
  setContext(VERTEBRA_CACHE_KEY, activeCache);
  registerDestroy(() => {
    ownedCache?.clear();
    if (!isExternalClient) {
      client.close();
    }
  });
  return client;
}

export function getClient(): HttpClient {
  const client = getContext<HttpClient>(VERTEBRA_KEY);
  if (!client) {
    throw new Error("getClient must be used after setClient");
  }
  return client;
}

export function getQueryCache(): QueryCache {
  const cache = getContext<QueryCache>(VERTEBRA_CACHE_KEY);
  if (!cache) {
    throw new Error("getQueryCache must be used after setClient");
  }
  return cache;
}

/**
 * Svelte store-based query backed by the scoped QueryCache.
 */
export function createQuery<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  input?: TInput | (() => TInput) | Readable<TInput>,
  options: SvelteQueryOptions = {},
): SvelteQueryResult<TOutput> {
  const client = getClient();
  const cache = getQueryCache();

  let latestInput: TInput | undefined;
  let latestEnabled = true;
  let initialized = false;
  let destroyed = false;
  let hasStoreSubscribers = false;
  const inputUnsubscribers: Array<() => void> = [];

  const isEnabled = (): boolean => {
    if (destroyed) return false;
    if (options.enabled === undefined) return true;
    if (isReadable<boolean>(options.enabled)) return latestEnabled;
    return typeof options.enabled === "function" ? options.enabled() : options.enabled;
  };

  const resolveInput = (): TInput | undefined => {
    if (isReadable<TInput>(input)) return latestInput;
    return typeof input === "function" ? (input as () => TInput)() : input;
  };

  const state = writable<SvelteQueryState<TOutput>>({ data: null, loading: false, error: null }, () => {
    hasStoreSubscribers = true;
    if (initialized) {
      controller.resumeListening();
    }
    return () => {
      hasStoreSubscribers = false;
      controller.pauseListening();
    };
  });

  const controller = createQueryController<TInput, TOutput>({
    client,
    cache,
    method,
    path,
    options,
    getInput: resolveInput,
    isEnabled,
    sink: {
      onLoading: () => state.update((prev) => ({ ...prev, loading: true, error: null })),
      onSuccess: (result) => state.set({ data: result, loading: false, error: null }),
      onError: (err) => state.update((prev) => ({ ...prev, loading: false, error: err })),
      onIdle: () => state.update((prev) => (prev.loading ? { ...prev, loading: false } : prev)),
    },
  });

  const syncFromCurrent = (): void => {
    controller.sync(resolveInput(), isEnabled(), hasStoreSubscribers);
  };

  if (isReadable<TInput>(input)) {
    inputUnsubscribers.push(
      input.subscribe((value) => {
        latestInput = value;
        if (initialized) {
          syncFromCurrent();
        }
      }),
    );
  }

  if (isReadable<boolean>(options.enabled)) {
    inputUnsubscribers.push(
      options.enabled.subscribe((value) => {
        latestEnabled = value;
        if (initialized) {
          syncFromCurrent();
        }
      }),
    );
  }

  initialized = true;
  if (isEnabled()) {
    controller.sync(resolveInput(), true, true);
  }

  const destroy = (): void => {
    if (destroyed) return;
    destroyed = true;
    for (const unsub of inputUnsubscribers) {
      unsub();
    }
    inputUnsubscribers.length = 0;
    controller.dispose();
  };

  registerDestroy(destroy);

  return {
    subscribe: state.subscribe,
    data: selectField(state, (current) => current.data),
    loading: selectField(state, (current) => current.loading),
    error: selectField(state, (current) => current.error),
    refresh: controller.refresh,
    destroy,
  };
}

/**
 * Svelte store-based mutation.
 */
export function createMutation<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  options: SvelteMutationOptions<TOutput> = {},
): SvelteMutationResult<TInput, TOutput> {
  const client = getClient();
  const state = writable<SvelteMutationState<TOutput>>({ data: null, loading: false, error: null });

  const controller = createMutationController<TInput, TOutput>({
    client,
    method,
    path,
    options,
    sink: {
      onLoading: () => state.update((prev) => ({ ...prev, loading: true, error: null })),
      onSuccess: (result) => state.set({ data: result, loading: false, error: null }),
      onError: (err) => state.update((prev) => ({ ...prev, loading: false, error: err })),
      onReset: () => state.set({ data: null, loading: false, error: null }),
    },
  });

  registerDestroy(controller.dispose);

  return {
    subscribe: state.subscribe,
    data: selectField(state, (current) => current.data),
    loading: selectField(state, (current) => current.loading),
    error: selectField(state, (current) => current.error),
    mutate: controller.mutate,
    reset: controller.reset,
  };
}

function registerRealtimeDestroy(dispose: RealtimeDisposer): RealtimeDisposer {
  registerDestroy(dispose);
  return dispose;
}

export function createSubscription<T = unknown>(
  client: WebSocketClient,
  topic: string,
  handler: (data: T, frame: PubSubWireFrame<T>) => void,
  signal?: AbortSignal,
): RealtimeDisposer {
  return registerRealtimeDestroy(bindSubscription<T>(client, topic, () => handler, signal));
}

export function createSse<T = unknown>(
  client: SseClient,
  event: string,
  handler: SseEventHandler<T>,
  signal?: AbortSignal,
): RealtimeDisposer {
  return registerRealtimeDestroy(bindSse<T>(client, event, () => handler, signal));
}

export function createLiveState<S extends Record<string, unknown>>(
  client: LiveStateClient<S>,
  handler: (state: Readonly<S>) => void,
  signal?: AbortSignal,
): RealtimeDisposer {
  return registerRealtimeDestroy(bindLiveState<S>(client, () => handler, signal));
}

export function createACP(client: ACPClient, handler: ACPUpdateHandler, signal?: AbortSignal): RealtimeDisposer {
  return registerRealtimeDestroy(bindACP(client, () => handler, signal));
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
