import { getContext, onDestroy, setContext } from "svelte";
import { derived, type Readable, writable } from "svelte/store";
import type { ACPClient } from "../acp/client";
import type { ACPUpdateHandler } from "../acp/types";
import { HttpClient } from "../client/client";
import type { ClientCallOptions, ClientConfig } from "../client/types";
import { createQueryCache, type QueryCache, type QueryFilter } from "../internal/query_cache";
import { createMutationController, createQueryController } from "../internal/query_controller";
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
  /** Milliseconds before a settled entry is considered stale. Values `<= 0` stay epoch-stable until invalidated. */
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
  /** Optional query cache filter invalidated after a successful mutation. Defaults to `false` (no invalidation). */
  invalidatePattern?: QueryFilter | false;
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
    undefined as TValue,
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
  let activeCache: QueryCache;
  let ownedCache: QueryCache | null = null;
  if (cache) {
    activeCache = cache;
  } else {
    ownedCache = createQueryCache();
    activeCache = ownedCache;
  }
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

  const inputIsReadable = isReadable<TInput>(input);
  const enabledIsReadable = isReadable<boolean>(options.enabled);

  const isEnabled = (): boolean => {
    if (destroyed) return false;
    if (options.enabled === undefined) return true;
    if (enabledIsReadable) return latestEnabled;
    return typeof options.enabled === "function" ? options.enabled() : (options.enabled as boolean);
  };

  const resolveInput = (): TInput | undefined => {
    if (inputIsReadable) return latestInput;
    return typeof input === "function" ? (input as () => TInput)() : (input as TInput | undefined);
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

  if (inputIsReadable) {
    inputUnsubscribers.push(
      (input as Readable<TInput>).subscribe((value) => {
        latestInput = value;
        if (initialized) {
          syncFromCurrent();
        }
      }),
    );
  }

  if (enabledIsReadable) {
    inputUnsubscribers.push(
      (options.enabled as Readable<boolean>).subscribe((value) => {
        latestEnabled = value;
        if (initialized) {
          syncFromCurrent();
        }
      }),
    );
  }

  initialized = true;
  if (isEnabled()) {
    controller.sync(resolveInput(), true, hasStoreSubscribers);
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
  const invalidatePattern = options.invalidatePattern;
  const cache = invalidatePattern !== undefined && invalidatePattern !== false ? getQueryCache() : null;
  const state = writable<SvelteMutationState<TOutput>>({ data: null, loading: false, error: null });

  const controller = createMutationController<TInput, TOutput>({
    client,
    method,
    path,
    options: cache
      ? {
          ...options,
          onCommitSuccess: () => {
            if (invalidatePattern !== false) {
              cache.invalidate(invalidatePattern);
            }
          },
        }
      : options,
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

/** Return a helper to manually invalidate query cache entries from Svelte context. */
export function createInvalidateQueries(): (filter?: QueryFilter) => void {
  const cache = getQueryCache();
  return (filter?: QueryFilter) => {
    cache.invalidate(filter);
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

export * from "../internal/query_exports";
