import { getContext, onDestroy, setContext } from "svelte";
import { derived, get, type Readable, writable } from "svelte/store";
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
  const staleTime = options.staleTime ?? 0;

  let latestInput: TInput | undefined;
  let latestEnabled = true;
  let initialized = false;
  let destroyed = false;
  let activeController: AbortController | null = null;
  let activeKey: string | null = null;
  let lastObservedVersion = -1;
  let unsubscribeKey: (() => void) | null = null;
  let activeReadPromise: Promise<void> | null = null;
  let readSeq = 0;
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

  const buildKey = (currentInput: TInput | undefined): string =>
    QueryCache.requestKey(method, path, currentInput, {
      headers: options.headers,
      requireBearer: options.requireBearer,
    });

  const detachKeyListener = (): void => {
    unsubscribeKey?.();
    unsubscribeKey = null;
  };

  const abortActive = (): void => {
    activeController?.abort();
    activeController = null;
  };

  const state = writable<SvelteQueryState<TOutput>>(
    {
      data: null,
      loading: false,
      error: null,
    },
    () => {
      hasStoreSubscribers = true;
      if (initialized && !destroyed && isEnabled()) {
        const currentInput = resolveInput();
        const key = buildKey(currentInput);
        attachKeyListener(key);
        const currentVersion = cache.versionOf(key);
        if (currentVersion !== lastObservedVersion) {
          lastObservedVersion = currentVersion;
          void runRead(currentInput, key);
        }
      }
      return () => {
        hasStoreSubscribers = false;
        if (!destroyed) {
          detachKeyListener();
        }
      };
    },
  );

  const attachKeyListener = (key: string): void => {
    if (destroyed) return;
    if (activeKey === key && unsubscribeKey !== null) return;
    detachKeyListener();
    activeKey = key;
    lastObservedVersion = cache.versionOf(key);
    unsubscribeKey = cache.onKeyChange(key, () => {
      if (destroyed || !isEnabled() || activeKey !== key) return;
      lastObservedVersion = cache.versionOf(key);
      void runRead(resolveInput(), key);
    });
  };

  const runRead = (currentInput: TInput | undefined, key: string): Promise<void> => {
    if (!isEnabled()) return Promise.resolve();
    const cached = cache.get(key, staleTime);
    if (cached !== undefined) {
      readSeq += 1;
      abortActive();
      lastObservedVersion = cache.versionOf(key);
      state.set({ data: cached.data as TOutput, loading: false, error: null });
      return Promise.resolve();
    }

    abortActive();
    const seq = ++readSeq;
    const controller = new AbortController();
    activeController = controller;
    const { signal: consumerSignal, cleanup } = combineSignals(controller.signal, options.signal);
    state.update((prev) => ({ ...prev, loading: true, error: null }));

    const readPromise = cache
      .getOrCreate<TOutput>(
        key,
        staleTime,
        (fetchSignal) =>
          client.call<TInput, TOutput>(method, path, currentInput, pickCallOptions(options, fetchSignal)),
        { signal: consumerSignal },
      )
      .then((result) => {
        if (destroyed || seq !== readSeq || controller.signal.aborted) return;
        lastObservedVersion = cache.versionOf(key);
        state.set({ data: result, loading: false, error: null });
      })
      .catch((err: unknown) => {
        if (destroyed || seq !== readSeq || controller.signal.aborted) return;
        state.update((prev) => ({ ...prev, loading: false, error: toError(err) }));
      })
      .finally(() => {
        cleanup?.();
        if (activeController === controller) {
          activeController = null;
        }
        if (activeReadPromise === readPromise) {
          activeReadPromise = null;
        }
        if (seq === readSeq && (destroyed || controller.signal.aborted)) {
          state.update((prev) => (prev.loading ? { ...prev, loading: false } : prev));
        }
      });

    activeReadPromise = readPromise;
    return readPromise;
  };

  const syncFromCurrent = (): void => {
    if (!isEnabled()) {
      detachKeyListener();
      abortActive();
      state.update((prev) => (prev.loading ? { ...prev, loading: false } : prev));
      return;
    }
    const currentInput = resolveInput();
    const key = buildKey(currentInput);
    if (hasStoreSubscribers) {
      attachKeyListener(key);
    } else {
      detachKeyListener();
      activeKey = key;
      lastObservedVersion = cache.versionOf(key);
    }
    void runRead(currentInput, key);
  };

  const refresh = async (): Promise<void> => {
    if (!isEnabled()) return;
    const currentInput = resolveInput();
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
    const initialInput = resolveInput();
    const initialKey = buildKey(initialInput);
    attachKeyListener(initialKey);
    void runRead(initialInput, initialKey);
  }

  const destroy = (): void => {
    if (destroyed) return;
    destroyed = true;
    for (const unsub of inputUnsubscribers) {
      unsub();
    }
    inputUnsubscribers.length = 0;
    detachKeyListener();
    abortActive();
    state.update((prev) => (prev.loading ? { ...prev, loading: false } : prev));
  };

  registerDestroy(destroy);

  return {
    subscribe: state.subscribe,
    data: selectField(state, (current) => current.data),
    loading: selectField(state, (current) => current.loading),
    error: selectField(state, (current) => current.error),
    refresh,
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
  const state = writable<SvelteMutationState<TOutput>>({
    data: null,
    loading: false,
    error: null,
  });
  let mutationSeq = 0;
  let destroyed = false;
  const callOptions = pickCallOptions(options);

  registerDestroy(() => {
    destroyed = true;
  });

  const reset = (): void => {
    mutationSeq += 1;
    if (destroyed) return;
    state.set({ data: null, loading: false, error: null });
  };

  const mutate = async (input?: TInput): Promise<TOutput> => {
    const seq = ++mutationSeq;
    if (!destroyed) {
      state.update((prev) => ({ ...prev, loading: true, error: null }));
    }
    try {
      const result = await client.call<TInput, TOutput>(method, path, input, callOptions);
      if (!destroyed && seq === mutationSeq) {
        state.set({ data: result, loading: false, error: null });
      }
      options.onSuccess?.(result);
      return result;
    } catch (err: unknown) {
      const normalized = toError(err);
      if (!destroyed && seq === mutationSeq) {
        state.update((prev) => ({ ...prev, loading: false, error: normalized }));
      }
      options.onError?.(normalized);
      throw err;
    }
  };

  return {
    subscribe: state.subscribe,
    data: selectField(state, (current) => current.data),
    loading: selectField(state, (current) => current.loading),
    error: selectField(state, (current) => current.error),
    mutate,
    reset,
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
