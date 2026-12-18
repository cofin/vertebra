import { getContext, onDestroy, setContext } from "svelte";
import { derived, get, type Readable, writable } from "svelte/store";
import { HttpClient } from "../client/client";
import type { ClientCallOptions, ClientConfig } from "../client/types";
import { combineSignals } from "../internal/abort";
import { createSequencedRunner, toError } from "../internal/async_runner";

const VERTEBRA_KEY = Symbol("vertebra");

export interface SvelteQueryState<TOutput> {
  data: TOutput | null;
  loading: boolean;
  error: Error | null;
}

export interface SvelteQueryOptions extends ClientCallOptions {
  enabled?: boolean | (() => boolean) | Readable<boolean>;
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

export function setClient(configOrClient: ClientConfig | HttpClient): HttpClient {
  const client = configOrClient instanceof HttpClient ? configOrClient : new HttpClient(configOrClient);
  setContext(VERTEBRA_KEY, client);
  return client;
}

export function getClient(): HttpClient {
  const client = getContext<HttpClient>(VERTEBRA_KEY);
  if (!client) {
    throw new Error("getClient must be used after setClient");
  }
  return client;
}

/**
 * Svelte store-based query.
 */
export function createQuery<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  input?: TInput | (() => TInput) | Readable<TInput>,
  options: SvelteQueryOptions = {},
): SvelteQueryResult<TOutput> {
  const client = getClient();
  const state = writable<SvelteQueryState<TOutput>>({
    data: null,
    loading: false,
    error: null,
  });

  let latestInput: TInput | undefined;
  let latestEnabled = true;
  let initialized = false;
  let destroyed = false;
  let activeController: AbortController | null = null;
  let lastController: AbortController | null = null;
  const unsubscribers: Array<() => void> = [];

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

  const refresh = createSequencedRunner<TOutput>(
    async () => {
      activeController?.abort();
      const controller = new AbortController();
      activeController = controller;
      lastController = controller;
      const { signal, cleanup } = combineSignals(controller.signal, options.signal);
      const callOptions = pickCallOptions(options, signal);
      try {
        return await client.call<TInput, TOutput>(method, path, resolveInput(), callOptions);
      } finally {
        cleanup?.();
        if (activeController === controller) {
          activeController = null;
        }
      }
    },
    {
      onStart: () => {
        if (destroyed) return;
        state.update((prev) => ({ ...prev, loading: true, error: null }));
      },
      onSuccess: (result) => {
        if (destroyed) return;
        state.set({ data: result, loading: false, error: null });
      },
      onError: (err) => {
        if (destroyed || lastController?.signal.aborted) return;
        state.update((prev) => ({ ...prev, loading: false, error: err }));
      },
      onFinish: () => {
        if (destroyed) {
          state.update((prev) => (prev.loading ? { ...prev, loading: false } : prev));
        } else if (lastController?.signal.aborted) {
          state.update((prev) => (prev.loading ? { ...prev, loading: false } : prev));
        }
      },
    },
    isEnabled,
  );

  if (isReadable<TInput>(input)) {
    unsubscribers.push(
      input.subscribe((value) => {
        latestInput = value;
        if (initialized && isEnabled()) {
          void refresh();
        }
      }),
    );
  }

  if (isReadable<boolean>(options.enabled)) {
    unsubscribers.push(
      options.enabled.subscribe((value) => {
        latestEnabled = value;
        if (initialized && isEnabled()) {
          void refresh();
        }
      }),
    );
  }

  initialized = true;
  void refresh();

  const destroy = (): void => {
    if (destroyed) return;
    destroyed = true;
    for (const unsub of unsubscribers) {
      unsub();
    }
    unsubscribers.length = 0;
    activeController?.abort();
    activeController = null;
    state.update((prev) => (prev.loading ? { ...prev, loading: false } : prev));
  };

  try {
    onDestroy(destroy);
  } catch {
    // Outside component initialization, callers invoke destroy() manually.
  }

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
  const callOptions = pickCallOptions(options);

  const reset = (): void => {
    mutationSeq += 1;
    state.set({ data: null, loading: false, error: null });
  };

  const mutate = async (input?: TInput): Promise<TOutput> => {
    const seq = ++mutationSeq;
    state.update((prev) => ({ ...prev, loading: true, error: null }));
    try {
      const result = await client.call<TInput, TOutput>(method, path, input, callOptions);
      if (seq === mutationSeq) {
        state.set({ data: result, loading: false, error: null });
      }
      options.onSuccess?.(result);
      return result;
    } catch (err: unknown) {
      const normalized = toError(err);
      if (seq === mutationSeq) {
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
