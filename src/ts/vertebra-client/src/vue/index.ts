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
import { HttpClient } from "../client/client";
import type { ClientCallOptions, ClientConfig } from "../client/types";
import { combineSignals } from "../internal/abort";
import { createSequencedRunner, toError } from "../internal/async_runner";

const VERTEBRA_SYMBOL = Symbol("vertebra");

export interface VueQueryOptions extends ClientCallOptions {
  enabled?: MaybeRefOrGetter<boolean>;
}

export interface VueMutationOptions<TOutput = unknown> extends ClientCallOptions {
  onSuccess?: (data: TOutput) => void;
  onError?: (err: Error) => void;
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

export function provideClient(configOrClient: ClientConfig | HttpClient): HttpClient {
  const isExternal = configOrClient instanceof HttpClient;
  const client = isExternal ? configOrClient : new HttpClient(configOrClient);
  provide(VERTEBRA_SYMBOL, client);
  if (!isExternal && getCurrentScope()) {
    onScopeDispose(() => {
      client.close();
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

/**
 * Vue 3.5 composable for data fetching.
 * Support reactive input via Ref or Getter.
 */
export function useQuery<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  input?: MaybeRefOrGetter<TInput>,
  options: VueQueryOptions = {},
) {
  const client = useClient();
  const data = shallowRef<TOutput | null>(null);
  const loading = ref(false);
  const error = shallowRef<Error | null>(null);
  let hasFetched = false;
  let activeController: AbortController | null = null;
  let lastController: AbortController | null = null;
  let disposed = false;

  const fetchData = createSequencedRunner<TOutput>(
    async () => {
      activeController?.abort();
      const controller = new AbortController();
      activeController = controller;
      lastController = controller;
      const { signal, cleanup } = combineSignals(controller.signal, options.signal);
      const callOptions = pickCallOptions(options, signal);
      try {
        return await client.call<TInput, TOutput>(method, path, toValue(input), callOptions);
      } finally {
        cleanup?.();
        if (activeController === controller) {
          activeController = null;
        }
      }
    },
    {
      onStart: () => {
        if (disposed) return;
        loading.value = true;
        error.value = null;
      },
      onSuccess: (result) => {
        if (disposed) return;
        hasFetched = true;
        data.value = result;
      },
      onError: (err) => {
        if (disposed || lastController?.signal.aborted) return;
        error.value = err;
      },
      onFinish: () => {
        loading.value = false;
      },
    },
    () => !disposed && Boolean(toValue(options.enabled ?? true)),
  );

  watch(
    () => toValue(input),
    () => {
      hasFetched = false;
      void fetchData();
    },
    { immediate: true, deep: true },
  );
  watch(
    () => Boolean(toValue(options.enabled ?? true)),
    (enabled) => {
      if (enabled && !hasFetched) {
        void fetchData();
      }
    },
  );

  if (getCurrentScope()) {
    onScopeDispose(() => {
      disposed = true;
      activeController?.abort();
      activeController = null;
    });
  }

  return { data, loading, error, refresh: fetchData };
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
