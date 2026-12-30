import type { HttpClient } from "../client/client";
import type { ClientCallOptions } from "../client/types";
import { combineSignals } from "./abort";
import { pickCallOptions } from "./call_options";
import { QueryCache } from "./query_cache";

export function toError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err));
}

export interface QueryStateSink<TOutput> {
  onLoading(): void;
  onSuccess(data: TOutput): void;
  onError(error: Error): void;
  onIdle(): void;
}

export interface QueryControllerConfig<TInput, TOutput> {
  client: HttpClient;
  cache: QueryCache;
  method: string;
  path: string;
  options: ClientCallOptions & { staleTime?: number };
  getInput: () => TInput | undefined;
  isEnabled: () => boolean;
  sink: QueryStateSink<TOutput>;
}

export interface QueryController<TInput> {
  sync(currentInput: TInput | undefined, enabled: boolean, listen?: boolean, precomputedKey?: string): void;
  resumeListening(): void;
  pauseListening(): void;
  abort(): void;
  refresh(): Promise<void>;
  dispose(): void;
}

export function createQueryController<TInput = unknown, TOutput = unknown>(
  config: QueryControllerConfig<TInput, TOutput>,
): QueryController<TInput> {
  const { client, cache, method, path, options, getInput, isEnabled, sink } = config;
  const staleTime = options.staleTime ?? 0;
  const keyScope =
    options.headers !== undefined || options.requireBearer
      ? { headers: options.headers, requireBearer: options.requireBearer }
      : undefined;

  let activeController: AbortController | null = null;
  let activeKey: string | null = null;
  let lastObservedVersion = -1;
  let unsubscribeKey: (() => void) | null = null;
  let activeReadPromise: Promise<void> | null = null;
  let readSeq = 0;
  let disposed = false;

  const canRun = (): boolean => !disposed && isEnabled();

  const buildKey = (currentInput: TInput | undefined): string =>
    QueryCache.requestKey(method, path, currentInput, keyScope);

  const detachKeyListener = (clearKey: boolean): void => {
    unsubscribeKey?.();
    unsubscribeKey = null;
    if (clearKey) {
      activeKey = null;
    }
  };

  const abortActive = (): void => {
    activeController?.abort();
    activeController = null;
  };

  const runRead = (currentInput: TInput | undefined, key: string): Promise<void> => {
    if (!canRun()) return Promise.resolve();
    const cached = cache.get(key, staleTime);
    if (cached !== undefined) {
      readSeq += 1;
      abortActive();
      lastObservedVersion = cache.versionOf(key);
      sink.onSuccess(cached.data as TOutput);
      return Promise.resolve();
    }

    abortActive();
    const seq = ++readSeq;
    const controller = new AbortController();
    activeController = controller;
    const { signal: consumerSignal, cleanup } = combineSignals(controller.signal, options.signal);
    sink.onLoading();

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
        lastObservedVersion = cache.versionOf(key);
        sink.onSuccess(result);
      })
      .catch((err: unknown) => {
        if (disposed || seq !== readSeq || controller.signal.aborted) return;
        sink.onError(toError(err));
      })
      .finally(() => {
        cleanup?.();
        if (activeController === controller) {
          activeController = null;
        }
        if (activeReadPromise === readPromise) {
          activeReadPromise = null;
        }
        if (seq === readSeq && (disposed || controller.signal.aborted)) {
          sink.onIdle();
        }
      });

    activeReadPromise = readPromise;
    return readPromise;
  };

  const attachKeyListener = (key: string): void => {
    if (disposed || (activeKey === key && unsubscribeKey !== null)) return;
    detachKeyListener(false);
    activeKey = key;
    lastObservedVersion = cache.versionOf(key);
    unsubscribeKey = cache.onKeyChange(key, () => {
      if (!canRun() || activeKey !== key) return;
      lastObservedVersion = cache.versionOf(key);
      void runRead(getInput(), key);
    });
  };

  const sync = (currentInput: TInput | undefined, enabled: boolean, listen = true, precomputedKey?: string): void => {
    if (disposed || !enabled) {
      detachKeyListener(true);
      abortActive();
      sink.onIdle();
      return;
    }
    const key = precomputedKey ?? buildKey(currentInput);
    const keyChanged = activeKey !== key || unsubscribeKey === null;
    if (listen) {
      attachKeyListener(key);
      if (!keyChanged && activeController !== null) {
        return;
      }
    } else {
      detachKeyListener(false);
      activeKey = key;
      lastObservedVersion = cache.versionOf(key);
    }
    void runRead(currentInput, key);
  };

  const resumeListening = (): void => {
    if (!canRun()) return;
    const currentInput = getInput();
    const key = buildKey(currentInput);
    const prevVersion = lastObservedVersion;
    attachKeyListener(key);
    const currentVersion = cache.versionOf(key);
    if (currentVersion !== prevVersion) {
      lastObservedVersion = currentVersion;
      void runRead(currentInput, key);
    }
  };

  const pauseListening = (): void => {
    if (!disposed) {
      detachKeyListener(false);
    }
  };

  const refresh = async (): Promise<void> => {
    if (!canRun()) return;
    const currentInput = getInput();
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

  const dispose = (): void => {
    if (disposed) return;
    disposed = true;
    detachKeyListener(true);
    abortActive();
    sink.onIdle();
  };

  return { sync, resumeListening, pauseListening, abort: abortActive, refresh, dispose };
}

export interface MutationStateSink<TOutput> {
  onLoading(): void;
  onSuccess(data: TOutput): void;
  onError(error: Error): void;
  onReset(): void;
}

export interface MutationControllerConfig<TOutput> {
  client: HttpClient;
  method: string;
  path: string;
  options: ClientCallOptions & {
    onCommitSuccess?: (data: TOutput) => void;
    onSuccess?: (data: TOutput) => void;
    onError?: (err: Error) => void;
  };
  sink: MutationStateSink<TOutput>;
  abortable?: boolean;
  getOptions?: () => MutationControllerConfig<TOutput>["options"];
}

export interface MutationController<TInput, TOutput> {
  mutate(input?: TInput): Promise<TOutput>;
  reset(): void;
  dispose(): void;
}

export function createMutationController<TInput = unknown, TOutput = unknown>(
  config: MutationControllerConfig<TOutput>,
): MutationController<TInput, TOutput> {
  const { client, method, path, options, sink, abortable = false, getOptions } = config;
  const activeControllers = abortable ? new Set<AbortController>() : null;
  const staticCallOptions = abortable || getOptions ? null : pickCallOptions(options);
  let mutationSeq = 0;
  let resetSeq = 0;
  let disposed = false;

  const abortAll = (): void => {
    if (!activeControllers) return;
    for (const controller of activeControllers) {
      controller.abort();
    }
    activeControllers.clear();
  };

  const dispose = (): void => {
    disposed = true;
    abortAll();
  };

  const reset = (): void => {
    mutationSeq += 1;
    resetSeq += 1;
    abortAll();
    if (!disposed) {
      sink.onReset();
    }
  };

  const mutate = async (input?: TInput): Promise<TOutput> => {
    const seq = ++mutationSeq;
    const epoch = resetSeq;
    const currentOptions = getOptions ? getOptions() : options;
    let controller: AbortController | null = null;
    let cleanup: (() => void) | undefined;
    let callOptions: ClientCallOptions | undefined;

    if (activeControllers) {
      controller = new AbortController();
      activeControllers.add(controller);
      const combined = combineSignals(controller.signal, currentOptions.signal);
      cleanup = combined.cleanup;
      callOptions = pickCallOptions(currentOptions, combined.signal);
    } else {
      callOptions = getOptions ? pickCallOptions(currentOptions) : (staticCallOptions ?? undefined);
    }

    if (!disposed) {
      sink.onLoading();
    }
    try {
      const result = await client.call<TInput, TOutput>(method, path, input, callOptions);
      if (!disposed) {
        currentOptions.onCommitSuccess?.(result);
      }
      if (!disposed && seq === mutationSeq) {
        sink.onSuccess(result);
      }
      if (!disposed && epoch === resetSeq) {
        currentOptions.onSuccess?.(result);
      }
      return result;
    } catch (err: unknown) {
      const normalized = toError(err);
      if (!disposed && seq === mutationSeq) {
        sink.onError(normalized);
      }
      if (!disposed && epoch === resetSeq) {
        currentOptions.onError?.(normalized);
      }
      throw err;
    } finally {
      cleanup?.();
      if (controller && activeControllers) {
        activeControllers.delete(controller);
      }
    }
  };

  return { mutate, reset, dispose };
}
