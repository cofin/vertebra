import {
  DestroyRef,
  EnvironmentInjector,
  effect,
  Injectable,
  InjectionToken,
  inject,
  signal,
  untracked,
  type ValueProvider,
} from "@angular/core";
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

export const VERTEBRA_CLIENT = new InjectionToken<HttpClient>("VERTEBRA_CLIENT");
export const VERTEBRA_QUERY_CACHE = new InjectionToken<QueryCache>("VERTEBRA_QUERY_CACHE");

const ownedClients = new WeakSet<HttpClient>();
const clientDestroyRegistered = new WeakSet<HttpClient>();
const ownedCachesByInjector = new WeakMap<EnvironmentInjector, QueryCache>();

export interface AngularQueryOptions extends ClientCallOptions {
  enabled?: () => boolean;
  staleTime?: number;
}

export interface AngularMutationOptions<TOutput = unknown> extends ClientCallOptions {
  onSuccess?: (data: TOutput) => void;
  onError?: (err: Error) => void;
}

export function provideVertebra(configOrClient: ClientConfig | HttpClient): ValueProvider {
  if (configOrClient instanceof HttpClient) {
    return { provide: VERTEBRA_CLIENT, useValue: configOrClient };
  }
  const client = new HttpClient(configOrClient);
  ownedClients.add(client);
  return { provide: VERTEBRA_CLIENT, useValue: client };
}

export function provideQueryCache(cache: QueryCache): ValueProvider {
  return { provide: VERTEBRA_QUERY_CACHE, useValue: cache };
}

export class ClientService {
  private client: HttpClient | null = null;
  private ownsClient = false;

  init(configOrClient: ClientConfig | HttpClient) {
    const nextClient = configOrClient instanceof HttpClient ? configOrClient : new HttpClient(configOrClient);
    if (this.client && this.client !== nextClient && this.ownsClient) {
      this.client.close();
    }
    this.client = nextClient;
    this.ownsClient = !(configOrClient instanceof HttpClient);
  }

  getClient(): HttpClient {
    if (!this.client) {
      throw new Error("ClientService must be initialized with init()");
    }
    return this.client;
  }

  ngOnDestroy(): void {
    if (this.client && this.ownsClient) {
      this.client.close();
    }
    this.client = null;
    this.ownsClient = false;
  }
}

Injectable({ providedIn: "root" })(ClientService);

function getInjectorDestroyRef(envInjector: EnvironmentInjector | null): DestroyRef | null {
  if (envInjector && typeof envInjector.get === "function") {
    const ref = envInjector.get(DestroyRef, null);
    if (ref) return ref;
  }
  return inject(DestroyRef, { optional: true });
}

function registerOwnedClientCleanup(client: HttpClient): void {
  if (!ownedClients.has(client) || clientDestroyRegistered.has(client)) {
    return;
  }
  const envInjector = inject(EnvironmentInjector, { optional: true });
  const destroyRef = getInjectorDestroyRef(envInjector);
  if (destroyRef) {
    clientDestroyRegistered.add(client);
    destroyRef.onDestroy(() => {
      client.close();
    });
  }
}

function resolveClient(): HttpClient {
  const tokenClient = inject(VERTEBRA_CLIENT, { optional: true });
  if (tokenClient) {
    registerOwnedClientCleanup(tokenClient);
    return tokenClient;
  }
  const service = inject(ClientService, { optional: true });
  if (service) {
    return service.getClient();
  }
  throw new Error("Vertebra client not provided. Call provideVertebra() or ClientService.init()");
}

export function injectQueryCache(): QueryCache {
  const provided = inject(VERTEBRA_QUERY_CACHE, { optional: true });
  if (provided) {
    return provided;
  }
  const envInjector = inject(EnvironmentInjector, { optional: true });
  if (!envInjector) {
    throw new Error("Vertebra query cache requires provideQueryCache() or an Angular EnvironmentInjector");
  }
  const existing = ownedCachesByInjector.get(envInjector);
  if (existing) {
    return existing;
  }
  const created = createQueryCache();
  ownedCachesByInjector.set(envInjector, created);
  const destroyRef = getInjectorDestroyRef(envInjector);
  destroyRef?.onDestroy(() => {
    if (ownedCachesByInjector.get(envInjector) === created) {
      ownedCachesByInjector.delete(envInjector);
    }
    created.clear();
  });
  return created;
}

/**
 * Angular signal-based query backed by the scoped QueryCache.
 */
export function injectQuery<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  input?: () => TInput,
  options: AngularQueryOptions = {},
) {
  const client = resolveClient();
  const cache = injectQueryCache();
  const destroyRef = inject(DestroyRef, { optional: true });
  const staleTime = options.staleTime ?? 0;
  const data = signal<TOutput | null>(null);
  const loading = signal(false);
  const error = signal<Error | null>(null);

  let activeController: AbortController | null = null;
  let activeKey: string | null = null;
  let unsubscribeKey: (() => void) | null = null;
  let activeReadPromise: Promise<void> | null = null;
  let readSeq = 0;
  let destroyed = false;

  const isEnabled = (): boolean => !destroyed && (!options.enabled || options.enabled());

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
      data.set(cached.data as TOutput);
      error.set(null);
      loading.set(false);
      return Promise.resolve();
    }

    abortActive();
    const seq = ++readSeq;
    const controller = new AbortController();
    activeController = controller;
    const { signal: consumerSignal, cleanup } = combineSignals(controller.signal, options.signal);
    loading.set(true);
    error.set(null);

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
        data.set(result);
        error.set(null);
        loading.set(false);
      })
      .catch((err: unknown) => {
        if (destroyed || seq !== readSeq || controller.signal.aborted) return;
        error.set(toError(err));
        loading.set(false);
      })
      .finally(() => {
        cleanup?.();
        if (activeController === controller) {
          activeController = null;
        }
        if (activeReadPromise === readPromise) {
          activeReadPromise = null;
        }
        if (seq === readSeq && loading()) {
          loading.set(false);
        }
      });

    activeReadPromise = readPromise;
    return readPromise;
  };

  const attachKeyListener = (key: string): void => {
    if (destroyed || (activeKey === key && unsubscribeKey !== null)) return;
    detachKeyListener();
    activeKey = key;
    unsubscribeKey = cache.onKeyChange(key, () => {
      if (!isEnabled() || activeKey !== key) return;
      void runRead(
        untracked(() => input?.()),
        key,
      );
    });
  };

  const bindAndRead = (currentInput: TInput | undefined, enabled: boolean): void => {
    if (destroyed || !enabled) {
      detachKeyListener();
      abortActive();
      loading.set(false);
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

  const effectRef = effect((onCleanup) => {
    const currentInput = input?.();
    const enabled = !options.enabled || options.enabled();
    onCleanup(() => {
      abortActive();
    });
    untracked(() => {
      bindAndRead(currentInput, enabled);
    });
  });

  const refresh = async (): Promise<void> => {
    if (!isEnabled()) return;
    const currentInput = untracked(() => input?.());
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

  destroyRef?.onDestroy(() => {
    destroyed = true;
    detachKeyListener();
    abortActive();
    loading.set(false);
    effectRef.destroy();
  });

  return {
    data: data.asReadonly(),
    loading: loading.asReadonly(),
    error: error.asReadonly(),
    refresh,
  };
}

/**
 * Angular signal-based mutation.
 */
export function injectMutation<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  options: AngularMutationOptions<TOutput> = {},
) {
  const client = resolveClient();
  const destroyRef = inject(DestroyRef, { optional: true });
  const data = signal<TOutput | null>(null);
  const loading = signal(false);
  const error = signal<Error | null>(null);
  let mutationSeq = 0;
  let destroyed = false;
  let activeController: AbortController | null = null;

  destroyRef?.onDestroy(() => {
    destroyed = true;
    activeController?.abort();
    activeController = null;
  });

  const reset = (): void => {
    mutationSeq += 1;
    if (destroyed) return;
    data.set(null);
    loading.set(false);
    error.set(null);
  };

  const mutate = async (input?: TInput): Promise<TOutput> => {
    const seq = ++mutationSeq;
    const controller = new AbortController();
    activeController = controller;
    const { signal: callSignal, cleanup } = combineSignals(controller.signal, options.signal);
    const callOptions = pickCallOptions(options, callSignal);
    if (!destroyed) {
      loading.set(true);
      error.set(null);
    }
    try {
      const result = await client.call<TInput, TOutput>(method, path, input, callOptions);
      if (!destroyed && seq === mutationSeq) {
        data.set(result);
        loading.set(false);
        error.set(null);
      }
      options.onSuccess?.(result);
      return result;
    } catch (err: unknown) {
      const normalized = toError(err);
      if (!destroyed && seq === mutationSeq) {
        loading.set(false);
        error.set(normalized);
      }
      options.onError?.(normalized);
      throw err;
    } finally {
      cleanup?.();
      if (activeController === controller) {
        activeController = null;
      }
    }
  };

  return {
    mutate,
    data: data.asReadonly(),
    loading: loading.asReadonly(),
    error: error.asReadonly(),
    reset,
  };
}

function registerAngularRealtime(bind: (onDispose: () => void) => RealtimeDisposer): RealtimeDisposer {
  const destroyRef = inject(DestroyRef, { optional: true });
  let unregisterDestroy: (() => void) | null = null;
  let stopped = false;

  const unregister = (): void => {
    const cleanup = unregisterDestroy;
    unregisterDestroy = null;
    cleanup?.();
  };

  let dispose: RealtimeDisposer = () => undefined;
  const stop: RealtimeDisposer = () => {
    if (stopped) return;
    stopped = true;
    unregister();
    dispose();
  };

  dispose = bind(() => {
    stopped = true;
    unregister();
  });

  if (destroyRef && !stopped) {
    unregisterDestroy = destroyRef.onDestroy(stop);
  }
  return stop;
}

export function injectSubscription<T = unknown>(
  client: WebSocketClient,
  topic: string,
  handler: (data: T, frame: PubSubWireFrame<T>) => void,
  signal?: AbortSignal,
): RealtimeDisposer {
  return registerAngularRealtime((onDispose) => bindSubscription<T>(client, topic, () => handler, signal, onDispose));
}

export function injectSse<T = unknown>(
  client: SseClient,
  event: string,
  handler: SseEventHandler<T>,
  signal?: AbortSignal,
): RealtimeDisposer {
  return registerAngularRealtime((onDispose) => bindSse<T>(client, event, () => handler, signal, onDispose));
}

export function injectLiveState<S extends Record<string, unknown>>(
  client: LiveStateClient<S>,
  handler: (state: Readonly<S>) => void,
  signal?: AbortSignal,
): RealtimeDisposer {
  return registerAngularRealtime((onDispose) => bindLiveState<S>(client, () => handler, signal, onDispose));
}

export function injectACP(client: ACPClient, handler: ACPUpdateHandler, signal?: AbortSignal): RealtimeDisposer {
  return registerAngularRealtime((onDispose) => bindACP(client, () => handler, signal, onDispose));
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
