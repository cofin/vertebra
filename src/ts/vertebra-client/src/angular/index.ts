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
import { createQueryCache, type QueryCache, type QueryFilter } from "../internal/query_cache";
import { createMutationController, createQueryController } from "../internal/query_controller";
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
  /** Milliseconds before a settled entry is considered stale. Values `<= 0` stay epoch-stable until invalidated. */
  staleTime?: number;
}

export interface AngularMutationOptions<TOutput = unknown> extends ClientCallOptions {
  /** Optional query cache filter invalidated after a successful mutation. Defaults to `false` (no invalidation). */
  invalidatePattern?: QueryFilter | false;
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

interface LinkedEnvironmentInjector extends EnvironmentInjector {
  readonly parent?: LinkedEnvironmentInjector | null;
}

function findOwningEnvironmentInjector(
  start: EnvironmentInjector | null,
  client: HttpClient,
): EnvironmentInjector | null {
  if (!start || typeof start.get !== "function") {
    return start;
  }
  const hasToken = start.get(VERTEBRA_CLIENT, null) === client;
  let cursor: LinkedEnvironmentInjector | null | undefined = start as LinkedEnvironmentInjector;
  while (cursor && typeof cursor.get === "function") {
    if (cursor.get(VERTEBRA_CLIENT, null, { self: true }) === client) {
      return cursor;
    }
    cursor = cursor.parent;
  }
  return hasToken ? null : start;
}

function registerOwnedClientCleanup(client: HttpClient): void {
  if (!ownedClients.has(client) || clientDestroyRegistered.has(client)) {
    return;
  }
  const envInjector = inject(EnvironmentInjector, { optional: true });
  const ownerInjector = findOwningEnvironmentInjector(envInjector, client);
  if (envInjector && !ownerInjector) {
    return;
  }
  const destroyRef = getInjectorDestroyRef(ownerInjector);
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
  const data = signal<TOutput | null>(null);
  const loading = signal(false);
  const error = signal<Error | null>(null);

  const controller = createQueryController<TInput, TOutput>({
    client,
    cache,
    method,
    path,
    options,
    getInput: () => untracked(() => input?.()),
    isEnabled: () => !options.enabled || untracked(options.enabled),
    sink: {
      onLoading: () => {
        loading.set(true);
        error.set(null);
      },
      onSuccess: (result) => {
        data.set(result);
        error.set(null);
        loading.set(false);
      },
      onError: (err) => {
        error.set(err);
        loading.set(false);
      },
      onIdle: () => {
        if (loading()) {
          loading.set(false);
        }
      },
    },
  });

  const effectRef = effect(() => {
    const currentInput = input?.();
    const enabled = !options.enabled || options.enabled();
    untracked(() => {
      controller.sync(currentInput, enabled);
    });
  });

  destroyRef?.onDestroy(() => {
    controller.dispose();
    effectRef.destroy();
  });

  return {
    data: data.asReadonly(),
    loading: loading.asReadonly(),
    error: error.asReadonly(),
    refresh: controller.refresh,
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
  const invalidatePattern = options.invalidatePattern;
  const cache = invalidatePattern !== undefined && invalidatePattern !== false ? injectQueryCache() : null;
  const destroyRef = inject(DestroyRef, { optional: true });
  const data = signal<TOutput | null>(null);
  const loading = signal(false);
  const error = signal<Error | null>(null);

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
    abortable: true,
    sink: {
      onLoading: () => {
        loading.set(true);
        error.set(null);
      },
      onSuccess: (result) => {
        data.set(result);
        loading.set(false);
        error.set(null);
      },
      onError: (err) => {
        loading.set(false);
        error.set(err);
      },
      onReset: () => {
        data.set(null);
        loading.set(false);
        error.set(null);
      },
    },
  });

  destroyRef?.onDestroy(controller.dispose);

  return {
    mutate: controller.mutate,
    data: data.asReadonly(),
    loading: loading.asReadonly(),
    error: error.asReadonly(),
    reset: controller.reset,
  };
}

/** Return a helper to manually invalidate query cache entries from the current injector. */
export function injectInvalidateQueries(): (filter?: QueryFilter) => void {
  const cache = injectQueryCache();
  return (filter?: QueryFilter) => {
    cache.invalidate(filter);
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

export * from "../internal/query_exports";
