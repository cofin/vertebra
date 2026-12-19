import {
  DestroyRef,
  effect,
  Injectable,
  InjectionToken,
  inject,
  signal,
  untracked,
  type ValueProvider,
} from "@angular/core";
import { HttpClient } from "../client/client";
import type { ClientCallOptions, ClientConfig } from "../client/types";
import { combineSignals } from "../internal/abort";
import { createSequencedRunner, toError } from "../internal/async_runner";

export const VERTEBRA_CLIENT = new InjectionToken<HttpClient>("VERTEBRA_CLIENT");

export interface AngularQueryOptions extends ClientCallOptions {
  enabled?: () => boolean;
}

export interface AngularMutationOptions<TOutput = unknown> extends ClientCallOptions {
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

export function provideVertebra(configOrClient: ClientConfig | HttpClient): ValueProvider {
  const client = configOrClient instanceof HttpClient ? configOrClient : new HttpClient(configOrClient);
  return { provide: VERTEBRA_CLIENT, useValue: client };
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
}

Injectable({ providedIn: "root" })(ClientService);

function resolveClient(): HttpClient {
  const tokenClient = inject(VERTEBRA_CLIENT, { optional: true });
  if (tokenClient) {
    return tokenClient;
  }
  const service = inject(ClientService, { optional: true });
  if (service) {
    return service.getClient();
  }
  throw new Error("Vertebra client not provided. Call provideVertebra() or ClientService.init()");
}

/**
 * Angular signal-based query.
 */
export function injectQuery<TInput = unknown, TOutput = unknown>(
  method: string,
  path: string,
  input?: () => TInput,
  options: AngularQueryOptions = {},
) {
  const client = resolveClient();
  const destroyRef = inject(DestroyRef, { optional: true });
  const data = signal<TOutput | null>(null);
  const loading = signal(false);
  const error = signal<Error | null>(null);
  let activeController: AbortController | null = null;
  let lastController: AbortController | null = null;
  let destroyed = false;

  const execute = createSequencedRunner<TOutput>(
    async () => {
      activeController?.abort();
      const controller = new AbortController();
      activeController = controller;
      lastController = controller;
      const { signal: callSignal, cleanup } = combineSignals(controller.signal, options.signal);
      const callOptions = pickCallOptions(options, callSignal);
      try {
        return await client.call<TInput, TOutput>(method, path, input?.(), callOptions);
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
        loading.set(true);
        error.set(null);
      },
      onSuccess: (result) => {
        if (destroyed) return;
        data.set(result);
      },
      onError: (err) => {
        if (destroyed || lastController?.signal.aborted) return;
        error.set(err);
      },
      onFinish: () => {
        loading.set(false);
      },
    },
    () => !destroyed && (!options.enabled || options.enabled()),
  );

  const effectRef = effect((onCleanup) => {
    input?.();
    options.enabled?.();
    onCleanup(() => {
      activeController?.abort();
      activeController = null;
    });
    untracked(() => {
      void execute();
    });
  });

  destroyRef?.onDestroy(() => {
    destroyed = true;
    activeController?.abort();
    activeController = null;
    effectRef.destroy();
  });

  return {
    data: data.asReadonly(),
    loading: loading.asReadonly(),
    error: error.asReadonly(),
    refresh: execute,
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
