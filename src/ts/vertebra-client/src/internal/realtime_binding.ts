import type { ACPClient } from "../acp/client";
import type { ACPUpdateHandler } from "../acp/types";
import type { LiveStateClient } from "../live/index";
import type { SseClient, SseEventHandler } from "../sse";
import type { PubSubWireFrame, WebSocketClient } from "../websocket";

export type RealtimeDisposer = () => void;

const noopDisposer: RealtimeDisposer = () => undefined;

export function isBrowserEnvironment(): boolean {
  return typeof window !== "undefined" && typeof document !== "undefined";
}

export function bindRealtime(
  attach: (isActive: () => boolean) => RealtimeDisposer,
  signal?: AbortSignal,
  afterAttach?: (isActive: () => boolean) => void,
  onDispose?: () => void,
): RealtimeDisposer {
  if (!isBrowserEnvironment() || signal?.aborted) {
    onDispose?.();
    return noopDisposer;
  }

  let active = true;
  let unsubscribe: RealtimeDisposer | null = null;
  let detachAbort: (() => void) | null = null;

  const dispose: RealtimeDisposer = () => {
    if (!active) return;
    active = false;
    const stopAbort = detachAbort;
    detachAbort = null;
    stopAbort?.();
    const stopSub = unsubscribe;
    unsubscribe = null;
    stopSub?.();
    onDispose?.();
  };

  if (signal) {
    const onAbort = () => dispose();
    signal.addEventListener("abort", onAbort, { once: true });
    detachAbort = () => signal.removeEventListener("abort", onAbort);
  }

  try {
    unsubscribe = attach(() => active);
    if (active && afterAttach) {
      afterAttach(() => active);
    }
  } catch (err) {
    dispose();
    throw err;
  }

  return dispose;
}

export function bindSubscription<T>(
  client: WebSocketClient,
  topic: string,
  getHandler: () => (data: T, frame: PubSubWireFrame<T>) => void,
  signal?: AbortSignal,
  onDispose?: () => void,
): RealtimeDisposer {
  return bindRealtime(
    (isActive) =>
      client.subscribe<T>(
        topic,
        (data, frame) => {
          if (isActive()) {
            getHandler()(data, frame);
          }
        },
        { autoConnect: false, autoClose: false },
      ),
    signal,
    undefined,
    onDispose,
  );
}

export function bindSse<T>(
  client: SseClient,
  event: string,
  getHandler: () => SseEventHandler<T>,
  signal?: AbortSignal,
  onDispose?: () => void,
): RealtimeDisposer {
  return bindRealtime(
    (isActive) =>
      client.on<T>(event, (data, meta) => {
        if (isActive()) {
          getHandler()(data, meta);
        }
      }),
    signal,
    undefined,
    onDispose,
  );
}

export function bindLiveState<S extends Record<string, unknown>>(
  client: LiveStateClient<S>,
  getHandler: () => (state: Readonly<S>) => void,
  signal?: AbortSignal,
  onDispose?: () => void,
): RealtimeDisposer {
  return bindRealtime(
    (isActive) =>
      client.subscribe((state) => {
        if (isActive()) {
          getHandler()(state);
        }
      }),
    signal,
    (isActive) => {
      if (isActive()) {
        getHandler()(client.getSnapshot());
      }
    },
    onDispose,
  );
}

export function bindACP(
  client: ACPClient,
  getHandler: () => ACPUpdateHandler,
  signal?: AbortSignal,
  onDispose?: () => void,
): RealtimeDisposer {
  return bindRealtime(
    (isActive) =>
      client.onUpdate((update, sessionId) => {
        if (isActive()) {
          return getHandler()(update, sessionId);
        }
        return undefined;
      }),
    signal,
    undefined,
    onDispose,
  );
}
