type AbortSignalCtor = abstract new (...args: never[]) => unknown;
let cachedRequestSignalCtor: AbortSignalCtor | null | undefined;

export function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new Error("The operation was aborted");
}

export function abortError(reason?: unknown): Error {
  if (
    (reason instanceof Error || (typeof DOMException !== "undefined" && reason instanceof DOMException)) &&
    reason.name === "AbortError"
  ) {
    return reason;
  }
  if (typeof DOMException !== "undefined") {
    return new DOMException("The operation was aborted", "AbortError");
  }
  const err = new Error("The operation was aborted");
  err.name = "AbortError";
  return err;
}

export function assertNotAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw abortReason(signal);
  }
}

export function isRequestCompatibleSignal(signal: AbortSignal): boolean {
  if (typeof Request === "undefined") {
    return true;
  }
  if (cachedRequestSignalCtor === undefined) {
    try {
      const probe = new Request("http://localhost");
      const ctor = probe.signal?.constructor;
      cachedRequestSignalCtor = typeof ctor === "function" ? (ctor as AbortSignalCtor) : null;
    } catch {
      cachedRequestSignalCtor = null;
    }
  }
  return cachedRequestSignalCtor === null ? true : signal instanceof cachedRequestSignalCtor;
}

export async function raceWithAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) {
    return promise;
  }
  if (signal.aborted) {
    void promise.catch(() => undefined);
    throw abortReason(signal);
  }
  let onAbort: (() => void) | undefined;
  const abortPromise = new Promise<never>((_resolve, reject) => {
    onAbort = () => {
      reject(abortReason(signal));
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    return await Promise.race([promise, abortPromise]);
  } finally {
    if (onAbort) {
      signal.removeEventListener("abort", onAbort);
    }
  }
}

export function forwardAbort(source: AbortSignal, target: AbortController): () => void {
  const onAbort = () => target.abort(abortReason(source));
  if (source.aborted) {
    onAbort();
    return () => undefined;
  }
  source.addEventListener("abort", onAbort, { once: true });
  return () => source.removeEventListener("abort", onAbort);
}

/** Combine signals from different realms without passing incompatible signals to AbortSignal.any. */
export function combineSignals(
  primary: AbortSignal,
  secondary?: AbortSignal,
): { readonly signal: AbortSignal; readonly cleanup?: () => void } {
  if (!secondary) return { signal: primary };
  if (
    typeof AbortSignal !== "undefined" &&
    typeof AbortSignal.any === "function" &&
    isRequestCompatibleSignal(primary) &&
    isRequestCompatibleSignal(secondary)
  ) {
    return { signal: AbortSignal.any([primary, secondary]) };
  }

  const controller = new AbortController();
  if (primary.aborted || secondary.aborted) {
    controller.abort(abortReason(primary.aborted ? primary : secondary));
    return { signal: controller.signal };
  }
  const detachPrimary = forwardAbort(primary, controller);
  const detachSecondary = forwardAbort(secondary, controller);
  function cleanup(): void {
    detachPrimary();
    detachSecondary();
    controller.signal.removeEventListener("abort", cleanup);
  }
  controller.signal.addEventListener("abort", cleanup, { once: true });
  return { signal: controller.signal, cleanup };
}

export function timeoutError(message = "The operation timed out"): Error {
  if (typeof DOMException !== "undefined") {
    return new DOMException(message, "TimeoutError");
  }
  const err = new Error(message);
  err.name = "TimeoutError";
  return err;
}

export function createTimeoutSignal(
  timeoutMs: number,
  options?: { readonly reason?: () => unknown },
): { readonly signal: AbortSignal; readonly cleanup?: () => void } {
  if (!options?.reason && typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function") {
    return { signal: AbortSignal.timeout(timeoutMs) };
  }
  const controller = new AbortController();
  const timer = setTimeout(() => {
    controller.abort(options?.reason ? options.reason() : timeoutError());
  }, timeoutMs);
  return { signal: controller.signal, cleanup: () => clearTimeout(timer) };
}

export function startAbortScope(
  timeoutMs: number | undefined,
  options?: {
    readonly signal?: AbortSignal;
    readonly timeoutReason?: () => unknown;
    readonly onTimeout?: () => void;
    readonly onAbort?: () => void;
  },
): { readonly signal: AbortSignal; readonly abort: () => void; readonly cleanup: () => void } {
  const controller = new AbortController();
  let timedOut = false;
  let cleaned = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const onLocalAbort = (): void => {
    if (!cleaned && !timedOut) {
      options?.onAbort?.();
    }
  };
  if (options?.onAbort) {
    controller.signal.addEventListener("abort", onLocalAbort, { once: true });
  }
  const detachExternal = options?.signal ? forwardAbort(options.signal, controller) : undefined;
  if (timeoutMs !== undefined && !cleaned && !controller.signal.aborted) {
    timer = setTimeout(() => {
      if (cleaned) return;
      timedOut = true;
      controller.abort(options?.timeoutReason?.());
      options?.onTimeout?.();
    }, timeoutMs);
  }
  return {
    signal: controller.signal,
    abort: () => controller.abort(),
    cleanup: () => {
      if (cleaned) return;
      cleaned = true;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      detachExternal?.();
      if (options?.onAbort) {
        controller.signal.removeEventListener("abort", onLocalAbort);
      }
    },
  };
}

export function abortableDelay(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (!signal) {
      setTimeout(resolve, ms);
      return;
    }
    assertNotAborted(signal);
    const abort = () => {
      clearTimeout(timer);
      reject(abortReason(signal));
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal.addEventListener("abort", abort, { once: true });
  });
}
