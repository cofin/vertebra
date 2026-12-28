export const DEFAULT_PRELOAD_ERROR_STORAGE_KEY = "__vertebra_preload_reload_at";
export const DEFAULT_PRELOAD_ERROR_COOLDOWN_MS = 10_000;

export type PreloadErrorRecoveryDisposer = () => void;

export interface PreloadErrorRecoveryOptions {
  /**
   * Key used in `sessionStorage` to record the timestamp of the last reload attempt.
   * @default "__vertebra_preload_reload_at"
   */
  storageKey?: string;
  /**
   * Minimum time in milliseconds between automatic reload attempts.
   * @default 10000
   */
  cooldownMs?: number;
  /**
   * Also listen to `error` and `unhandledrejection` events matching dynamic import or chunk load failures.
   * @default false
   */
  catchDynamicImportErrors?: boolean;
  /**
   * Custom reload handler replacing `window.location.reload()` when a reload is triggered.
   */
  onReload?: (error: unknown) => void;
  /**
   * Called when recovery skips reloading due to cooldown expiration guard or unavailable storage.
   */
  onGiveUp?: (error: unknown) => void;
  /**
   * Optional clock override returning epoch milliseconds.
   * @default Date.now
   */
  now?: () => number;
  /**
   * Optional storage override for testing or custom persistence.
   * Defaults to `window.sessionStorage`.
   */
  storage?: Pick<Storage, "getItem" | "setItem"> | null;
}

const CHUNK_LOAD_ERROR_PATTERN =
  /Failed to fetch dynamically imported module|Importing a module script failed|error loading dynamically imported module|Loading (?:CSS )?chunk \S+ failed/i;

function isChunkLoadError(error: unknown): boolean {
  if (error instanceof Error) {
    if (error.name === "ChunkLoadError") {
      return true;
    }
    return CHUNK_LOAD_ERROR_PATTERN.test(error.message);
  }
  if (typeof error === "string") {
    return CHUNK_LOAD_ERROR_PATTERN.test(error);
  }
  if (typeof error === "object" && error !== null) {
    const record = error as { readonly name?: unknown; readonly message?: unknown };
    if (record.name === "ChunkLoadError") {
      return true;
    }
    if (typeof record.message === "string") {
      return CHUNK_LOAD_ERROR_PATTERN.test(record.message);
    }
  }
  return false;
}

function resolveStorage(override: PreloadErrorRecoveryOptions["storage"]): Pick<Storage, "getItem" | "setItem"> | null {
  if (override !== undefined) {
    return override;
  }
  try {
    return window.sessionStorage;
  } catch {
    return null;
  }
}

function extractPreloadPayload(event: Event): unknown {
  const payloadEvent = event as Event & { readonly payload?: unknown };
  return "payload" in payloadEvent ? payloadEvent.payload : event;
}

/**
 * Install window listeners that reload the page once when a stale deployed Vite chunk fails to load.
 *
 * Uses `sessionStorage` with a cooldown timestamp to prevent infinite reload loops.
 * Returns a cleanup disposer function; returns a no-op disposer during SSR.
 */
export function installPreloadErrorRecovery(options: PreloadErrorRecoveryOptions = {}): PreloadErrorRecoveryDisposer {
  if (typeof window === "undefined") {
    return () => undefined;
  }

  const {
    storageKey = DEFAULT_PRELOAD_ERROR_STORAGE_KEY,
    cooldownMs = DEFAULT_PRELOAD_ERROR_COOLDOWN_MS,
    catchDynamicImportErrors = false,
    onReload,
    onGiveUp,
    now = Date.now,
    storage: storageOverride,
  } = options;
  const effectiveCooldownMs = Number.isFinite(cooldownMs) && cooldownMs >= 0 ? cooldownMs : 0;

  const attemptReload = (event: Event, error: unknown): void => {
    const storage = resolveStorage(storageOverride);
    if (!storage) {
      onGiveUp?.(error);
      return;
    }

    const currentTime = now();
    let lastReloadRaw: string | null;
    try {
      lastReloadRaw = storage.getItem(storageKey);
    } catch {
      onGiveUp?.(error);
      return;
    }

    if (lastReloadRaw !== null && lastReloadRaw !== "") {
      const lastReloadAt = Number(lastReloadRaw);
      if (Number.isFinite(lastReloadAt) && currentTime - lastReloadAt < effectiveCooldownMs) {
        onGiveUp?.(error);
        return;
      }
    }

    try {
      storage.setItem(storageKey, String(currentTime));
    } catch {
      onGiveUp?.(error);
      return;
    }

    event.preventDefault();
    if (onReload) {
      onReload(error);
    } else {
      window.location.reload();
    }
  };

  const onPreloadError = (event: Event): void => {
    attemptReload(event, extractPreloadPayload(event));
  };

  window.addEventListener("vite:preloadError", onPreloadError);

  const onWindowError = (event: Event): void => {
    const errorEvent = event as ErrorEvent;
    const candidate = errorEvent.error ?? errorEvent.message;
    if (isChunkLoadError(candidate)) {
      attemptReload(event, candidate);
    }
  };

  const onUnhandledRejection = (event: Event): void => {
    const rejectionEvent = event as PromiseRejectionEvent;
    if (isChunkLoadError(rejectionEvent.reason)) {
      attemptReload(event, rejectionEvent.reason);
    }
  };

  if (catchDynamicImportErrors) {
    window.addEventListener("error", onWindowError);
    window.addEventListener("unhandledrejection", onUnhandledRejection);
  }

  let disposed = false;
  return () => {
    if (disposed) {
      return;
    }
    disposed = true;
    window.removeEventListener("vite:preloadError", onPreloadError);
    if (catchDynamicImportErrors) {
      window.removeEventListener("error", onWindowError);
      window.removeEventListener("unhandledrejection", onUnhandledRejection);
    }
  };
}
