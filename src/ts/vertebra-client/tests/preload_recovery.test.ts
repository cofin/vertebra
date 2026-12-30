// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as rootExports from "../src/index";
import * as viteExports from "../src/vite/index";
import {
  DEFAULT_PRELOAD_ERROR_COOLDOWN_MS,
  DEFAULT_PRELOAD_ERROR_STORAGE_KEY,
  installPreloadErrorRecovery,
} from "../src/vite/preload_recovery";

function dispatchPreloadError(payload: unknown = new Error("chunk failed")): Event {
  const event = new Event("vite:preloadError", { cancelable: true });
  Object.defineProperty(event, "payload", { value: payload, enumerable: true });
  window.dispatchEvent(event);
  return event;
}

describe("installPreloadErrorRecovery", () => {
  beforeEach(() => {
    window.sessionStorage.clear();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("re-exports recovery helper and defaults from ./vite and root index", () => {
    expect(viteExports.installPreloadErrorRecovery).toBe(installPreloadErrorRecovery);
    expect(rootExports.installPreloadErrorRecovery).toBe(installPreloadErrorRecovery);
    expect(viteExports.DEFAULT_PRELOAD_ERROR_STORAGE_KEY).toBe(DEFAULT_PRELOAD_ERROR_STORAGE_KEY);
    expect(rootExports.DEFAULT_PRELOAD_ERROR_COOLDOWN_MS).toBe(DEFAULT_PRELOAD_ERROR_COOLDOWN_MS);
  });

  it("prevents default, records timestamp, and triggers reload on vite:preloadError", () => {
    const onReload = vi.fn();
    const onGiveUp = vi.fn();
    const currentTime = 1_000;
    const dispose = installPreloadErrorRecovery({
      onReload,
      onGiveUp,
      now: () => currentTime,
    });

    const payload = new Error("Failed to fetch chunk");
    const event = dispatchPreloadError(payload);

    expect(event.defaultPrevented).toBe(true);
    expect(onReload).toHaveBeenCalledTimes(1);
    expect(onReload).toHaveBeenCalledWith(payload);
    expect(onGiveUp).not.toHaveBeenCalled();
    expect(window.sessionStorage.getItem(DEFAULT_PRELOAD_ERROR_STORAGE_KEY)).toBe("1000");

    dispose();
  });

  it("guards against reload loops via sessionStorage cooldown and reloads again after expiry", () => {
    const onReload = vi.fn();
    const onGiveUp = vi.fn();
    let currentTime = 5_000;
    const dispose = installPreloadErrorRecovery({
      storageKey: "custom_reload_key",
      cooldownMs: 10_000,
      onReload,
      onGiveUp,
      now: () => currentTime,
    });

    dispatchPreloadError(new Error("first"));
    expect(onReload).toHaveBeenCalledTimes(1);

    currentTime = 14_999;
    const suppressedEvent = dispatchPreloadError(new Error("second"));
    expect(suppressedEvent.defaultPrevented).toBe(false);
    expect(onReload).toHaveBeenCalledTimes(1);
    expect(onGiveUp).toHaveBeenCalledTimes(1);

    currentTime = 15_000;
    const expiredEvent = dispatchPreloadError(new Error("third"));
    expect(expiredEvent.defaultPrevented).toBe(true);
    expect(onReload).toHaveBeenCalledTimes(2);
    expect(window.sessionStorage.getItem("custom_reload_key")).toBe("15000");

    dispose();
  });

  it("catches dynamic import and chunk load failures only when catchDynamicImportErrors is enabled", () => {
    const swallowUnhandled = (event: Event): void => {
      event.preventDefault();
    };
    const onReloadDisabled = vi.fn();
    const disposeDisabled = installPreloadErrorRecovery({
      onReload: onReloadDisabled,
      now: () => 1_000,
    });
    window.addEventListener("error", swallowUnhandled);
    try {
      const ignoredError = new ErrorEvent("error", {
        cancelable: true,
        error: new TypeError("Failed to fetch dynamically imported module: /assets/app.js"),
      });
      window.dispatchEvent(ignoredError);
    } finally {
      window.removeEventListener("error", swallowUnhandled);
    }
    expect(onReloadDisabled).not.toHaveBeenCalled();
    disposeDisabled();

    const onReload = vi.fn();
    let currentTime = 1_000;
    const dispose = installPreloadErrorRecovery({
      catchDynamicImportErrors: true,
      cooldownMs: 5_000,
      onReload,
      now: () => currentTime,
    });

    window.addEventListener("error", swallowUnhandled);
    try {
      const unrelated = new ErrorEvent("error", { cancelable: true, error: new Error("ordinary bug") });
      window.dispatchEvent(unrelated);
    } finally {
      window.removeEventListener("error", swallowUnhandled);
    }
    expect(onReload).not.toHaveBeenCalled();

    const chunkError = new ErrorEvent("error", {
      cancelable: true,
      error: new TypeError("Failed to fetch dynamically imported module: /assets/app.js"),
    });
    window.dispatchEvent(chunkError);
    expect(chunkError.defaultPrevented).toBe(true);
    expect(onReload).toHaveBeenCalledTimes(1);

    currentTime = 10_000;
    const rejection = new Event("unhandledrejection", { cancelable: true });
    Object.defineProperty(rejection, "reason", {
      value: Object.assign(new Error("Loading chunk 7 failed"), { name: "ChunkLoadError" }),
    });
    window.dispatchEvent(rejection);
    expect(rejection.defaultPrevented).toBe(true);
    expect(onReload).toHaveBeenCalledTimes(2);

    dispose();
  });

  it("gives up safely when sessionStorage throws", () => {
    const onReload = vi.fn();
    const onGiveUp = vi.fn();
    const brokenStorage: Pick<Storage, "getItem" | "setItem"> = {
      getItem: () => {
        throw new Error("SecurityError");
      },
      setItem: () => {
        throw new Error("SecurityError");
      },
    };
    const dispose = installPreloadErrorRecovery({
      storage: brokenStorage,
      onReload,
      onGiveUp,
    });

    const err = new Error("stale");
    const event = dispatchPreloadError(err);
    expect(event.defaultPrevented).toBe(false);
    expect(onReload).not.toHaveBeenCalled();
    expect(onGiveUp).toHaveBeenCalledWith(err);

    dispose();
  });

  it("removes all listeners on dispose and is idempotent", () => {
    const swallowUnhandled = (event: Event): void => {
      event.preventDefault();
    };
    window.addEventListener("error", swallowUnhandled);
    try {
      const onReload = vi.fn();
      const dispose = installPreloadErrorRecovery({
        catchDynamicImportErrors: true,
        onReload,
        now: () => 1_000,
      });
      dispose();
      dispose();

      dispatchPreloadError(new Error("after dispose"));
      window.dispatchEvent(
        new ErrorEvent("error", {
          cancelable: true,
          error: new Error("Importing a module script failed"),
        }),
      );
      expect(onReload).not.toHaveBeenCalled();
    } finally {
      window.removeEventListener("error", swallowUnhandled);
    }
  });

  it("returns a no-op disposer during SSR when window is undefined", () => {
    vi.stubGlobal("window", undefined);
    const dispose = installPreloadErrorRecovery({ onReload: vi.fn() });
    expect(typeof dispose).toBe("function");
    expect(() => dispose()).not.toThrow();
  });

  it("skips defaultPrevented events, handles backward clock skew, and rolls back storage if reload throws", () => {
    const onReload = vi.fn();
    let now = 50_000;
    const dispose = installPreloadErrorRecovery({ onReload, now: () => now });

    const alreadyHandled = new Event("vite:preloadError", { cancelable: true });
    alreadyHandled.preventDefault();
    window.dispatchEvent(alreadyHandled);
    expect(onReload).not.toHaveBeenCalled();

    window.sessionStorage.setItem(DEFAULT_PRELOAD_ERROR_STORAGE_KEY, String(55_000));
    dispatchPreloadError();
    expect(onReload).not.toHaveBeenCalled();
    dispose();

    window.sessionStorage.setItem(DEFAULT_PRELOAD_ERROR_STORAGE_KEY, "1000");
    now = 99_000;
    const failingDispose = installPreloadErrorRecovery({
      onReload: () => {
        throw new Error("reload blocked");
      },
      now: () => now,
    });
    const swallow = (errEvent: Event): void => {
      errEvent.preventDefault();
    };
    window.addEventListener("error", swallow);
    try {
      const ev = new Event("vite:preloadError", { cancelable: true });
      window.dispatchEvent(ev);
      expect(ev.defaultPrevented).toBe(false);
      expect(window.sessionStorage.getItem(DEFAULT_PRELOAD_ERROR_STORAGE_KEY)).toBe("1000");
    } finally {
      window.removeEventListener("error", swallow);
      failingDispose();
    }
  });
});
