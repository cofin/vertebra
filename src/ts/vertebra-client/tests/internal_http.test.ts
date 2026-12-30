import { describe, expect, it, vi } from "vitest";
import { dispatchCsrfWithSignal } from "../src/internal/csrf_fetch";
import { cancelUnusedBody, dispatchWithSignal, isPlainObject } from "../src/internal/http";
import { createSyntheticAbortController } from "./helpers";

describe("internal/http", () => {
  it("identifies plain non-array objects with isPlainObject", () => {
    expect(isPlainObject({})).toBe(true);
    expect(isPlainObject({ ok: 1 })).toBe(true);
    expect(isPlainObject(Object.create(null))).toBe(true);
    expect(isPlainObject(null)).toBe(false);
    expect(isPlainObject([])).toBe(false);
    expect(isPlainObject("text")).toBe(false);
    expect(isPlainObject(123)).toBe(false);
  });

  it("cancels unlocked response bodies and leaves locked bodies alone", () => {
    const unlocked = new Response("hello");
    const cancelSpy = vi.spyOn(unlocked.body as ReadableStream<Uint8Array>, "cancel").mockResolvedValue(undefined);
    cancelUnusedBody(unlocked);
    expect(cancelSpy).toHaveBeenCalledTimes(1);

    const locked = new Response("locked");
    const reader = (locked.body as ReadableStream<Uint8Array>).getReader();
    const lockedSpy = vi.spyOn(locked.body as ReadableStream<Uint8Array>, "cancel");
    cancelUnusedBody(locked);
    expect(lockedSpy).not.toHaveBeenCalled();
    reader.releaseLock();
  });

  it("strips foreign AbortSignal unless passForeignSignalToCustomFetch targets a custom fetch on plain and csrf paths", async () => {
    const foreignController = createSyntheticAbortController();
    const seenPlain: RequestInit[] = [];
    const seenCsrf: RequestInit[] = [];

    const plainFetch: typeof fetch = async (_input, init) => {
      seenPlain.push(init ?? {});
      return new Response("ok");
    };
    await dispatchWithSignal(
      "https://example.com/a",
      { method: "GET" },
      { signal: foreignController.signal, fetchImpl: plainFetch },
    );
    await dispatchWithSignal(
      "https://example.com/b",
      { method: "GET" },
      { signal: foreignController.signal, fetchImpl: plainFetch, passForeignSignalToCustomFetch: true },
    );
    expect(seenPlain[0]?.signal).toBeUndefined();
    expect(seenPlain[1]?.signal).toBe(foreignController.signal);

    const csrfFetchImpl: typeof fetch = async (_input, init) => {
      seenCsrf.push(init ?? {});
      return new Response("ok");
    };
    await dispatchCsrfWithSignal(
      "https://example.com/c",
      { method: "POST" },
      { signal: foreignController.signal, csrf: { fetch: csrfFetchImpl } },
    );
    await dispatchCsrfWithSignal(
      "https://example.com/d",
      { method: "POST" },
      { signal: foreignController.signal, csrf: { fetch: csrfFetchImpl }, passForeignSignalToCustomFetch: true },
    );
    await dispatchCsrfWithSignal(
      "https://example.com/e",
      { method: "POST" },
      { signal: foreignController.signal, csrf: true, fetchImpl: csrfFetchImpl, passForeignSignalToCustomFetch: true },
    );
    expect(seenCsrf[0]?.signal).toBeUndefined();
    expect(seenCsrf[1]?.signal).toBe(foreignController.signal);
    expect(seenCsrf[2]?.signal).toBe(foreignController.signal);
    expect(foreignController.activeListeners()).toBe(0);
  });

  it("rejects immediately when dispatchWithSignal receives an already-aborted signal", async () => {
    const controller = new AbortController();
    controller.abort(new Error("stop"));
    const fetchImpl = vi.fn<typeof fetch>();
    await expect(
      dispatchWithSignal("https://example.com/x", { method: "GET" }, { signal: controller.signal, fetchImpl }),
    ).rejects.toThrow("stop");
    expect(fetchImpl).not.toHaveBeenCalled();
  });
});
