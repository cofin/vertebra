import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { SessionStore } from "../src/store/index";

describe("SessionStore (ADK Pattern)", () => {
  let store: SessionStore;

  beforeEach(() => {
    // Mock localStorage
    const localStorageMock = (() => {
      let store: Record<string, string> = {};
      return {
        getItem: (key: string) => store[key] || null,
        setItem: (key: string, value: string) => {
          store[key] = value.toString();
        },
        removeItem: (key: string) => {
          delete store[key];
        },
        clear: () => {
          store = {};
        },
        key: (index: number) => Object.keys(store)[index] || null,
        get length() {
          return Object.keys(store).length;
        },
      };
    })();

    vi.stubGlobal("localStorage", localStorageMock);
    store = new SessionStore();
  });

  it("sets and gets memory-only (temp:) values", () => {
    store.set("temp:query", "test");
    expect(store.get("temp:query")).toBe("test");
    expect(localStorage.getItem("vtb:temp:query")).toBeNull();
  });

  it("persists user: values to localStorage", () => {
    store.set("user:theme", "dark");
    expect(store.get("user:theme")).toBe("dark");
    expect(localStorage.getItem("vtb:user:theme")).toBe(JSON.stringify("dark"));
  });

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("loads only the requested user key, once", () => {
    localStorage.setItem("vtb:user:lang", JSON.stringify("en"));
    localStorage.setItem("vtb:user:other", "1");
    const read = vi.spyOn(localStorage, "getItem");
    const key = vi.spyOn(localStorage, "key");
    const length = vi.spyOn(localStorage, "length", "get");
    const newStore = new SessionStore();
    expect(newStore.get("temp:state")).toBeUndefined();
    expect(read).not.toHaveBeenCalled();
    expect(newStore.get("user:lang")).toBe("en");
    expect(newStore.get("user:lang")).toBe("en");
    expect(read).toHaveBeenCalledExactlyOnceWith("vtb:user:lang");
    expect(key).not.toHaveBeenCalled();
    expect(length).not.toHaveBeenCalled();
  });

  it("caches misses and malformed data without resurrecting deleted keys", () => {
    localStorage.setItem("vtb:user:bad", "{");
    const read = vi.spyOn(localStorage, "getItem");
    for (const name of ["user:bad", "user:missing"]) {
      expect(store.get(name)).toBeUndefined();
      expect(store.get(name)).toBeUndefined();
    }
    store.delete("user:other");
    localStorage.setItem("vtb:user:other", "1");
    expect(store.get("user:other")).toBeUndefined();
    expect(read).toHaveBeenCalledTimes(2);
  });

  it("keeps memory working when browser storage is absent or inaccessible", () => {
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
    for (const storage of [
      undefined,
      new Proxy(
        {},
        {
          get() {
            throw new Error("blocked");
          },
        },
      ),
    ]) {
      vi.stubGlobal("localStorage", storage);
      const clientStore = new SessionStore();
      expect(clientStore.get("user:a")).toBeUndefined();
      clientStore.set("user:a", 42);
      expect(clientStore.get("user:a")).toBe(42);
      clientStore.delete("user:a");
      expect(clientStore.get("user:a")).toBeUndefined();
    }
  });

  it("notifies subscribers on change", () => {
    const callback = vi.fn();
    store.subscribe(callback);
    store.set("any:key", "value");
    expect(callback).toHaveBeenCalledWith("any:key", "value");
  });

  it("deletes values and removes from disk", () => {
    store.set("user:data", "save");
    store.delete("user:data");
    expect(store.get("user:data")).toBeUndefined();
    expect(localStorage.getItem("vtb:user:data")).toBeNull();
  });
});
