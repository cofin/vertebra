import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ClientService, injectMutation, injectQuery } from "../src/angular/index";
import { routeUrl } from "../src/router";
import { jsonResponse, routes } from "./helpers";

type MockReadonlySignal<T> = () => T;

interface MockWritableSignal<T> {
  (): T;
  set: (value: T) => void;
  update: (updater: (current: T) => T) => void;
  asReadonly: () => MockReadonlySignal<T>;
}

const angularRuntime = vi.hoisted(() => {
  let serviceInstance: unknown = null;
  let activeEffect: (() => void) | null = null;
  let trackingEnabled = true;

  return {
    reset() {
      serviceInstance = null;
      activeEffect = null;
      trackingEnabled = true;
    },
    setService(instance: unknown) {
      serviceInstance = instance;
    },
    Injectable(options: unknown) {
      return (ctor: unknown) => {
        angularRuntime.decorated = { options, ctor };
      };
    },
    decorated: null as { options: unknown; ctor: unknown } | null,
    inject<T>(token: new () => T): T {
      if (!serviceInstance) {
        serviceInstance = new token();
      }
      return serviceInstance as T;
    },
    signal<T>(initialValue: T): MockWritableSignal<T> {
      let value = initialValue;
      const subscribers = new Set<() => void>();

      const read = (() => {
        if (trackingEnabled && activeEffect) {
          subscribers.add(activeEffect);
        }
        return value;
      }) as MockWritableSignal<T>;

      read.set = (nextValue: T) => {
        value = nextValue;
        for (const sub of [...subscribers]) {
          sub();
        }
      };

      read.update = (updater: (current: T) => T) => {
        read.set(updater(value));
      };

      read.asReadonly = (): MockReadonlySignal<T> => () => read();

      return read;
    },
    effect(fn: () => void) {
      const runner = () => {
        const prevEffect = activeEffect;
        activeEffect = runner;
        try {
          fn();
        } finally {
          activeEffect = prevEffect;
        }
      };
      runner();
      return { destroy: () => undefined };
    },
    untracked<T>(fn: () => T): T {
      const prev = trackingEnabled;
      trackingEnabled = false;
      try {
        return fn();
      } finally {
        trackingEnabled = prev;
      }
    },
  };
});

vi.mock("@angular/core", () => ({
  Injectable: angularRuntime.Injectable,
  inject: angularRuntime.inject,
  signal: angularRuntime.signal,
  effect: angularRuntime.effect,
  untracked: angularRuntime.untracked,
}));

describe("Angular adapter", () => {
  it("registers ClientService as a root provider", () => {
    expect(angularRuntime.decorated?.options).toEqual({ providedIn: "root" });
    expect(angularRuntime.decorated?.ctor).toBe(ClientService);
  });

  beforeEach(() => {
    angularRuntime.reset();
    vi.stubGlobal("fetch", vi.fn());
  });

  afterEach(() => {
    angularRuntime.reset();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("manages ClientService lifecycle, injectQuery signals, reactive reloads, and injectMutation", async () => {
    const service = new ClientService();
    expect(() => service.getClient()).toThrow("ClientService must be initialized with init()");

    service.init({ baseURL: "http://api.test", retry: { maxAttempts: 0 } });
    angularRuntime.setService(service);
    expect(service.getClient()).toBeDefined();

    const mockFetch = vi.mocked(fetch);
    mockFetch
      .mockResolvedValueOnce(jsonResponse({ id: 1, name: "Alice" }))
      .mockResolvedValueOnce(jsonResponse({ id: 2, name: "Bob" }))
      .mockResolvedValueOnce(jsonResponse({ message: "Query failed" }, 500))
      .mockResolvedValueOnce(jsonResponse({ id: 3, name: "Created" }, 201))
      .mockResolvedValueOnce(jsonResponse({ message: "Bad payload" }, 400));

    const userId = angularRuntime.signal(1);
    const enabled = angularRuntime.signal(true);

    const query = injectQuery<{ id: number }, { id: number; name: string }>(
      routes["users.get"].method,
      routeUrl(routes, "users.get", { id: 1 }),
      () => ({ id: userId() }),
      { enabled },
    );

    await vi.waitFor(() => expect(query.loading()).toBe(false));
    expect(query.data()).toEqual({ id: 1, name: "Alice" });
    expect(query.error()).toBeNull();

    userId.set(2);
    await vi.waitFor(() => expect(query.loading()).toBe(false));
    expect(query.data()).toEqual({ id: 2, name: "Bob" });
    expect(mockFetch).toHaveBeenCalledTimes(2);

    await query.refresh();
    expect(query.loading()).toBe(false);
    expect(query.error()).toBeInstanceOf(Error);
    expect(query.error()?.message).toContain("Query failed");

    enabled.set(false);
    await query.refresh();
    expect(mockFetch).toHaveBeenCalledTimes(3);

    const mutation = injectMutation<{ name: string }, { id: number; name: string }>(
      routes["users.create"].method,
      routeUrl(routes, "users.create"),
    );
    const created = await mutation.mutate({ name: "Created" });
    expect(created).toEqual({ id: 3, name: "Created" });
    expect(mutation.loading()).toBe(false);
    expect(mutation.error()).toBeNull();
    expect(mockFetch).toHaveBeenLastCalledWith(
      "http://api.test/users",
      expect.objectContaining({
        method: "POST",
        body: JSON.stringify({ name: "Created" }),
      }),
    );

    await expect(mutation.mutate({ name: "" })).rejects.toThrow("Bad payload");
    expect(mutation.loading()).toBe(false);
    expect(mutation.error()).toBeInstanceOf(Error);
  });
});
